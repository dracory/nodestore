package nodestore

import (
	"context"
	"testing"
	"time"

	"github.com/dracory/entitystore"
)

// travellerAttrs fetches the authoritative queue attributes of a
// journal-instance entity.
func travellerAttrs(t *testing.T, st entitystore.StoreInterface, id string) map[string]string {
	t.Helper()
	attrs, err := inboxEntityAttributes(st, context.Background(), id)
	if err != nil {
		t.Fatalf("traveller attrs: %v", err)
	}
	return attrs
}

// TestTravellerExecutionFlagSwitch proves the approved drain cutover:
// rows written before the flip are legacy inbox entities and keep the
// old lifecycle; rows written after the flip are journal-instance
// traveller entities whose identity is the logical traveller ID.
func TestTravellerExecutionFlagSwitch(t *testing.T) {
	base, st := initEntityInboxTestStore(t)

	legacy := &RunInboxItem{
		WorkflowID: "wf-cutover",
		NodeID:     "node-a",
		Payload:    NewMessage().SetID("env-legacy").SetPayload("before-flip"),
	}
	if err := base.SaveInboxItem(legacy); err != nil {
		t.Fatalf("save legacy row: %v", err)
	}
	entity, err := st.EntityFindByID(context.Background(), legacy.ID)
	if err != nil || entity == nil {
		t.Fatalf("legacy entity missing: %v", err)
	}
	if entity.GetType() != noderunInboxEntityType {
		t.Fatalf("pre-flip row type = %q, want %q", entity.GetType(), noderunInboxEntityType)
	}

	base.SetTravellerExecution(true)
	if !base.TravellerExecution() {
		t.Fatal("TravellerExecution reports false after SetTravellerExecution(true)")
	}

	msg := NewMessage().SetPayload("after-flip")
	SetTravelInstanceID(msg, "instance-flipped")
	traveller := &RunInboxItem{
		WorkflowID: "wf-cutover",
		NodeID:     "node-b",
		Payload:    msg,
	}
	if err := base.SaveInboxItem(traveller); err != nil {
		t.Fatalf("save traveller row: %v", err)
	}
	if traveller.ID != "instance-flipped" {
		t.Fatalf("traveller row ID = %q, want the logical instance id", traveller.ID)
	}
	entity, err = st.EntityFindByID(context.Background(), traveller.ID)
	if err != nil || entity == nil {
		t.Fatalf("traveller entity missing: %v", err)
	}
	if entity.GetType() != journalInstanceEntityType {
		t.Fatalf("post-flip row type = %q, want %q", entity.GetType(), journalInstanceEntityType)
	}
	attrs := travellerAttrs(t, st, traveller.ID)
	if attrs[travellerAttrQueueStatus] != inboxStatusPending {
		t.Fatalf("traveller queue status = %q, want pending", attrs[travellerAttrQueueStatus])
	}
	if attrs[travellerAttrQueuePayload] == "" {
		t.Fatal("traveller queue payload empty — delivery envelope missing")
	}
	if attrs["location_node_id"] != "node-b" {
		t.Fatalf("location_node_id = %q, want node-b", attrs["location_node_id"])
	}

	// Mixed drain: both rows are claimable, FIFO by enqueue sequence.
	items, err := base.LoadInbox("wf-cutover")
	if err != nil {
		t.Fatalf("load mixed inbox: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("load returned %d items, want 2", len(items))
	}
	if items[0].ID != legacy.ID || items[1].ID != traveller.ID {
		t.Fatalf("drain order = %s, %s; want legacy then traveller", items[0].ID, items[1].ID)
	}
	if items[1].NodeID != "node-b" {
		t.Fatalf("traveller item node = %q, want node-b", items[1].NodeID)
	}
	if items[1].Payload == nil || items[1].Payload.GetID() == "" {
		t.Fatal("traveller item payload envelope did not decode")
	}
}

// TestTravellerClaimAndAck covers the CAS claim lifecycle on a
// journal-instance queue row: exclusive claim, owner reclaim, and the
// ack transition that keeps the journal entity while clearing queue
// delivery fields.
func TestTravellerClaimAndAck(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)

	msg := NewMessage().SetPayload("claim me")
	SetTravelInstanceID(msg, "instance-claim")
	item := &RunInboxItem{WorkflowID: "wf-claim", NodeID: "node-a", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}

	claimed, err := base.ClaimInboxItem("wf-claim", item.ID, "runner-1", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("first claim = %v, %v; want true, nil", claimed, err)
	}
	claimed, err = base.ClaimInboxItem("wf-claim", item.ID, "runner-2", time.Minute)
	if err != nil {
		t.Fatalf("contended claim error: %v", err)
	}
	if claimed {
		t.Fatal("runner-2 claimed a row held by runner-1")
	}
	claimed, err = base.ClaimInboxItem("wf-claim", item.ID, "runner-1", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("owner re-claim = %v, %v; want true, nil", claimed, err)
	}

	// Ack: the journal entity stays as the read-model but its queue
	// fields are cleared and the state transitions.
	if err := base.DeleteInboxItem("wf-claim", item.ID); err != nil {
		t.Fatalf("ack: %v", err)
	}
	entity, err := st.EntityFindByID(context.Background(), item.ID)
	if err != nil || entity == nil {
		t.Fatalf("traveller entity must survive its ack: %v", err)
	}
	attrs := travellerAttrs(t, st, item.ID)
	if attrs[travellerAttrQueueStatus] != "" || attrs[travellerAttrQueuePayload] != "" {
		t.Fatalf("queue fields not cleared after ack: %v", attrs)
	}
	if attrs["state"] != instanceStateCompleted {
		t.Fatalf("state = %q, want %q", attrs["state"], instanceStateCompleted)
	}
	items, err := base.LoadInbox("wf-claim")
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("acked traveller still queued: %d items", len(items))
	}
}

// TestTravellerNodeScopedAck proves a queue/checkpoint drain cannot
// erase a traveller already relocated downstream: the node-scoped
// delete is a no-op when the entity's location moved.
func TestTravellerNodeScopedAck(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)

	msg := NewMessage().SetPayload("queued")
	SetTravelInstanceID(msg, "instance-queue")
	item := &RunInboxItem{WorkflowID: "wf-queue", NodeID: "queue-1", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}

	// Wrong node: no-op, row stays pending at queue-1.
	if err := base.DeleteInboxItemAtNode("wf-queue", "other-node", item.ID); err != nil {
		t.Fatalf("node-scoped delete wrong node: %v", err)
	}
	attrs := travellerAttrs(t, st, item.ID)
	if attrs[travellerAttrQueueStatus] != inboxStatusPending {
		t.Fatalf("wrong-node ack changed queue status to %q", attrs[travellerAttrQueueStatus])
	}
	items, err := base.LoadInbox("wf-queue")
	if err != nil || len(items) != 1 {
		t.Fatalf("wrong-node ack drained the row: %v, %d", err, len(items))
	}

	// Right node: the pending row is consumed (terminal transition).
	if err := base.DeleteInboxItemAtNode("wf-queue", "queue-1", item.ID); err != nil {
		t.Fatalf("node-scoped delete: %v", err)
	}
	attrs = travellerAttrs(t, st, item.ID)
	if attrs["state"] != instanceStateCompleted {
		t.Fatalf("state = %q, want %q", attrs["state"], instanceStateCompleted)
	}
	items, err = base.LoadInbox("wf-queue")
	if err != nil || len(items) != 0 {
		t.Fatalf("acked row still queued: %v, %d", err, len(items))
	}
}

// TestTravellerClaimExpiryReopen covers lease-expiry recovery: a
// crashed runner's claimed traveller row reopens for the next claimant.
func TestTravellerClaimExpiryReopen(t *testing.T) {
	base, _ := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)

	msg := NewMessage().SetPayload("expiry")
	SetTravelInstanceID(msg, "instance-expiry")
	item := &RunInboxItem{WorkflowID: "wf-expiry", NodeID: "node-a", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}
	claimed, err := base.ClaimInboxItem("wf-expiry", item.ID, "runner-dead", -time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim = %v, %v", claimed, err)
	}
	// The embedded lease already expired: another runner may reclaim.
	claimed, err = base.ClaimInboxItem("wf-expiry", item.ID, "runner-live", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("expired-lease reclaim = %v, %v", claimed, err)
	}
}

// TestTravellerReleaseClaim covers the rollback compensation: an owned
// claim reopens to pending so the retried slice can claim it again.
func TestTravellerReleaseClaim(t *testing.T) {
	base, _ := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)

	msg := NewMessage().SetPayload("release")
	SetTravelInstanceID(msg, "instance-release")
	item := &RunInboxItem{WorkflowID: "wf-release", NodeID: "node-a", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, err := base.ClaimInboxItem("wf-release", item.ID, "runner-1", time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}
	// A different runner must not be able to release the claim.
	if err := base.ReleaseInboxClaim("wf-release", item.ID, "runner-2"); err != nil {
		t.Fatalf("foreign release: %v", err)
	}
	claimed, err := base.ClaimInboxItem("wf-release", item.ID, "runner-2", time.Minute)
	if err != nil {
		t.Fatalf("post-foreign-release claim: %v", err)
	}
	if claimed {
		t.Fatal("foreign release reopened runner-1's claim")
	}
	if err := base.ReleaseInboxClaim("wf-release", item.ID, "runner-1"); err != nil {
		t.Fatalf("owner release: %v", err)
	}
	claimed, err = base.ClaimInboxItem("wf-release", item.ID, "runner-2", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim after owner release = %v, %v", claimed, err)
	}
}

// TestTravellerWriteSetSlice proves one write-set transaction carries
// the traveller relocation: the emitted child's upsert relocates the
// same instance, the slice recorder transitions it, and the buffered
// ack reopens the claim as pending at the new location — all atomically.
func TestTravellerWriteSetSlice(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)

	msg := NewMessage().SetPayload("hop one")
	SetTravelInstanceID(msg, "instance-hop")
	item := &RunInboxItem{WorkflowID: "wf-hop", NodeID: "node-a", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, err := base.ClaimInboxItem("wf-hop", item.ID, "runner-1", time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}

	ctx := context.Background()
	ws, err := base.BeginInboxWriteSet(ctx)
	if err != nil {
		t.Fatalf("begin write-set: %v", err)
	}

	// One-to-one hop: the emitted clone keeps the same traveller ID and
	// moves to node-b (transform semantics).
	child := NewMessage().SetPayload("hop one — moved")
	SetTravelInstanceID(child, "instance-hop")
	SetTravelParentInstanceID(child, "instance-hop")
	down := &RunInboxItem{WorkflowID: "wf-hop", NodeID: "node-b", Payload: child}
	if err := ws.SaveInboxItem(down); err != nil {
		t.Fatalf("write-set save: %v", err)
	}
	if down.ID != "instance-hop" {
		t.Fatalf("downstream row ID = %q, want instance-hop", down.ID)
	}
	if err := ws.RecordJournalSlice(&JournalSlice{
		WorkflowID: "wf-hop", NodeID: "node-a", RunnerID: "runner-1",
		InstanceID: "instance-hop", InputClaimed: true,
		Emitted: []JournalEmitted{{ToNodeID: "node-b", InstanceID: "instance-hop", ParentID: "instance-hop"}},
	}); err != nil {
		t.Fatalf("record slice: %v", err)
	}
	if err := ws.DeleteInboxItem("wf-hop", item.ID); err != nil {
		t.Fatalf("write-set ack: %v", err)
	}
	if err := ws.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// The same instance entity must now sit queued at node-b, pending,
	// carrying the downstream envelope — one entity, relocated.
	items, err := base.LoadInbox("wf-hop")
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("queued items = %d, want 1", len(items))
	}
	if items[0].ID != "instance-hop" || items[0].NodeID != "node-b" {
		t.Fatalf("relocated row = %s@%s, want instance-hop@node-b", items[0].ID, items[0].NodeID)
	}
	attrs := travellerAttrs(t, st, "instance-hop")
	if attrs[travellerAttrQueueStatus] != inboxStatusPending {
		t.Fatalf("queue status = %q, want pending at the new location", attrs[travellerAttrQueueStatus])
	}
	if attrs["state"] != instanceStateQueued {
		t.Fatalf("state = %q, want queued", attrs["state"])
	}
}

// TestTravellerRollbackLeavesClaim covers a mid-slice rollback: the
// buffered writes never flushed, the claimed row is still owned by the
// runner, and ReleaseInboxClaim reopens it for retry — nothing lost.
func TestTravellerRollbackLeavesClaim(t *testing.T) {
	base, _ := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)

	msg := NewMessage().SetPayload("rollback")
	SetTravelInstanceID(msg, "instance-rollback")
	item := &RunInboxItem{WorkflowID: "wf-rollback", NodeID: "node-a", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, err := base.ClaimInboxItem("wf-rollback", item.ID, "runner-1", time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}

	ctx := context.Background()
	ws, err := base.BeginInboxWriteSet(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	child := NewMessage().SetPayload("never landed")
	SetTravelInstanceID(child, "instance-rollback")
	if err := ws.SaveInboxItem(&RunInboxItem{WorkflowID: "wf-rollback", NodeID: "node-b", Payload: child}); err != nil {
		t.Fatalf("write-set save: %v", err)
	}
	if err := ws.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	items, err := base.LoadInbox("wf-rollback")
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("claimed row visible to other runners: %d items", len(items))
	}
	items, err = base.LoadInboxFor("wf-rollback", "runner-1")
	if err != nil {
		t.Fatalf("owner reload: %v", err)
	}
	if len(items) != 1 || items[0].ID != "instance-rollback" {
		t.Fatalf("owner's claimed row missing after rollback: %v", items)
	}
	if err := base.ReleaseInboxClaim("wf-rollback", item.ID, "runner-1"); err != nil {
		t.Fatalf("release: %v", err)
	}
	items, err = base.LoadInbox("wf-rollback")
	if err != nil || len(items) != 1 {
		t.Fatalf("released row did not reopen: %v, %d", err, len(items))
	}
}

// TestTravellerWriteSetConfirmAndPreclaim exercises the full steady-state
// slice shape — claim confirm, fan-out saves, ack and the pipelined
// pre-claim — which previously deadlocked the traversal because the slice
// recorder cleared the claim evidence before the confirm op ran.
func TestTravellerWriteSetConfirmAndPreclaim(t *testing.T) {
	base, _ := initEntityInboxTestStore(t)
	base.SetJournalOptions(JournalOptions{Enabled: true})
	base.SetTravellerExecution(true)

	msg := NewMessage().SetPayload("in")
	SetTravelInstanceID(msg, "inst-in")
	item := &RunInboxItem{WorkflowID: "wf", NodeID: "fan", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatal(err)
	}
	if _, err := base.ClaimInboxItem("wf", item.ID, "r1", time.Minute); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	ws, err := base.BeginInboxWriteSet(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var childA *RunInboxItem
	for _, name := range []string{"a", "b"} {
		c := NewMessage().SetPayload("child-" + name)
		SetTravelInstanceID(c, "inst-"+name)
		down := &RunInboxItem{WorkflowID: "wf", NodeID: name, Payload: c}
		if err := ws.SaveInboxItem(down); err != nil {
			t.Fatalf("save %s: %v", name, err)
		}
		if name == "a" {
			childA = down
		}
	}
	if err := ws.RecordJournalSlice(&JournalSlice{
		WorkflowID: "wf", NodeID: "fan", RunnerID: "r1",
		InstanceID: "inst-in", InputClaimed: true,
		Emitted: []JournalEmitted{
			{ToNodeID: "a", InstanceID: "inst-a", ParentID: "inst-in"},
			{ToNodeID: "b", InstanceID: "inst-b", ParentID: "inst-in"},
		},
	}); err != nil {
		t.Fatalf("slice: %v", err)
	}
	if _, err := ws.ConfirmInboxClaim("wf", item.ID, "r1", time.Minute); err != nil {
		t.Fatalf("confirm buffer: %v", err)
	}
	if err := ws.DeleteInboxItem("wf", item.ID); err != nil {
		t.Fatalf("ack buffer: %v", err)
	}
	if _, err := ws.ClaimInboxItem("wf", childA.ID, "r1", time.Minute); err != nil {
		t.Fatalf("preclaim buffer: %v", err)
	}
	if err := ws.Commit(); err != nil {
		t.Fatalf("commit: %+v", err)
	}
	items, err := base.LoadInboxFor("wf", "r1")
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 {
		t.Fatalf("queued children = %d, want 2 (inst-a preclaimed, inst-b pending)", len(items))
	}
	claimed, err := base.ClaimInboxItem("wf", "inst-b", "r1", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("second child not claimable after commit: %v %v", claimed, err)
	}
}
