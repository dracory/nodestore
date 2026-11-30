package nodestore

import (
	"context"
	"testing"
	"time"
)

// TestRunLocationLegacyLifecycle proves the operator seam works against the
// legacy authoritative row: held rows stop being claimable, release restores
// the claim path, move relocates the same row, and delete removes it.
func TestRunLocationLegacyLifecycle(t *testing.T) {
	base, _ := initEntityInboxTestStore(t)
	ctx := context.Background()
	item := &RunInboxItem{WorkflowID: "wf-ops", NodeID: "node-a", Payload: NewMessage().SetPayload("legacy")}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}

	view, err := base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-ops", ItemID: item.ID, Operation: RunLocationOperationHold, Operator: "tester",
	})
	if err != nil {
		t.Fatalf("hold: %v", err)
	}
	if !view.Held || view.Status != inboxStatusHeld {
		t.Fatalf("held view = status %q held %v", view.Status, view.Held)
	}
	claimed, err := base.ClaimInboxItem("wf-ops", item.ID, "runner-1", time.Minute)
	if err != nil {
		t.Fatalf("claim held: %v", err)
	}
	if claimed {
		t.Fatal("held legacy row was claimable")
	}

	view, err = base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-ops", ItemID: item.ID, Operation: RunLocationOperationRelease, Operator: "tester",
	})
	if err != nil {
		t.Fatalf("release: %v", err)
	}
	if view.Status != inboxStatusPending {
		t.Fatalf("released status = %q", view.Status)
	}

	view, err = base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-ops", ItemID: item.ID, Operation: RunLocationOperationMove,
		TargetNodeID: "node-b", Operator: "tester",
	})
	if err != nil {
		t.Fatalf("move: %v", err)
	}
	if view.ID != item.ID || view.NodeID != "node-b" || view.Kind != RunLocationKindInbox {
		t.Fatalf("moved view = %#v", view)
	}
	claimed, err = base.ClaimInboxItem("wf-ops", item.ID, "runner-1", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim after move = %v, %v", claimed, err)
	}

	if _, err := base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-other", ItemID: item.ID, Operation: RunLocationOperationDelete,
	}); err == nil {
		t.Fatal("cross-workflow delete succeeded")
	}
	view, err = base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-ops", ItemID: item.ID, Operation: RunLocationOperationDelete, Operator: "tester",
	})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if view.State != instanceStateDeleted {
		t.Fatalf("deleted view state = %q", view.State)
	}
	loaded, err := base.RunLocation(ctx, "wf-ops", item.ID)
	if err != nil || loaded != nil {
		t.Fatalf("deleted legacy location = %#v, %v", loaded, err)
	}
}

// TestRunLocationTravellerLifecycle proves traveller rows preserve identity
// through move/retry and preserve lineage/audit events on terminal delete.
func TestRunLocationTravellerLifecycle(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)
	ctx := context.Background()

	msg := NewMessage().SetPayload("travel")
	SetTravelInstanceID(msg, "instance-ops")
	item := &RunInboxItem{WorkflowID: "wf-ops", NodeID: "node-a", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}

	if _, err := base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-ops", ItemID: item.ID, Operation: RunLocationOperationHold, Operator: "tester",
	}); err != nil {
		t.Fatalf("hold: %v", err)
	}
	claimed, err := base.ClaimInboxItem("wf-ops", item.ID, "runner-1", time.Minute)
	if err != nil {
		t.Fatalf("claim held: %v", err)
	}
	if claimed {
		t.Fatal("held traveller row was claimable")
	}

	view, err := base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-ops", ItemID: item.ID, Operation: RunLocationOperationMove,
		TargetNodeID: "node-b", Operator: "tester", Reason: "reroute",
	})
	if err != nil {
		t.Fatalf("move: %v", err)
	}
	if view.ID != "instance-ops" || view.NodeID != "node-b" || view.Kind != RunLocationKindTraveller {
		t.Fatalf("moved view = %#v", view)
	}
	attrs := travellerAttrs(t, st, item.ID)
	if attrs["location_node_id"] != "node-b" || attrs[travellerAttrQueueStatus] != inboxStatusPending {
		t.Fatalf("moved attrs = %#v", attrs)
	}

	view, err = base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-ops", ItemID: item.ID, Operation: RunLocationOperationDelete, Operator: "tester",
	})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if view.State != instanceStateDeleted {
		t.Fatalf("deleted state = %q", view.State)
	}
	entity, err := st.EntityFindByID(ctx, item.ID)
	if err != nil || entity == nil {
		t.Fatalf("traveller entity erased by operator delete: %v", err)
	}
	attrs = travellerAttrs(t, st, item.ID)
	if attrs[travellerAttrQueuePayload] != "" || attrs[travellerAttrQueueStatus] != "" {
		t.Fatalf("delete left active queue fields: %#v", attrs)
	}
	events, err := st.EntityListByAttribute(ctx, journalEventEntityType, "instance_id", item.ID)
	if err != nil || len(events) == 0 {
		t.Fatalf("operator events missing: %v", err)
	}
	edges, err := st.EntityListByAttribute(ctx, journalEdgeEntityType, "workflow_id", "wf-ops")
	if err != nil || len(edges) == 0 {
		t.Fatalf("operator move edge missing: %v", err)
	}
}

// TestRunLocationTerminalRowsRejectOps proves the operator seam targets
// only authoritative active queue rows: a completed traveller instance is
// history and rejects every mutation instead of being rewritten to
// deleted.
func TestRunLocationTerminalRowsRejectOps(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)
	ctx := context.Background()

	msg := NewMessage().SetPayload("done")
	SetTravelInstanceID(msg, "instance-history")
	item := &RunInboxItem{WorkflowID: "wf-hist", NodeID: "node-a", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}
	// Complete the instance the way the ack path does: terminal state,
	// queue delivery fields cleared.
	if err := st.AttributesSet(ctx, item.ID, map[string]string{"state": instanceStateCompleted}); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if err := base.DeleteInboxItem("wf-hist", item.ID); err != nil {
		t.Fatalf("ack: %v", err)
	}

	for _, op := range []string{
		RunLocationOperationHold, RunLocationOperationRelease,
		RunLocationOperationRetry, RunLocationOperationDelete, RunLocationOperationMove,
	} {
		if _, err := base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
			WorkflowID: "wf-hist", ItemID: item.ID, Operation: op, TargetNodeID: "node-b",
		}); err == nil {
			t.Fatalf("operation %q mutated a completed traveller instance", op)
		}
	}
	attrs := travellerAttrs(t, st, item.ID)
	if attrs["state"] != instanceStateCompleted {
		t.Fatalf("completed history was rewritten: state=%q", attrs["state"])
	}
}

// TestRunLocationHoldVsClaim proves the hold/claim interlock in both
// orders: a held row refuses new claims, and a row held out from under a
// live claim transitions to held so the owner's later confirm fails
// instead of double-delivering.
func TestRunLocationHoldVsClaim(t *testing.T) {
	base, _ := initEntityInboxTestStore(t)
	ctx := context.Background()

	// Order 1: hold first, claim second — the claim must lose.
	item := &RunInboxItem{WorkflowID: "wf-race", NodeID: "n", Payload: NewMessage().SetPayload("a")}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, err := base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-race", ItemID: item.ID, Operation: RunLocationOperationHold,
	}); err != nil {
		t.Fatalf("hold: %v", err)
	}
	claimed, err := base.ClaimInboxItem("wf-race", item.ID, "runner-1", time.Minute)
	if err != nil {
		t.Fatalf("claim held row: %v", err)
	}
	if claimed {
		t.Fatal("a held row accepted a claim")
	}

	// Order 2: claim first, hold second — the hold CAS wins over the
	// claimed status and parks the row; the owner cannot be re-confirmed.
	item2 := &RunInboxItem{WorkflowID: "wf-race", NodeID: "n", Payload: NewMessage().SetPayload("b")}
	if err := base.SaveInboxItem(item2); err != nil {
		t.Fatalf("save 2: %v", err)
	}
	claimed, err = base.ClaimInboxItem("wf-race", item2.ID, "runner-1", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("initial claim = %v, %v", claimed, err)
	}
	view, err := base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-race", ItemID: item2.ID, Operation: RunLocationOperationHold,
	})
	if err != nil {
		t.Fatalf("hold claimed row: %v", err)
	}
	if view.Status != inboxStatusHeld {
		t.Fatalf("held-claimed status = %q", view.Status)
	}
	claimed, err = base.ClaimInboxItem("wf-race", item2.ID, "runner-1", time.Minute)
	if err != nil {
		t.Fatalf("owner re-claim held row: %v", err)
	}
	if claimed {
		t.Fatal("the owner re-claimed a row an operator held")
	}
}

// TestRunLocationTravellerRetryPreservesEnvelope proves a failed traveller can
// be retried as the same instance because the failed ack keeps the packed
// delivery envelope outside the inspectable payload projection.
func TestRunLocationTravellerRetryPreservesEnvelope(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	base.SetTravellerExecution(true)
	ctx := context.Background()

	msg := NewMessage().SetPayload("retry me")
	SetTravelInstanceID(msg, "instance-retry")
	item := &RunInboxItem{WorkflowID: "wf-retry", NodeID: "node-a", Payload: msg}
	if err := base.SaveInboxItem(item); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := st.AttributesSet(ctx, item.ID, map[string]string{"state": instanceStateFailed}); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	if err := base.DeleteInboxItem("wf-retry", item.ID); err != nil {
		t.Fatalf("failed ack: %v", err)
	}
	attrs := travellerAttrs(t, st, item.ID)
	if attrs[travellerAttrQueuePayload] == "" {
		t.Fatal("failed traveller lost its delivery envelope")
	}

	view, err := base.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: "wf-retry", ItemID: item.ID, Operation: RunLocationOperationRetry, Operator: "tester",
	})
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if view.ID != "instance-retry" || view.State != instanceStateQueued || view.Status != inboxStatusPending {
		t.Fatalf("retried view = %#v", view)
	}
	items, err := base.LoadInbox("wf-retry")
	if err != nil {
		t.Fatalf("load retried: %v", err)
	}
	if len(items) != 1 || items[0].ID != "instance-retry" || items[0].Payload == nil || items[0].Payload.GetPayload() != "retry me" {
		t.Fatalf("retried items = %#v", items)
	}
}
