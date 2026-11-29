package nodestore

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dracory/entitystore"
	_ "modernc.org/sqlite"
)

func initEntityInboxTestStore(t *testing.T) (*EntityInboxStore, entitystore.StoreInterface) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	st, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 db,
		EntityTableName:    "node_entity",
		AttributeTableName: "node_attribute",
		AutomigrateEnabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewEntityInboxStore(st, db, "sqlite"), st
}

func TestJournalOptionsNormalizedDefaultsMatchApprovedSemantics(t *testing.T) {
	opts := JournalOptions{}.Normalized()
	if opts.EventTier != JournalEventLifecycle {
		t.Fatalf("default event tier = %q, want %q", opts.EventTier, JournalEventLifecycle)
	}
	if opts.PayloadTier != JournalPayloadOnChange {
		t.Fatalf("default payload tier = %q, want %q", opts.PayloadTier, JournalPayloadOnChange)
	}
	if opts.Retention != DefaultJournalRetention {
		t.Fatalf("default retention = %s, want %s", opts.Retention, DefaultJournalRetention)
	}
}

func TestEntityInboxStoreJournalViewsAreIsolated(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	enabled := base.WithJournalOptions(JournalOptions{Enabled: true, EventTier: JournalEventLifecycle})
	disabled := base.WithJournalOptions(JournalOptions{Enabled: false})

	// Mutating the base store after the views exist must not rewrite the
	// per-traversal view configuration.
	base.SetJournalOptions(JournalOptions{Enabled: true, EventTier: JournalEventVerbose})
	if disabled.JournalOptions().Enabled {
		t.Fatal("disabled journal view was mutated through the shared base store")
	}
	if got := enabled.JournalOptions().EventTier; got != JournalEventLifecycle {
		t.Fatalf("enabled view tier = %q, want %q", got, JournalEventLifecycle)
	}

	enabledItem := &RunInboxItem{
		WorkflowID: "wf-journal-enabled",
		NodeID:     "target",
		Payload:    NewMessage().SetID("instance-enabled").SetPayload("enabled"),
	}
	if err := enabled.SaveInboxItem(enabledItem); err != nil {
		t.Fatalf("save enabled item: %v", err)
	}
	disabledItem := &RunInboxItem{
		WorkflowID: "wf-journal-disabled",
		NodeID:     "target",
		Payload:    NewMessage().SetID("instance-disabled").SetPayload("disabled"),
	}
	if err := disabled.SaveInboxItem(disabledItem); err != nil {
		t.Fatalf("save disabled item: %v", err)
	}

	instances, err := st.EntityList(context.Background(), entitystore.EntityQuery().WithEntityType(journalInstanceEntityType))
	if err != nil {
		t.Fatalf("list journal instances: %v", err)
	}
	if len(instances) != 1 || instances[0].ID() != "instance-enabled" {
		t.Fatalf("journal instances = %v, want only instance-enabled", instances)
	}

	if enabledItem.Sequence == 0 || disabledItem.Sequence == 0 || enabledItem.Sequence == disabledItem.Sequence {
		t.Fatalf("journal views must share FIFO pacing, got sequences %d and %d", enabledItem.Sequence, disabledItem.Sequence)
	}
}

func TestEntityInboxStoreJournalOptionsConcurrentAccess(t *testing.T) {
	base, _ := initEntityInboxTestStore(t)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		i := i
		wg.Add(3)
		go func() {
			defer wg.Done()
			base.SetJournalOptions(JournalOptions{Enabled: i%2 == 0, EventTier: JournalEventLifecycle})
		}()
		go func() {
			defer wg.Done()
			_ = base.JournalOptions()
		}()
		go func() {
			defer wg.Done()
			_ = base.WithJournalOptions(JournalOptions{Enabled: true}).JournalOptions()
		}()
	}
	wg.Wait()
}

type failJournalEventStore struct {
	entitystore.StoreInterface
}

func (s failJournalEventStore) Transaction(ctx context.Context, txFunc func(entitystore.StoreInterface) error) error {
	return s.StoreInterface.Transaction(ctx, func(tx entitystore.StoreInterface) error {
		return txFunc(failJournalEventStore{StoreInterface: tx})
	})
}

func (s failJournalEventStore) EntityCreateWithTypeAndAttributes(ctx context.Context, entityType string, attributes map[string]string) (entitystore.EntityInterface, error) {
	if entityType == journalEventEntityType {
		return nil, errors.New("forced journal event failure")
	}
	return s.StoreInterface.EntityCreateWithTypeAndAttributes(ctx, entityType, attributes)
}

func TestJournalAutocommitArrivalIsAtomicWithInboxRow(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	base.store = failJournalEventStore{StoreInterface: st}
	base.SetJournalOptions(JournalOptions{Enabled: true})

	item := &RunInboxItem{
		WorkflowID: "wf-atomic-arrival",
		NodeID:     "target",
		Payload:    NewMessage().SetPayload("payload"),
	}
	SetTravelInstanceID(item.Payload, "atomic-instance")
	if err := base.SaveInboxItem(item); err == nil {
		t.Fatal("forced journal event failure should fail the whole inbox save")
	}
	inboxRows, err := st.EntityList(context.Background(), entitystore.EntityQuery().WithEntityType(noderunInboxEntityType))
	if err != nil {
		t.Fatalf("list inbox rows: %v", err)
	}
	if len(inboxRows) != 0 {
		t.Fatalf("journal failure left %d authoritative inbox rows", len(inboxRows))
	}
	journalRows, err := st.EntityList(context.Background(), entitystore.EntityQuery().WithEntityType(journalInstanceEntityType))
	if err != nil {
		t.Fatalf("list journal rows: %v", err)
	}
	if len(journalRows) != 0 {
		t.Fatalf("rolled-back arrival left %d journal instances", len(journalRows))
	}
}

func journalTestItem(workflowID, nodeID, instanceID, parentID, payload string) *RunInboxItem {
	msg := NewMessage().SetPayload(payload)
	SetTravelInstanceID(msg, instanceID)
	SetTravelParentInstanceID(msg, parentID)
	return &RunInboxItem{WorkflowID: workflowID, NodeID: nodeID, Payload: msg, EnqueuedAt: time.Now().UTC()}
}

func journalAttrs(t *testing.T, st entitystore.StoreInterface, id string) map[string]string {
	t.Helper()
	attrs, err := st.EntityAttributeList(context.Background(), id)
	if err != nil {
		t.Fatalf("attributes %s: %v", id, err)
	}
	out := map[string]string{}
	for _, attr := range attrs {
		out[attr.GetKey()] = attr.GetValue()
	}
	return out
}

func TestJournalInstancePayloadTracksCaptureTier(t *testing.T) {
	store, st := initEntityInboxTestStore(t)
	ctx := context.Background()
	const instanceID = "payload-current"
	arrive := func(tier, payload, parentID string) {
		t.Helper()
		store.SetJournalOptions(JournalOptions{Enabled: true, EventTier: JournalEventLifecycle, PayloadTier: tier})
		w := store.journalWriterFor(st)
		if err := w.journalArrive(ctx, journalTestItem("wf-payload", "target", instanceID, parentID, payload), time.Now().UTC()); err != nil {
			t.Fatalf("arrive payload %q tier %s: %v", payload, tier, err)
		}
	}
	payload := func() string {
		t.Helper()
		return journalAttrs(t, st, instanceID)["payload"]
	}

	arrive(JournalPayloadOnChange, "first", "")
	if got := payload(); got != `"first"` {
		t.Fatalf("first on-change payload = %q", got)
	}
	arrive(JournalPayloadOnChange, "second", instanceID)
	if got := payload(); got != `"second"` {
		t.Fatalf("changed on-change payload = %q", got)
	}
	arrive(JournalPayloadOnChange, "second", instanceID)
	if got := payload(); got != `"second"` {
		t.Fatalf("unchanged on-change payload erased current payload: %q", got)
	}
	arrive(JournalPayloadFull, "third", instanceID)
	if got := payload(); got != `"third"` {
		t.Fatalf("full payload = %q", got)
	}
	arrive(JournalPayloadHash, "hidden", instanceID)
	if got := payload(); got != "" {
		t.Fatalf("hash payload resurrected text: %q", got)
	}
}

func TestJournalSliceIdentityRulesAndRoots(t *testing.T) {
	store, st := initEntityInboxTestStore(t)
	store.SetJournalOptions(JournalOptions{Enabled: true, EventTier: JournalEventLifecycle})
	w := store.journalWriterFor(st)
	ctx := context.Background()
	const wf = "wf-identity"

	// A transform has one logical instance even though every edge clone keeps
	// its own envelope ID.
	if err := w.journalArrive(ctx, journalTestItem(wf, "source", "transform", "", "payload"), time.Now().UTC()); err != nil {
		t.Fatalf("arrive transform: %v", err)
	}
	if err := w.RecordJournalSlice(ctx, &JournalSlice{
		WorkflowID: wf, NodeID: "source", RunnerID: "r", InstanceID: "transform", InputClaimed: true,
		Emitted: []JournalEmitted{{ToNodeID: "next", InstanceID: "transform", ParentID: "transform"}},
	}); err != nil {
		t.Fatalf("record transform: %v", err)
	}
	transformEdges, err := st.EntityListByAttribute(ctx, journalEdgeEntityType, "edge_type", EdgeTransform)
	if err != nil || len(transformEdges) != 1 {
		t.Fatalf("transform edges = %d, err=%v", len(transformEdges), err)
	}
	attrs := journalAttrs(t, st, transformEdges[0].ID())
	if attrs["parent_instance_id"] != "transform" || attrs["child_instance_id"] != "transform" {
		t.Fatalf("transform edge identity changed: %v", attrs)
	}

	// Fan-out produces fresh logical children with copy edges.
	if err := w.journalArrive(ctx, journalTestItem(wf, "fan", "fan-in", "", "payload"), time.Now().UTC()); err != nil {
		t.Fatalf("arrive fan input: %v", err)
	}
	for _, child := range []string{"fan-a", "fan-b"} {
		if err := w.journalArrive(ctx, journalTestItem(wf, "branch", child, "fan-in", "payload"), time.Now().UTC()); err != nil {
			t.Fatalf("arrive fan child %s: %v", child, err)
		}
	}
	if err := w.RecordJournalSlice(ctx, &JournalSlice{
		WorkflowID: wf, NodeID: "fan", RunnerID: "r", InstanceID: "fan-in", InputClaimed: true,
		Emitted: []JournalEmitted{
			{ToNodeID: "branch", InstanceID: "fan-a", ParentID: "fan-in"},
			{ToNodeID: "branch", InstanceID: "fan-b", ParentID: "fan-in"},
		},
	}); err != nil {
		t.Fatalf("record fan-out: %v", err)
	}
	copyEdges, err := st.EntityListByAttribute(ctx, journalEdgeEntityType, "edge_type", EdgeCopy)
	if err != nil || len(copyEdges) != 2 {
		t.Fatalf("copy edges = %d, err=%v", len(copyEdges), err)
	}

	// Zero output from an aggregating node parks the instance; a later join
	// emits one child with join-input edges from every consumed input.
	for _, id := range []string{"join-a", "join-b"} {
		if err := w.journalArrive(ctx, journalTestItem(wf, "join", id, "", "payload"), time.Now().UTC()); err != nil {
			t.Fatalf("arrive parked %s: %v", id, err)
		}
		if err := w.RecordJournalSlice(ctx, &JournalSlice{
			WorkflowID: wf, NodeID: "join", RunnerID: "r", InstanceID: id,
			InputClaimed: true, InputParked: true,
		}); err != nil {
			t.Fatalf("park %s: %v", id, err)
		}
	}
	if err := w.journalArrive(ctx, journalTestItem(wf, "join", "join-c", "", "payload"), time.Now().UTC()); err != nil {
		t.Fatalf("arrive current join input: %v", err)
	}
	if err := w.journalArrive(ctx, journalTestItem(wf, "after-join", "joined", "join-c", "payload"), time.Now().UTC()); err != nil {
		t.Fatalf("arrive joined child: %v", err)
	}
	if err := w.RecordJournalSlice(ctx, &JournalSlice{
		WorkflowID: wf, NodeID: "join", RunnerID: "r", InstanceID: "join-c", InputClaimed: true,
		Parked:  []string{"join-a", "join-b"},
		Emitted: []JournalEmitted{{ToNodeID: "after-join", InstanceID: "joined", ParentID: "join-c"}},
	}); err != nil {
		t.Fatalf("record join: %v", err)
	}
	joinEdges, err := st.EntityListByAttribute(ctx, journalEdgeEntityType, "edge_type", EdgeJoinInput)
	if err != nil || len(joinEdges) != 3 {
		t.Fatalf("join edges = %d, err=%v", len(joinEdges), err)
	}
	parents := map[string]bool{}
	for _, edge := range joinEdges {
		attrs = journalAttrs(t, st, edge.ID())
		if attrs["child_instance_id"] != "joined" {
			t.Fatalf("join edge child = %q", attrs["child_instance_id"])
		}
		parents[attrs["parent_instance_id"]] = true
	}
	for _, want := range []string{"join-a", "join-b", "join-c"} {
		if !parents[want] {
			t.Fatalf("join DAG missing consumed parent %s: %v", want, parents)
		}
		if got := journalAttrs(t, st, want)["state"]; got != instanceStateCompleted {
			t.Fatalf("consumed join input %s state = %q", want, got)
		}
	}

	parked, err := store.ParkedJournalInstances(ctx, wf)
	if err != nil {
		t.Fatalf("parked restore list: %v", err)
	}
	if len(parked["join"]) != 0 {
		t.Fatalf("consumed join inputs remained parked: %v", parked["join"])
	}

	// Lifecycle and outcome events carry the real family root, not the
	// immediate instance ID.
	events, err := st.EntityListByAttribute(ctx, journalEventEntityType, "workflow_id", wf)
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	foundClaimedRoot := false
	foundDepartedRoot := false
	for _, event := range events {
		attrs = journalAttrs(t, st, event.ID())
		if attrs["instance_id"] == "transform" && attrs["event_type"] == eventClaimed && attrs["root_id"] == "transform" {
			foundClaimedRoot = true
		}
		if attrs["instance_id"] == "transform" && attrs["event_type"] == eventDeparted && attrs["root_id"] == "transform" {
			foundDepartedRoot = true
		}
		if attrs["instance_id"] == "transform" && attrs["root_id"] == "" {
			t.Fatalf("event %s has empty root attribution", attrs["event_type"])
		}
	}
	if !foundClaimedRoot || !foundDepartedRoot {
		t.Fatalf("missing root-attributed lifecycle events claimed=%v departed=%v", foundClaimedRoot, foundDepartedRoot)
	}
}

func TestSweepJournalUsesTransitionAgeAndBoundedBatch(t *testing.T) {
	store, st := initEntityInboxTestStore(t)
	store.SetJournalOptions(JournalOptions{Enabled: true, Retention: time.Hour})
	ctx := context.Background()
	old := formatPortableSQLTime(time.Now().UTC().Add(-2 * time.Hour))

	for i := 0; i < JournalSweepBatchSize+1; i++ {
		entity := entitystore.NewEntity().SetType(journalEventEntityType).SetCreatedAt(old)
		if err := st.EntityCreate(ctx, entity); err != nil {
			t.Fatalf("create old event %d: %v", i, err)
		}
	}
	oldInstance := entitystore.NewEntity().SetType(journalInstanceEntityType).SetCreatedAt(old).SetUpdatedAt(old)
	if err := st.EntityCreate(ctx, oldInstance); err != nil {
		t.Fatalf("create old instance: %v", err)
	}
	if err := st.AttributesSet(ctx, oldInstance.ID(), map[string]string{"workflow_id": "wf-sweep", "state": instanceStateCompleted}); err != nil {
		t.Fatalf("old instance attrs: %v", err)
	}
	queued := entitystore.NewEntity().SetType(journalInstanceEntityType).SetCreatedAt(old).SetUpdatedAt(old)
	if err := st.EntityCreate(ctx, queued); err != nil {
		t.Fatalf("create queued instance: %v", err)
	}
	if err := st.AttributesSet(ctx, queued.ID(), map[string]string{"workflow_id": "wf-sweep", "state": instanceStateQueued}); err != nil {
		t.Fatalf("queued attrs: %v", err)
	}

	if err := store.SweepJournal(ctx); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	events, err := st.EntityList(ctx, entitystore.EntityQuery().WithEntityType(journalEventEntityType))
	if err != nil {
		t.Fatalf("list remaining events: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("bounded sweep left %d events, want 1", len(events))
	}
	if entity, err := st.EntityFindByID(ctx, oldInstance.ID()); err != nil || entity != nil {
		t.Fatalf("terminal old instance should be deleted, entity=%v err=%v", entity, err)
	}
	if entity, err := st.EntityFindByID(ctx, queued.ID()); err != nil || entity == nil {
		t.Fatalf("non-terminal old instance should remain, entity=%v err=%v", entity, err)
	}
}
