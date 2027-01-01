package nodestore

import (
	"context"
	"errors"
	"testing"

	"github.com/dracory/entitystore"
)

func TestWorkflowCreateFindUpdate(t *testing.T) {
	store := initTestStore(t)
	ctx := context.Background()

	workflow := NewWorkflow("Daily Report").
		SetDescription("sends the daily report").
		SetDeployed(true).
		SetPaused(true)

	node := NewNode("n1", "inject").SetPosition(10, 20)
	node.SetData(map[string]any{"interval": "60"})
	workflow.AddNode(node)
	workflow.AddNode(NewNode("n2", "debug").SetPosition(100, 20))
	workflow.AddEdge(NewEdge("e1", "n1", "n2").SetSourceKey("out").SetTargetKey("in"))

	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal("create:", err)
	}

	found, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("find:", err)
	}
	if found == nil {
		t.Fatal("find: workflow not found")
	}
	if found.GetName() != "Daily Report" || !found.GetDeployed() || !found.GetPaused() {
		t.Fatal("name/deployed/paused mismatch")
	}
	if len(found.GetNodes()) != 2 || len(found.GetEdges()) != 1 {
		t.Fatal("nodes/edges count mismatch")
	}
	n1 := found.FindNodeByID("n1")
	if n1 == nil || n1.GetType() != "inject" || n1.GetPositionX() != 10 {
		t.Fatal("node round-trip mismatch")
	}
	if n1.GetData()["interval"] != "60" {
		t.Fatal("node data mismatch")
	}
	edge := found.GetEdges()[0]
	if edge.GetSource() != "n1" || edge.GetTargetKey() != "in" {
		t.Fatal("edge round-trip mismatch")
	}

	byName, err := store.WorkflowFindByName(ctx, "daily report")
	if err != nil || byName == nil {
		t.Fatal("find by name failed")
	}

	found.SetDescription("updated").SetDeployed(false).SetPaused(false)
	if err := store.WorkflowUpdate(ctx, found); err != nil {
		t.Fatal("update:", err)
	}
	reloaded, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("reload:", err)
	}
	if reloaded == nil {
		t.Fatal("reload: workflow not found")
	}
	if reloaded.GetDescription() != "updated" || reloaded.GetDeployed() || reloaded.GetPaused() {
		t.Fatal("update round-trip mismatch")
	}

	count, err := store.WorkflowCount(ctx, WorkflowQuery().WithDeployed(false).WithPaused(false))
	if err != nil || count != 1 {
		t.Fatal("count mismatch")
	}
}

type failNodeCreateEntityStore struct {
	entitystore.StoreInterface
	err error
}

func (s *failNodeCreateEntityStore) EntityCreate(ctx context.Context, entity entitystore.EntityInterface) error {
	if entity.GetType() == EntityTypeNode {
		return s.err
	}
	return s.StoreInterface.EntityCreate(ctx, entity)
}

func (s *failNodeCreateEntityStore) Transaction(ctx context.Context, txFunc func(entitystore.StoreInterface) error) error {
	return s.StoreInterface.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
		return txFunc(&failNodeCreateEntityStore{StoreInterface: txStore, err: s.err})
	})
}

// TestWorkflowCreateRollsBackFailedChildren proves an interrupted workflow
// import cannot leave the parent workflow row behind without its graph.
func TestWorkflowCreateRollsBackFailedChildren(t *testing.T) {
	base := initTestStore(t)
	injected := errors.New("injected child write failure")
	entityStore := &failNodeCreateEntityStore{StoreInterface: base.GetEntityStore(), err: injected}
	store, err := NewStore(NewStoreOptions{EntityStore: entityStore})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	workflow := NewWorkflow("atomic import")
	workflow.AddNode(NewNode("n1", "inject"))
	if err := store.WorkflowCreate(ctx, workflow); !errors.Is(err, injected) {
		t.Fatalf("WorkflowCreate error = %v, want injected child failure", err)
	}

	found, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal(err)
	}
	if found != nil {
		t.Fatal("failed workflow import left the parent workflow row behind")
	}
	node, err := store.NodeFindByID(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	if node != nil {
		t.Fatal("failed workflow import left a child node row behind")
	}
}

// TestWorkflowUpdateSkipsUnchangedChildren proves the update path diffs
// serialized child attributes: children identical to the persisted row
// are not rewritten (updated_at preserved), changed/new/deleted children
// still persist correctly.
func TestWorkflowUpdateSkipsUnchangedChildren(t *testing.T) {
	store := initTestStore(t)
	ctx := context.Background()

	workflow := NewWorkflow("Diff Save")
	workflow.AddNode(NewNode("n1", "inject").SetPosition(1, 2).SetData(map[string]any{"a": "1"}))
	workflow.AddNode(NewNode("n2", "debug").SetPosition(3, 4))
	workflow.AddEdge(NewEdge("e1", "n1", "n2"))
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal("create:", err)
	}

	// Backdate the untouched child rows so a rewrite would be observable.
	backdated := "2000-01-01 00:00:00"
	for _, id := range []string{"n1", "e1"} {
		if _, err := store.GetDB().ExecContext(ctx,
			"UPDATE entity SET updated_at = ? WHERE id = ?", backdated, id); err != nil {
			t.Fatal("backdate:", err)
		}
	}

	found, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("find:", err)
	}
	// Only n2 changes; n1 and e1 must round-trip byte-identical.
	found.FindNodeByID("n2").SetPosition(30, 40)
	if err := store.WorkflowUpdate(ctx, found); err != nil {
		t.Fatal("update:", err)
	}

	reloaded, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("reload:", err)
	}
	n1 := reloaded.FindNodeByID("n1")
	if n1 == nil {
		t.Fatal("n1 missing after update")
	}
	if got := n1.GetUpdatedAt().Format("2006-01-02 15:04:05"); got != backdated {
		t.Fatalf("unchanged node was rewritten: updated_at=%s", got)
	}
	if got := reloaded.GetEdges()[0].GetUpdatedAt().Format("2006-01-02 15:04:05"); got != backdated {
		t.Fatalf("unchanged edge was rewritten: updated_at=%s", got)
	}
	n2 := reloaded.FindNodeByID("n2")
	if n2 == nil || n2.GetPositionX() != 30 {
		t.Fatal("changed node was not persisted")
	}
	if got := n2.GetUpdatedAt().Format("2006-01-02 15:04:05"); got == backdated {
		t.Fatal("changed node kept stale updated_at — update was skipped")
	}

	// Removal and addition still work through the same diff.
	kept := make([]NodeInterface, 0, len(reloaded.GetNodes()))
	for _, n := range reloaded.GetNodes() {
		if n.GetID() != "n1" {
			kept = append(kept, n)
		}
	}
	reloaded.SetNodes(kept)
	reloaded.AddNode(NewNode("n3", "inject"))
	if err := store.WorkflowUpdate(ctx, reloaded); err != nil {
		t.Fatal("second update:", err)
	}
	final, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("final reload:", err)
	}
	if final.FindNodeByID("n1") != nil {
		t.Fatal("removed node still present")
	}
	if final.FindNodeByID("n3") == nil || len(final.GetNodes()) != 2 {
		t.Fatal("added node missing or count wrong")
	}
}

// TestWorkflowUpdateGroupedNodesNotRewritten proves view.groups
// membership is resolved onto desired nodes before the attribute diff —
// without it every grouped node diffs as changed (group_id "" vs the
// persisted id) and gets rewritten on every save.
func TestWorkflowUpdateGroupedNodesNotRewritten(t *testing.T) {
	store := initTestStore(t)
	ctx := context.Background()

	workflow := NewWorkflow("Grouped")
	workflow.SetView(map[string]any{
		"groups": []any{
			map[string]any{"id": "g1", "name": "Group 1", "nodeIds": []any{"n1", "n2"}},
		},
	})
	workflow.AddNode(NewNode("n1", "inject").SetPosition(1, 2))
	workflow.AddNode(NewNode("n2", "debug").SetPosition(3, 4))
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal("create:", err)
	}

	// Both nodes must carry group_id after the create-time sync.
	created, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("find:", err)
	}
	if got := created.FindNodeByID("n1").GetGroupID(); got != "g1" {
		t.Fatalf("n1 group_id=%q, want g1", got)
	}

	backdated := "2000-01-01 00:00:00"
	for _, id := range []string{"n1", "n2"} {
		if _, err := store.GetDB().ExecContext(ctx,
			"UPDATE entity SET updated_at = ? WHERE id = ?", backdated, id); err != nil {
			t.Fatal("backdate:", err)
		}
	}

	// Save with no node changes — the view groups round-trip through
	// loadWorkflowGroups, and membership must still match.
	if err := store.WorkflowUpdate(ctx, created); err != nil {
		t.Fatal("update:", err)
	}

	reloaded, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("reload:", err)
	}
	for _, id := range []string{"n1", "n2"} {
		n := reloaded.FindNodeByID(id)
		if n == nil {
			t.Fatalf("%s missing", id)
		}
		if got := n.GetUpdatedAt().Format("2006-01-02 15:04:05"); got != backdated {
			t.Fatalf("unchanged grouped node %s was rewritten: updated_at=%s", id, got)
		}
		if got := n.GetGroupID(); got != "g1" {
			t.Fatalf("%s lost group membership: %q", id, got)
		}
	}
}

// TestWorkflowUpdateDuplicateEdgeIDs proves repeated child ids collapse
// before persistence. The editor derives edge ids from the canvas
// connection tuple, so a duplicated connection produces the same id
// twice; without dedupe the second copy hits a duplicate PRIMARY key.
func TestWorkflowUpdateDuplicateEdgeIDs(t *testing.T) {
	store := initTestStore(t)
	ctx := context.Background()

	workflow := NewWorkflow("Dup Edges")
	workflow.AddNode(NewNode("n1", "inject"))
	workflow.AddNode(NewNode("n2", "debug"))
	workflow.AddEdge(NewEdge("e1", "n1", "n2"))
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal("create:", err)
	}

	// Over-length composite id — the editor's canvas-derived format —
	// added twice, exactly as a duplicated connection would export.
	composite := "edge-main-01a26ee3-4c25-7d31-980d-16d55fd03dfd-output_1-01a26ee3-4c25-7dd4-840f-da984cf5f6d9-input_1"
	workflow.AddEdge(NewEdge(composite, "n1", "n2").SetSourceKey("output_1"))
	workflow.AddEdge(NewEdge(composite, "n1", "n2").SetSourceKey("output_1"))
	if err := store.WorkflowUpdate(ctx, workflow); err != nil {
		t.Fatal("update with duplicate edge ids:", err)
	}

	reloaded, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("reload:", err)
	}
	if len(reloaded.GetEdges()) != 2 {
		t.Fatalf("edges=%d, want 2 (e1 + one deduped composite)", len(reloaded.GetEdges()))
	}
}

// TestWorkflowUpdateAdoptsOrphanedChildren proves children whose entity
// row exists but lost its attributes (an interrupted earlier save
// commits EntityCreate before AttributesSet) are adopted through the
// update path instead of failing on a duplicate PRIMARY key.
func TestWorkflowUpdateAdoptsOrphanedChildren(t *testing.T) {
	store := initTestStore(t)
	ctx := context.Background()

	workflow := NewWorkflow("Orphans")
	workflow.AddNode(NewNode("n1", "inject").SetPosition(1, 2))
	workflow.AddNode(NewNode("n2", "debug").SetPosition(3, 4))
	workflow.AddEdge(NewEdge("e1", "n1", "n2").SetSourceKey("out").SetTargetKey("in"))
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal("create:", err)
	}

	// Strip every attribute row — the rows remain in entity but are
	// invisible to the workflow_id join, exactly like a save interrupted
	// between EntityCreate and AttributesSet.
	if _, err := store.GetDB().ExecContext(ctx, "DELETE FROM attribute"); err != nil {
		t.Fatal("orphan attributes:", err)
	}

	// The in-memory document still carries all children (the editor
	// always sends the full canvas); the update must re-attach them.
	if err := store.WorkflowUpdate(ctx, workflow); err != nil {
		t.Fatal("update with orphaned children:", err)
	}

	reloaded, err := store.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("reload:", err)
	}
	if len(reloaded.GetNodes()) != 2 || len(reloaded.GetEdges()) != 1 {
		t.Fatalf("children not restored: nodes=%d edges=%d",
			len(reloaded.GetNodes()), len(reloaded.GetEdges()))
	}
	edge := reloaded.GetEdges()[0]
	if edge.GetSource() != "n1" || edge.GetSourceKey() != "out" ||
		edge.GetTarget() != "n2" || edge.GetTargetKey() != "in" {
		t.Fatal("adopted edge attributes mismatch")
	}
	if n := reloaded.FindNodeByID("n1"); n == nil || n.GetPositionX() != 1 {
		t.Fatal("adopted node attributes mismatch")
	}
}

// TestWorkflowUpdateRejectsForeignChildBeforeWrite proves ownership
// conflicts on child ids are detected before the workflow row is
// written. The store has no transactions, so a late failure would leave
// the workflow renamed while its children stayed unsaved.
func TestWorkflowUpdateRejectsForeignChildBeforeWrite(t *testing.T) {
	store := initTestStore(t)
	ctx := context.Background()

	owner := NewWorkflow("Owner")
	owner.AddNode(NewNode("shared", "inject"))
	if err := store.WorkflowCreate(ctx, owner); err != nil {
		t.Fatal("create owner:", err)
	}

	other := NewWorkflow("Other")
	other.AddNode(NewNode("n2", "debug"))
	if err := store.WorkflowCreate(ctx, other); err != nil {
		t.Fatal("create other:", err)
	}

	other.SetName("Renamed")
	other.AddNode(NewNode("shared", "inject"))
	if err := store.WorkflowUpdate(ctx, other); err == nil {
		t.Fatal("update with child id owned by another workflow: want error")
	}

	reloaded, err := store.WorkflowFindByID(ctx, other.GetID())
	if err != nil {
		t.Fatal("reload:", err)
	}
	if reloaded.GetName() != "Other" {
		t.Fatalf("rejected update still wrote the workflow row: name=%q", reloaded.GetName())
	}
	if len(reloaded.GetNodes()) != 1 || reloaded.FindNodeByID("shared") != nil {
		t.Fatalf("rejected update still wrote children: nodes=%d", len(reloaded.GetNodes()))
	}
}

// staleOwnershipEntityStore simulates the stale snapshot a concurrent import
// can read after another transaction has claimed an orphan but before that
// transaction's ownership write is visible to it.
type staleOwnershipEntityStore struct {
	entitystore.StoreInterface
	childID string
}

func (s *staleOwnershipEntityStore) EntityList(ctx context.Context, query entitystore.EntityQueryInterface) ([]entitystore.EntityInterface, error) {
	entities, err := s.StoreInterface.EntityList(ctx, query)
	if err != nil {
		return nil, err
	}
	for i, entity := range entities {
		if entity.GetID() != s.childID {
			continue
		}
		data := make(map[string]string, len(entity.Data()))
		for key, value := range entity.Data() {
			data[key] = value
		}
		delete(data, ATTRIBUTE_WORKFLOW_ID)
		entities[i] = entitystore.NewEntityFromExistingData(data)
	}
	return entities, nil
}

func (s *staleOwnershipEntityStore) AttributeFind(ctx context.Context, entityID string, attributeKey string) (entitystore.AttributeInterface, error) {
	if entityID == s.childID && attributeKey == ATTRIBUTE_WORKFLOW_ID {
		return nil, nil
	}
	return s.StoreInterface.AttributeFind(ctx, entityID, attributeKey)
}

func (s *staleOwnershipEntityStore) Transaction(ctx context.Context, txFunc func(entitystore.StoreInterface) error) error {
	return s.StoreInterface.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
		return txFunc(&staleOwnershipEntityStore{StoreInterface: txStore, childID: s.childID})
	})
}

// TestWorkflowCreateRejectsStaleOrphanClaim proves an import cannot rely on
// a stale orphan ownership read and overwrite a child another workflow has
// already claimed. The wrapper hides the committed workflow_id value exactly
// as a transaction snapshot can; the ownership write itself must then fail
// atomically instead of replacing the first owner.
func TestWorkflowCreateRejectsStaleOrphanClaim(t *testing.T) {
	base := initTestStore(t)
	ctx := context.Background()

	owner := NewWorkflow("Owner")
	owner.AddNode(NewNode("stale-shared-node", "inject"))
	if err := base.WorkflowCreate(ctx, owner); err != nil {
		t.Fatal("create owner:", err)
	}

	staleEntityStore := &staleOwnershipEntityStore{
		StoreInterface: base.GetEntityStore(),
		childID:        "stale-shared-node",
	}
	staleStore, err := NewStore(NewStoreOptions{EntityStore: staleEntityStore})
	if err != nil {
		t.Fatal(err)
	}
	challenger := NewWorkflow("Challenger")
	challenger.AddNode(NewNode("stale-shared-node", "inject"))
	if err := staleStore.WorkflowCreate(ctx, challenger); err == nil {
		t.Fatal("stale import adopted an already-owned child")
	}

	node, err := base.NodeFindByID(ctx, "stale-shared-node")
	if err != nil {
		t.Fatal("find child:", err)
	}
	if node == nil {
		t.Fatal("owner lost child after rejected stale import")
	}
	if node.GetWorkflowID() != owner.GetID() {
		t.Fatalf("child owner=%q, want original workflow %q", node.GetWorkflowID(), owner.GetID())
	}
}

// TestWorkflowCreateAdoptsUnownedStandaloneChild exercises the empty-owner
// compare-and-swap path: standalone children are persisted with workflow_id
// present but empty, unlike interrupted-write orphans that have no owner row.
func TestWorkflowCreateAdoptsUnownedStandaloneChild(t *testing.T) {
	store := initTestStore(t)
	ctx := context.Background()

	if err := store.NodeCreate(ctx, NewNode("standalone-node", "inject")); err != nil {
		t.Fatal("create standalone node:", err)
	}
	workflow := NewWorkflow("Adopt Standalone")
	workflow.AddNode(NewNode("standalone-node", "inject"))
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal("adopt standalone node:", err)
	}

	node, err := store.NodeFindByID(ctx, "standalone-node")
	if err != nil {
		t.Fatal("find node:", err)
	}
	if node == nil {
		t.Fatal("standalone node missing after adoption")
	}
	if node.GetWorkflowID() != workflow.GetID() {
		t.Fatalf("standalone node owner=%q, want %q", node.GetWorkflowID(), workflow.GetID())
	}
}

type failNodeUpdateEntityStore struct {
	entitystore.StoreInterface
	nodeID string
	err    error
}

func (s *failNodeUpdateEntityStore) EntityUpdate(ctx context.Context, entity entitystore.EntityInterface) error {
	if entity.GetType() == EntityTypeNode && entity.GetID() == s.nodeID {
		return s.err
	}
	return s.StoreInterface.EntityUpdate(ctx, entity)
}

func (s *failNodeUpdateEntityStore) Transaction(ctx context.Context, txFunc func(entitystore.StoreInterface) error) error {
	return s.StoreInterface.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
		return txFunc(&failNodeUpdateEntityStore{StoreInterface: txStore, nodeID: s.nodeID, err: s.err})
	})
}

// TestWorkflowUpdateRollsBackFailedChildClaims proves a failed update does
// not attach unowned children whose settings were never saved. Ownership is
// claimed before the failing write inside the transaction; without the
// transaction rollback the standalone node would keep its new owner.
func TestWorkflowUpdateRollsBackFailedChildClaims(t *testing.T) {
	base := initTestStore(t)
	ctx := context.Background()

	workflow := NewWorkflow("Atomic Update")
	workflow.AddNode(NewNode("failing-node", "inject"))
	if err := base.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal("create workflow:", err)
	}
	if err := base.NodeCreate(ctx, NewNode("unattached-node", "debug")); err != nil {
		t.Fatal("create standalone node:", err)
	}

	loaded, err := base.WorkflowFindByID(ctx, workflow.GetID())
	if err != nil {
		t.Fatal("load workflow:", err)
	}
	loaded.FindNodeByID("failing-node").SetPosition(20, 20)
	loaded.AddNode(NewNode("unattached-node", "debug"))

	injected := errors.New("injected node update failure")
	failStore := &failNodeUpdateEntityStore{
		StoreInterface: base.GetEntityStore(),
		nodeID:         "failing-node",
		err:            injected,
	}
	store, err := NewStore(NewStoreOptions{EntityStore: failStore})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.WorkflowUpdate(ctx, loaded); !errors.Is(err, injected) {
		t.Fatalf("WorkflowUpdate error = %v, want injected failure", err)
	}

	node, err := base.NodeFindByID(ctx, "unattached-node")
	if err != nil {
		t.Fatal("find standalone node:", err)
	}
	if node == nil {
		t.Fatal("standalone node missing after failed update")
	}
	if node.GetWorkflowID() != "" {
		t.Fatalf("failed update attached node to %q", node.GetWorkflowID())
	}
}
