package nodestore

import (
	"context"
	"testing"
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
