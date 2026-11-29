package nodestore

import (
	"context"
	"testing"
	"time"
	"uuid"
)

// TestEntityLeaseStoreCoexistsWithWorkflowEntity guards the namespaced
// lease entity ID: claiming a workflow must not collide with the workflow
// entity already stored under the same domain ID.
func TestEntityLeaseStoreCoexistsWithWorkflowEntity(t *testing.T) {
	store := initTestStore(t)
	ctx := context.Background()
	workflowID := uuid.NewV7().String()
	workflow := NewWorkflow("lease coexistence").SetID(workflowID)
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatalf("workflow create: %v", err)
	}

	leases := NewEntityLeaseStore(store.GetEntityStore(), store.GetDB())
	held, holder, err := leases.ClaimLease(workflowID, "runner-1", time.Minute)
	if err != nil {
		t.Fatalf("claim lease: %v", err)
	}
	if !held || holder != "" {
		t.Fatalf("expected held lease without a competing holder, got held=%v holder=%q", held, holder)
	}
	if loaded, err := store.WorkflowFindByID(ctx, workflowID); err != nil || loaded == nil {
		t.Fatalf("workflow entity lost during lease claim: workflow=%v err=%v", loaded, err)
	}

	list, err := leases.ListLeases()
	if err != nil {
		t.Fatalf("list leases: %v", err)
	}
	if len(list) != 1 || list[0].WorkflowID != workflowID || list[0].RunnerID != "runner-1" {
		t.Fatalf("unexpected lease list: %#v", list)
	}
	if err := leases.ReleaseLease(workflowID, "runner-1"); err != nil {
		t.Fatalf("release lease: %v", err)
	}
	list, err = leases.ListLeases()
	if err != nil {
		t.Fatalf("list leases after release: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("expected released lease to disappear, got %#v", list)
	}
}

// TestLeaseEntityIDIsUUIDv7 guards the entitystore 40-char ID limit: lease
// entity IDs must stay UUIDv7-compatible even though they are derived from a
// workflow ID rather than freshly generated.
func TestLeaseEntityIDIsUUIDv7(t *testing.T) {
	workflowID := uuid.NewV7().String()
	first := leaseEntityID(workflowID)
	if first == "" || first != leaseEntityID(workflowID) {
		t.Fatalf("lease entity ID must be deterministic, got %q", first)
	}
	if first == leaseEntityID(uuid.NewV7().String()) {
		t.Fatalf("lease entity ID must differ per workflow, got %q", first)
	}
	parsed, err := uuid.Parse(first)
	if err != nil {
		t.Fatalf("lease entity ID %q is not UUID format: %v", first, err)
	}
	if parsed[6]&0xf0 != 0x70 {
		t.Fatalf("lease entity ID %q is not UUID version 7", first)
	}
	if parsed[8]&0xc0 != 0x80 {
		t.Fatalf("lease entity ID %q is not RFC 9562 variant", first)
	}
}
