package nodestore

import (
	"context"
	"testing"
	"time"

	"github.com/dracory/entitystore"
)

// TestWriteSetSaveAssignsIdentityBeforeCommit guards the write-set contract
// the engine depends on: a buffered downstream insert must expose its row ID
// and sequence immediately, so the in-memory queue can track, ack, and
// pipeline-claim that exact row after the transaction commits.
func TestWriteSetSaveAssignsIdentityBeforeCommit(t *testing.T) {
	store, _ := initEntityInboxTestStore(t)
	workflowID := "wf-writeset-identity"
	runnerID := "runner-a"

	source := &RunInboxItem{
		WorkflowID: workflowID,
		NodeID:     "source",
		Payload:    NewMessage().SetID("source-message").SetPayload("source"),
	}
	if err := store.SaveInboxItem(source); err != nil {
		t.Fatalf("seed source: %v", err)
	}
	claimed, err := store.ClaimInboxItem(workflowID, source.ID, runnerID, time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim source: claimed=%v err=%v", claimed, err)
	}

	writeSet, err := store.BeginInboxWriteSet(context.Background())
	if err != nil {
		t.Fatalf("begin write-set: %v", err)
	}
	next := &RunInboxItem{
		WorkflowID: workflowID,
		NodeID:     "next",
		Payload:    NewMessage().SetID("next-message").SetPayload("next"),
	}
	if err := writeSet.SaveInboxItem(next); err != nil {
		t.Fatalf("buffer next row: %v", err)
	}
	if next.ID == "" || next.Sequence == 0 {
		t.Fatalf("buffered insert did not expose identity before commit: id=%q sequence=%d", next.ID, next.Sequence)
	}
	preclaimed, err := writeSet.ClaimInboxItem(workflowID, next.ID, runnerID, time.Minute)
	if err != nil || !preclaimed {
		t.Fatalf("pipeline next claim: preclaimed=%v err=%v", preclaimed, err)
	}
	confirmed, err := writeSet.ConfirmInboxClaim(workflowID, source.ID, runnerID, time.Minute)
	if err != nil || !confirmed {
		t.Fatalf("confirm source claim: confirmed=%v err=%v", confirmed, err)
	}
	if err := writeSet.DeleteInboxItem(workflowID, source.ID); err != nil {
		t.Fatalf("ack source: %v", err)
	}
	if err := writeSet.Commit(); err != nil {
		t.Fatalf("commit write-set: %v", err)
	}

	rows, err := store.LoadInboxFor(workflowID, runnerID)
	if err != nil {
		t.Fatalf("load rows for owner: %v", err)
	}
	if len(rows) != 1 || rows[0].ID != next.ID || rows[0].Sequence != next.Sequence {
		t.Fatalf("rows after commit = %+v, want only next row id=%q sequence=%d", rows, next.ID, next.Sequence)
	}
}

func TestWriteSetCommitRetriesTransientFlushLockFailure(t *testing.T) {
	store, entityStore := initEntityInboxTestStore(t)
	flaky := &busyOnceTxStore{StoreInterface: entityStore}
	store.store = flaky

	writeSet, err := store.BeginInboxWriteSet(context.Background())
	if err != nil {
		t.Fatalf("begin write-set: %v", err)
	}
	item := &RunInboxItem{
		WorkflowID: "wf-writeset-retry",
		NodeID:     "next",
		Payload:    NewMessage().SetID("next-message").SetPayload("next"),
	}
	if err := writeSet.SaveInboxItem(item); err != nil {
		t.Fatalf("buffer row: %v", err)
	}
	if err := writeSet.Commit(); err != nil {
		t.Fatalf("commit write-set: %v", err)
	}
	if flaky.transactionCalls != 2 {
		t.Fatalf("transaction calls = %d, want 2", flaky.transactionCalls)
	}
	rows, err := store.LoadInbox(item.WorkflowID)
	if err != nil {
		t.Fatalf("load rows: %v", err)
	}
	if len(rows) != 1 || rows[0].ID != item.ID {
		t.Fatalf("rows after commit = %+v, want row id %q", rows, item.ID)
	}
}

func TestClaimRejectsMissingStatusInsteadOfResurrectingRow(t *testing.T) {
	store, entityStore := initEntityInboxTestStore(t)
	workflowID := "wf-missing-status"
	entity := entitystore.NewEntity()
	entity.SetType(noderunInboxEntityType)
	if err := entityStore.EntityCreate(context.Background(), entity); err != nil {
		t.Fatalf("create inbox-shaped entity: %v", err)
	}
	if err := entityStore.AttributeSetString(context.Background(), entity.ID(), inboxAttrWorkflowID, workflowID); err != nil {
		t.Fatalf("set workflow attribute: %v", err)
	}

	claimed, err := store.ClaimInboxItem(workflowID, entity.ID(), "runner-a", time.Minute)
	if err != nil {
		t.Fatalf("claim row with missing status: %v", err)
	}
	if claimed {
		t.Fatal("claim succeeded for a row with missing status")
	}
	_, found, err := entityStore.AttributeGetString(context.Background(), entity.ID(), inboxAttrStatus)
	if err != nil {
		t.Fatalf("read status attribute: %v", err)
	}
	if found {
		t.Fatal("claim attempt recreated the missing status attribute")
	}
}
