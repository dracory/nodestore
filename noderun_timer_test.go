package nodestore

import (
	"context"
	"testing"
	"time"
)

func TestRunTimerClaimMaterializeCompleteLifecycle(t *testing.T) {
	store, entityStore := initEntityInboxTestStore(t)
	ctx := context.Background()
	workflowID := "wf-timer"
	now := time.Now().UTC()
	payload := NewMessage().SetID("held-message").SetPayload("held")
	timer := &RunTimer{
		WorkflowID: workflowID,
		NodeID:     "delay",
		Key:        "hold:held-message",
		Group:      "hold",
		Action:     "delay-release",
		DueAt:      now.Add(-time.Second),
		Payload:    payload,
		State:      map[string]interface{}{"mode": "fixed"},
	}
	if err := store.PutRunTimer(ctx, timer); err != nil {
		t.Fatalf("put timer: %v", err)
	}
	if timer.ID != RunTimerID(workflowID, "delay", "hold:held-message") {
		t.Fatalf("timer id %q is not deterministic key identity", timer.ID)
	}

	claimed, err := store.ClaimDueRunTimers(ctx, workflowID, "runner-a", now, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim due: len=%d err=%v", len(claimed), err)
	}
	again, err := store.ClaimDueRunTimers(ctx, workflowID, "runner-b", now, 10)
	if err != nil {
		t.Fatalf("rival claim scan: %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("rival claimed live lease: %+v", again)
	}

	item, err := store.MaterializeRunTimer(ctx, timer.ID, "runner-a")
	if err != nil {
		t.Fatalf("materialize timer: %v", err)
	}
	if item == nil || item.ID == "" || item.NodeID != "delay" {
		t.Fatalf("materialized item = %+v", item)
	}
	metadata := item.Payload.GetMetadata()
	if metadata[TimerActionMetaKey] != "delay-release" || metadata[TimerIDMetaKey] != timer.ID || metadata[TimerFireTokenMetaKey] == "" {
		t.Fatalf("control metadata missing timer fields: %+v", metadata)
	}
	if _, held := metadata[TimerHeldMetaKey]; held {
		t.Fatalf("control message must not remain input-held: %+v", metadata)
	}
	fireToken, _ := metadata[TimerFireTokenMetaKey].(string)

	rows, err := store.LoadInboxFor(workflowID, "runner-a")
	if err != nil || len(rows) != 1 || rows[0].ID != item.ID {
		t.Fatalf("materialized inbox rows = %+v, err=%v", rows, err)
	}
	duplicateScan, err := store.ClaimDueRunTimers(ctx, workflowID, "runner-a", now.Add(time.Minute), 10)
	if err != nil {
		t.Fatalf("post-materialize scan: %v", err)
	}
	if len(duplicateScan) != 0 {
		t.Fatalf("materialized timer can be fired again: %+v", duplicateScan)
	}

	ws, err := store.BeginInboxWriteSet(ctx)
	if err != nil {
		t.Fatalf("begin completion write-set: %v", err)
	}
	timerWS, ok := ws.(RunTimerWriteSet)
	if !ok {
		t.Fatalf("inbox write-set does not expose timer extension")
	}
	if err := timerWS.CompleteRunTimer(timer.ID, fireToken); err != nil {
		t.Fatalf("buffer timer completion: %v", err)
	}
	if err := ws.Commit(); err != nil {
		t.Fatalf("commit timer completion: %v", err)
	}
	entity, err := entityStore.EntityFindByID(ctx, timer.ID)
	if err != nil {
		t.Fatalf("lookup completed timer: %v", err)
	}
	if entity != nil {
		t.Fatalf("completed timer still exists: %+v", entity)
	}
}

func TestRunTimerWriteSetPutAndCancelAreAtomic(t *testing.T) {
	store, _ := initEntityInboxTestStore(t)
	ctx := context.Background()
	workflowID := "wf-timer-writeset"
	timer := &RunTimer{
		WorkflowID: workflowID,
		NodeID:     "trigger",
		Key:        "topic:a",
		Group:      "topic:a",
		Action:     "trigger-op2",
		DueAt:      time.Now().UTC().Add(time.Minute),
		Payload:    NewMessage().SetID("armed").SetPayload("armed"),
	}

	ws, err := store.BeginInboxWriteSet(ctx)
	if err != nil {
		t.Fatalf("begin write-set: %v", err)
	}
	timerWS := ws.(RunTimerWriteSet)
	if err := timerWS.PutRunTimer(timer); err != nil {
		t.Fatalf("buffer timer put: %v", err)
	}
	visibleBefore, err := store.ListRunTimers(ctx, workflowID, "trigger", "")
	if err != nil {
		t.Fatalf("list before rollback: %v", err)
	}
	if len(visibleBefore) != 0 {
		t.Fatalf("buffered timer visible before commit: %+v", visibleBefore)
	}
	if err := ws.Commit(); err != nil {
		t.Fatalf("commit timer put: %v", err)
	}
	visibleAfter, err := store.ListRunTimers(ctx, workflowID, "trigger", "")
	if err != nil || len(visibleAfter) != 1 {
		t.Fatalf("list after commit len=%d err=%v", len(visibleAfter), err)
	}

	ws2, err := store.BeginInboxWriteSet(ctx)
	if err != nil {
		t.Fatalf("begin cancel write-set: %v", err)
	}
	if err := ws2.(RunTimerWriteSet).CancelRunTimers(workflowID, "trigger", "topic:a", ""); err != nil {
		t.Fatalf("buffer cancel: %v", err)
	}
	if err := ws2.Rollback(); err != nil {
		t.Fatalf("rollback cancel: %v", err)
	}
	stillThere, err := store.ListRunTimers(ctx, workflowID, "trigger", "")
	if err != nil || len(stillThere) != 1 {
		t.Fatalf("cancel leaked through rollback len=%d err=%v", len(stillThere), err)
	}
}

func TestRunTimerReplacementCoalescesSameKeyAndViewsHidePayload(t *testing.T) {
	store, _ := initEntityInboxTestStore(t)
	ctx := context.Background()
	workflowID := "wf-timer-view"
	for _, value := range []string{"first", "second"} {
		timer := &RunTimer{
			WorkflowID: workflowID,
			NodeID:     "delay",
			Key:        "latest",
			Group:      "rate",
			Action:     "rate-release",
			DueAt:      time.Now().UTC().Add(time.Minute),
			Payload:    NewMessage().SetID(value).SetPayload("secret-" + value),
		}
		if err := store.PutRunTimer(ctx, timer); err != nil {
			t.Fatalf("put %s: %v", value, err)
		}
	}
	rows, err := store.ListRunTimers(ctx, workflowID, "delay", "rate")
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows len=%d err=%v", len(rows), err)
	}
	if rows[0].Payload.GetID() != "second" {
		t.Fatalf("same-key replacement did not coalesce to latest: %+v", rows[0].Payload)
	}
	views, err := store.RunTimerViews(ctx, workflowID)
	if err != nil || len(views) != 1 {
		t.Fatalf("views len=%d err=%v", len(views), err)
	}
	if views[0].PayloadHash == "" || views[0].PayloadSize == 0 {
		t.Fatalf("view lacks hash/size evidence: %+v", views[0])
	}
}

func TestRunTimerRunLocationProjectionAndOperatorActions(t *testing.T) {
	store, _ := initEntityInboxTestStore(t)
	ctx := context.Background()
	workflowID := "wf-timer-location"
	timer := &RunTimer{
		WorkflowID: workflowID,
		NodeID:     "delay",
		Key:        "hold:one",
		Group:      "hold",
		Action:     "delay-release",
		DueAt:      time.Now().UTC().Add(time.Hour),
		Payload:    NewMessage().SetID("secret-envelope").SetPayload("secret-payload"),
	}
	if err := store.PutRunTimer(ctx, timer); err != nil {
		t.Fatalf("put timer: %v", err)
	}
	locations, err := store.RunLocations(ctx, workflowID)
	if err != nil || len(locations) != 1 {
		t.Fatalf("locations len=%d err=%v", len(locations), err)
	}
	loc := locations[0]
	if loc.Kind != RunLocationKindTimer || loc.State != instanceStateTimer || loc.DueAt == "" || loc.Action != "delay-release" {
		t.Fatalf("timer projection missing identity/due/action: %+v", loc)
	}
	if loc.PayloadHash == "" || loc.PayloadSize == 0 {
		t.Fatalf("timer projection lacks hash/size: %+v", loc)
	}
	if len(loc.EligibleActions) != 2 {
		t.Fatalf("timer eligible actions = %+v", loc.EligibleActions)
	}

	released, err := store.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: workflowID, ItemID: timer.ID, Operation: RunLocationOperationRelease, Operator: "tester",
	})
	if err != nil {
		t.Fatalf("release timer: %v", err)
	}
	if released == nil || released.DueAt == "" {
		t.Fatalf("release projection = %+v", released)
	}
	deleted, err := store.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
		WorkflowID: workflowID, ItemID: timer.ID, Operation: RunLocationOperationDelete, Operator: "tester",
	})
	if err != nil {
		t.Fatalf("delete timer: %v", err)
	}
	if deleted == nil || deleted.State != instanceStateDeleted {
		t.Fatalf("delete projection = %+v", deleted)
	}
	locations, err = store.RunLocations(ctx, workflowID)
	if err != nil {
		t.Fatalf("list after delete: %v", err)
	}
	if len(locations) != 0 {
		t.Fatalf("deleted timer still listed: %+v", locations)
	}
}

func TestRunTimerConcurrentRunnerClaimsAreExclusive(t *testing.T) {
	store, _ := initEntityInboxTestStore(t)
	ctx := context.Background()
	workflowID := "wf-timer-multi-runner"
	timer := &RunTimer{
		WorkflowID: workflowID,
		NodeID:     "delay",
		Key:        "hold:contended",
		Group:      "hold",
		Action:     "delay-release",
		DueAt:      time.Now().UTC().Add(-time.Second),
		Payload:    NewMessage().SetID("contended").SetPayload("contended"),
	}
	if err := store.PutRunTimer(ctx, timer); err != nil {
		t.Fatalf("put timer: %v", err)
	}

	const runners = 8
	start := make(chan struct{})
	results := make(chan int, runners)
	errs := make(chan error, runners)
	for i := 0; i < runners; i++ {
		runnerID := "runner-" + string(rune('a'+i))
		go func() {
			<-start
			rows, err := store.ClaimDueRunTimers(ctx, workflowID, runnerID, time.Now().UTC(), 1)
			if err != nil {
				errs <- err
				return
			}
			results <- len(rows)
		}()
	}
	close(start)
	totalClaims := 0
	for i := 0; i < runners; i++ {
		select {
		case err := <-errs:
			t.Fatalf("concurrent claim: %v", err)
		case count := <-results:
			totalClaims += count
		}
	}
	if totalClaims != 1 {
		t.Fatalf("concurrent runners claimed the same timer %d times", totalClaims)
	}
}
