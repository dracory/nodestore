package nodestore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dracory/entitystore"
)

type attributesFailureTxStore struct {
	entitystore.StoreInterface
	transactionCalls int
}

func (s *attributesFailureTxStore) Transaction(ctx context.Context, txFunc func(entitystore.StoreInterface) error) error {
	s.transactionCalls++
	return s.StoreInterface.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
		return txFunc(attributesFailureStore{StoreInterface: txStore})
	})
}

type attributesFailureStore struct {
	entitystore.StoreInterface
}

func (s attributesFailureStore) AttributesSet(context.Context, string, map[string]string) error {
	return errors.New("forced attributes failure")
}

type busyOnceTxStore struct {
	entitystore.StoreInterface
	transactionCalls int
	createFailed     bool
	afterFailure     func()
}

func (s *busyOnceTxStore) Transaction(ctx context.Context, txFunc func(entitystore.StoreInterface) error) error {
	s.transactionCalls++
	return s.StoreInterface.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
		return txFunc(busyOnceEntityCreateStore{StoreInterface: txStore, owner: s})
	})
}

type busyOnceEntityCreateStore struct {
	entitystore.StoreInterface
	owner *busyOnceTxStore
}

func (s busyOnceEntityCreateStore) EntityCreate(ctx context.Context, entity entitystore.EntityInterface) error {
	if !s.owner.createFailed {
		s.owner.createFailed = true
		if s.owner.afterFailure != nil {
			s.owner.afterFailure()
		}
		return errors.New("database is locked (5) (SQLITE_BUSY)")
	}
	return s.StoreInterface.EntityCreate(ctx, entity)
}

func coordinationTestWaiter(id string) CoordinationWaiter {
	return CoordinationWaiter{
		ID:          id,
		SignalKey:   "signal-key",
		WorkflowID:  "workflow-id",
		NodeID:      "wait-node",
		TargetCount: 1,
		Message:     NewMessage().SetID("message-" + id).SetPayload("payload"),
		CreatedAt:   time.Now().UTC(),
	}
}

func TestParkWaiterRollsBackEntityWhenAttributesFail(t *testing.T) {
	_, entityStore := initEntityInboxTestStore(t)
	tracking := &attributesFailureTxStore{StoreInterface: entityStore}
	store := NewEntityCoordinationStore(tracking)
	waiter := coordinationTestWaiter("waiter-atomic")

	err := store.ParkWaiter(context.Background(), waiter)
	if err == nil {
		t.Fatal("park waiter succeeded despite forced attributes failure")
	}
	if tracking.transactionCalls != 1 {
		t.Fatalf("transaction calls = %d, want 1", tracking.transactionCalls)
	}
	entity, err := entityStore.EntityFindByID(context.Background(), coordinationEntityID("wtr_", waiter.ID))
	if err != nil {
		t.Fatalf("find waiter entity: %v", err)
	}
	if entity != nil {
		t.Fatal("failed waiter park left an attribute-less entity behind")
	}
}

func TestParkWaiterRetriesTransientCreateLockFailure(t *testing.T) {
	_, entityStore := initEntityInboxTestStore(t)
	flaky := &busyOnceTxStore{StoreInterface: entityStore}
	store := NewEntityCoordinationStore(flaky)
	waiter := coordinationTestWaiter("waiter-retry")

	if err := store.ParkWaiter(context.Background(), waiter); err != nil {
		t.Fatalf("park waiter: %v", err)
	}
	if flaky.transactionCalls != 2 {
		t.Fatalf("transaction calls = %d, want 2", flaky.transactionCalls)
	}
	waiterID, found, err := entityStore.AttributeGetString(context.Background(), coordinationEntityID("wtr_", waiter.ID), "waiter_id")
	if err != nil {
		t.Fatalf("read waiter id attribute: %v", err)
	}
	if !found || waiterID != waiter.ID {
		t.Fatalf("waiter id attribute = %q found=%v, want %q", waiterID, found, waiter.ID)
	}
}

func TestParkWaiterStopsRetryingWhenContextIsCanceled(t *testing.T) {
	_, entityStore := initEntityInboxTestStore(t)
	flaky := &busyOnceTxStore{StoreInterface: entityStore}
	store := NewEntityCoordinationStore(flaky)
	waiter := coordinationTestWaiter("waiter-canceled")
	ctx, cancel := context.WithCancel(context.Background())
	flaky.afterFailure = cancel

	err := store.ParkWaiter(ctx, waiter)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("park waiter error = %v, want context.Canceled", err)
	}
	if flaky.transactionCalls != 1 {
		t.Fatalf("transaction calls = %d, want 1", flaky.transactionCalls)
	}
	entity, err := entityStore.EntityFindByID(context.Background(), coordinationEntityID("wtr_", waiter.ID))
	if err != nil {
		t.Fatalf("find waiter entity: %v", err)
	}
	if entity != nil {
		t.Fatal("canceled retry persisted a waiter")
	}
}
