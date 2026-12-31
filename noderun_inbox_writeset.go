package nodestore

import (
	"context"
	"fmt"
	"time"

	"github.com/dracory/entitystore"
)

// RunInboxWriteSet is the transaction-scoped write side of one
// processing slice (noderun's InboxWriteSet contract).
type RunInboxWriteSet interface {
	SaveInboxItem(item *RunInboxItem) error
	ClaimInboxItem(workflowID, id, runnerID string, ttl time.Duration) (bool, error)
	ConfirmInboxClaim(workflowID, id, runnerID string, ttl time.Duration) (bool, error)
	DeleteInboxItem(workflowID, id string) error
	RecordJournalSlice(slice *JournalSlice) error
	Commit() error
	Rollback() error
}

// entityInboxWriteSet is the transaction-scoped write side of one
// processing slice. Operations are buffered and flushed inside a single
// entitystore Transaction on Commit — the same atomicity contract the
// neat write-set provided (claim-confirm + downstream inserts + ack +
// journal rows commit or roll back together), expressed through the
// store interface instead of a bound query handle.
type entityInboxWriteSet struct {
	store *EntityInboxStore
	now   time.Time
	ops   []func(ctx context.Context, st entitystore.StoreInterface) error
	done  bool
}

// BeginInboxWriteSet starts a buffered write-set. The database clock is
// probed once here so every claim inside the set uses one consistent
// "now" (and never probes through a possibly single-connection pool).
func (s *EntityInboxStore) BeginInboxWriteSet(ctx context.Context) (RunInboxWriteSet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now, err := readDatabaseClock(s.sqlDB, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to read database clock for inbox write-set: %w", err)
	}
	return &entityInboxWriteSet{store: s, now: now}, nil
}

func (w *entityInboxWriteSet) ensureOpen() error {
	if w == nil || w.done {
		return fmt.Errorf("inbox write-set is closed")
	}
	return nil
}

// SaveInboxItem buffers the transaction-scoped insert of a downstream
// inbox entity (plus its journal arrival record). The row ID and ordering
// sequence are assigned before buffering because the engine's in-memory
// queue needs them immediately for later ack/pre-claim decisions.
func (w *entityInboxWriteSet) SaveInboxItem(item *RunInboxItem) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	if err := w.store.prepareQueueItem(item); err != nil {
		return err
	}
	w.ops = append(w.ops, func(ctx context.Context, st entitystore.StoreInterface) error {
		return w.store.saveInboxItemOn(st, ctx, item, false)
	})
	return nil
}

// ClaimInboxItem buffers a pipelined pre-claim of the next queued row.
func (w *entityInboxWriteSet) ClaimInboxItem(workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	if err := w.ensureOpen(); err != nil {
		return false, err
	}
	w.ops = append(w.ops, func(ctx context.Context, st entitystore.StoreInterface) error {
		claimed, err := w.store.claimInboxItemOn(st, ctx, w.now, workflowID, id, runnerID, ttl)
		if err == nil && !claimed {
			return errLostInboxClaim
		}
		return err
	})
	return true, nil
}

// errLostInboxClaim aborts the write-set when a pipelined claim loses —
// the caller distinguishes this from a statement error by errors.Is.
var errLostInboxClaim = fmt.Errorf("inbox write-set claim lost to a rival claimant")

// ConfirmInboxClaim buffers the ownership-guarded claim renewal that
// proves no rival took the row while user code executed.
func (w *entityInboxWriteSet) ConfirmInboxClaim(workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	if err := w.ensureOpen(); err != nil {
		return false, err
	}
	if workflowID == "" || runnerID == "" || id == "" {
		return false, fmt.Errorf("workflowID, runnerID and id are required")
	}
	w.ops = append(w.ops, func(ctx context.Context, st entitystore.StoreInterface) error {
		kind, ok, err := w.store.queueEntityKind(st, ctx, workflowID, id)
		if err != nil {
			return fmt.Errorf("failed to read inbox entity for confirm: %w", err)
		}
		if !ok {
			return errLostInboxClaim
		}
		statusAttr := queueStatusAttr(kind)
		status, err := entityInboxStatus(st, ctx, id, statusAttr)
		if err != nil {
			return fmt.Errorf("failed to read inbox claim state for confirm: %w", err)
		}
		claim, ok := parseInboxClaim(status)
		if !ok || claim.runner != runnerID {
			return errLostInboxClaim
		}
		// Renewal: same claim shape with a fresh expiry; the CAS guards
		// on the exact value so a rival take-over loses the swap.
		renewed := inboxClaim{
			runner:    runnerID,
			claimedAt: w.now.Format(time.RFC3339Nano),
			expires:   w.now.Add(ttl).Format(time.RFC3339Nano),
		}.value()
		if claim.value() == renewed {
			return nil
		}
		swapped, err := st.AttributeCompareAndSwap(ctx, id, statusAttr, status, renewed)
		if err != nil {
			return fmt.Errorf("failed to confirm inbox message claim: %w", err)
		}
		if !swapped {
			return errLostInboxClaim
		}
		return nil
	})
	return true, nil
}

// DeleteInboxItem buffers the transaction-scoped delivery ack.
func (w *entityInboxWriteSet) DeleteInboxItem(workflowID, id string) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	w.ops = append(w.ops, func(ctx context.Context, st entitystore.StoreInterface) error {
		if err := w.store.deleteQueueItemOn(st, ctx, workflowID, "", id); err != nil {
			return fmt.Errorf("failed to delete inbox message in write-set: %w", err)
		}
		return nil
	})
	return nil
}

// RecordJournalSlice buffers the traveller-journal rows for this slice
// inside the same transaction, so journal history shares the write-set's
// atomicity.
func (w *entityInboxWriteSet) RecordJournalSlice(slice *JournalSlice) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	if record := w.store.journalSliceRecorder(slice); record != nil {
		w.ops = append(w.ops, record)
	}
	return nil
}

// Commit flushes every buffered op inside one entitystore transaction —
// a mid-flush failure rolls the whole slice back together. Lock and
// serialization failures inside the flush are retried: because the flush
// rolls back before the error escapes, retrying cannot duplicate its rows.
// Commit-time failures remain non-retryable because their outcome is
// ambiguous.
func (w *entityInboxWriteSet) Commit() error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	w.done = true
	locked := w.store.lockSQLiteWrite()
	defer w.store.unlockSQLiteWrite(locked)
	ops := w.ops
	return transactionWithBusyRetry(context.Background(), w.store.store, func(st entitystore.StoreInterface) error {
		for _, op := range ops {
			if err := op(context.Background(), st); err != nil {
				return err
			}
		}
		return nil
	})
}

// Rollback discards the buffered ops — nothing has touched the store.
func (w *entityInboxWriteSet) Rollback() error {
	if w == nil || w.done {
		return nil
	}
	w.done = true
	return nil
}
