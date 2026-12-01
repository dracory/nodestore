package nodestore

import (
	"context"
	"fmt"

	"github.com/dracory/entitystore"
)

// RunTimerWriteSet is the optional transaction-scoped timer side of an
// inbox write-set. It is separate from RunInboxWriteSet so existing custom
// inbox stores do not break: noderun type-asserts this extension.
type RunTimerWriteSet interface {
	PutRunTimer(timer *RunTimer) error
	CancelRunTimers(workflowID, nodeID, group, key string) error
	CompleteRunTimer(timerID, fireToken string) error
}

// PutRunTimer buffers the timer upsert in the open write-set. The payload is
// serialized now so later node-side mutation cannot change what commits.
func (w *entityInboxWriteSet) PutRunTimer(timer *RunTimer) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	if err := w.store.prepareRunTimer(timer); err != nil {
		return err
	}
	copyTimer := *timer
	w.ops = append(w.ops, func(ctx context.Context, st entitystore.StoreInterface) error {
		return w.store.putRunTimerOn(st, ctx, &copyTimer)
	})
	return nil
}

// CancelRunTimers buffers cancellation of pending/claimed timer rows in the
// selected scope. Materialized rows are deliberately not cancelled because
// their control inbox row is already the authoritative live work item.
func (w *entityInboxWriteSet) CancelRunTimers(workflowID, nodeID, group, key string) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	w.ops = append(w.ops, func(ctx context.Context, st entitystore.StoreInterface) error {
		_, err := w.store.cancelRunTimersOn(st, ctx, workflowID, nodeID, group, key)
		return err
	})
	return nil
}

// CompleteRunTimer buffers the timer fire acknowledgement. The fire token
// must match the token stamped at materialization; otherwise the row has
// been replaced/rescheduled and must not be deleted by an older fire.
func (w *entityInboxWriteSet) CompleteRunTimer(timerID, fireToken string) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	if timerID == "" || fireToken == "" {
		return fmt.Errorf("run timer completion requires timer id and fire token")
	}
	w.ops = append(w.ops, func(ctx context.Context, st entitystore.StoreInterface) error {
		entity, err := st.EntityFindByID(ctx, timerID)
		if err != nil {
			return fmt.Errorf("complete run timer lookup: %w", err)
		}
		if entity == nil || entity.GetType() != noderunTimerEntityType {
			// A reset/delete may already have removed it. That operator outcome
			// wins and is not a commit failure.
			return nil
		}
		token, _, err := st.AttributeGetString(ctx, timerID, timerAttrFireToken)
		if err != nil {
			return fmt.Errorf("complete run timer token lookup: %w", err)
		}
		if token != fireToken {
			return nil
		}
		status, err := entityInboxStatus(st, ctx, timerID, timerAttrStatus)
		if err != nil {
			return fmt.Errorf("complete run timer status lookup: %w", err)
		}
		if _, materialized := timerMaterializedOwner(status); !materialized {
			return nil
		}
		if _, err := st.EntityDelete(ctx, timerID); err != nil {
			return fmt.Errorf("complete run timer delete: %w", err)
		}
		return nil
	})
	return nil
}
