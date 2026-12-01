package nodestore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dracory/entitystore"
	"github.com/google/uuid"
)

// Durable timers are entitystore entities owned by nodestore. One row is
// one logical timer-owned piece of work. Timer rows are deliberately not
// inbox rows: a due row is first materialized into the ordinary inbox,
// then the normal traversal/write-set path completes both pieces atomically.
const noderunTimerEntityType = "noderun_timer"

const (
	timerAttrWorkflowID  = "workflow_id"
	timerAttrNodeID      = "node_id"
	timerAttrKey         = "timer_key"
	timerAttrGroup       = "group_key"
	timerAttrAction      = "action"
	timerAttrPort        = "output_port"
	timerAttrDueAt       = "due_at"
	timerAttrSequence    = "seq_ms"
	timerAttrStatus      = "status"
	timerAttrPayload     = "payload"
	timerAttrPayloadHash = "payload_hash"
	timerAttrPayloadSize = "payload_size"
	timerAttrState       = "state_json"
	timerAttrFireToken   = "fire_token"
	timerAttrUpdatedAt   = "updated_at"
)

const (
	// RunTimerStatusPending means the row is waiting for its due time.
	RunTimerStatusPending = inboxStatusPending
	// RunTimerClaimTTL is the default lease length for due-timer claims.
	RunTimerClaimTTL           = 30 * time.Second
	runTimerMaterializedPrefix = "materialized|"
)

// Timer metadata keys are engine/node control-plane fields carried on the
// materialized control message. Nodes remove the keys before user-visible
// output whenever the output is not itself a control transition.
const (
	TimerHeldMetaKey      = "travellerTimerHeld"
	TimerIDMetaKey        = "travellerTimerId"
	TimerKeyMetaKey       = "travellerTimerKey"
	TimerGroupMetaKey     = "travellerTimerGroup"
	TimerActionMetaKey    = "travellerTimerAction"
	TimerPortMetaKey      = "travellerTimerPort"
	TimerStateMetaKey     = "travellerTimerState"
	TimerFireTokenMetaKey = "travellerTimerFireToken"
	// TimerSyntheticMetaKey marks a timer payload as internal control state
	// rather than a parked traveller continuation (rate pacing windows).
	// Synthetic payloads are excluded from operator-visible journal staging.
	TimerSyntheticMetaKey = "travellerTimerSynthetic"
)

// RunTimer is the full runner/node representation of one durable timer.
// Payload is delivery state and must never be exposed through operator
// projections; use RunTimerView for inspection surfaces.
type RunTimer struct {
	ID         string
	WorkflowID string
	NodeID     string
	Key        string
	Group      string
	Action     string
	Port       string
	DueAt      time.Time
	Sequence   int64
	Payload    MessageInterface
	State      map[string]interface{}
	Status     string
	FireToken  string
	CreatedAt  time.Time
	UpdatedAt  time.Time

	payloadRaw    string
	payloadRawSet bool
}

// RunTimerView is the payload-free operator projection of one timer row.
type RunTimerView struct {
	ID          string    `json:"id"`
	WorkflowID  string    `json:"workflow_id"`
	NodeID      string    `json:"node_id"`
	Key         string    `json:"key"`
	Group       string    `json:"group"`
	Action      string    `json:"action"`
	Port        string    `json:"port,omitempty"`
	DueAt       time.Time `json:"due_at"`
	Sequence    int64     `json:"sequence"`
	Status      string    `json:"status"`
	PayloadHash string    `json:"payload_hash"`
	PayloadSize int64     `json:"payload_size"`
	UpdatedAt   string    `json:"updated_at"`
}

// RunTimerID derives the deterministic entity id for one logical timer key.
// UUIDv5-shaped output is 36 characters, inside entitystore's 40-character
// id limit, and makes a retried schedule operation idempotent.
func RunTimerID(workflowID, nodeID, key string) string {
	name := "nodestore-run-timer|" + workflowID + "|" + nodeID + "|" + key
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(name)).String()
}

func timerMaterializedOwner(status string) (string, bool) {
	if !strings.HasPrefix(status, runTimerMaterializedPrefix) {
		return "", false
	}
	return strings.TrimPrefix(status, runTimerMaterializedPrefix), true
}

func timerMaterializedStatus(runnerID string) string {
	return runTimerMaterializedPrefix + runnerID
}

func timerClaimable(status, runnerID string, now time.Time) bool {
	if _, materialized := timerMaterializedOwner(status); materialized {
		return false
	}
	return inboxClaimable(status, runnerID, now)
}

func validateRunTimer(timer *RunTimer) error {
	if timer == nil {
		return fmt.Errorf("run timer is nil")
	}
	if timer.WorkflowID == "" || timer.NodeID == "" || timer.Key == "" || timer.Action == "" {
		return fmt.Errorf("run timer workflow, node, key and action are required")
	}
	if timer.Payload == nil {
		return fmt.Errorf("run timer payload is required")
	}
	return nil
}

func (s *EntityInboxStore) prepareRunTimer(timer *RunTimer) error {
	if err := validateRunTimer(timer); err != nil {
		return err
	}
	if timer.ID == "" {
		timer.ID = RunTimerID(timer.WorkflowID, timer.NodeID, timer.Key)
	}
	if len(timer.ID) > 40 {
		return fmt.Errorf("run timer id %q exceeds entity id length", timer.ID)
	}
	if !timer.payloadRawSet {
		raw, err := marshalRunInboxPayload(timer.Payload)
		if err != nil {
			return fmt.Errorf("failed to serialize run timer payload: %w", err)
		}
		timer.payloadRaw = raw
		timer.payloadRawSet = true
	}
	if timer.Sequence == 0 {
		timer.Sequence = s.pacedEnqueueMs()
	}
	return nil
}

func encodeRunTimerState(state map[string]interface{}) (string, error) {
	if len(state) == 0 {
		return "", nil
	}
	raw, err := MarshalPayloadJSON(state)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func decodeRunTimerState(raw string) (map[string]interface{}, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	decoded, err := UnmarshalPayloadJSON(json.RawMessage(raw))
	if err != nil {
		return nil, err
	}
	state, ok := decoded.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("run timer state is not a JSON object")
	}
	return state, nil
}

func runTimerAttrs(timer *RunTimer, status string) (map[string]string, error) {
	stateRaw, err := encodeRunTimerState(timer.State)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize run timer state: %w", err)
	}
	hash := sha256.Sum256([]byte(timer.payloadRaw))
	attrs := map[string]string{
		timerAttrWorkflowID:  timer.WorkflowID,
		timerAttrNodeID:      timer.NodeID,
		timerAttrKey:         timer.Key,
		timerAttrGroup:       timer.Group,
		timerAttrAction:      timer.Action,
		timerAttrPort:        timer.Port,
		timerAttrSequence:    strconv.FormatInt(timer.Sequence, 10),
		timerAttrStatus:      status,
		timerAttrPayload:     timer.payloadRaw,
		timerAttrPayloadHash: hex.EncodeToString(hash[:]),
		timerAttrPayloadSize: strconv.Itoa(len(timer.payloadRaw)),
		timerAttrState:       stateRaw,
		timerAttrFireToken:   timer.FireToken,
		timerAttrUpdatedAt:   formatPortableSQLTime(time.Now().UTC()),
	}
	if !timer.DueAt.IsZero() {
		attrs[timerAttrDueAt] = timer.DueAt.UTC().Format(time.RFC3339Nano)
	}
	return attrs, nil
}

func runTimerFromAttrs(entity entitystore.EntityInterface, attrs map[string]string, withPayload bool) (*RunTimer, error) {
	if entity == nil {
		return nil, nil
	}
	seq, _ := strconv.ParseInt(attrs[timerAttrSequence], 10, 64)
	var due time.Time
	if parsed, ok := parsePortableSQLTime(attrs[timerAttrDueAt]); ok {
		due = parsed
	}
	state, err := decodeRunTimerState(attrs[timerAttrState])
	if err != nil {
		return nil, fmt.Errorf("run timer state decode: %w", err)
	}
	timer := &RunTimer{
		ID:         entity.ID(),
		WorkflowID: attrs[timerAttrWorkflowID],
		NodeID:     attrs[timerAttrNodeID],
		Key:        attrs[timerAttrKey],
		Group:      attrs[timerAttrGroup],
		Action:     attrs[timerAttrAction],
		Port:       attrs[timerAttrPort],
		DueAt:      due,
		Sequence:   seq,
		State:      state,
		Status:     attrs[timerAttrStatus],
		FireToken:  attrs[timerAttrFireToken],
	}
	if parsed, ok := parsePortableSQLTime(entity.GetUpdatedAt()); ok {
		timer.UpdatedAt = parsed
	}
	if parsed, ok := parsePortableSQLTime(entity.GetCreatedAt()); ok {
		timer.CreatedAt = parsed
	}
	if withPayload {
		payload, err := unmarshalRunInboxPayload(attrs[timerAttrPayload])
		if err != nil {
			return nil, fmt.Errorf("run timer payload decode: %w", err)
		}
		timer.Payload = payload
	}
	return timer, nil
}

func runTimerViewFromAttrs(entity entitystore.EntityInterface, attrs map[string]string) (RunTimerView, error) {
	timer, err := runTimerFromAttrs(entity, attrs, false)
	if err != nil {
		return RunTimerView{}, err
	}
	size, _ := strconv.ParseInt(attrs[timerAttrPayloadSize], 10, 64)
	return RunTimerView{
		ID:          timer.ID,
		WorkflowID:  timer.WorkflowID,
		NodeID:      timer.NodeID,
		Key:         timer.Key,
		Group:       timer.Group,
		Action:      timer.Action,
		Port:        timer.Port,
		DueAt:       timer.DueAt,
		Sequence:    timer.Sequence,
		Status:      timer.Status,
		PayloadHash: attrs[timerAttrPayloadHash],
		PayloadSize: size,
		UpdatedAt:   attrs[timerAttrUpdatedAt],
	}, nil
}

// putRunTimerOn upserts one logical timer row through the supplied store
// handle. In a write-set the handle is transaction-bound; autocommit callers
// wrap the same operation in a transaction.
func (s *EntityInboxStore) putRunTimerOn(st entitystore.StoreInterface, ctx context.Context, timer *RunTimer) error {
	if err := s.prepareRunTimer(timer); err != nil {
		return err
	}
	attrs, err := runTimerAttrs(timer, RunTimerStatusPending)
	if err != nil {
		return err
	}
	entity, err := st.EntityFindByID(ctx, timer.ID)
	if err != nil {
		return fmt.Errorf("failed to look up run timer: %w", err)
	}
	replacedInstance := ""
	if entity == nil {
		entity = entitystore.NewEntity()
		entity.SetID(timer.ID)
		entity.SetType(noderunTimerEntityType)
		if err := st.EntityCreate(ctx, entity); err != nil {
			return fmt.Errorf("failed to persist run timer: %w", err)
		}
	} else if entity.GetType() != noderunTimerEntityType {
		return fmt.Errorf("entity %q is not a run timer", timer.ID)
	} else {
		// Coalescing replacement: the previous row's staged branch payload is
		// discarded with the row and must not linger as phantom timer-held work.
		oldAttrs, err := inboxEntityAttributes(st, ctx, timer.ID)
		if err != nil {
			return err
		}
		replacedInstance = runTimerPayloadInstanceIDFromRaw(oldAttrs[timerAttrPayload])
	}
	if err := st.AttributesSet(ctx, timer.ID, attrs); err != nil {
		return fmt.Errorf("failed to persist run timer attributes: %w", err)
	}
	timer.Status = RunTimerStatusPending
	newInstance := runTimerPayloadInstanceID(timer.Payload)
	if replacedInstance != "" && replacedInstance != newInstance {
		if err := s.resolveRunTimerInstance(st, ctx, timer.WorkflowID, timer.NodeID, replacedInstance, "timer-replaced"); err != nil {
			return err
		}
	}
	if err := s.stageRunTimerPayload(st, ctx, timer); err != nil {
		return err
	}
	return nil
}

// PutRunTimer creates or replaces one logical timer row. Replacement is the
// coalescing rule: later state for the same workflow/node/key wins.
func (s *EntityInboxStore) PutRunTimer(ctx context.Context, timer *RunTimer) error {
	if s == nil || s.store == nil {
		return fmt.Errorf("run timer store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.prepareRunTimer(timer); err != nil {
		return err
	}
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	return s.store.Transaction(ctx, func(st entitystore.StoreInterface) error {
		return s.putRunTimerOn(st, ctx, timer)
	})
}

func sortedRunTimerEntities(entities []entitystore.EntityInterface) {
	sort.Slice(entities, func(i, j int) bool { return entities[i].ID() < entities[j].ID() })
}

func (s *EntityInboxStore) listRunTimerRows(ctx context.Context, workflowID, nodeID string) ([]*RunTimer, error) {
	entities, err := s.store.EntityListByAttribute(ctx, noderunTimerEntityType, timerAttrWorkflowID, workflowID)
	if err != nil {
		return nil, fmt.Errorf("run timer list: %w", err)
	}
	sortedRunTimerEntities(entities)
	out := make([]*RunTimer, 0, len(entities))
	for _, entity := range entities {
		attrs, err := inboxEntityAttributes(s.store, ctx, entity.ID())
		if err != nil {
			return nil, err
		}
		if nodeID != "" && attrs[timerAttrNodeID] != nodeID {
			continue
		}
		timer, err := runTimerFromAttrs(entity, attrs, true)
		if err != nil {
			return nil, err
		}
		out = append(out, timer)
	}
	sort.SliceStable(out, func(i, j int) bool {
		zi, zj := out[i].DueAt.IsZero(), out[j].DueAt.IsZero()
		if zi != zj {
			return zj
		}
		if !out[i].DueAt.Equal(out[j].DueAt) {
			return out[i].DueAt.Before(out[j].DueAt)
		}
		if out[i].Sequence != out[j].Sequence {
			return out[i].Sequence < out[j].Sequence
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// ListRunTimers returns full timer rows for runner/node recovery. Operator
// surfaces must use RunTimerViews instead.
func (s *EntityInboxStore) ListRunTimers(ctx context.Context, workflowID, nodeID, group string) ([]RunTimer, error) {
	out := []RunTimer{}
	if s == nil || s.store == nil || workflowID == "" {
		return out, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rows, err := s.listRunTimerRows(ctx, workflowID, nodeID)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if group != "" && row.Group != group {
			continue
		}
		out = append(out, *row)
	}
	return out, nil
}

// RunTimerViews returns payload-free timer projections for a workflow.
func (s *EntityInboxStore) RunTimerViews(ctx context.Context, workflowID string) ([]RunTimerView, error) {
	out := []RunTimerView{}
	if s == nil || s.store == nil || workflowID == "" {
		return out, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	entities, err := s.store.EntityListByAttribute(ctx, noderunTimerEntityType, timerAttrWorkflowID, workflowID)
	if err != nil {
		return nil, fmt.Errorf("run timer view list: %w", err)
	}
	sortedRunTimerEntities(entities)
	for _, entity := range entities {
		attrs, err := inboxEntityAttributes(s.store, ctx, entity.ID())
		if err != nil {
			return nil, err
		}
		view, err := runTimerViewFromAttrs(entity, attrs)
		if err != nil {
			return nil, err
		}
		out = append(out, view)
	}
	return out, nil
}

// ClaimDueRunTimers atomically leases up to limit due rows for runnerID.
// Zero-due rows are durable state (for example an indefinite trigger block)
// and are never due implicitly.
func (s *EntityInboxStore) ClaimDueRunTimers(ctx context.Context, workflowID, runnerID string, now time.Time, limit int) ([]RunTimer, error) {
	if s == nil || s.store == nil || workflowID == "" || runnerID == "" {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if now.IsZero() {
		now = s.now()
	}
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	rows, err := s.listRunTimerRows(ctx, workflowID, "")
	if err != nil {
		return nil, err
	}
	claimedRows := []RunTimer{}
	for _, row := range rows {
		if limit > 0 && len(claimedRows) >= limit {
			break
		}
		if row.DueAt.IsZero() || row.DueAt.After(now) || !timerClaimable(row.Status, runnerID, now) {
			continue
		}
		claimed, err := s.claimRunTimer(ctx, row.ID, runnerID, RunTimerClaimTTL, now)
		if err != nil {
			return claimedRows, err
		}
		if claimed {
			row.Status = inboxClaim{runner: runnerID, claimedAt: now.Format(time.RFC3339Nano), expires: now.Add(RunTimerClaimTTL).Format(time.RFC3339Nano)}.value()
			claimedRows = append(claimedRows, *row)
		}
	}
	return claimedRows, nil
}

// ClaimRunTimer performs one compare-and-swap lease acquisition.
func (s *EntityInboxStore) ClaimRunTimer(ctx context.Context, timerID, runnerID string, ttl time.Duration, now time.Time) (bool, error) {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	return s.claimRunTimer(ctx, timerID, runnerID, ttl, now)
}

func (s *EntityInboxStore) claimRunTimer(ctx context.Context, timerID, runnerID string, ttl time.Duration, now time.Time) (bool, error) {
	if s == nil || s.store == nil || timerID == "" || runnerID == "" {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if now.IsZero() {
		now = s.now()
	}
	entity, err := s.store.EntityFindByID(ctx, timerID)
	if err != nil || entity == nil || entity.GetType() != noderunTimerEntityType {
		return false, err
	}
	status, err := entityInboxStatus(s.store, ctx, timerID, timerAttrStatus)
	if err != nil {
		return false, fmt.Errorf("failed to read run timer claim state: %w", err)
	}
	if !timerClaimable(status, runnerID, now) {
		return false, nil
	}
	claimed := inboxClaim{
		runner:    runnerID,
		claimedAt: now.Format(time.RFC3339Nano),
		expires:   now.Add(ttl).Format(time.RFC3339Nano),
	}.value()
	if status == claimed {
		return true, nil
	}
	ok, err := s.store.AttributeCompareAndSwap(ctx, timerID, timerAttrStatus, status, claimed)
	if err != nil {
		return false, fmt.Errorf("failed to claim run timer: %w", err)
	}
	return ok, nil
}

// ReleaseRunTimerClaim reopens a pending/claimed timer lease owned by runnerID.
func (s *EntityInboxStore) ReleaseRunTimerClaim(ctx context.Context, timerID, runnerID string) error {
	if s == nil || s.store == nil || timerID == "" || runnerID == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	status, err := entityInboxStatus(s.store, ctx, timerID, timerAttrStatus)
	if err != nil || status == "" {
		return err
	}
	claim, ok := parseInboxClaim(status)
	if !ok || claim.runner != runnerID {
		return nil
	}
	_, err = s.store.AttributeCompareAndSwap(ctx, timerID, timerAttrStatus, status, RunTimerStatusPending)
	return err
}

// cancelRunTimersOn deletes pending/claimed timer rows matching node/group/key.
// Materialized rows have already become ordinary inbox control rows and are
// intentionally not cancelled here.
func (s *EntityInboxStore) cancelRunTimersOn(st entitystore.StoreInterface, ctx context.Context, workflowID, nodeID, group, key string) (int, error) {
	entities, err := st.EntityListByAttribute(ctx, noderunTimerEntityType, timerAttrWorkflowID, workflowID)
	if err != nil {
		return 0, fmt.Errorf("run timer cancel list: %w", err)
	}
	count := 0
	for _, entity := range entities {
		attrs, err := inboxEntityAttributes(st, ctx, entity.ID())
		if err != nil {
			return count, err
		}
		if nodeID != "" && attrs[timerAttrNodeID] != nodeID {
			continue
		}
		if group != "" && attrs[timerAttrGroup] != group {
			continue
		}
		if key != "" && attrs[timerAttrKey] != key {
			continue
		}
		if _, materialized := timerMaterializedOwner(attrs[timerAttrStatus]); materialized {
			continue
		}
		if err := s.resolveRunTimerInstance(st, ctx, workflowID, attrs[timerAttrNodeID], runTimerPayloadInstanceIDFromRaw(attrs[timerAttrPayload]), "timer-cancelled"); err != nil {
			return count, err
		}
		deleted, err := st.EntityDelete(ctx, entity.ID())
		if err != nil {
			return count, fmt.Errorf("run timer cancel: %w", err)
		}
		if deleted {
			count++
		}
	}
	return count, nil
}

// CancelRunTimers cancels pending/claimed rows in the selected scope and
// returns how many rows were removed.
func (s *EntityInboxStore) CancelRunTimers(ctx context.Context, workflowID, nodeID, group, key string) (int, error) {
	if s == nil || s.store == nil {
		return 0, fmt.Errorf("run timer store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	count := 0
	err := s.store.Transaction(ctx, func(st entitystore.StoreInterface) error {
		var err error
		count, err = s.cancelRunTimersOn(st, ctx, workflowID, nodeID, group, key)
		return err
	})
	return count, err
}

// MaterializeRunTimer converts a claimed due timer into an ordinary durable
// inbox control row. The timer remains materialized rather than disappearing:
// after a crash or a write-set rollback the persisted control row is the
// authoritative retry state, so the timer row is never reactivated —
// reactivating it as well would create a duplicate fire.
func (s *EntityInboxStore) MaterializeRunTimer(ctx context.Context, timerID, runnerID string) (*RunInboxItem, error) {
	return s.materializeRunTimer(ctx, timerID, runnerID, false)
}

// ForceMaterializeRunTimer materializes a claimed timer before its due time;
// flush/operator-release use this path.
func (s *EntityInboxStore) ForceMaterializeRunTimer(ctx context.Context, timerID, runnerID string) (*RunInboxItem, error) {
	return s.materializeRunTimer(ctx, timerID, runnerID, true)
}

func (s *EntityInboxStore) materializeRunTimer(ctx context.Context, timerID, runnerID string, force bool) (*RunInboxItem, error) {
	if s == nil || s.store == nil {
		return nil, fmt.Errorf("run timer store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	// The database clock probes the pool, so read it before the transaction
	// claims the connection (single-connection SQLite otherwise deadlocks).
	now := s.now()
	var item *RunInboxItem
	err := s.store.Transaction(ctx, func(st entitystore.StoreInterface) error {
		entity, err := st.EntityFindByID(ctx, timerID)
		if err != nil {
			return err
		}
		if entity == nil || entity.GetType() != noderunTimerEntityType {
			return fmt.Errorf("run timer %q not found", timerID)
		}
		attrs, err := inboxEntityAttributes(st, ctx, timerID)
		if err != nil {
			return err
		}
		status := attrs[timerAttrStatus]
		claim, ok := parseInboxClaim(status)
		if !ok || claim.runner != runnerID {
			return fmt.Errorf("run timer %q is not claimed by runner %q", timerID, runnerID)
		}
		timer, err := runTimerFromAttrs(entity, attrs, true)
		if err != nil {
			return err
		}
		if !force {
			if timer.DueAt.IsZero() || timer.DueAt.After(now) {
				return fmt.Errorf("run timer %q is not due", timerID)
			}
		}
		payload := timer.Payload
		if payload.GetMetadata() == nil {
			payload.SetMetadata(map[string]interface{}{})
		}
		fireToken := entitystore.NewEntity().ID()
		metadata := payload.GetMetadata()
		metadata[TimerIDMetaKey] = timer.ID
		metadata[TimerKeyMetaKey] = timer.Key
		metadata[TimerGroupMetaKey] = timer.Group
		metadata[TimerActionMetaKey] = timer.Action
		metadata[TimerFireTokenMetaKey] = fireToken
		if timer.Port != "" {
			metadata[TimerPortMetaKey] = timer.Port
		}
		if len(timer.State) > 0 {
			stateCopy := make(map[string]interface{}, len(timer.State))
			for k, v := range timer.State {
				stateCopy[k] = v
			}
			metadata[TimerStateMetaKey] = stateCopy
		}
		delete(metadata, TimerHeldMetaKey)
		item = &RunInboxItem{
			WorkflowID: timer.WorkflowID,
			NodeID:     timer.NodeID,
			Payload:    payload,
			EnqueuedAt: time.Now().UTC(),
		}
		if err := s.saveInboxItemOn(st, ctx, item, false); err != nil {
			return fmt.Errorf("materialize run timer control row: %w", err)
		}
		materialized := timerMaterializedStatus(runnerID)
		swapped, err := st.AttributeCompareAndSwap(ctx, timerID, timerAttrStatus, status, materialized)
		if err != nil {
			return fmt.Errorf("mark run timer materialized: %w", err)
		}
		if !swapped {
			return fmt.Errorf("run timer %q changed concurrently", timerID)
		}
		if err := st.AttributeSetString(ctx, timerID, timerAttrFireToken, fireToken); err != nil {
			return fmt.Errorf("stamp run timer fire token: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// timerStagedAttr marks journal instances created by timer arming rather than
// by a consumed input — diagnostic provenance distinguishing synthesized
// branch continuations from held inputs in operator views.
const timerStagedAttr = "timer_staged"

// runTimerPayloadInstanceID extracts the traveller instance identity carried
// by a timer payload, falling back to the envelope ID for legacy payloads.
func runTimerPayloadInstanceID(msg MessageInterface) string {
	if msg == nil {
		return ""
	}
	if id := TravelInstanceID(msg); id != "" {
		return id
	}
	return msg.GetID()
}

// runTimerPayloadInstanceIDFromRaw decodes a serialized timer payload just
// far enough to recover its instance identity; malformed payloads yield "".
func runTimerPayloadInstanceIDFromRaw(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	msg, err := unmarshalRunInboxPayload(raw)
	if err != nil {
		return ""
	}
	return runTimerPayloadInstanceID(msg)
}

// stageRunTimerPayload journals a timer-armed payload as a timer-state
// instance located at the arming node. Payloads of consumed inputs already
// exist as journal instances and are left to the write-set outcome; this
// staging exists for payloads created purely inside the timer arm, such as
// trigger-node branch clones, which otherwise have no journal lifecycle.
// Only payloads carrying an explicit traveller identity are staged:
// synthetic internal control payloads (rate pacing windows) have none, so
// they are excluded rather than accumulating as parentless root instances
// in the operator DAG.
func (s *EntityInboxStore) stageRunTimerPayload(st entitystore.StoreInterface, ctx context.Context, timer *RunTimer) error {
	w := s.journalWriterFor(st)
	if w == nil || timer == nil || timer.Payload == nil {
		return nil
	}
	if synthetic, _ := timer.Payload.GetMetadata()[TimerSyntheticMetaKey].(bool); synthetic {
		return nil
	}
	instanceID := TravelInstanceID(timer.Payload)
	if instanceID == "" {
		return nil
	}
	existing, err := st.EntityFindByID(ctx, instanceID)
	if err != nil {
		return fmt.Errorf("run timer staging lookup: %w", err)
	}
	if existing != nil {
		return nil
	}
	parentID := TravelParentInstanceID(timer.Payload)
	if parentID == "" {
		parentID = ParentMsgID(timer.Payload)
	}
	rootID := instanceID
	if parentID != "" {
		resolved, err := w.instanceRoot(ctx, parentID)
		if err != nil {
			return err
		}
		if resolved != "" {
			rootID = resolved
		} else {
			parentID = ""
		}
	}
	parentHash, err := w.instanceHash(ctx, parentID)
	if err != nil {
		return err
	}
	hash, size, text, captured, err := w.payloadCapture(timer.Payload, parentHash)
	if err != nil {
		return err
	}
	nowText := formatPortableSQLTime(time.Now().UTC())
	inst := map[string]string{
		"workflow_id":        timer.WorkflowID,
		"root_id":            rootID,
		"parent_instance_id": parentID,
		"location_node_id":   timer.NodeID,
		"state":              instanceStateTimer,
		"payload_hash":       hash,
		"payload_size":       strconv.FormatInt(size, 10),
		"payload":            text,
		"claim_owner":        "",
		"claim_expires_at":   "",
		"created_at":         nowText,
		"updated_at":         nowText,
		timerStagedAttr:      "true",
	}
	if err := w.upsertInstance(ctx, inst, instanceID, captured); err != nil {
		return fmt.Errorf("run timer staging instance: %w", err)
	}
	if parentID != "" {
		if err := w.addEdge(ctx, parentID, instanceID, edgeTransform, timer.WorkflowID, nowText, 0); err != nil {
			return fmt.Errorf("run timer staging lineage edge: %w", err)
		}
	}
	if err := w.recordEvent(ctx, map[string]string{
		"instance_id": instanceID, "root_id": rootID, "workflow_id": timer.WorkflowID,
		"event_type": eventTimerHeld, "to_node_id": timer.NodeID,
		"payload_hash": hash, "payload_size": strconv.FormatInt(size, 10), "payload": text,
		"created_at": nowText,
	}); err != nil {
		return fmt.Errorf("run timer staging timer-held event: %w", err)
	}
	return nil
}

// resolveRunTimerInstance terminates the instance held inside an armed
// timer row when that row is cancelled or coalesced away: cancellation drops
// the message, so the traveller must not linger as live timer-held work.
// The state check is the guard — an instance still in timer state is held by
// exactly this row, while one that already moved on (fired, claimed or
// completed by the write-set lifecycle) is left untouched.
func (s *EntityInboxStore) resolveRunTimerInstance(st entitystore.StoreInterface, ctx context.Context, workflowID, nodeID, instanceID, reason string) error {
	if instanceID == "" {
		return nil
	}
	w := s.journalWriterFor(st)
	if w == nil {
		return nil
	}
	entity, err := st.EntityFindByID(ctx, instanceID)
	if err != nil {
		return err
	}
	if entity == nil {
		return nil
	}
	attrs, err := inboxEntityAttributes(st, ctx, instanceID)
	if err != nil {
		return err
	}
	if attrs["state"] != instanceStateTimer {
		return nil
	}
	root, err := w.instanceRoot(ctx, instanceID)
	if err != nil {
		return err
	}
	if root == "" {
		root = instanceID
	}
	nowText := formatPortableSQLTime(time.Now().UTC())
	if err := w.recordEvent(ctx, map[string]string{
		"instance_id": instanceID, "root_id": root, "workflow_id": workflowID,
		"event_type": eventTimerCancelled, "to_node_id": nodeID,
		"reason": reason, "created_at": nowText,
	}); err != nil {
		return fmt.Errorf("run timer cancelled event: %w", err)
	}
	return w.setInstanceState(ctx, instanceID, instanceStateCompleted, "", "", nowText)
}
