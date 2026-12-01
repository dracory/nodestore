package nodestore

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/dracory/entitystore"
)

// Run-location operator seam (Phase 3): the same vocabulary operates on the
// authoritative queue row whether it is a legacy inbox entity or a traveller
// journal instance. The store owns the atomic durable transition; the runner
// owns live-memory reconciliation and any delivery that follows a release,
// retry, or move.

const (
	RunLocationKindInbox     = "inbox"
	RunLocationKindTraveller = "traveller"
	RunLocationKindTimer     = "timer"
)

const (
	RunLocationOperationHold    = "hold"
	RunLocationOperationRelease = "release"
	RunLocationOperationRetry   = "retry"
	RunLocationOperationDelete  = "delete"
	RunLocationOperationMove    = "move"
)

const (
	inboxStatusHeld = "held"
)

// Additional lifecycle vocabulary written by operator actions. They are
// deliberately distinct from traversal claim/release events.
const (
	instanceStateDeleted = "deleted"

	eventHeld    = "held"
	eventRetried = "retried"
	eventDeleted = "deleted"
	eventMoved   = "moved"
	edgeOperator = "operator-move"
)

// RunLocationView is the operator-facing projection of one durable queue
// location. Payload text is intentionally absent.
type RunLocationView struct {
	ID              string   `json:"id"`
	WorkflowID      string   `json:"workflow_id"`
	NodeID          string   `json:"node_id"`
	Kind            string   `json:"kind"`
	State           string   `json:"state"`
	Status          string   `json:"status"`
	Sequence        int64    `json:"sequence"`
	EnqueuedAt      string   `json:"enqueued_at"`
	ClaimOwner      string   `json:"claim_owner"`
	ClaimExpiresAt  string   `json:"claim_expires_at"`
	PayloadHash     string   `json:"payload_hash"`
	PayloadSize     int64    `json:"payload_size"`
	Held            bool     `json:"held"`
	EligibleActions []string `json:"eligible_actions"`
	UpdatedAt       string   `json:"updated_at"`
	DueAt           string   `json:"due_at,omitempty"`
	Action          string   `json:"action,omitempty"`
	TimerKey        string   `json:"timer_key,omitempty"`
	TimerGroup      string   `json:"timer_group,omitempty"`
}

// RunLocationOperationRequest is one operator mutation. ItemID is the durable
// row identity (legacy inbox entity ID or traveller instance ID).
type RunLocationOperationRequest struct {
	WorkflowID   string `json:"workflow_id"`
	ItemID       string `json:"item_id"`
	Operation    string `json:"operation"`
	TargetNodeID string `json:"target_node_id,omitempty"`
	Operator     string `json:"operator,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

// runLocationEntity is the internal row materialization used by both the
// read projection and the atomic operation. Payload is included so runners can
// adopt/release the row without ever exposing it through API views.
type runLocationEntity struct {
	View    RunLocationView
	Attrs   map[string]string
	Payload MessageInterface
	Raw     string
}

func locationStatus(kind string, attrs map[string]string) string {
	if kind == journalInstanceEntityType {
		return attrs[travellerAttrQueueStatus]
	}
	if kind == noderunTimerEntityType {
		return attrs[timerAttrStatus]
	}
	return attrs[inboxAttrStatus]
}

func locationNode(kind string, attrs map[string]string) string {
	if kind == journalInstanceEntityType {
		return attrs["location_node_id"]
	}
	if kind == noderunTimerEntityType {
		return attrs[timerAttrNodeID]
	}
	return attrs[inboxAttrNodeID]
}

func locationSequence(kind string, attrs map[string]string) int64 {
	key := inboxAttrSeqMs
	if kind == journalInstanceEntityType {
		key = travellerAttrQueueSequence
	}
	if kind == noderunTimerEntityType {
		key = timerAttrSequence
	}
	seq, _ := strconv.ParseInt(attrs[key], 10, 64)
	return seq
}

func locationEnqueuedAt(kind string, attrs map[string]string, entity entitystore.EntityInterface) string {
	if kind == journalInstanceEntityType {
		if at := attrs[travellerAttrQueueEnqueuedAt]; at != "" {
			return at
		}
	}
	return entity.GetCreatedAt()
}

func locationPayloadRaw(kind string, attrs map[string]string) string {
	if kind == journalInstanceEntityType {
		return attrs[travellerAttrQueuePayload]
	}
	if kind == noderunTimerEntityType {
		return attrs[timerAttrPayload]
	}
	return attrs[inboxAttrPayload]
}

func locationEligibleActions(view RunLocationView) []string {
	actions := []string{}
	if view.Kind == RunLocationKindTimer {
		if view.State != instanceStateTimer {
			return actions
		}
		if _, materialized := timerMaterializedOwner(view.Status); materialized {
			return actions
		}
		return []string{RunLocationOperationRelease, RunLocationOperationDelete}
	}
	switch {
	case view.State == instanceStateDeleted:
	case view.State == instanceStateFailed:
		actions = append(actions, RunLocationOperationRetry, RunLocationOperationDelete, RunLocationOperationMove)
	case view.Status == inboxStatusHeld:
		actions = append(actions, RunLocationOperationRelease, RunLocationOperationDelete, RunLocationOperationMove)
	case view.State == instanceStateQueued || view.State == instanceStateClaimed:
		actions = append(actions, RunLocationOperationHold, RunLocationOperationDelete, RunLocationOperationMove)
	case view.State == instanceStateParked:
		actions = append(actions, RunLocationOperationDelete)
	}
	return actions
}

func runLocationViewFromAttrs(entity entitystore.EntityInterface, kind string, attrs map[string]string) (RunLocationView, error) {
	state := attrs["state"]
	if kind == noderunInboxEntityType {
		state = instanceStateQueued
	}
	if kind == noderunTimerEntityType {
		state = instanceStateTimer
	}
	size, err := journalInt64(attrs["payload_size"])
	if err != nil {
		return RunLocationView{}, err
	}
	status := locationStatus(kind, attrs)
	view := RunLocationView{
		ID:             entity.ID(),
		WorkflowID:     attrs["workflow_id"],
		NodeID:         locationNode(kind, attrs),
		Kind:           kind,
		State:          state,
		Status:         status,
		Sequence:       locationSequence(kind, attrs),
		EnqueuedAt:     locationEnqueuedAt(kind, attrs, entity),
		PayloadHash:    attrs["payload_hash"],
		PayloadSize:    size,
		ClaimOwner:     attrs["claim_owner"],
		ClaimExpiresAt: attrs["claim_expires_at"],
		Held:           status == inboxStatusHeld,
		UpdatedAt:      attrs["updated_at"],
	}
	if kind == noderunInboxEntityType {
		view.Kind = RunLocationKindInbox
	} else if kind == noderunTimerEntityType {
		view.Kind = RunLocationKindTimer
		view.DueAt = attrs[timerAttrDueAt]
		view.Action = attrs[timerAttrAction]
		view.TimerKey = attrs[timerAttrKey]
		view.TimerGroup = attrs[timerAttrGroup]
		if claim, ok := parseInboxClaim(status); ok {
			view.ClaimOwner = claim.runner
			view.ClaimExpiresAt = claim.expires
		}
	} else {
		view.Kind = RunLocationKindTraveller
	}
	if view.UpdatedAt == "" {
		view.UpdatedAt = entity.GetUpdatedAt()
	}
	view.EligibleActions = locationEligibleActions(view)
	return view, nil
}

func (s *EntityInboxStore) runLocationEntityByID(ctx context.Context, st entitystore.StoreInterface, workflowID, itemID string) (*runLocationEntity, error) {
	entity, err := st.EntityFindByID(ctx, itemID)
	if err != nil || entity == nil {
		return nil, err
	}
	kind := entity.GetType()
	if kind != noderunInboxEntityType && kind != journalInstanceEntityType && kind != noderunTimerEntityType {
		return nil, nil
	}
	attrs, err := inboxEntityAttributes(st, ctx, itemID)
	if err != nil {
		return nil, err
	}
	if attrs["workflow_id"] != workflowID {
		return nil, nil
	}
	view, err := runLocationViewFromAttrs(entity, kind, attrs)
	if err != nil {
		return nil, err
	}
	raw := locationPayloadRaw(kind, attrs)
	var payload MessageInterface
	if raw != "" {
		payload, err = unmarshalRunInboxPayload(raw)
		if err != nil {
			return nil, fmt.Errorf("run location payload decode: %w", err)
		}
	}
	return &runLocationEntity{View: view, Attrs: attrs, Payload: payload, Raw: raw}, nil
}

// RunLocation returns one authoritative queue location, or nil when the ID is
// missing, foreign-workflow, or not a queue row.
func (s *EntityInboxStore) RunLocation(ctx context.Context, workflowID, itemID string) (*RunLocationView, error) {
	if s == nil || s.store == nil || workflowID == "" || itemID == "" {
		return nil, nil
	}
	loc, err := s.runLocationEntityByID(ctx, s.store, workflowID, itemID)
	if err != nil || loc == nil {
		return nil, err
	}
	return &loc.View, nil
}

// RunLocationItem returns the same location plus the stored delivery envelope.
// It is for runner/engine use; nodeadmin API responses must expose only the
// view projection.
func (s *EntityInboxStore) RunLocationItem(ctx context.Context, workflowID, itemID string) (*RunLocationView, *RunInboxItem, error) {
	if s == nil || s.store == nil || workflowID == "" || itemID == "" {
		return nil, nil, nil
	}
	loc, err := s.runLocationEntityByID(ctx, s.store, workflowID, itemID)
	if err != nil || loc == nil {
		return nil, nil, err
	}
	item := &RunInboxItem{
		ID:         loc.View.ID,
		WorkflowID: loc.View.WorkflowID,
		NodeID:     loc.View.NodeID,
		Sequence:   loc.View.Sequence,
		Payload:    loc.Payload,
	}
	if at, ok := parsePortableSQLTime(loc.View.EnqueuedAt); ok {
		item.EnqueuedAt = at
	}
	return &loc.View, item, nil
}

// RunLocations lists active, held, failed, and parked durable locations for a
// workflow in FIFO order. Terminal completed/deleted history remains available
// through the journal read model rather than this operator queue projection.
func (s *EntityInboxStore) RunLocations(ctx context.Context, workflowID string) ([]RunLocationView, error) {
	out := []RunLocationView{}
	if s == nil || s.store == nil || workflowID == "" {
		return out, nil
	}
	for _, entityType := range []string{noderunInboxEntityType, journalInstanceEntityType, noderunTimerEntityType} {
		entities, err := s.store.EntityListByAttribute(ctx, entityType, "workflow_id", workflowID)
		if err != nil {
			return nil, fmt.Errorf("run location list %s: %w", entityType, err)
		}
		if entityType == journalInstanceEntityType && !s.travellerExecution.Load() {
			continue
		}
		for _, entity := range entities {
			attrs, err := inboxEntityAttributes(s.store, ctx, entity.ID())
			if err != nil {
				return nil, err
			}
			view, err := runLocationViewFromAttrs(entity, entityType, attrs)
			if err != nil {
				return nil, err
			}
			if entityType == journalInstanceEntityType {
				if view.Status == "" && view.State != instanceStateFailed && view.State != instanceStateParked {
					continue
				}
				if view.State == instanceStateDeleted || view.State == instanceStateCompleted {
					continue
				}
			}
			if entityType == noderunTimerEntityType {
				if _, materialized := timerMaterializedOwner(view.Status); materialized {
					continue
				}
			}
			out = append(out, view)
		}
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && (out[j-1].Sequence > out[j].Sequence || (out[j-1].Sequence == out[j].Sequence && out[j-1].ID > out[j].ID)); j-- {
			out[j-1], out[j] = out[j], out[j-1]
		}
	}
	return out, nil
}

func (s *EntityInboxStore) recordRunLocationEvent(ctx context.Context, st entitystore.StoreInterface, loc RunLocationView, req RunLocationOperationRequest, eventType string, at string) error {
	root := loc.ID
	if loc.Kind == RunLocationKindTraveller {
		if v, _, err := st.AttributeGetString(ctx, loc.ID, "root_id"); err == nil && v != "" {
			root = v
		}
	}
	_, err := st.EntityCreateWithTypeAndAttributes(ctx, journalEventEntityType, map[string]string{
		"instance_id":  loc.ID,
		"root_id":      root,
		"workflow_id":  loc.WorkflowID,
		"event_type":   eventType,
		"from_node_id": loc.NodeID,
		"to_node_id":   firstNonEmpty(req.TargetNodeID, loc.NodeID),
		"runner_id":    req.Operator,
		"operator":     req.Operator,
		"reason":       req.Reason,
		"created_at":   at,
	})
	return err
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func (s *EntityInboxStore) setLegacyLocationAttrs(ctx context.Context, st entitystore.StoreInterface, id string, attrs map[string]string) error {
	return st.AttributesSet(ctx, id, attrs)
}

func (s *EntityInboxStore) setTravellerLocationAttrs(ctx context.Context, st entitystore.StoreInterface, id string, attrs map[string]string) error {
	if entity, err := st.EntityFindByID(ctx, id); err != nil {
		return err
	} else if entity != nil {
		if at := attrs["updated_at"]; at != "" {
			if err := st.EntityUpdate(ctx, entity.SetUpdatedAt(at)); err != nil {
				return err
			}
		}
	}
	return st.AttributesSet(ctx, id, attrs)
}

func (s *EntityInboxStore) applyRunLocationLocked(ctx context.Context, req RunLocationOperationRequest) (*RunLocationView, error) {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	// The database clock probes the pool, so it must be read before the
	// transaction claims the connection — a probe inside the tx deadlocks
	// on single-connection SQLite pools (and hazards connection pinning
	// on larger pools). at/newSeq are stable enough taken a millisecond
	// earlier: they stamp attrs, not ordering decisions.
	at := formatPortableSQLTime(s.now())
	newSeq := strconv.FormatInt(s.pacedEnqueueMs(), 10)
	var result *RunLocationView
	err := s.store.Transaction(ctx, func(st entitystore.StoreInterface) error {
		loc, err := s.runLocationEntityByID(ctx, st, req.WorkflowID, req.ItemID)
		if err != nil {
			return err
		}
		if loc == nil {
			return fmt.Errorf("run location not found")
		}
		view := loc.View
		// Operations target only the authoritative active queue states.
		// Terminal history (completed/deleted traveller instances, parked
		// state beyond its eligible set, or a legacy row in a state that
		// admits nothing) is the journal read model — mutating it would
		// rewrite operator-visible history instead of moving live work.
		eligible := false
		for _, action := range locationEligibleActions(view) {
			if action == req.Operation {
				eligible = true
				break
			}
		}
		if !eligible {
			return fmt.Errorf("location %s (state %q status %q) does not allow operation %q",
				view.ID, view.State, view.Status, req.Operation)
		}
		statusAttr := inboxAttrStatus
		if view.Kind == RunLocationKindTraveller {
			statusAttr = travellerAttrQueueStatus
		}
		setStatus := func(from, to string) error {
			ok, err := st.AttributeCompareAndSwap(ctx, view.ID, statusAttr, from, to)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("run location changed concurrently")
			}
			return nil
		}
		record := func(eventType string) error {
			if err := s.recordRunLocationEvent(ctx, st, view, req, eventType, at); err != nil {
				return fmt.Errorf("operator lifecycle event: %w", err)
			}
			return nil
		}

		if view.Kind == RunLocationKindTimer {
			switch req.Operation {
			case RunLocationOperationRelease:
				if err := st.AttributesSet(ctx, view.ID, map[string]string{
					timerAttrStatus:    RunTimerStatusPending,
					timerAttrDueAt:     time.Now().UTC().Format(time.RFC3339Nano),
					timerAttrUpdatedAt: at,
				}); err != nil {
					return err
				}
				if err := record(eventReleased); err != nil {
					return err
				}
			case RunLocationOperationDelete:
				// Operator delete drops the parked message with the row, so the
				// held instance must be terminally resolved here just as reset
				// and coalescing cancellation do — otherwise it lingers as
				// phantom timer-held work with no row behind it.
				timerAttrs, err := inboxEntityAttributes(st, ctx, view.ID)
				if err != nil {
					return err
				}
				if err := s.resolveRunTimerInstance(st, ctx, req.WorkflowID, view.NodeID, runTimerPayloadInstanceIDFromRaw(timerAttrs[timerAttrPayload]), "timer-cancelled"); err != nil {
					return err
				}
				if _, err := st.EntityDelete(ctx, view.ID); err != nil {
					return err
				}
				if err := record(eventDeleted); err != nil {
					return err
				}
				view.State, view.Status = instanceStateDeleted, ""
			default:
				return fmt.Errorf("run timer location does not allow operation %q", req.Operation)
			}
			updated, err := s.runLocationEntityByID(ctx, st, req.WorkflowID, req.ItemID)
			if err != nil {
				return err
			}
			if updated != nil {
				result = &updated.View
			} else if req.Operation == RunLocationOperationDelete {
				result = &view
			}
			return nil
		}

		switch req.Operation {
		case RunLocationOperationHold:
			if view.Status != inboxStatusPending {
				if _, claimed := parseInboxClaim(view.Status); !claimed {
					return fmt.Errorf("location %s cannot be held from status %q", view.ID, view.Status)
				}
			}
			if err := setStatus(view.Status, inboxStatusHeld); err != nil {
				return err
			}
			if view.Kind == RunLocationKindTraveller {
				if err := s.setTravellerLocationAttrs(ctx, st, view.ID, map[string]string{"claim_owner": req.Operator, "claim_expires_at": "", "updated_at": at}); err != nil {
					return err
				}
			}
			if err := record(eventHeld); err != nil {
				return err
			}
			view.Status, view.Held, view.ClaimOwner = inboxStatusHeld, true, req.Operator

		case RunLocationOperationRelease:
			if view.Status != inboxStatusHeld {
				return fmt.Errorf("location %s is not held", view.ID)
			}
			if err := setStatus(view.Status, inboxStatusPending); err != nil {
				return err
			}
			if view.Kind == RunLocationKindTraveller {
				if err := s.setTravellerLocationAttrs(ctx, st, view.ID, map[string]string{"state": instanceStateQueued, "claim_owner": "", "claim_expires_at": "", "updated_at": at}); err != nil {
					return err
				}
			}
			if err := record(eventReleased); err != nil {
				return err
			}
			view.Status, view.Held, view.ClaimOwner = inboxStatusPending, false, ""

		case RunLocationOperationRetry:
			if view.Kind == RunLocationKindTraveller && view.State == instanceStateFailed {
				if loc.Raw == "" {
					return fmt.Errorf("failed traveller %s has no delivery envelope to retry", view.ID)
				}
				ok, err := st.AttributeCompareAndSwap(ctx, view.ID, "state", view.State, instanceStateQueued)
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("run location changed concurrently")
				}
				if err := s.setTravellerLocationAttrs(ctx, st, view.ID, map[string]string{
					travellerAttrQueueStatus:     inboxStatusPending,
					travellerAttrQueueSequence:   newSeq,
					travellerAttrQueueEnqueuedAt: at,
					travellerAttrClaimNode:       "",
					"claim_owner":                "",
					"claim_expires_at":           "",
					"updated_at":                 at,
				}); err != nil {
					return err
				}
				view.State, view.Status = instanceStateQueued, inboxStatusPending
			} else if view.Status == inboxStatusHeld {
				if err := setStatus(view.Status, inboxStatusPending); err != nil {
					return err
				}
				view.Status = inboxStatusPending
			} else if view.Status != inboxStatusPending {
				return fmt.Errorf("location %s cannot be retried from status %q", view.ID, view.Status)
			}
			seq, _ := strconv.ParseInt(newSeq, 10, 64)
			view.Sequence = seq
			if err := record(eventRetried); err != nil {
				return err
			}

		case RunLocationOperationDelete:
			if view.Kind == RunLocationKindInbox {
				if _, err := st.EntityDelete(ctx, view.ID); err != nil {
					return err
				}
			} else {
				ok, err := st.AttributeCompareAndSwap(ctx, view.ID, "state", view.State, instanceStateDeleted)
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("run location changed concurrently")
				}
				if err := s.setTravellerLocationAttrs(ctx, st, view.ID, map[string]string{
					travellerAttrQueueStatus:     "",
					travellerAttrQueuePayload:    "",
					travellerAttrQueueSequence:   "",
					travellerAttrQueueEnqueuedAt: "",
					travellerAttrClaimNode:       "",
					"claim_owner":                "",
					"claim_expires_at":           "",
					"updated_at":                 at,
				}); err != nil {
					return err
				}
			}
			if err := record(eventDeleted); err != nil {
				return err
			}
			view.State, view.Status = instanceStateDeleted, ""

		case RunLocationOperationMove:
			if req.TargetNodeID == "" {
				return fmt.Errorf("target_node_id is required for move")
			}
			if view.Kind == RunLocationKindTraveller && view.State == instanceStateFailed {
				if loc.Raw == "" {
					return fmt.Errorf("failed traveller %s has no delivery envelope to move", view.ID)
				}
				ok, err := st.AttributeCompareAndSwap(ctx, view.ID, "state", view.State, instanceStateQueued)
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("run location changed concurrently")
				}
			} else if view.Status != inboxStatusHeld {
				if view.Status != inboxStatusPending {
					if _, claimed := parseInboxClaim(view.Status); !claimed {
						return fmt.Errorf("location %s cannot move from status %q", view.ID, view.Status)
					}
				}
				if err := setStatus(view.Status, inboxStatusHeld); err != nil {
					return err
				}
			}
			if view.Kind == RunLocationKindInbox {
				if err := s.setLegacyLocationAttrs(ctx, st, view.ID, map[string]string{
					inboxAttrNodeID: req.TargetNodeID,
					inboxAttrStatus: inboxStatusPending,
					inboxAttrSeqMs:  newSeq,
				}); err != nil {
					return err
				}
			} else {
				if err := s.setTravellerLocationAttrs(ctx, st, view.ID, map[string]string{
					"location_node_id":           req.TargetNodeID,
					"state":                      instanceStateQueued,
					travellerAttrQueueStatus:     inboxStatusPending,
					travellerAttrQueueSequence:   newSeq,
					travellerAttrQueueEnqueuedAt: at,
					travellerAttrClaimNode:       "",
					"claim_owner":                "",
					"claim_expires_at":           "",
					"updated_at":                 at,
				}); err != nil {
					return err
				}
				if _, err := st.EntityCreateWithTypeAndAttributes(ctx, journalEdgeEntityType, map[string]string{
					"parent_instance_id": view.ID,
					"child_instance_id":  view.ID,
					"edge_type":          edgeOperator,
					"ordinal":            "0",
					"workflow_id":        view.WorkflowID,
					"created_at":         at,
				}); err != nil {
					return fmt.Errorf("operator move lineage edge: %w", err)
				}
			}
			if err := record(eventMoved); err != nil {
				return err
			}
			view.NodeID, view.State, view.Status = req.TargetNodeID, instanceStateQueued, inboxStatusPending

		default:
			return fmt.Errorf("unknown run location operation %q", req.Operation)
		}

		// Re-read inside the transaction so the returned projection is the
		// committed shape and includes normalized fields/eligible actions.
		updated, err := s.runLocationEntityByID(ctx, st, req.WorkflowID, req.ItemID)
		if err != nil {
			return err
		}
		if updated != nil {
			result = &updated.View
		} else if req.Operation == RunLocationOperationDelete && view.Kind == RunLocationKindInbox {
			result = &view
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if result != nil {
		result.EligibleActions = locationEligibleActions(*result)
	}
	return result, nil
}

// ApplyRunLocationOperation performs one atomic operator transition.
func (s *EntityInboxStore) ApplyRunLocationOperation(ctx context.Context, req RunLocationOperationRequest) (*RunLocationView, error) {
	if s == nil || s.store == nil {
		return nil, fmt.Errorf("run location store unavailable")
	}
	if req.WorkflowID == "" || req.ItemID == "" {
		return nil, fmt.Errorf("workflow_id and item_id are required")
	}
	if req.Operator == "" {
		req.Operator = "operator"
	}
	return s.applyRunLocationLocked(ctx, req)
}
