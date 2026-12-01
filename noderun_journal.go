package nodestore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/dracory/entitystore"
)

// Entitystore port of the Phase-1 traveller journal (task
// 2026_11_29_store_ownership_move). The three journal tables become
// entity types; every former column is an attribute. Instance entities
// reuse the envelope ID as their entity ID — a travelling instance
// keeps one identity across every hop, exactly as the table design did.
//
//   - noderun_journal_instance — current state per travelling instance
//   - noderun_journal_event    — append-only hop/lifecycle history
//   - noderun_journal_edge     — many-to-many ancestry (fan-out copies,
//     transforms, join inputs, synthesized roots)

const (
	journalInstanceEntityType = "noderun_journal_instance"
	journalEventEntityType    = "noderun_journal_event"
	journalEdgeEntityType     = "noderun_journal_edge"
)

// Instance states recorded on journal instance entities.
const (
	instanceStateQueued    = "queued"
	instanceStateClaimed   = "claimed"
	instanceStateParked    = "parked"
	instanceStateCompleted = "completed"
	instanceStateFailed    = "failed"
	instanceStateTimer     = "timer"
)

// Travel event types.
const (
	eventCreated        = "created"
	eventArrived        = "arrived"
	eventClaimed        = "claimed"
	eventDeparted       = "departed"
	eventReleased       = "released"
	eventCompleted      = "completed"
	eventFailed         = "failed"
	eventTimerHeld      = "timer-held"
	eventTimerFired     = "timer-fired"
	eventTimerCancelled = "timer-cancelled"
)

// Authoritative traveller-queue attributes live on the same journal-instance
// entity that represents the traveller's current location. queue_payload is
// intentionally separate from the inspectable payload attribute so the
// configured payload-capture tier cannot remove the delivery envelope.
const (
	travellerAttrQueueStatus     = "queue_status"
	travellerAttrQueuePayload    = "queue_payload"
	travellerAttrQueueSequence   = "queue_seq_ms"
	travellerAttrQueueEnqueuedAt = "queue_enqueued_at"
	// travellerAttrClaimNode stamps the node a traveller row was claimed
	// at, so the ack can tell "consumed in place" from "relocated under a
	// preserved claim" (transform continuation).
	travellerAttrClaimNode = "queue_claim_node"
)

// Lineage edge types — exported because the engine's identity-rule
// table emits the same values.
const (
	EdgeCopy        = "copy"
	EdgeTransform   = "transform"
	EdgeJoinInput   = "join-input"
	EdgeSynthesized = "synthesized"

	edgeCopy        = EdgeCopy
	edgeTransform   = EdgeTransform
	edgeJoinInput   = EdgeJoinInput
	edgeSynthesized = EdgeSynthesized
)

// Journal event granularity tiers (GOD ruling: hop + claim/release
// lifecycle, configurable). "lifecycle" is the default.
const (
	JournalEventMinimal   = "minimal"
	JournalEventLifecycle = "lifecycle"
	JournalEventVerbose   = "verbose"
)

// Journal payload capture tiers (GOD ruling: payload-on-change,
// configurable). "on-change" is the default.
const (
	JournalPayloadHash     = "hash"
	JournalPayloadOnChange = "on-change"
	JournalPayloadFull     = "full"
)

// JournalOptions controls the observability journal. Enabled is the
// explicit enable/disable flag. Retention bounds history: SweepJournal
// deletes entities older than the window; DefaultJournalRetention
// applies whenever Retention <= 0.
type JournalOptions struct {
	Enabled     bool
	EventTier   string
	PayloadTier string
	Retention   time.Duration
}

// DefaultJournalRetention is the documented default retention window.
const DefaultJournalRetention = 30 * 24 * time.Hour

func (o JournalOptions) normalized() JournalOptions {
	return o.Normalized()
}

// Normalized returns the options with defaults applied.
func (o JournalOptions) Normalized() JournalOptions {
	if o.EventTier == "" {
		o.EventTier = JournalEventLifecycle
	}
	if o.PayloadTier == "" {
		o.PayloadTier = JournalPayloadOnChange
	}
	if o.Retention <= 0 {
		o.Retention = DefaultJournalRetention
	}
	return o
}

// eventEnabled reports whether eventType is written at the tier.
func (o JournalOptions) eventEnabled(eventType string) bool {
	switch o.EventTier {
	case JournalEventVerbose:
		return true
	case JournalEventLifecycle:
		switch eventType {
		case eventClaimed, eventReleased:
			return true
		case eventCreated:
			return false
		}
		return true
	default: // minimal
		switch eventType {
		case eventArrived, eventDeparted, eventCompleted, eventFailed:
			return true
		}
		return false
	}
}

// Traveller identity metadata is engine-owned. The payload envelope ID remains
// unique per edge clone; these keys carry the journal's logical instance IDs
// through the same payload so persistence and fan-out do not change delivery
// semantics.
const (
	TravelInstanceMetaKey       = "travellerInstanceId"
	TravelParentInstanceMetaKey = "travellerParentInstanceId"
)

// TravelInstanceID returns the logical traveller instance ID stamped by the
// engine. Older payloads have no stamp; callers may fall back to the envelope
// ID for compatibility with pre-journal rows.
func TravelInstanceID(p MessageInterface) string {
	if p == nil || p.GetMetadata() == nil {
		return ""
	}
	s, _ := p.GetMetadata()[TravelInstanceMetaKey].(string)
	return s
}

// SetTravelInstanceID stamps the logical traveller instance ID on a payload.
func SetTravelInstanceID(p MessageInterface, id string) {
	if p == nil {
		return
	}
	if p.GetMetadata() == nil {
		p.SetMetadata(map[string]interface{}{})
	}
	p.GetMetadata()[TravelInstanceMetaKey] = id
}

// TravelParentInstanceID returns the primary logical parent used to inherit a
// child's root. Additional join parents are represented by lineage edges.
func TravelParentInstanceID(p MessageInterface) string {
	if p == nil || p.GetMetadata() == nil {
		return ""
	}
	s, _ := p.GetMetadata()[TravelParentInstanceMetaKey].(string)
	return s
}

// SetTravelParentInstanceID stamps the child's primary logical parent.
func SetTravelParentInstanceID(p MessageInterface, id string) {
	if p == nil {
		return
	}
	if p.GetMetadata() == nil {
		p.SetMetadata(map[string]interface{}{})
	}
	p.GetMetadata()[TravelParentInstanceMetaKey] = id
}

// JournalEmitted is one downstream child offered during a slice.
type JournalEmitted struct {
	ToNodeID   string
	Port       string
	InstanceID string // clone envelope ID
	ParentID   string // metadata.parentMsgId
	Payload    MessageInterface
}

// JournalSlice carries the dispatch facts of one processed slice: the
// consumed input, every emitted downstream child, the slice outcome and
// any parked (join) inputs the emitted children inherit from.
type JournalSlice struct {
	WorkflowID   string
	NodeID       string
	RunnerID     string
	InstanceID   string // consumed input instance (logical traveller ID)
	InputClaimed bool
	Emitted      []JournalEmitted
	Parked       []string
	InputParked  bool
	// InputHeld marks queue/checkpoint staging: the consumed traveller stays
	// queued at the same node for that node's dedicated drainer instead of
	// being completed by the generic traversal.
	InputHeld bool
	// InputTimer marks timer staging: the consumed traveller is held by a
	// durable timer row instead of being completed by the generic traversal.
	InputTimer bool
	// TimerFired marks execution of a materialized timer control row.
	TimerFired bool
	Err        string
}

// entityJournalWriter issues journal entity writes through one store
// handle — the pool for autocommit writes or the bound tx store inside
// a write-set, so journal rows share the slice's atomicity. In traveller
// execution mode the same entities also carry the authoritative queue
// fields, so instance transitions must run even when event capture is off.
type entityJournalWriter struct {
	st        entitystore.StoreInterface
	opts      JournalOptions
	traveller bool
}

// ParentMsgID extracts the producing instance's envelope ID from a
// payload's lineage metadata (stamped by the payload clone helper on
// every fan-out copy).
func ParentMsgID(p MessageInterface) string {
	if p == nil || p.GetMetadata() == nil {
		return ""
	}
	s, _ := p.GetMetadata()["parentMsgId"].(string)
	return s
}

// payloadCapture returns the hash, serialized size, tier-selected payload
// text, and whether the tier captured text for this arrival.
func (w entityJournalWriter) payloadCapture(msg MessageInterface, parentHash string) (hash string, size int64, text string, captured bool, err error) {
	if msg == nil {
		return "", 0, "", false, nil
	}
	var raw string
	if msg.GetPayload() != nil {
		encoded, merr := MarshalPayloadJSON(msg.GetPayload())
		if merr != nil {
			return "", 0, "", false, merr
		}
		raw = string(encoded)
	}
	sum := sha256.Sum256([]byte(raw))
	hash = hex.EncodeToString(sum[:])
	size = int64(len(raw))
	switch w.opts.PayloadTier {
	case JournalPayloadFull:
		text = raw
		captured = true
	case JournalPayloadOnChange:
		if parentHash == "" || parentHash != hash {
			text = raw
			captured = true
		}
	}
	return hash, size, text, captured, nil
}

// instanceHash reads the stored payload hash of an instance entity.
func (w entityJournalWriter) instanceHash(ctx context.Context, id string) (string, error) {
	if id == "" {
		return "", nil
	}
	entity, err := w.st.EntityFindByID(ctx, id)
	if err != nil || entity == nil || entity.GetType() != journalInstanceEntityType {
		return "", err
	}
	v, _, err := w.st.AttributeGetString(ctx, id, "payload_hash")
	return v, err
}

// instanceRoot reads an instance's root id so children inherit it.
func (w entityJournalWriter) instanceRoot(ctx context.Context, id string) (string, error) {
	if id == "" {
		return "", nil
	}
	entity, err := w.st.EntityFindByID(ctx, id)
	if err != nil || entity == nil || entity.GetType() != journalInstanceEntityType {
		return "", err
	}
	root, _, err := w.st.AttributeGetString(ctx, id, "root_id")
	if err != nil {
		return "", err
	}
	if root == "" {
		return id, nil
	}
	return root, nil
}

// upsertInstance refreshes the mutable attributes of an existing
// instance entity or creates it when absent. The entity ID is the logical
// traveller-instance ID, which may remain stable across unique delivery
// envelope clones.
func (w entityJournalWriter) upsertInstance(ctx context.Context, inst map[string]string, instanceID string, payloadCaptured bool) error {
	entity, err := w.st.EntityFindByID(ctx, instanceID)
	if err != nil {
		return err
	}
	if entity != nil && entity.GetType() == journalInstanceEntityType {
		if w.traveller {
			// A one-to-one hop relocates the same traveller while its claim is
			// still owned by the active slice. Preserve the packed claim until
			// the write-set ack converts it back to pending at the new location.
			// A re-stage at the SAME node is different: the queue/checkpoint
			// node's own drainer owns the row now, so the consumed claim is
			// released back to pending and the claim provenance cleared.
			if queueStatus, _, err := w.st.AttributeGetString(ctx, instanceID, travellerAttrQueueStatus); err != nil {
				return err
			} else if _, claimed := parseInboxClaim(queueStatus); claimed {
				if oldLocation, _, locErr := w.st.AttributeGetString(ctx, instanceID, "location_node_id"); locErr != nil {
					return locErr
				} else if oldLocation != inst["location_node_id"] {
					inst[travellerAttrQueueStatus] = queueStatus
				} else {
					inst[travellerAttrClaimNode] = ""
				}
			}
		}
		mutable := map[string]string{
			"location_node_id": inst["location_node_id"],
			"state":            inst["state"],
			"payload_hash":     inst["payload_hash"],
			"payload_size":     inst["payload_size"],
			"claim_owner":      inst["claim_owner"],
			"claim_expires_at": inst["claim_expires_at"],
			"updated_at":       inst["updated_at"],
		}
		for _, key := range []string{travellerAttrQueueStatus, travellerAttrQueuePayload, travellerAttrQueueSequence, travellerAttrQueueEnqueuedAt, travellerAttrClaimNode} {
			if _, ok := inst[key]; ok {
				mutable[key] = inst[key]
			}
		}
		if w.opts.PayloadTier == JournalPayloadHash {
			mutable["payload"] = ""
		} else if payloadCaptured {
			mutable["payload"] = inst["payload"]
		}
		return w.st.AttributesSet(ctx, instanceID, mutable)
	}
	newEntity := entitystore.NewEntity()
	newEntity.SetID(instanceID)
	newEntity.SetType(journalInstanceEntityType)
	if w.opts.PayloadTier == JournalPayloadHash {
		inst["payload"] = ""
	}
	if err := w.st.EntityCreate(ctx, newEntity); err != nil {
		return err
	}
	return w.st.AttributesSet(ctx, instanceID, inst)
}

// setInstanceState updates only the mutable state/claim attributes.
func (w entityJournalWriter) setInstanceState(ctx context.Context, id, state, claimOwner, claimExpires, at string) error {
	if id == "" {
		return nil
	}
	// Terminal-state transitions are attribute writes, so the entity row does
	// not age by itself. Touch the row as part of the same transition: journal
	// retention measures instance age from the last state transition, not from
	// creation or an unrelated attribute write.
	if entity, err := w.st.EntityFindByID(ctx, id); err != nil {
		return err
	} else if entity != nil && entity.GetType() == journalInstanceEntityType {
		if err := w.st.EntityUpdate(ctx, entity.SetUpdatedAt(at)); err != nil {
			return err
		}
	}
	return w.st.AttributesSet(ctx, id, map[string]string{
		"state":            state,
		"claim_owner":      claimOwner,
		"claim_expires_at": claimExpires,
		"updated_at":       at,
	})
}

// recordEvent appends one immutable travel event entity when the tier
// allows it.
func (w entityJournalWriter) recordEvent(ctx context.Context, ev map[string]string) error {
	if !w.opts.Enabled || !w.opts.eventEnabled(ev["event_type"]) {
		return nil
	}
	_, err := w.st.EntityCreateWithTypeAndAttributes(ctx, journalEventEntityType, ev)
	return err
}

// addEdge appends one lineage edge entity.
func (w entityJournalWriter) addEdge(ctx context.Context, parentID, childID, edgeType, workflowID, at string, ordinal int64) error {
	if parentID == "" || childID == "" {
		return nil
	}
	_, err := w.st.EntityCreateWithTypeAndAttributes(ctx, journalEdgeEntityType, map[string]string{
		"parent_instance_id": parentID,
		"child_instance_id":  childID,
		"edge_type":          edgeType,
		"ordinal":            strconv.FormatInt(ordinal, 10),
		"workflow_id":        workflowID,
		"created_at":         at,
	})
	return err
}

// currentJournalOptions returns this store view's normalized journal
// configuration. The mutex keeps the legacy mutable configuration API
// race-free; views created by WithJournalOptions normally never mutate.
func (s *EntityInboxStore) currentJournalOptions() JournalOptions {
	if s == nil {
		return JournalOptions{}.Normalized()
	}
	s.journalMu.RLock()
	defer s.journalMu.RUnlock()
	return s.journal.Normalized()
}

// journalEnabled reports whether the store should write journal history.
// Authoritative traveller mode still writes the instance/queue fields when
// this is false; the flag governs event capture independently.
func (s *EntityInboxStore) journalEnabled() bool {
	return s != nil && s.currentJournalOptions().Enabled
}

// TravellerExecution reports whether this store view uses journal-instance
// entities as the authoritative queue rows while retaining legacy inbox drain.
func (s *EntityInboxStore) TravellerExecution() bool {
	return s != nil && s.travellerExecution.Load()
}

// SetTravellerExecution flips the Phase-2 cutover switch on this store.
// New saves become traveller current-location entities immediately;
// loads, claims and acks stay mixed so legacy inbox entities written
// before the flip keep draining under the same claim contract.
func (s *EntityInboxStore) SetTravellerExecution(enabled bool) {
	if s == nil {
		return
	}
	s.travellerExecution.Store(enabled)
}

// WithTravellerExecution returns a store view whose new saves are traveller
// current-location entities. Loads, claims and acks remain mixed so legacy
// inbox entities drain through the same claim contract during cutover.
func (s *EntityInboxStore) WithTravellerExecution() *EntityInboxStore {
	if s == nil {
		return nil
	}
	view := s.WithJournalOptions(s.currentJournalOptions())
	view.travellerExecution.Store(true)
	return view
}

// SetJournalOptions installs the journal configuration on this store
// view. Engines use WithJournalOptions for concurrent traversals; this
// setter remains for the store-level configuration API and is safe for
// concurrent use.
func (s *EntityInboxStore) SetJournalOptions(opts JournalOptions) {
	s.journalMu.Lock()
	defer s.journalMu.Unlock()
	s.journal = opts.Normalized()
}

// JournalOptions returns the store's current normalized journal config.
func (s *EntityInboxStore) JournalOptions() JournalOptions {
	return s.currentJournalOptions()
}

// WithJournalOptions returns a lightweight inbox-store view carrying an
// immutable copy of opts. The view shares the underlying entitystore,
// SQL handle, SQLite write serialization, and FIFO enqueue pacing with
// the base store, but its journal configuration cannot be overwritten by
// another concurrent traversal or workflow.
func (s *EntityInboxStore) WithJournalOptions(opts JournalOptions) *EntityInboxStore {
	if s == nil {
		return nil
	}
	view := &EntityInboxStore{
		store:   s.store,
		sqlDB:   s.sqlDB,
		driver:  s.driver,
		shared:  s.shared,
		journal: opts.Normalized(),
	}
	view.travellerExecution.Store(s.travellerExecution.Load())
	return view
}

// journalWriterFor returns a writer bound to the supplied store handle.
// Traveller execution needs instance transitions even when history capture is
// disabled; recordEvent independently honors the journal Enabled flag.
func (s *EntityInboxStore) journalWriterFor(st entitystore.StoreInterface) *entityJournalWriter {
	opts := s.currentJournalOptions()
	if !opts.Enabled && !s.travellerExecution.Load() {
		return nil
	}
	return &entityJournalWriter{st: st, opts: opts, traveller: s.travellerExecution.Load()}
}

// journalArrive records the hop-arrival side of one persisted inbox
// item: the instance entity (created or relocated, state queued) plus
// the immutable arrived event.
func (w entityJournalWriter) journalArrive(ctx context.Context, item *RunInboxItem, at time.Time) error {
	if item == nil || item.Payload == nil {
		return nil
	}
	instanceID := TravelInstanceID(item.Payload)
	if instanceID == "" {
		// Compatibility with rows produced before the explicit traveller ID:
		// the old journal used the envelope ID as the instance ID.
		instanceID = item.Payload.GetID()
	}
	if instanceID == "" {
		return nil
	}
	// A recorded parent with no instance entity is a phantom reference —
	// the instance is a root. Legacy payloads only have parentMsgId.
	parentID := TravelParentInstanceID(item.Payload)
	if parentID == "" {
		parentID = ParentMsgID(item.Payload)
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
	hash, size, text, captured, err := w.payloadCapture(item.Payload, parentHash)
	if err != nil {
		return err
	}
	nowText := formatPortableSQLTime(at)
	inst := map[string]string{
		"workflow_id":        item.WorkflowID,
		"root_id":            rootID,
		"parent_instance_id": parentID,
		"location_node_id":   item.NodeID,
		"state":              instanceStateQueued,
		"payload_hash":       hash,
		"payload_size":       strconv.FormatInt(size, 10),
		"payload":            text,
		"claim_owner":        "",
		"claim_expires_at":   "",
		"created_at":         nowText,
		"updated_at":         nowText,
	}
	if w.traveller {
		inst[travellerAttrQueueStatus] = inboxStatusPending
		inst[travellerAttrQueuePayload] = item.payloadRaw
		inst[travellerAttrQueueSequence] = strconv.FormatInt(item.Sequence, 10)
		inst[travellerAttrQueueEnqueuedAt] = nowText
	}
	if err := w.upsertInstance(ctx, inst, instanceID, captured); err != nil {
		return fmt.Errorf("journal instance upsert: %w", err)
	}
	if parentID == "" {
		if err := w.recordEvent(ctx, map[string]string{
			"instance_id": instanceID, "root_id": rootID, "workflow_id": item.WorkflowID,
			"event_type": eventCreated, "to_node_id": item.NodeID,
			"payload_hash": hash, "payload_size": strconv.FormatInt(size, 10), "payload": text,
			"created_at": nowText,
		}); err != nil {
			return fmt.Errorf("journal created event: %w", err)
		}
	}
	if err := w.recordEvent(ctx, map[string]string{
		"instance_id": instanceID, "root_id": rootID, "workflow_id": item.WorkflowID,
		"event_type": eventArrived, "to_node_id": item.NodeID,
		"payload_hash": hash, "payload_size": strconv.FormatInt(size, 10), "payload": text,
		"created_at": nowText,
	}); err != nil {
		return fmt.Errorf("journal arrived event: %w", err)
	}
	return nil
}

// JournalArrived is the autocommit arrival journal used when an item is
// persisted outside a write-set (traversal seeds).
func (s *EntityInboxStore) JournalArrived(item *RunInboxItem) error {
	w := s.journalWriterFor(s.store)
	if w == nil {
		return nil
	}
	if w.traveller {
		if err := s.prepareInboxItem(item); err != nil {
			return err
		}
	}
	return w.journalArrive(context.Background(), item, time.Now().UTC())
}

// JournalReleased appends a released event outside any transaction —
// the release compensation runs after the slice transaction rolled back.
func (s *EntityInboxStore) JournalReleased(workflowID, instanceID, nodeID, runnerID, reason string) error {
	if instanceID == "" || (!s.journalEnabled() && !s.travellerExecution.Load()) {
		return nil
	}
	ctx := context.Background()
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	w := s.journalWriterFor(s.store)
	if w == nil {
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
		"event_type": eventReleased, "to_node_id": nodeID, "runner_id": runnerID,
		"reason": reason, "created_at": nowText,
	}); err != nil {
		return err
	}
	return w.setInstanceState(ctx, instanceID, instanceStateQueued, "", "", nowText)
}

// RecordJournalSlice writes the engine-collected dispatch facts for one
// slice through the bound store handle (the write-set transaction, so
// the journal commits or rolls back atomically with the inbox writes).
// It is exported so noderun's write-set adapter can submit a converted
// JournalSlice inside the same transaction.
func (w entityJournalWriter) RecordJournalSlice(ctx context.Context, slice *JournalSlice) error {
	nowText := formatPortableSQLTime(time.Now().UTC())
	input := slice.InstanceID
	inputRoot, err := w.instanceRoot(ctx, input)
	if err != nil {
		return fmt.Errorf("journal input root: %w", err)
	}
	if inputRoot == "" {
		inputRoot = input
	}

	if slice.InputClaimed && input != "" {
		if err := w.recordEvent(ctx, map[string]string{
			"instance_id": input, "root_id": inputRoot, "workflow_id": slice.WorkflowID,
			"event_type": eventClaimed, "to_node_id": slice.NodeID, "runner_id": slice.RunnerID,
			"created_at": nowText,
		}); err != nil {
			return fmt.Errorf("journal claimed event: %w", err)
		}
		if err := w.setInstanceState(ctx, input, instanceStateClaimed, slice.RunnerID, "", nowText); err != nil {
			return fmt.Errorf("journal instance claim state: %w", err)
		}
	}

	parents := make([]string, 0, 1+len(slice.Parked))
	if input != "" {
		parents = append(parents, input)
	}
	for _, parkedID := range slice.Parked {
		if parkedID != "" && parkedID != input {
			parents = append(parents, parkedID)
		}
	}
	manyToOne := len(parents) > 1
	emittedCount := len(slice.Emitted)

	for i, em := range slice.Emitted {
		childID := em.InstanceID
		if childID == "" {
			continue
		}
		switch {
		case manyToOne:
			for ordinal, parentID := range parents {
				if err := w.addEdge(ctx, parentID, childID, edgeJoinInput, slice.WorkflowID, nowText, int64(ordinal)); err != nil {
					return fmt.Errorf("journal join-input edge: %w", err)
				}
				parentRoot, err := w.instanceRoot(ctx, parentID)
				if err != nil {
					return fmt.Errorf("journal parent root: %w", err)
				}
				if parentRoot == "" {
					parentRoot = parentID
				}
				if err := w.recordEvent(ctx, map[string]string{
					"instance_id": parentID, "root_id": parentRoot, "workflow_id": slice.WorkflowID,
					"event_type": eventDeparted, "from_node_id": slice.NodeID, "to_node_id": em.ToNodeID,
					"port": em.Port, "runner_id": slice.RunnerID, "created_at": nowText,
				}); err != nil {
					return fmt.Errorf("journal departed event: %w", err)
				}
			}
		case input != "":
			edgeType := edgeTransform
			if emittedCount > 1 {
				edgeType = edgeCopy
			}
			if err := w.addEdge(ctx, input, childID, edgeType, slice.WorkflowID, nowText, int64(i)); err != nil {
				return fmt.Errorf("journal lineage edge: %w", err)
			}
			if err := w.recordEvent(ctx, map[string]string{
				"instance_id": input, "root_id": inputRoot, "workflow_id": slice.WorkflowID,
				"event_type": eventDeparted, "from_node_id": slice.NodeID, "to_node_id": em.ToNodeID,
				"port": em.Port, "runner_id": slice.RunnerID, "created_at": nowText,
			}); err != nil {
				return fmt.Errorf("journal departed event: %w", err)
			}
		case em.ParentID != "":
			if err := w.addEdge(ctx, em.ParentID, childID, edgeSynthesized, slice.WorkflowID, nowText, int64(i)); err != nil {
				return fmt.Errorf("journal synthesized edge: %w", err)
			}
		}
	}

	continuing := false
	for _, em := range slice.Emitted {
		if input != "" && em.InstanceID == input {
			continuing = true
			break
		}
	}

	// A join consumes all parked inputs in the same committed slice. Record
	// their terminal event once, not once per emitted child.
	for _, parkedID := range slice.Parked {
		if parkedID == "" || parkedID == input {
			continue
		}
		parkedRoot, err := w.instanceRoot(ctx, parkedID)
		if err != nil {
			return fmt.Errorf("journal parked root: %w", err)
		}
		if parkedRoot == "" {
			parkedRoot = parkedID
		}
		if err := w.recordEvent(ctx, map[string]string{
			"instance_id": parkedID, "root_id": parkedRoot, "workflow_id": slice.WorkflowID,
			"event_type": eventCompleted, "to_node_id": slice.NodeID, "runner_id": slice.RunnerID,
			"created_at": nowText,
		}); err != nil {
			return fmt.Errorf("journal parked outcome event: %w", err)
		}
		if err := w.setInstanceState(ctx, parkedID, instanceStateCompleted, "", "", nowText); err != nil {
			return fmt.Errorf("journal parked instance consume: %w", err)
		}
	}

	if input != "" {
		eventType := eventCompleted
		state := instanceStateCompleted
		reason := ""
		if slice.Err != "" {
			eventType = eventFailed
			state = instanceStateFailed
			reason = slice.Err
		} else if slice.TimerFired {
			eventType = eventTimerFired
		} else if slice.InputTimer {
			eventType = eventTimerHeld
			state = instanceStateTimer
		} else if slice.InputHeld {
			state = instanceStateQueued
		} else if slice.InputParked {
			state = instanceStateParked
		}
		if err := w.recordEvent(ctx, map[string]string{
			"instance_id": input, "root_id": inputRoot, "workflow_id": slice.WorkflowID,
			"event_type": eventType, "to_node_id": slice.NodeID, "runner_id": slice.RunnerID,
			"reason": reason, "created_at": nowText,
		}); err != nil {
			return fmt.Errorf("journal outcome event: %w", err)
		}
		if w.traveller && continuing && slice.Err == "" {
			// The same logical traveller already has a pending downstream
			// location written in this slice. Keep it queued; the ack op turns
			// the preserved claim back into pending.
			state = instanceStateQueued
		}
		if err := w.setInstanceState(ctx, input, state, "", "", nowText); err != nil {
			return fmt.Errorf("journal instance outcome state: %w", err)
		}
		// The queue delivery fields stay untouched here: the trailing
		// write-set ack op (deleteQueueItemOn) still needs the packed claim
		// for ConfirmInboxClaim, and performs the terminal queue clear or
		// the relocated-pending reopen itself.
	}
	return nil
}

// journalSliceRecorder adapts the noderun write-set's journal hook: the
// caller passes the slice and it is recorded inside the write-set tx.
func (s *EntityInboxStore) journalSliceRecorder(slice *JournalSlice) func(ctx context.Context, st entitystore.StoreInterface) error {
	if slice == nil || (!s.journalEnabled() && !s.travellerExecution.Load()) {
		return nil
	}
	return func(ctx context.Context, st entitystore.StoreInterface) error {
		w := s.journalWriterFor(st)
		if w == nil {
			return nil
		}
		return w.RecordJournalSlice(ctx, slice)
	}
}

// JournalSweepBatchSize bounds one retention pass. The engine calls the sweep
// periodically, so each invocation removes at most this many entities per type
// instead of turning a large expired history into one unbounded delete loop.
const JournalSweepBatchSize = 500

// SweepJournal deletes one bounded batch of expired journal history:
// events and edges by entity creation time, and terminal-state instances by
// the last journal state transition (the entity row is touched on every state
// transition for this reason).
func (s *EntityInboxStore) SweepJournal(ctx context.Context) error {
	opts := s.currentJournalOptions()
	cutoff := formatPortableSQLTime(time.Now().UTC().Add(-opts.Retention))
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	for _, entityType := range []string{journalEventEntityType, journalEdgeEntityType} {
		entities, err := s.store.EntityList(ctx, entitystore.EntityQuery().
			WithEntityType(entityType).
			WithCreatedAtLte(cutoff).
			WithLimit(JournalSweepBatchSize))
		if err != nil {
			return fmt.Errorf("journal sweep list %s: %w", entityType, err)
		}
		for _, e := range entities {
			if _, err := s.store.EntityDelete(ctx, e.ID()); err != nil {
				return fmt.Errorf("journal sweep delete %s %s: %w", entityType, e.ID(), err)
			}
		}
	}
	instances, err := s.store.EntityList(ctx, entitystore.EntityQuery().
		WithEntityType(journalInstanceEntityType).
		WithUpdatedAtLte(cutoff).
		WithLimit(JournalSweepBatchSize))
	if err != nil {
		return fmt.Errorf("journal sweep list instances: %w", err)
	}
	for _, e := range instances {
		state, _, err := s.store.AttributeGetString(ctx, e.ID(), "state")
		if err != nil {
			return fmt.Errorf("journal sweep instance state %s: %w", e.ID(), err)
		}
		if state != instanceStateCompleted && state != instanceStateFailed {
			continue
		}
		if _, err := s.store.EntityDelete(ctx, e.ID()); err != nil {
			return fmt.Errorf("journal sweep delete instance %s: %w", e.ID(), err)
		}
	}
	return nil
}

// ParkedJournalInstances returns persisted parked input instances grouped by
// the node where they were parked. Engines use this to recover join lineage
// after a runner restart; delivery remains inbox-authoritative — this is only
// the observability map.
func (s *EntityInboxStore) ParkedJournalInstances(ctx context.Context, workflowID string) (map[string][]string, error) {
	out := map[string][]string{}
	if s == nil || s.store == nil || workflowID == "" {
		return out, nil
	}
	entities, err := s.store.EntityListByAttribute(ctx, journalInstanceEntityType, "workflow_id", workflowID)
	if err != nil {
		return nil, fmt.Errorf("journal parked list: %w", err)
	}
	for _, entity := range entities {
		state, _, err := s.store.AttributeGetString(ctx, entity.ID(), "state")
		if err != nil {
			return nil, fmt.Errorf("journal parked state %s: %w", entity.ID(), err)
		}
		if state != instanceStateParked {
			continue
		}
		nodeID, _, err := s.store.AttributeGetString(ctx, entity.ID(), "location_node_id")
		if err != nil {
			return nil, fmt.Errorf("journal parked location %s: %w", entity.ID(), err)
		}
		if nodeID != "" {
			out[nodeID] = append(out[nodeID], entity.ID())
		}
	}
	return out, nil
}

// deleteWorkflowJournal cascades journal entities on workflow deletion —
// the retention policy's second half (time sweep + cascade-on-delete).
func (s *EntityInboxStore) deleteWorkflowJournal(ctx context.Context, workflowID string) error {
	if s == nil || s.store == nil {
		return nil
	}
	for _, entityType := range []string{journalEventEntityType, journalEdgeEntityType, journalInstanceEntityType} {
		entities, err := s.store.EntityListByAttribute(ctx, entityType, "workflow_id", workflowID)
		if err != nil {
			return fmt.Errorf("journal cascade list %s: %w", entityType, err)
		}
		for _, e := range entities {
			if _, err := s.store.EntityDelete(ctx, e.ID()); err != nil {
				return fmt.Errorf("journal cascade delete %s %s: %w", entityType, e.ID(), err)
			}
		}
	}
	return nil
}

// logJournalError reports a non-fatal autocommit journal failure.
func logJournalError(context, err string) {
	log.Printf("warning: traveller journal %s failed: %s", context, err)
}
