package nodestore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dracory/entitystore"
	"github.com/dracory/neat"
)

// ErrInboxPayloadNotSerializable marks inbox payload content that can
// never be persisted — live goja function values, channels and other
// runtime-only references a script legitimately attaches to a message
// (Node-RED passes these freely in memory). Retrying the save is
// pointless: the failure is a property of the data, not of the store.
// Inbox callers should degrade to in-memory delivery rather than drop
// the message — durability is impossible for these payloads by nature.
// Durability-only paths (run timers, coordination waiters) have no
// in-memory fallback and surface this as a hard error: a timer that
// cannot be persisted must not silently pretend to exist.
var ErrInboxPayloadNotSerializable = fmt.Errorf("inbox payload is not serializable")

// This file implements the durable inbox persistence for noderun on
// entitystore (task 2026_11_29_store_ownership_move: nodestore owns all
// durable storage; noderun consumes the contracts). One inbox message is
// one entity of type noderunInboxEntityType; every mutable field is an
// attribute, so no schema or migration machinery exists.
//
// Lifecycle per entity: pending -> claimed -> deleted.
//   - SaveInboxItem creates the entity with status 'pending'.
//   - ClaimInboxItem is an atomic AttributeCompareAndSwap on the status
//     attribute. The claim value carries runner, claim time and lease
//     expiry in one string ("claimed|<runner>|<claimedAt>|<expires>") so
//     a single CAS reproduces the multi-column compare-and-swap the
//     table implementation used: a losing claimant changes the exact
//     value and the loser affects zero rows.
//   - EntityDelete is the ack, issued after downstream offers were
//     persisted. A 'claimed' survivor means "picked up but crashed" and
//     is reclaimable once the embedded lease expires — at-least-once.
//
// Ordering (GOD ruling 2026-11-29): there is no database-assigned
// sequence. Enqueues are paced at least 1ms apart within a store
// instance and each entity carries seq_ms = the enqueue's unix
// milliseconds. Loads sort by seq_ms then entity id (UUIDv7, which is
// lexicographically time-ordered) — strict FIFO within a producer
// process; cross-process same-ms ties degrade to near-FIFO (accepted).

const noderunInboxEntityType = "noderun_inbox_item"

// Attribute keys on a noderun_inbox_item entity.
const (
	inboxAttrWorkflowID = "workflow_id"
	inboxAttrNodeID     = "node_id"
	inboxAttrPayload    = "payload"
	inboxAttrStatus     = "status"
	inboxAttrSeqMs      = "seq_ms"
)

const inboxStatusPending = "pending"
const inboxClaimedPrefix = "claimed|"

// RunInboxItem is one persisted inbox entity. ID is the entity id
// (UUIDv7, assigned at save). Sequence is the enqueue's unix
// milliseconds — the FIFO ordering value LoadInbox sorts by.
type RunInboxItem struct {
	ID         string
	WorkflowID string
	NodeID     string
	Sequence   int64
	Payload    MessageInterface
	EnqueuedAt time.Time

	// payloadRaw caches the envelope encoding captured when the item is
	// admitted. Write-set saves must validate and freeze the encoding before
	// buffering: an unmarshalable payload is an offer failure in user code,
	// not a late commit failure after sibling rows have been accepted.
	payloadRaw    string
	payloadRawSet bool
}

// runInboxPayload is the serialized form of a queued message envelope:
// enough of MessageInterface to rebuild it with lineage (msgId,
// parentMsgId via Metadata) and error state intact.
type runInboxPayload struct {
	ID        string          `json:"id,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Metadata  json.RawMessage `json:"metadata,omitempty"`
	Error     *string         `json:"error,omitempty"`
	CreatedAt time.Time       `json:"created_at,omitempty"`
}

func marshalRunInboxPayload(msg MessageInterface) (string, error) {
	p := runInboxPayload{}
	if msg != nil {
		p.ID = msg.GetID()
		if msg.GetPayload() != nil {
			payload, err := MarshalPayloadJSON(msg.GetPayload())
			if err != nil {
				return "", fmt.Errorf("%w: %w", ErrInboxPayloadNotSerializable, err)
			}
			p.Payload = json.RawMessage(payload)
		}
		if len(msg.GetMetadata()) > 0 {
			metadata, err := MarshalPayloadJSON(msg.GetMetadata())
			if err != nil {
				return "", fmt.Errorf("%w: %w", ErrInboxPayloadNotSerializable, err)
			}
			p.Metadata = json.RawMessage(metadata)
		}
		p.Error = msg.GetError()
		p.CreatedAt = msg.GetCreatedAt()
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func unmarshalRunInboxPayload(raw string) (MessageInterface, error) {
	var p runInboxPayload
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return nil, err
	}
	var payload any
	if len(p.Payload) > 0 {
		decoded, err := UnmarshalPayloadJSON(p.Payload)
		if err != nil {
			return nil, err
		}
		payload = decoded
	}
	metadata := map[string]interface{}{}
	if len(p.Metadata) > 0 {
		decoded, err := UnmarshalPayloadJSON(p.Metadata)
		if err != nil {
			return nil, err
		}
		metadataMap, ok := decoded.(map[string]interface{})
		if !ok {
			return nil, fmt.Errorf("inbox metadata is not a JSON object")
		}
		metadata = metadataMap
	}
	msg := NewMessage().SetID(p.ID).SetPayload(payload).SetMetadata(metadata)
	if p.Error != nil {
		msg.SetError(*p.Error)
	}
	if !p.CreatedAt.IsZero() {
		msg.SetCreatedAt(p.CreatedAt)
	}
	return msg, nil
}

// claim fields decoded from a "claimed|runner|claimedAt|expires" status
// value. Any status that is not pending/empty and parses with all four
// parts is a claim; anything else is treated as pending-reclaimable.
type inboxClaim struct {
	runner    string
	claimedAt string
	expires   string
}

func parseInboxClaim(status string) (inboxClaim, bool) {
	if !strings.HasPrefix(status, inboxClaimedPrefix) {
		return inboxClaim{}, false
	}
	parts := strings.SplitN(strings.TrimPrefix(status, inboxClaimedPrefix), "|", 3)
	if len(parts) != 3 {
		return inboxClaim{}, false
	}
	return inboxClaim{runner: parts[0], claimedAt: parts[1], expires: parts[2]}, true
}

func (c inboxClaim) value() string {
	return inboxClaimedPrefix + c.runner + "|" + c.claimedAt + "|" + c.expires
}

// inboxClaimable reports whether a status value admits a claim by
// runnerID at time now: pending/empty, already owned by runnerID, or a
// claim whose embedded lease expired. An unparseable expiry is treated
// as expired — a corrupt lease must not wedge the row forever.
func inboxClaimable(status, runnerID string, now time.Time) bool {
	if status == inboxStatusHeld {
		return false
	}
	claim, ok := parseInboxClaim(status)
	if !ok {
		return true
	}
	if runnerID != "" && claim.runner == runnerID {
		return true
	}
	expires, err := time.Parse(time.RFC3339Nano, claim.expires)
	if err != nil {
		return true
	}
	return !expires.After(now)
}

// inboxClaimHeldBy reports whether the status is a claim owned by
// runnerID whose embedded expiry is at least as late as desired. It is
// the entitystore analogue of the old MySQL no-op owner re-claim
// confirmation, decided in Go before any write is attempted.
func inboxClaimHeldBy(status, runnerID string, desired time.Time) bool {
	claim, ok := parseInboxClaim(status)
	if !ok || claim.runner != runnerID {
		return false
	}
	expires, err := time.Parse(time.RFC3339Nano, claim.expires)
	if err != nil {
		return false
	}
	return !expires.Before(desired)
}

// entityInboxSharedState is the store-wide coordination state shared by
// the base inbox store and its per-traversal journal views: SQLite write
// serialization and the ms enqueue pacing that preserves FIFO ordering.
type entityInboxSharedState struct {
	writeSetMu    sync.Mutex
	enqueueMu     sync.Mutex
	lastEnqueueMs int64
}

// EntityInboxStore is the entitystore-backed durable inbox store.
// Construct it on the entitystore instance the workflow graph already
// uses so workflows and their queued messages share one database.
//
// SQLite permits only one writer at a time; writeSetMu serializes this
// store's SQLite writes (autocommit writes and write-set commits) so a
// multi-runner drain does not convoy on database locks. Client-server
// dialects do not use it.
type EntityInboxStore struct {
	store  entitystore.StoreInterface
	sqlDB  *sql.DB
	driver string
	shared *entityInboxSharedState
	// travellerExecution marks the Phase-2 authoritative-location view: new
	// saves write journal-instance queue fields while loads/claims still
	// recognize legacy inbox entities during the approved drain cutover.
	// Atomic because the engine flips the cutover switch on a live base
	// store; views copy the value at construction.
	travellerExecution atomic.Bool
	// journal holds this store view's traveller-journal options.
	// Enabled=false means no journal entities are written. journalMu
	// protects the legacy mutable SetJournalOptions API; per-traversal
	// views created by WithJournalOptions are effectively immutable.
	journalMu sync.RWMutex
	journal   JournalOptions
}

// NewEntityInboxStore wraps an entitystore store as the durable inbox
// backend. sqlDB stays owned by the caller and is used only for the
// database-clock probe (claim and lease expiry decisions); driver is
// the neat dialect name ("sqlite", "mysql", "postgres").
func NewEntityInboxStore(store entitystore.StoreInterface, sqlDB *sql.DB, driver string) *EntityInboxStore {
	return &EntityInboxStore{
		store:  store,
		sqlDB:  sqlDB,
		driver: driver,
		shared: &entityInboxSharedState{},
	}
}

// NewEntityInboxStoreFromDB builds both the entitystore store and the
// inbox store on one *sql.DB — the ergonomic constructor for callers
// that do not already hold a StoreInterface.
func NewEntityInboxStoreFromDB(sqlDB *sql.DB) (*EntityInboxStore, error) {
	if sqlDB == nil {
		return nil, fmt.Errorf("entity inbox store: sqlDB is nil")
	}
	st, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 sqlDB,
		EntityTableName:    "node_entity",
		AttributeTableName: "node_attribute",
		AutomigrateEnabled: true,
	})
	if err != nil {
		return nil, fmt.Errorf("entity inbox store: %w", err)
	}
	ndb, err := neat.NewFromSQLDB(sqlDB)
	if err != nil {
		return nil, fmt.Errorf("entity inbox store: %w", err)
	}
	return NewEntityInboxStore(st, sqlDB, ndb.Query().Driver().String()), nil
}

func (s *EntityInboxStore) lockSQLiteWrite() bool {
	if s.driver == "sqlite" || s.driver == "turso" {
		s.shared.writeSetMu.Lock()
		return true
	}
	return false
}

func (s *EntityInboxStore) unlockSQLiteWrite(locked bool) {
	if locked {
		s.shared.writeSetMu.Unlock()
	}
}

// now returns the database clock value used for claim/lease expiry
// decisions, falling back to the local clock when the probe fails — the
// same contract the table implementation honoured.
func (s *EntityInboxStore) now() time.Time {
	now, err := readDatabaseClock(s.sqlDB, nil)
	if err != nil {
		return time.Now().UTC()
	}
	return now
}

// pacedEnqueueMs returns the next enqueue timestamp in unix ms, at least
// 1ms after the previous enqueue from this store instance.
func (s *EntityInboxStore) pacedEnqueueMs() int64 {
	s.shared.enqueueMu.Lock()
	defer s.shared.enqueueMu.Unlock()
	ms := time.Now().UnixMilli()
	if ms <= s.shared.lastEnqueueMs {
		ms = s.shared.lastEnqueueMs + 1
	}
	s.shared.lastEnqueueMs = ms
	return ms
}

// entityInboxStatus reads the status attribute of one inbox entity
// inside whichever store handle the caller holds (pool or write-set tx).
func entityInboxStatus(st entitystore.StoreInterface, ctx context.Context, entityID, statusAttr string) (string, error) {
	value, _, err := st.AttributeGetString(ctx, entityID, statusAttr)
	return value, err
}

// prepareInboxItem assigns the durable row identity and ordering values
// before the insert is buffered. Write-set callers must know the downstream
// row ID immediately so the in-memory queue can ack or pipeline-claim that
// exact row after commit; assigning IDs only when the buffered flush ran left
// every write-set downstream row untracked.
func (s *EntityInboxStore) prepareInboxItem(item *RunInboxItem) error {
	if item == nil {
		return fmt.Errorf("inbox item is nil")
	}
	if !item.payloadRawSet {
		raw, err := marshalRunInboxPayload(item.Payload)
		if err != nil {
			return fmt.Errorf("failed to serialize inbox payload: %w", err)
		}
		item.payloadRaw = raw
		item.payloadRawSet = true
	}
	if item.ID == "" {
		item.ID = entitystore.NewEntity().ID()
	}
	if item.EnqueuedAt.IsZero() {
		item.EnqueuedAt = time.Now()
	}
	if item.Sequence == 0 {
		item.Sequence = s.pacedEnqueueMs()
	}
	return nil
}

// prepareQueueItem returns the durable row identity for this store view. In
// traveller execution the journal-instance ID is the queue identity; legacy
// mode keeps the separate inbox entity ID.
func (s *EntityInboxStore) prepareQueueItem(item *RunInboxItem) error {
	if err := s.prepareInboxItem(item); err != nil {
		return err
	}
	if !s.travellerExecution.Load() {
		return nil
	}
	if item.Payload == nil {
		return fmt.Errorf("traveller queue item requires a payload envelope")
	}
	if item.Payload.GetID() == "" {
		item.Payload.SetID(entitystore.NewEntity().ID())
		item.payloadRawSet = false
		if err := s.prepareInboxItem(item); err != nil {
			return err
		}
	}
	instanceID := TravelInstanceID(item.Payload)
	if instanceID == "" {
		instanceID = entitystore.NewEntity().ID()
		SetTravelInstanceID(item.Payload, instanceID)
		item.payloadRawSet = false
		if err := s.prepareInboxItem(item); err != nil {
			return err
		}
	}
	item.ID = instanceID
	return nil
}

// saveInboxItemOn creates the inbox entity inside the given store
// handle — the pool for autocommit saves, the bound tx store inside a
// write-set — so a slice's downstream writes join the write-set's
// atomicity.
func (s *EntityInboxStore) saveInboxItemOn(st entitystore.StoreInterface, ctx context.Context, item *RunInboxItem, autocommit bool) error {
	if err := s.prepareQueueItem(item); err != nil {
		return err
	}
	if s.travellerExecution.Load() {
		saveTraveller := func(txStore entitystore.StoreInterface) error {
			jw := s.journalWriterFor(txStore)
			if jw == nil {
				return fmt.Errorf("traveller journal writer unavailable")
			}
			return jw.journalArrive(ctx, item, item.EnqueuedAt)
		}
		if autocommit {
			return st.Transaction(ctx, saveTraveller)
		}
		return saveTraveller(st)
	}
	raw := item.payloadRaw
	createInboxRow := func(txStore entitystore.StoreInterface) error {
		entity := entitystore.NewEntity()
		entity.SetID(item.ID)
		entity.SetType(noderunInboxEntityType)
		if err := txStore.EntityCreate(ctx, entity); err != nil {
			return fmt.Errorf("failed to persist inbox message: %w", err)
		}
		if err := txStore.AttributesSet(ctx, item.ID, map[string]string{
			inboxAttrWorkflowID: item.WorkflowID,
			inboxAttrNodeID:     item.NodeID,
			inboxAttrPayload:    raw,
			inboxAttrStatus:     inboxStatusPending,
			inboxAttrSeqMs:      strconv.FormatInt(item.Sequence, 10),
		}); err != nil {
			return fmt.Errorf("failed to persist inbox message attributes: %w", err)
		}
		return nil
	}
	if autocommit {
		// Autocommit saves are not inside the caller's write-set, but the
		// inbox row and its arrival journal are still one logical transition.
		// Keep them atomic; otherwise a journal failure can persist an
		// authoritative inbox row with no root instance or arrived event.
		if err := st.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
			if err := createInboxRow(txStore); err != nil {
				return err
			}
			if jw := s.journalWriterFor(txStore); jw != nil {
				return jw.journalArrive(ctx, item, item.EnqueuedAt)
			}
			return nil
		}); err != nil {
			return err
		}
		return nil
	}
	if err := createInboxRow(st); err != nil {
		return err
	}
	if jw := s.journalWriterFor(st); jw != nil {
		if err := jw.journalArrive(ctx, item, item.EnqueuedAt); err != nil {
			return fmt.Errorf("failed to journal inbox arrival in write-set: %w", err)
		}
	}
	return nil
}

// SaveInboxItem persists item and fills in ID and Sequence.
func (s *EntityInboxStore) SaveInboxItem(item *RunInboxItem) error {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	return s.saveInboxItemOn(s.store, context.Background(), item, true)
}

// inboxEntityAttributes fetches the inbox attributes of one entity.
func inboxEntityAttributes(st entitystore.StoreInterface, ctx context.Context, entityID string) (map[string]string, error) {
	attrs, err := st.EntityAttributeList(ctx, entityID)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(attrs))
	for _, a := range attrs {
		out[a.GetKey()] = a.GetValue()
	}
	return out, nil
}

// inboxEntityAttrs returns an entity's attributes, preferring the
// batch-prefetched temp keys EntityListByAttribute already loaded.
// List paths must use this — a per-entity EntityAttributeList turns a
// large durable set into an N+1 that can take minutes on remote MySQL.
func inboxEntityAttrs(ctx context.Context, st entitystore.StoreInterface, e entitystore.EntityInterface) (map[string]string, error) {
	if attrs := e.GetTempKeys(); len(attrs) > 0 {
		return attrs, nil
	}
	return inboxEntityAttributes(st, ctx, e.ID())
}

// loadInbox lists claimable queue entities for the workflow, sorted by
// sequence then entity id — the FIFO drain order. Traveller execution keeps
// this deliberately mixed: legacy inbox entities drain while new saves arrive
// as journal-instance queue rows.
func (s *EntityInboxStore) loadInbox(workflowID, runnerID string) ([]RunInboxItem, error) {
	ctx := context.Background()
	now := s.now()
	entities, err := s.store.EntityListByAttribute(ctx, noderunInboxEntityType, inboxAttrWorkflowID, workflowID)
	if err != nil {
		return nil, fmt.Errorf("failed to load inbox: %w", err)
	}
	stagedRows := make([]inboxStagedEntity, 0, len(entities))
	for _, e := range entities {
		attrs, err := inboxEntityAttrs(ctx, s.store, e)
		if err != nil {
			return nil, fmt.Errorf("failed to read inbox entity attributes: %w", err)
		}
		if len(attrs) == 0 {
			entity, err := s.store.EntityFindByID(ctx, e.ID())
			if err != nil {
				return nil, fmt.Errorf("failed to recheck inbox entity: %w", err)
			}
			if entity == nil {
				continue
			}
		}
		if !inboxClaimable(attrs[inboxAttrStatus], runnerID, now) {
			continue
		}
		seqMs, _ := strconv.ParseInt(attrs[inboxAttrSeqMs], 10, 64)
		stagedRows = append(stagedRows, inboxStagedEntity{entity: e, attrs: attrs, seqMs: seqMs, kind: noderunInboxEntityType})
	}
	if s.travellerExecution.Load() {
		travellers, err := s.store.EntityListByAttribute(ctx, journalInstanceEntityType, "workflow_id", workflowID)
		if err != nil {
			return nil, fmt.Errorf("failed to load traveller inbox: %w", err)
		}
		for _, e := range travellers {
			attrs, err := inboxEntityAttrs(ctx, s.store, e)
			if err != nil {
				return nil, fmt.Errorf("failed to read traveller entity attributes: %w", err)
			}
			state := attrs["state"]
			if state != instanceStateQueued && state != instanceStateClaimed {
				continue
			}
			if !inboxClaimable(attrs[travellerAttrQueueStatus], runnerID, now) {
				continue
			}
			seqMs, _ := strconv.ParseInt(attrs[travellerAttrQueueSequence], 10, 64)
			stagedRows = append(stagedRows, inboxStagedEntity{entity: e, attrs: attrs, seqMs: seqMs, kind: journalInstanceEntityType})
		}
	}
	sortInboxStaged(stagedRows)
	items := make([]RunInboxItem, 0, len(stagedRows))
	for _, row := range stagedRows {
		payloadAttr := inboxAttrPayload
		nodeAttr := inboxAttrNodeID
		if row.kind == journalInstanceEntityType {
			payloadAttr = travellerAttrQueuePayload
			nodeAttr = "location_node_id"
		}
		payload, err := unmarshalRunInboxPayload(row.attrs[payloadAttr])
		if err != nil {
			if row.kind == journalInstanceEntityType {
				log.Printf("warning: dropping corrupt traveller queue entity id=%s for workflow %s: %v", row.entity.ID(), workflowID, err)
				_ = s.store.AttributesSet(ctx, row.entity.ID(), map[string]string{travellerAttrQueueStatus: "", travellerAttrQueuePayload: ""})
				continue
			}
			// A corrupt entity must not wedge the queue — drop it, but
			// surface the loss instead of deleting silently.
			log.Printf("warning: dropping corrupt durable inbox entity id=%s for workflow %s: %v", row.entity.ID(), workflowID, err)
			_, _ = s.store.EntityDelete(ctx, row.entity.ID())
			continue
		}
		enqueuedAt := time.Time{}
		if row.kind == journalInstanceEntityType {
			enqueuedAt, _ = parsePortableSQLTime(row.attrs[travellerAttrQueueEnqueuedAt])
		}
		if enqueuedAt.IsZero() {
			if parsed, ok := parsePortableSQLTime(row.entity.GetCreatedAt()); ok {
				enqueuedAt = parsed
			}
		}
		items = append(items, RunInboxItem{
			ID:         row.entity.ID(),
			WorkflowID: workflowID,
			NodeID:     row.attrs[nodeAttr],
			Sequence:   row.seqMs,
			Payload:    payload,
			EnqueuedAt: enqueuedAt,
		})
	}
	return items, nil
}

// inboxStagedEntity is one claimable queue entity with its attributes
// fetched and its ordering value parsed, awaiting the sort.
type inboxStagedEntity struct {
	entity entitystore.EntityInterface
	attrs  map[string]string
	seqMs  int64
	kind   string
}

func sortInboxStaged(rows []inboxStagedEntity) {
	// insertion sort — inbox batches are small and nearly ordered already
	for i := 1; i < len(rows); i++ {
		for j := i; j > 0; j-- {
			a, b := rows[j-1], rows[j]
			if a.seqMs < b.seqMs || (a.seqMs == b.seqMs && a.entity.ID() <= b.entity.ID()) {
				break
			}
			rows[j-1], rows[j] = b, a
		}
	}
}

// LoadInbox returns surviving pending entities and expired claims for
// the workflow in enqueue order.
func (s *EntityInboxStore) LoadInbox(workflowID string) ([]RunInboxItem, error) {
	return s.loadInbox(workflowID, "")
}

// LoadInboxFor additionally returns rows already claimed by runnerID so
// a restarting runner requeues its own crash leftovers immediately.
func (s *EntityInboxStore) LoadInboxFor(workflowID, runnerID string) ([]RunInboxItem, error) {
	return s.loadInbox(workflowID, runnerID)
}

// queueEntityKind verifies that entityID is a queue row of the given
// workflow and returns its storage kind. Traveller mode accepts both the
// legacy inbox type and journal-instance queue rows for drain-plus-flip.
func (s *EntityInboxStore) queueEntityKind(st entitystore.StoreInterface, ctx context.Context, workflowID, entityID string) (string, bool, error) {
	entity, err := st.EntityFindByID(ctx, entityID)
	if err != nil || entity == nil {
		return "", false, err
	}
	kind := entity.GetType()
	if kind != noderunInboxEntityType && (kind != journalInstanceEntityType || !s.travellerExecution.Load()) {
		return "", false, nil
	}
	wf, _, err := st.AttributeGetString(ctx, entityID, inboxAttrWorkflowID)
	if err != nil {
		return "", false, err
	}
	return kind, wf == workflowID, nil
}

func queueStatusAttr(kind string) string {
	if kind == journalInstanceEntityType {
		return travellerAttrQueueStatus
	}
	return inboxAttrStatus
}

// claimInboxItemOn performs the atomic claim inside the given store
// handle (pool or write-set tx): read the exact status value, decide
// claimability in Go, then compare-and-swap to the new claim string.
func (s *EntityInboxStore) claimInboxItemOn(st entitystore.StoreInterface, ctx context.Context, now time.Time, workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	kind, ok, err := s.queueEntityKind(st, ctx, workflowID, id)
	if err != nil {
		return false, fmt.Errorf("failed to read inbox entity: %w", err)
	}
	if !ok {
		return false, nil
	}
	statusAttr := queueStatusAttr(kind)
	status, err := entityInboxStatus(st, ctx, id, statusAttr)
	if err != nil {
		return false, fmt.Errorf("failed to read inbox claim state: %w", err)
	}
	if status == "" {
		return false, nil
	}
	desiredExpires := now.Add(ttl)
	if inboxClaimHeldBy(status, runnerID, desiredExpires) {
		return true, nil
	}
	if !inboxClaimable(status, runnerID, now) {
		return false, nil
	}
	// On the traveller path the claim also records which node it was taken
	// at: one journal-instance entity is both the queue row and the location
	// record, so a later upsert can relocate it under the preserved claim.
	// The ack compares location against this stamp — relocated means the
	// slice continued the traveller and the row reopens; unchanged means
	// the row was consumed in place and transitions terminally.
	claimedNode := ""
	if kind == journalInstanceEntityType {
		claimedNode, _, err = st.AttributeGetString(ctx, id, "location_node_id")
		if err != nil {
			return false, fmt.Errorf("failed to read traveller location for claim: %w", err)
		}
	}
	newClaim := inboxClaim{
		runner:    runnerID,
		claimedAt: now.Format(time.RFC3339Nano),
		expires:   desiredExpires.Format(time.RFC3339Nano),
	}.value()
	swapped, err := st.AttributeCompareAndSwap(ctx, id, statusAttr, status, newClaim)
	if err != nil {
		return false, fmt.Errorf("failed to claim inbox message: %w", err)
	}
	if swapped && claimedNode != "" {
		if err := st.AttributeSetString(ctx, id, travellerAttrClaimNode, claimedNode); err != nil {
			return false, fmt.Errorf("failed to stamp traveller claim node: %w", err)
		}
	}
	return swapped, nil
}

// ClaimInboxItem performs one atomic conditional claim. claimed=false
// means a live claim by another runner — the drainer must skip the row.
func (s *EntityInboxStore) ClaimInboxItem(workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	return s.claimInboxItemOn(s.store, context.Background(), s.now(), workflowID, id, runnerID, ttl)
}

// ReleaseInboxClaim reopens a row still owned by runnerID — best-effort
// compensation after a local write-set rollback; the lease expiry
// remains the correctness mechanism for real crashes.
func (s *EntityInboxStore) ReleaseInboxClaim(workflowID, id, runnerID string) error {
	ctx := context.Background()
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	kind, ok, err := s.queueEntityKind(s.store, ctx, workflowID, id)
	if err != nil || !ok {
		return err
	}
	statusAttr := queueStatusAttr(kind)
	status, err := entityInboxStatus(s.store, ctx, id, statusAttr)
	if err != nil {
		return fmt.Errorf("failed to read inbox claim state for release: %w", err)
	}
	claim, isClaim := parseInboxClaim(status)
	if !isClaim || claim.runner != runnerID {
		return nil
	}
	_, err = s.store.AttributeCompareAndSwap(ctx, id, statusAttr, status, inboxStatusPending)
	if err != nil {
		return fmt.Errorf("failed to release inbox message claim: %w", err)
	}
	return nil
}

// deleteQueueItemOn removes or transitions one queue row inside the supplied
// store handle. Journal-instance travellers keep their history entity: a
// claimed row either reopens at a newly written next location or clears its
// delivery fields after a terminal/parked transition.
func (s *EntityInboxStore) deleteQueueItemOn(st entitystore.StoreInterface, ctx context.Context, workflowID, nodeID, id string) error {
	kind, ok, err := s.queueEntityKind(st, ctx, workflowID, id)
	if err != nil || !ok {
		return err
	}
	if kind == noderunInboxEntityType {
		_, err := st.EntityDelete(ctx, id)
		return err
	}
	attrs, err := inboxEntityAttributes(st, ctx, id)
	if err != nil {
		return fmt.Errorf("failed to read traveller queue state: %w", err)
	}
	if nodeID != "" && attrs["location_node_id"] != nodeID {
		return nil
	}
	nowText := formatPortableSQLTime(s.now())
	state := attrs["state"]
	if state == instanceStateCompleted || state == instanceStateFailed || state == instanceStateParked {
		// The slice already moved the instance into its terminal/parked
		// state; the ack only retires the active delivery fields. Failed rows
		// retain their packed envelope so an operator retry preserves the
		// original delivery instead of fabricating a new message.
		updates := map[string]string{
			travellerAttrQueueStatus:     "",
			travellerAttrQueueSequence:   "",
			travellerAttrQueueEnqueuedAt: "",
			travellerAttrClaimNode:       "",
			"updated_at":                 nowText,
		}
		if state != instanceStateFailed {
			updates[travellerAttrQueuePayload] = ""
		}
		return st.AttributesSet(ctx, id, updates)
	}
	status := attrs[travellerAttrQueueStatus]
	if _, claimed := parseInboxClaim(status); claimed {
		// A preserved claim that survived a relocation is the transform
		// continuation: the slice already wrote the next location, so the
		// ack only turns the packed claim back into a pending row there.
		relocated := attrs[travellerAttrClaimNode] != "" && attrs["location_node_id"] != attrs[travellerAttrClaimNode]
		if relocated && state == instanceStateQueued && attrs[travellerAttrQueuePayload] != "" {
			return st.AttributesSet(ctx, id, map[string]string{
				travellerAttrQueueStatus: inboxStatusPending,
				travellerAttrClaimNode:   "",
				"updated_at":             nowText,
			})
		}
	}
	return st.AttributesSet(ctx, id, map[string]string{
		"state":                      instanceStateCompleted,
		travellerAttrQueueStatus:     "",
		travellerAttrQueuePayload:    "",
		travellerAttrQueueSequence:   "",
		travellerAttrQueueEnqueuedAt: "",
		travellerAttrClaimNode:       "",
		"claim_owner":                "",
		"claim_expires_at":           "",
		"updated_at":                 nowText,
	})
}

// DeleteInboxItem removes one persisted entity (the delivery ack). Legacy
// inbox entities are deleted; traveller entities transition instead so the
// journal remains the read model.
func (s *EntityInboxStore) DeleteInboxItem(workflowID, id string) error {
	ctx := context.Background()
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	if err := s.store.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
		return s.deleteQueueItemOn(txStore, ctx, workflowID, "", id)
	}); err != nil {
		return fmt.Errorf("failed to delete inbox message: %w", err)
	}
	return nil
}

// DeleteInboxItemAtNode is the node-scoped ack used by queue/checkpoint
// drains. It only removes a pending traveller still located at that node;
// after release the same traveller may already have moved downstream.
func (s *EntityInboxStore) DeleteInboxItemAtNode(workflowID, nodeID, id string) error {
	ctx := context.Background()
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	if err := s.store.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
		return s.deleteQueueItemOn(txStore, ctx, workflowID, nodeID, id)
	}); err != nil {
		return fmt.Errorf("failed to delete inbox message at node %s: %w", nodeID, err)
	}
	return nil
}

// DeleteWorkflowInbox drops every queued entity for the workflow;
// retention cascade-on-delete removes its journal history too.
func (s *EntityInboxStore) DeleteWorkflowInbox(workflowID string) error {
	ctx := context.Background()
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	entities, err := s.store.EntityListByAttribute(ctx, noderunInboxEntityType, inboxAttrWorkflowID, workflowID)
	if err != nil {
		return fmt.Errorf("failed to delete workflow inbox: %w", err)
	}
	for _, e := range entities {
		if err := s.store.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
			_, err := txStore.EntityDelete(ctx, e.ID())
			return err
		}); err != nil {
			return fmt.Errorf("failed to delete inbox entity %s: %w", e.ID(), err)
		}
	}
	timerEntities, err := s.store.EntityListByAttribute(ctx, noderunTimerEntityType, timerAttrWorkflowID, workflowID)
	if err != nil {
		return fmt.Errorf("failed to list workflow timers: %w", err)
	}
	for _, e := range timerEntities {
		if err := s.store.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
			_, err := txStore.EntityDelete(ctx, e.ID())
			return err
		}); err != nil {
			return fmt.Errorf("failed to delete timer entity %s: %w", e.ID(), err)
		}
	}
	return s.deleteWorkflowJournal(ctx, workflowID)
}

// RunStores bundles the three noderun durable stores sharing one
// entitystore instance — the wiring nodeadmin and runners should use:
// one entity DB, one entitystore store, three consumers' views.
type RunStores struct {
	Inbox        *EntityInboxStore
	Leases       *EntityLeaseStore
	Coordination *EntityCoordinationStore
}

// NewRunStoresFromDB builds the entitystore store plus all three
// noderun durable stores on one *sql.DB.
func NewRunStoresFromDB(sqlDB *sql.DB) (*RunStores, error) {
	if sqlDB == nil {
		return nil, fmt.Errorf("run stores: sqlDB is nil")
	}
	st, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 sqlDB,
		EntityTableName:    "node_entity",
		AttributeTableName: "node_attribute",
		AutomigrateEnabled: true,
	})
	if err != nil {
		return nil, fmt.Errorf("run stores: %w", err)
	}
	return NewRunStores(st, sqlDB)
}

// NewRunStores builds the three durable stores on an existing
// entitystore StoreInterface.
func NewRunStores(st entitystore.StoreInterface, sqlDB *sql.DB) (*RunStores, error) {
	ndb, err := neat.NewFromSQLDB(sqlDB)
	if err != nil {
		return nil, fmt.Errorf("run stores: %w", err)
	}
	driver := ndb.Query().Driver().String()
	return &RunStores{
		Inbox:        NewEntityInboxStore(st, sqlDB, driver),
		Leases:       NewEntityLeaseStore(st, sqlDB),
		Coordination: NewEntityCoordinationStore(st),
	}, nil
}
