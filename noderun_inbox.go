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
	"time"

	"github.com/dracory/entitystore"
	"github.com/dracory/neat"
)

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
				return "", err
			}
			p.Payload = json.RawMessage(payload)
		}
		if len(msg.GetMetadata()) > 0 {
			metadata, err := MarshalPayloadJSON(msg.GetMetadata())
			if err != nil {
				return "", err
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
func entityInboxStatus(st entitystore.StoreInterface, ctx context.Context, entityID string) (string, error) {
	value, _, err := st.AttributeGetString(ctx, entityID, inboxAttrStatus)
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

// saveInboxItemOn creates the inbox entity inside the given store
// handle — the pool for autocommit saves, the bound tx store inside a
// write-set — so a slice's downstream writes join the write-set's
// atomicity.
func (s *EntityInboxStore) saveInboxItemOn(st entitystore.StoreInterface, ctx context.Context, item *RunInboxItem, autocommit bool) error {
	if err := s.prepareInboxItem(item); err != nil {
		return err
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
		// entity row and its required attributes are still one logical inbox
		// row. Keep them atomic; otherwise a crash or attribute failure can
		// leave a corrupt entity with no sequence/payload that recovery cannot
		// interpret.
		if err := st.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
			return createInboxRow(txStore)
		}); err != nil {
			return err
		}
	} else if err := createInboxRow(st); err != nil {
		return err
	}
	if jw := s.journalWriterFor(st); jw != nil {
		if err := jw.journalArrive(ctx, item, item.EnqueuedAt); err != nil && autocommit {
			// Autocommit: a journal failure is reported but does not
			// fail the hop. In write-sets the caller surfaces the error.
			log.Printf("warning: traveller journal arrival failed for inbox entity %s: %v", item.ID, err)
		} else if err != nil {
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

// loadInbox lists claimable inbox entities for the workflow, sorted by
// seq_ms then entity id — the FIFO drain order. runnerID additionally
// admits rows already claimed by that runner (crash-leftover requeue).
func (s *EntityInboxStore) loadInbox(workflowID, runnerID string) ([]RunInboxItem, error) {
	ctx := context.Background()
	now := s.now()
	entities, err := s.store.EntityListByAttribute(ctx, noderunInboxEntityType, inboxAttrWorkflowID, workflowID)
	if err != nil {
		return nil, fmt.Errorf("failed to load inbox: %w", err)
	}
	stagedRows := make([]inboxStagedEntity, 0, len(entities))
	for _, e := range entities {
		attrs, err := inboxEntityAttributes(s.store, ctx, e.ID())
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
		stagedRows = append(stagedRows, inboxStagedEntity{entity: e, attrs: attrs, seqMs: seqMs})
	}
	sortInboxStaged(stagedRows)
	items := make([]RunInboxItem, 0, len(stagedRows))
	for _, row := range stagedRows {
		payload, err := unmarshalRunInboxPayload(row.attrs[inboxAttrPayload])
		if err != nil {
			// A corrupt entity must not wedge the queue — drop it, but
			// surface the loss instead of deleting silently.
			log.Printf("warning: dropping corrupt durable inbox entity id=%s for workflow %s: %v", row.entity.ID(), workflowID, err)
			_, _ = s.store.EntityDelete(ctx, row.entity.ID())
			continue
		}
		items = append(items, RunInboxItem{
			ID:         row.entity.ID(),
			WorkflowID: workflowID,
			NodeID:     row.attrs[inboxAttrNodeID],
			Sequence:   row.seqMs,
			Payload:    payload,
			EnqueuedAt: func() time.Time {
				parsed, ok := parsePortableSQLTime(row.entity.GetCreatedAt())
				if !ok {
					return time.Time{}
				}
				return parsed
			}(),
		})
	}
	return items, nil
}

// inboxStagedEntity is one claimable inbox entity with its attributes
// fetched and its ordering value parsed, awaiting the sort.
type inboxStagedEntity struct {
	entity entitystore.EntityInterface
	attrs  map[string]string
	seqMs  int64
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

// inboxEntityWorkflowOK verifies an entity is an inbox row of the given
// workflow before a claim/ack touches it — the entity id alone is
// globally unique but the workflow check keeps stray ids out.
func inboxEntityWorkflowOK(st entitystore.StoreInterface, ctx context.Context, workflowID, entityID string) (bool, error) {
	entity, err := st.EntityFindByID(ctx, entityID)
	if err != nil || entity == nil {
		return false, err
	}
	if entity.GetType() != noderunInboxEntityType {
		return false, nil
	}
	wf, _, err := st.AttributeGetString(ctx, entityID, inboxAttrWorkflowID)
	if err != nil {
		return false, err
	}
	return wf == workflowID, nil
}

// claimInboxItemOn performs the atomic claim inside the given store
// handle (pool or write-set tx): read the exact status value, decide
// claimability in Go, then compare-and-swap to the new claim string.
func (s *EntityInboxStore) claimInboxItemOn(st entitystore.StoreInterface, ctx context.Context, now time.Time, workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	ok, err := inboxEntityWorkflowOK(st, ctx, workflowID, id)
	if err != nil {
		return false, fmt.Errorf("failed to read inbox entity: %w", err)
	}
	if !ok {
		return false, nil
	}
	status, err := entityInboxStatus(st, ctx, id)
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
	newClaim := inboxClaim{
		runner:    runnerID,
		claimedAt: now.Format(time.RFC3339Nano),
		expires:   desiredExpires.Format(time.RFC3339Nano),
	}.value()
	swapped, err := st.AttributeCompareAndSwap(ctx, id, inboxAttrStatus, status, newClaim)
	if err != nil {
		return false, fmt.Errorf("failed to claim inbox message: %w", err)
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
	ok, err := inboxEntityWorkflowOK(s.store, ctx, workflowID, id)
	if err != nil || !ok {
		return err
	}
	status, err := entityInboxStatus(s.store, ctx, id)
	if err != nil {
		return fmt.Errorf("failed to read inbox claim state for release: %w", err)
	}
	claim, isClaim := parseInboxClaim(status)
	if !isClaim || claim.runner != runnerID {
		return nil
	}
	_, err = s.store.AttributeCompareAndSwap(ctx, id, inboxAttrStatus, status, inboxStatusPending)
	if err != nil {
		return fmt.Errorf("failed to release inbox message claim: %w", err)
	}
	return nil
}

// DeleteInboxItem removes one persisted entity (the delivery ack).
func (s *EntityInboxStore) DeleteInboxItem(workflowID, id string) error {
	ctx := context.Background()
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	ok, err := inboxEntityWorkflowOK(s.store, ctx, workflowID, id)
	if err != nil {
		return fmt.Errorf("failed to delete inbox message: %w", err)
	}
	if !ok {
		return nil
	}
	if err := s.store.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
		_, err := txStore.EntityDelete(ctx, id)
		return err
	}); err != nil {
		return fmt.Errorf("failed to delete inbox message: %w", err)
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
