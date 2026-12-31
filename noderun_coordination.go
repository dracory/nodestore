package nodestore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dracory/entitystore"
	"uuid"
)

// Entitystore port of the distributed coordination store (task
// 2026_11_29_store_ownership_move). Two entity types:
//
//   - noderun_coordination_signal — one entity per signal key. The
//     entity id is deterministic ("sig_" + sha256(key)[:35]) because
//     keys are arbitrary-length while entity ids are VARCHAR(40): the
//     PK-insert race is still the first-increment race, and CAS on the
//     count attribute replaces the atomic SQL increment.
//   - noderun_coordination_waiter — one entity per parked waiter. The
//     entity id is the waiter id (or its sha256 when longer than 40).
//     Mutable claim state rides in ONE attribute
//     "<state>|<active>|<token>|<claimExpires>" so a single CAS covers
//     the whole ownership decision — the same pattern as the inbox
//     claim. Release consumes count + claims the waiter inside one
//     entitystore Transaction.
//
// coordinationTimeFormat stores UTC expiry/creation timestamps in a
// canonical RFC3339 form; expiry comparisons happen in Go.
const coordinationTimeFormat = time.RFC3339Nano

const (
	coordinationSignalEntityType = "noderun_coordination_signal"
	coordinationWaiterEntityType = "noderun_coordination_waiter"

	coordinationClaimPending  = "0"
	coordinationClaimReleased = "1"
	coordinationClaimExpired  = "2"

	coordinationDefaultClaimTTL = 30 * time.Second
)

// CoordinationSignal is the observable state of one release signal.
type CoordinationSignal struct {
	Key      string
	Count    int64
	Metadata map[string]interface{}
}

// CoordinationWaiter is one durably parked message.
type CoordinationWaiter struct {
	ID             string
	SignalKey      string
	WorkflowID     string
	NodeID         string
	TargetCount    int64
	Message        MessageInterface
	ExpiresAt      time.Time
	CreatedAt      time.Time
	CachedMetadata map[string]interface{}
	ClaimToken     string
	ClaimExpiresAt time.Time
}

// coordinationEntityID maps an arbitrary-length business id onto the
// VARCHAR(40) entity id space deterministically.
func coordinationEntityID(prefix, id string) string {
	if len(prefix)+len(id) <= 40 {
		return prefix + id
	}
	sum := sha256.Sum256([]byte(id))
	return prefix + hex.EncodeToString(sum[:])[:40-len(prefix)]
}

// waiterClaim decodes the "<state>|<active>|<token>|<expires>" claim
// attribute value into its parts.
type waiterClaim struct {
	state   string
	active  string
	token   string
	expires string
}

func parseWaiterClaim(value string) waiterClaim {
	parts := strings.SplitN(value, "|", 4)
	for len(parts) < 4 {
		parts = append(parts, "")
	}
	return waiterClaim{state: parts[0], active: parts[1], token: parts[2], expires: parts[3]}
}

func (c waiterClaim) String() string {
	return c.state + "|" + c.active + "|" + c.token + "|" + c.expires
}

// EntityCoordinationStore is the entitystore-backed distributed
// coordination store. lastSignalCleanupUnixNano throttles opportunistic
// cleanup because PollWaiters can run many times per second.
type EntityCoordinationStore struct {
	store                     entitystore.StoreInterface
	claimTTL                  time.Duration
	lastSignalCleanupUnixNano atomic.Int64
}

// NewEntityCoordinationStore builds the coordination store on an
// existing entitystore StoreInterface.
func NewEntityCoordinationStore(store entitystore.StoreInterface) *EntityCoordinationStore {
	return &EntityCoordinationStore{store: store, claimTTL: coordinationDefaultClaimTTL}
}

// SetCoordinationClaimTTLForTest shortens the ownership lease in focused
// crash/reclaim tests.
func (s *EntityCoordinationStore) SetCoordinationClaimTTLForTest(ttl time.Duration) {
	s.claimTTL = ttl
}

// signalAttrs reads the signal entity's attributes into a map; nil when
// the entity is absent or expired-and-removed semantics apply upstream.
func (s *EntityCoordinationStore) signalAttrs(ctx context.Context, st entitystore.StoreInterface, key string) (entityID string, attrs map[string]string, found bool, err error) {
	entityID = coordinationEntityID("sig_", key)
	entity, err := st.EntityFindByID(ctx, entityID)
	if err != nil {
		return "", nil, false, err
	}
	if entity == nil || entity.GetType() != coordinationSignalEntityType {
		return entityID, nil, false, nil
	}
	list, err := st.EntityAttributeList(ctx, entityID)
	if err != nil {
		return entityID, nil, false, err
	}
	attrs = map[string]string{}
	for _, a := range list {
		attrs[a.GetKey()] = a.GetValue()
	}
	return entityID, attrs, true, nil
}

// waiterAttrs reads a waiter entity's attributes into a map.
func waiterAttrs(ctx context.Context, st entitystore.StoreInterface, entityID string) (map[string]string, bool, error) {
	entity, err := st.EntityFindByID(ctx, entityID)
	if err != nil {
		return nil, false, err
	}
	if entity == nil || entity.GetType() != coordinationWaiterEntityType {
		return nil, false, nil
	}
	list, err := st.EntityAttributeList(ctx, entityID)
	if err != nil {
		return nil, false, err
	}
	attrs := map[string]string{}
	for _, a := range list {
		attrs[a.GetKey()] = a.GetValue()
	}
	return attrs, true, nil
}

var (
	errCoordinationWaiterGone = errors.New("coordination waiter already claimed")
	errCoordinationSignalGone = errors.New("coordination signal disappeared during increment")
	errCoordinationShort      = errors.New("coordination signal count below target")
)

// IncrementSignal atomically increments Key by one inside an entitystore
// transaction; the count attribute is bumped via CAS so a lost swap
// aborts and retries the whole operation.
func (s *EntityCoordinationStore) IncrementSignal(ctx context.Context, key string, metadata map[string]interface{}, ttl time.Duration) error {
	key = strings.TrimSpace(key)
	if key == "" {
		return fmt.Errorf("coordination signal key is required")
	}
	if metadata == nil {
		metadata = map[string]interface{}{}
	}
	now := time.Now().UTC()
	expires := ""
	if ttl > 0 {
		expires = now.Add(ttl).Format(coordinationTimeFormat)
	}
	updated := now.Format(coordinationTimeFormat)

	var lastErr error
	for attempt := 0; attempt < 30; attempt++ {
		lastErr = s.store.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
			entityID, attrs, found, err := s.signalAttrs(ctx, txStore, key)
			if err != nil {
				return err
			}
			if found && expiredCoordinationValue(attrs["expires_at"], now) {
				// Expired row treated as absent; the expiry guard is a
				// CAS so a concurrently renewed row survives.
				swapped, err := txStore.AttributeCompareAndSwap(ctx, entityID, "expires_at", attrs["expires_at"], "")
				if err != nil {
					return err
				}
				if swapped {
					if _, err := txStore.EntityDelete(ctx, entityID); err != nil {
						return err
					}
				}
				found = false
			}
			if !found {
				cached, err := MarshalPayloadJSON(metadata)
				if err != nil {
					return err
				}
				entity := entitystore.NewEntity()
				entity.SetID(entityID)
				entity.SetType(coordinationSignalEntityType)
				if err := txStore.EntityCreate(ctx, entity); err != nil {
					return err
				}
				return txStore.AttributesSet(ctx, entityID, map[string]string{
					"signal_key":      key,
					"signal_count":    "1",
					"cached_metadata": string(cached),
					"expires_at":      expires,
					"updated_at":      updated,
				})
			}
			merged, err := mergeCachedMetadataJSON(attrs["cached_metadata"], metadata)
			if err != nil {
				return err
			}
			count, _ := strconv.ParseInt(attrs["signal_count"], 10, 64)
			swapped, err := txStore.AttributeCompareAndSwap(ctx, entityID, "signal_count",
				strconv.FormatInt(count, 10), strconv.FormatInt(count+1, 10))
			if err != nil {
				return err
			}
			if !swapped {
				return errCoordinationSignalGone
			}
			return txStore.AttributesSet(ctx, entityID, map[string]string{
				"cached_metadata": merged,
				"expires_at":      expires,
				"updated_at":      updated,
			})
		})
		if lastErr == nil {
			return nil
		}
		if !errors.Is(lastErr, errCoordinationSignalGone) && !isCoordinationDuplicate(lastErr) && !isCoordinationBusy(lastErr) {
			break
		}
		time.Sleep(time.Duration((attempt+1)*5+(attempt*7)%13) * time.Millisecond)
	}
	return fmt.Errorf("increment coordination signal: %w", lastErr)
}

// ParkWaiter persists the complete message envelope as a waiter entity.
func (s *EntityCoordinationStore) ParkWaiter(ctx context.Context, waiter CoordinationWaiter) error {
	if strings.TrimSpace(waiter.ID) == "" || strings.TrimSpace(waiter.SignalKey) == "" || waiter.WorkflowID == "" || waiter.NodeID == "" {
		return fmt.Errorf("coordination waiter id, signal, workflow and node are required")
	}
	if waiter.TargetCount <= 0 {
		return fmt.Errorf("coordination waiter target count must be positive")
	}
	if waiter.Message == nil {
		return fmt.Errorf("coordination waiter message is required")
	}
	payload, err := marshalRunInboxPayload(waiter.Message)
	if err != nil {
		return fmt.Errorf("serialize coordination waiter: %w", err)
	}
	created := waiter.CreatedAt.UTC()
	if created.IsZero() {
		created = time.Now().UTC()
	}
	expires := ""
	if !waiter.ExpiresAt.IsZero() {
		expires = waiter.ExpiresAt.UTC().Format(coordinationTimeFormat)
	}
	entityID := coordinationEntityID("wtr_", waiter.ID)
	entity := entitystore.NewEntity()
	entity.SetID(entityID)
	entity.SetType(coordinationWaiterEntityType)
	claim := waiterClaim{state: coordinationClaimPending, active: "0"}.String()
	attributes := map[string]string{
		"waiter_id":    waiter.ID,
		"signal_key":   waiter.SignalKey,
		"workflow_id":  waiter.WorkflowID,
		"node_id":      waiter.NodeID,
		"target_count": strconv.FormatInt(waiter.TargetCount, 10),
		"payload":      payload,
		"expires_at":   expires,
		"created_at":   created.Format(coordinationTimeFormat),
		"claim":        claim,
	}
	return transactionWithBusyRetry(ctx, s.store, func(txStore entitystore.StoreInterface) error {
		if err := txStore.EntityCreate(ctx, entity); err != nil {
			return fmt.Errorf("park coordination waiter: %w", err)
		}
		if err := txStore.AttributesSet(ctx, entityID, attributes); err != nil {
			return fmt.Errorf("park coordination waiter attributes: %w", err)
		}
		return nil
	})
}

// PollWaiters claims expired waiters and releases waiters whose signal
// count can be consumed, in parked creation order.
func (s *EntityCoordinationStore) PollWaiters(ctx context.Context, workflowID, nodeID string) ([]CoordinationWaiter, []CoordinationWaiter, error) {
	if workflowID == "" || nodeID == "" {
		return nil, nil, fmt.Errorf("workflowID and nodeID are required")
	}
	now := time.Now().UTC()
	if err := s.cleanupExpiredSignals(now); err != nil {
		log.Printf("warning: coordination signal cleanup failed: %v", err)
	}

	entities, err := s.store.EntityListByAttribute(ctx, coordinationWaiterEntityType, "workflow_id", workflowID)
	if err != nil {
		return nil, nil, fmt.Errorf("load coordination waiters: %w", err)
	}
	type staged struct {
		id    string
		attrs map[string]string
	}
	rows := make([]staged, 0, len(entities))
	for _, e := range entities {
		attrs, ok, err := waiterAttrs(ctx, s.store, e.ID())
		if err != nil {
			return nil, nil, err
		}
		if !ok || attrs["node_id"] != nodeID {
			continue
		}
		rows = append(rows, staged{id: e.ID(), attrs: attrs})
	}
	// Creation order — created_at attr then entity id as tiebreak.
	for i := 1; i < len(rows); i++ {
		for j := i; j > 0; j-- {
			a, b := rows[j-1], rows[j]
			if a.attrs["created_at"] < b.attrs["created_at"] || (a.attrs["created_at"] == b.attrs["created_at"] && a.id <= b.id) {
				break
			}
			rows[j-1], rows[j] = b, a
		}
	}

	released := make([]CoordinationWaiter, 0, len(rows))
	expired := make([]CoordinationWaiter, 0)
	for _, row := range rows {
		msg, err := unmarshalRunInboxPayload(row.attrs["payload"])
		if err != nil {
			log.Printf("warning: dropping corrupt coordination waiter id=%s: %v", row.attrs["waiter_id"], err)
			_, _ = s.store.EntityDelete(ctx, row.id)
			continue
		}
		claim := parseWaiterClaim(row.attrs["claim"])
		if claim.active == "1" && !expiredCoordinationValue(claim.expires, now) {
			continue
		}
		if claim.state != coordinationClaimPending {
			waiter, ok, err := s.claimStoredOutcome(ctx, row.id, row.attrs, msg, now)
			if err != nil {
				return released, expired, err
			}
			if !ok {
				continue
			}
			if claim.state == coordinationClaimExpired {
				expired = append(expired, waiter)
			} else {
				released = append(released, waiter)
			}
			continue
		}
		if claim.active == "1" {
			continue
		}
		if expiredCoordinationValue(row.attrs["expires_at"], now) {
			waiter, ok, err := s.claimExpired(ctx, row.id, row.attrs, msg, now)
			if err != nil {
				return released, expired, err
			}
			if ok {
				expired = append(expired, waiter)
			}
			continue
		}
		waiter, ok, err := s.tryRelease(ctx, row.id, row.attrs, msg, now)
		if err != nil {
			return released, expired, err
		}
		if ok {
			released = append(released, waiter)
		}
	}
	return released, expired, nil
}

func (s *EntityCoordinationStore) claimLease(now time.Time) (token, expires string) {
	ttl := s.claimTTL
	if ttl <= 0 {
		ttl = coordinationDefaultClaimTTL
	}
	return uuid.NewV7().String(), now.Add(ttl).UTC().Format(coordinationTimeFormat)
}

func ownedWaiter(attrs map[string]string, msg MessageInterface, cached map[string]interface{}, token, claimExpires string) CoordinationWaiter {
	attrs["claim"] = waiterClaim{
		state:   parseWaiterClaim(attrs["claim"]).state,
		active:  "1",
		token:   token,
		expires: claimExpires,
	}.String()
	return waiterFromAttrs(attrs, msg, cached)
}

// claimStoredOutcome re-leases an entity whose release/expired decision
// is already durable, without touching the signal count again.
func (s *EntityCoordinationStore) claimStoredOutcome(ctx context.Context, entityID string, attrs map[string]string, msg MessageInterface, now time.Time) (CoordinationWaiter, bool, error) {
	token, claimExpires := s.claimLease(now)
	claim := parseWaiterClaim(attrs["claim"])
	var newClaim waiterClaim
	if claim.active == "1" {
		newClaim = waiterClaim{state: claim.state, active: "1", token: token, expires: claimExpires}
	} else {
		newClaim = waiterClaim{state: claim.state, active: "1", token: token, expires: claimExpires}
	}
	swapped, err := s.store.AttributeCompareAndSwap(ctx, entityID, "claim", attrs["claim"], newClaim.String())
	if err != nil {
		return CoordinationWaiter{}, false, fmt.Errorf("reclaim decided coordination waiter %q: %w", attrs["waiter_id"], err)
	}
	if !swapped {
		return CoordinationWaiter{}, false, nil
	}
	cached := map[string]interface{}{}
	if claim.state == coordinationClaimReleased {
		cached, err = unmarshalCachedMetadataJSON(attrs["release_metadata"])
		if err != nil {
			return CoordinationWaiter{}, false, fmt.Errorf("decode stored release metadata for waiter %q: %w", attrs["waiter_id"], err)
		}
	}
	attrs["claim"] = newClaim.String()
	return waiterFromAttrs(attrs, msg, cached), true, nil
}

func (s *EntityCoordinationStore) claimExpired(ctx context.Context, entityID string, attrs map[string]string, msg MessageInterface, now time.Time) (CoordinationWaiter, bool, error) {
	token, claimExpires := s.claimLease(now)
	newClaim := waiterClaim{state: coordinationClaimExpired, active: "1", token: token, expires: claimExpires}
	swapped, err := s.store.AttributeCompareAndSwap(ctx, entityID, "claim", attrs["claim"], newClaim.String())
	if err != nil {
		return CoordinationWaiter{}, false, fmt.Errorf("claim expired coordination waiter %q: %w", attrs["waiter_id"], err)
	}
	if !swapped {
		return CoordinationWaiter{}, false, nil
	}
	attrs["claim"] = newClaim.String()
	return waiterFromAttrs(attrs, msg, nil), true, nil
}

// tryRelease consumes the signal count and claims the waiter inside one
// transaction: waiter claim first, then the count CAS — a lost swap
// rolls the whole slice back.
func (s *EntityCoordinationStore) tryRelease(ctx context.Context, entityID string, attrs map[string]string, msg MessageInterface, now time.Time) (CoordinationWaiter, bool, error) {
	cached := map[string]interface{}{}
	token, claimExpires := s.claimLease(now)
	target, _ := strconv.ParseInt(attrs["target_count"], 10, 64)
	newClaim := waiterClaim{state: coordinationClaimReleased, active: "1", token: token, expires: claimExpires}

	var err error
	for attempt := 0; attempt < 20; attempt++ {
		err = s.store.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
			sigID, sigAttrs, found, serr := s.signalAttrs(ctx, txStore, attrs["signal_key"])
			if serr != nil {
				return serr
			}
			if !found || expiredCoordinationValue(sigAttrs["expires_at"], time.Now().UTC()) {
				return errCoordinationShort
			}
			count, _ := strconv.ParseInt(sigAttrs["signal_count"], 10, 64)
			if count < target {
				return errCoordinationShort
			}
			cached, err = unmarshalCachedMetadataJSON(sigAttrs["cached_metadata"])
			if err != nil {
				return err
			}
			swapped, err := txStore.AttributeCompareAndSwap(ctx, entityID, "claim", attrs["claim"], newClaim.String())
			if err != nil {
				return err
			}
			if !swapped {
				return errCoordinationWaiterGone
			}
			if err := txStore.AttributeSetString(ctx, entityID, "release_metadata", sigAttrs["cached_metadata"]); err != nil {
				return err
			}
			newCount := count - target
			swapped, err = txStore.AttributeCompareAndSwap(ctx, sigID, "signal_count",
				strconv.FormatInt(count, 10), strconv.FormatInt(newCount, 10))
			if err != nil {
				return err
			}
			if !swapped {
				return errCoordinationShort
			}
			if newCount <= 0 {
				if _, err := txStore.EntityDelete(ctx, sigID); err != nil {
					return err
				}
			}
			return nil
		})
		if !isCoordinationBusy(err) {
			break
		}
		time.Sleep(time.Duration((attempt+1)*5+(attempt*7)%13) * time.Millisecond)
	}
	if errors.Is(err, errCoordinationWaiterGone) || errors.Is(err, errCoordinationShort) {
		return CoordinationWaiter{}, false, nil
	}
	if err != nil {
		return CoordinationWaiter{}, false, fmt.Errorf("release coordination waiter %q: %w", attrs["waiter_id"], err)
	}
	attrs["claim"] = newClaim.String()
	return waiterFromAttrs(attrs, msg, cached), true, nil
}

// AckWaiter deletes the waiter entity, valid only for the current claim
// owner.
func (s *EntityCoordinationStore) AckWaiter(ctx context.Context, waiterID, claimToken string) error {
	if waiterID == "" || claimToken == "" {
		return fmt.Errorf("coordination waiter id and claim token are required")
	}
	entityID := coordinationEntityID("wtr_", waiterID)
	attrs, found, err := waiterAttrs(ctx, s.store, entityID)
	if err != nil {
		return fmt.Errorf("ack coordination waiter: %w", err)
	}
	if !found {
		return nil
	}
	claim := parseWaiterClaim(attrs["claim"])
	if claim.active != "1" || claim.token != claimToken {
		return fmt.Errorf("ack coordination waiter %q: claim is not owned by this token", waiterID)
	}
	if _, err := s.store.EntityDelete(ctx, entityID); err != nil {
		return fmt.Errorf("ack coordination waiter: %w", err)
	}
	return nil
}

// NackWaiter clears the caller's ownership after a handoff failure so
// the waiter is retried immediately; the decided outcome and count are
// preserved.
func (s *EntityCoordinationStore) NackWaiter(ctx context.Context, waiterID, claimToken string) error {
	if waiterID == "" || claimToken == "" {
		return fmt.Errorf("coordination waiter id and claim token are required")
	}
	entityID := coordinationEntityID("wtr_", waiterID)
	attrs, found, err := waiterAttrs(ctx, s.store, entityID)
	if err != nil {
		return fmt.Errorf("nack coordination waiter: %w", err)
	}
	if !found {
		return fmt.Errorf("nack coordination waiter %q: claim is not owned by this token", waiterID)
	}
	claim := parseWaiterClaim(attrs["claim"])
	if claim.active != "1" || claim.token != claimToken {
		return fmt.Errorf("nack coordination waiter %q: claim is not owned by this token", waiterID)
	}
	newClaim := waiterClaim{state: claim.state, active: "0"}
	swapped, err := s.store.AttributeCompareAndSwap(ctx, entityID, "claim", attrs["claim"], newClaim.String())
	if err != nil {
		return fmt.Errorf("nack coordination waiter: %w", err)
	}
	if !swapped {
		return fmt.Errorf("nack coordination waiter %q: claim is not owned by this token", waiterID)
	}
	return nil
}

// Signal returns the observable signal state for tests and inspection.
func (s *EntityCoordinationStore) Signal(ctx context.Context, key string) (CoordinationSignal, bool, error) {
	_, attrs, found, err := s.signalAttrs(ctx, s.store, key)
	if err != nil {
		return CoordinationSignal{}, false, fmt.Errorf("read coordination signal: %w", err)
	}
	if !found || expiredCoordinationValue(attrs["expires_at"], time.Now().UTC()) {
		return CoordinationSignal{}, false, nil
	}
	metadata, err := unmarshalCachedMetadataJSON(attrs["cached_metadata"])
	if err != nil {
		return CoordinationSignal{}, false, fmt.Errorf("decode coordination signal metadata: %w", err)
	}
	count, _ := strconv.ParseInt(attrs["signal_count"], 10, 64)
	return CoordinationSignal{Key: key, Count: count, Metadata: metadata}, true, nil
}

// Waiters lists parked waiters in creation order for observability.
func (s *EntityCoordinationStore) Waiters(ctx context.Context, workflowID, nodeID string) ([]CoordinationWaiter, error) {
	var entities []entitystore.EntityInterface
	var err error
	if workflowID != "" {
		entities, err = s.store.EntityListByAttribute(ctx, coordinationWaiterEntityType, "workflow_id", workflowID)
	} else {
		entities, err = s.store.EntityList(ctx, entitystore.EntityQuery().
			WithEntityType(coordinationWaiterEntityType))
	}
	if err != nil {
		return nil, fmt.Errorf("list coordination waiters: %w", err)
	}
	out := make([]CoordinationWaiter, 0, len(entities))
	for _, e := range entities {
		attrs, ok, err := waiterAttrs(ctx, s.store, e.ID())
		if err != nil {
			return nil, err
		}
		if !ok || (nodeID != "" && attrs["node_id"] != nodeID) {
			continue
		}
		msg, err := unmarshalRunInboxPayload(attrs["payload"])
		if err != nil {
			log.Printf("warning: dropping corrupt coordination waiter id=%s: %v", attrs["waiter_id"], err)
			_, _ = s.store.EntityDelete(ctx, e.ID())
			continue
		}
		out = append(out, waiterFromAttrs(attrs, msg, nil))
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j-1].CreatedAt.After(out[j].CreatedAt); j-- {
			out[j-1], out[j] = out[j], out[j-1]
		}
	}
	return out, nil
}

func expiredCoordinationValue(value string, now time.Time) bool {
	if strings.TrimSpace(value) == "" {
		return false
	}
	expires, err := time.ParseInLocation(coordinationTimeFormat, value, time.UTC)
	if err != nil {
		return true
	}
	return !expires.After(now)
}

// cleanupExpiredSignals is intentionally throttled and is not a
// correctness dependency.
func (s *EntityCoordinationStore) cleanupExpiredSignals(now time.Time) error {
	lastUnixNano := s.lastSignalCleanupUnixNano.Load()
	if lastUnixNano != 0 && now.Sub(time.Unix(0, lastUnixNano)) < 30*time.Second {
		return nil
	}
	if !s.lastSignalCleanupUnixNano.CompareAndSwap(lastUnixNano, now.UnixNano()) {
		return nil
	}
	ctx := context.Background()
	entities, err := s.store.EntityList(ctx, entitystore.EntityQuery().
		WithEntityType(coordinationSignalEntityType))
	if err != nil {
		return fmt.Errorf("scan expired coordination signals: %w", err)
	}
	for _, e := range entities {
		expires, exists, err := s.store.AttributeGetString(ctx, e.ID(), "expires_at")
		if err != nil {
			return err
		}
		if !exists || !expiredCoordinationValue(expires, now) {
			continue
		}
		// Guard the delete on the exact expiry observed — a concurrent
		// renewal changed it and survives.
		swapped, err := s.store.AttributeCompareAndSwap(ctx, e.ID(), "expires_at", expires, "")
		if err != nil {
			return fmt.Errorf("delete expired coordination signal: %w", err)
		}
		if swapped {
			if _, err := s.store.EntityDelete(ctx, e.ID()); err != nil {
				return fmt.Errorf("delete expired coordination signal: %w", err)
			}
		}
	}
	return nil
}

func waiterFromAttrs(attrs map[string]string, msg MessageInterface, cached map[string]interface{}) CoordinationWaiter {
	created, _ := time.ParseInLocation(coordinationTimeFormat, attrs["created_at"], time.UTC)
	var expires time.Time
	if attrs["expires_at"] != "" {
		expires, _ = time.ParseInLocation(coordinationTimeFormat, attrs["expires_at"], time.UTC)
	}
	claim := parseWaiterClaim(attrs["claim"])
	var claimExpires time.Time
	if claim.expires != "" {
		claimExpires, _ = time.ParseInLocation(coordinationTimeFormat, claim.expires, time.UTC)
	}
	target, _ := strconv.ParseInt(attrs["target_count"], 10, 64)
	return CoordinationWaiter{
		ID:             attrs["waiter_id"],
		SignalKey:      attrs["signal_key"],
		WorkflowID:     attrs["workflow_id"],
		NodeID:         attrs["node_id"],
		TargetCount:    target,
		Message:        msg,
		ExpiresAt:      expires,
		CreatedAt:      created,
		CachedMetadata: cached,
		ClaimToken:     claim.token,
		ClaimExpiresAt: claimExpires,
	}
}

func mergeCachedMetadataJSON(existing string, metadata map[string]interface{}) (string, error) {
	merged, err := unmarshalCachedMetadataJSON(existing)
	if err != nil {
		return "", err
	}
	for key, value := range metadata {
		merged[key] = value
	}
	raw, err := MarshalPayloadJSON(merged)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func unmarshalCachedMetadataJSON(raw string) (map[string]interface{}, error) {
	if strings.TrimSpace(raw) == "" {
		return map[string]interface{}{}, nil
	}
	decoded, err := UnmarshalPayloadJSON([]byte(raw))
	if err != nil {
		return nil, err
	}
	metadata, ok := decoded.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("cached coordination metadata is not a JSON object")
	}
	return metadata, nil
}

// transactionWithBusyRetry retries a transaction only when its callback
// fails with a transient lock/serialization error. A commit error is not
// retried: the transaction outcome is ambiguous at that point, and a retry
// could duplicate externally visible writes.
func transactionWithBusyRetry(ctx context.Context, st entitystore.StoreInterface, operation func(entitystore.StoreInterface) error) error {
	var lastErr error
	for attempt := 0; attempt < 20; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var callbackErr error
		err := st.Transaction(ctx, func(txStore entitystore.StoreInterface) error {
			callbackErr = operation(txStore)
			return callbackErr
		})
		if err == nil {
			return nil
		}
		lastErr = err
		if callbackErr == nil || !isCoordinationBusy(callbackErr) {
			return err
		}
		timer := time.NewTimer(time.Duration((attempt+1)*5+(attempt*7)%13) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return fmt.Errorf("transaction remained busy after retries: %w", lastErr)
}

func coordinationErrorText(err error) string {
	var parts []string
	for current := err; current != nil; current = errors.Unwrap(current) {
		parts = append(parts, current.Error())
	}
	return strings.ToLower(strings.Join(parts, " "))
}

func isCoordinationDuplicate(err error) bool {
	if err == nil {
		return false
	}
	text := coordinationErrorText(err)
	return strings.Contains(text, "duplicate") ||
		strings.Contains(text, "unique constraint") ||
		strings.Contains(text, "constraint failed") ||
		strings.Contains(text, "primary key constraint") ||
		strings.Contains(text, "constraint violation")
}

func isCoordinationBusy(err error) bool {
	if err == nil {
		return false
	}
	text := coordinationErrorText(err)
	return strings.Contains(text, "database is locked") ||
		strings.Contains(text, "sqlite_busy") ||
		strings.Contains(text, "deadlock") ||
		strings.Contains(text, "could not serialize") ||
		strings.Contains(text, "serialization failure") ||
		strings.Contains(text, "40001")
}
