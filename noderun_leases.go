package nodestore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/dracory/entitystore"
)

// Entitystore port of the workflow lease store (task
// 2026_11_29_store_ownership_move). Leases decide which runner drains a
// workflow's durable inbox and executes its graph when several runners
// share one database.
//
//   - noderun_workflow_lease entities use a deterministic UUIDv7
//     entity ID derived from the workflow id — the PK-insert race is the
//     first ownership race, exactly like the old natural-PK insert, while
//     leaving the workflow entity free to use its own ID. The claim lives
//     in one attribute ("runner_id|expires_at") so a single
//     AttributeCompareAndSwap transfers ownership + expiry atomically.
//   - noderun_runner entities use the runner id as their entity id;
//     heartbeat fields are attributes.
//
// Expiry is stored as UTC 'YYYY-MM-DD HH:MM:SS' text; expiry decisions
// are made in Go against the database clock probed through the driver,
// as before.

const (
	leaseEntityType  = "noderun_workflow_lease"
	runnerEntityType = "noderun_runner"
)

const (
	leaseAttrClaim      = "claim" // "runner_id|expires_at"
	leaseAttrGeneration = "generation"
	leaseAttrWorkflowID = "workflow_id"
)

const (
	runnerAttrHostname     = "hostname"
	runnerAttrVersion      = "version"
	runnerAttrLastSeen     = "last_seen"
	runnerAttrRunningCount = "running_count"
)

// leaseEntityID maps a workflow ID to a deterministic UUIDv7 lease entity
// ID. For UUID workflow IDs it keeps the workflow timestamp bits and derives
// the remaining bits from a namespaced digest, preserving uniqueness while
// staying stable for the PK-insert claim race.
func leaseEntityID(workflowID string) string {
	sum := sha256.Sum256([]byte("noderun-workflow-lease\x00" + workflowID))
	var raw uuid.UUID
	copy(raw[:], sum[:16])
	if workflowUUID, err := uuid.Parse(workflowID); err == nil {
		copy(raw[:6], workflowUUID[:6])
	}
	raw[6] = (raw[6] & 0x0f) | 0x70
	raw[8] = (raw[8] & 0x3f) | 0x80
	return raw.String()
}

// leaseWorkflowID resolves the domain workflow ID for a stored lease.
// Current leases carry it as an attribute; interim prefixed and legacy raw
// IDs are decoded as fallbacks.
func (s *EntityLeaseStore) leaseWorkflowID(ctx context.Context, entityID string) (string, error) {
	workflowID, exists, err := s.store.AttributeGetString(ctx, entityID, leaseAttrWorkflowID)
	if err != nil {
		return "", err
	}
	if exists && workflowID != "" {
		return workflowID, nil
	}
	if strings.HasPrefix(entityID, "workflow:") {
		return strings.TrimPrefix(entityID, "workflow:"), nil
	}
	return entityID, nil
}

// WorkflowLease is one persisted workflow lease.
type WorkflowLease struct {
	WorkflowID string
	RunnerID   string
	ExpiresAt  time.Time
	Generation int64
}

// Runner is one registered runner heartbeat row.
type Runner struct {
	RunnerID     string
	Hostname     string
	Version      string
	LastSeen     time.Time
	RunningCount int
}

// leaseExpiryAt converts the probed database time plus a TTL into the
// stored expiry timestamp.
func leaseExpiryAt(now time.Time, ttl time.Duration) string {
	return formatPortableSQLTime(now.Add(ttl))
}

func parseLeaseTime(s string) time.Time {
	if parsed, ok := parsePortableSQLTime(s); ok {
		return parsed
	}
	return time.Time{}
}

// leaseClaimValue encodes runner + expiry into one attribute value so a
// single CAS carries the whole ownership state.
func leaseClaimValue(runnerID, expiresAt string) string {
	return runnerID + "|" + expiresAt
}

func parseLeaseClaim(value string) (runnerID, expiresAt string, ok bool) {
	parts := strings.SplitN(value, "|", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	return parts[0], parts[1], true
}

// EntityLeaseStore is the entitystore-backed lease store. Construct it
// on the same store (and sqlDB for the clock probe) as the inbox store.
type EntityLeaseStore struct {
	store      entitystore.StoreInterface
	sqlDB      *sql.DB
	clockProbe databaseClockProbe
}

// NewEntityLeaseStore builds the lease store on an existing
// entitystore StoreInterface.
func NewEntityLeaseStore(store entitystore.StoreInterface, sqlDB *sql.DB) *EntityLeaseStore {
	return &EntityLeaseStore{store: store, sqlDB: sqlDB}
}

// leaseStorageID resolves the entity ID carrying a workflow's lease.
// New leases use the deterministic UUIDv7 ID; interim prefixed and
// legacy raw-ID lease entities are still recognized.
func (s *EntityLeaseStore) leaseStorageID(ctx context.Context, workflowID string) (string, error) {
	entityID := leaseEntityID(workflowID)
	entity, err := s.store.EntityFindByID(ctx, entityID)
	if err != nil {
		return "", err
	}
	if entity != nil {
		if entity.GetType() != leaseEntityType {
			return "", fmt.Errorf("lease entity ID %s is already used by %s", entityID, entity.GetType())
		}
		return entityID, nil
	}
	for _, candidate := range []string{workflowID, "workflow:" + workflowID} {
		if len(candidate) > entitystore.ID_COLUMN_LENGTH {
			continue
		}
		entity, err = s.store.EntityFindByID(ctx, candidate)
		if err != nil {
			return "", err
		}
		if entity != nil && entity.GetType() == leaseEntityType {
			return candidate, nil
		}
	}
	return entityID, nil
}

// leaseClaimState reads the claim attribute of a workflow's lease
// entity; missing entity or attribute returns found=false.
func (s *EntityLeaseStore) leaseClaimState(ctx context.Context, workflowID string) (runnerID, expiresAt, generation string, found bool, err error) {
	entityID, err := s.leaseStorageID(ctx, workflowID)
	if err != nil {
		return "", "", "", false, err
	}
	entity, err := s.store.EntityFindByID(ctx, entityID)
	if err != nil {
		return "", "", "", false, err
	}
	if entity == nil || entity.GetType() != leaseEntityType {
		return "", "", "", false, nil
	}
	claim, exists, err := s.store.AttributeGetString(ctx, entityID, leaseAttrClaim)
	if err != nil {
		return "", "", "", false, err
	}
	if !exists {
		// Entity created but claim attribute not yet written — a rival
		// mid-insert; treat as no lease so the claim path retries.
		return "", "", "", false, nil
	}
	r, exp, ok := parseLeaseClaim(claim)
	if !ok {
		return "", "", "", false, nil
	}
	gen, _, _ := s.store.AttributeGetString(ctx, entityID, leaseAttrGeneration)
	return r, exp, gen, true, nil
}

// ClaimLease attempts to acquire (or re-acquire) the workflow lease for
// runnerID. held=false means another live runner owns it; holder then
// carries that runner's ID.
func (s *EntityLeaseStore) ClaimLease(workflowID, runnerID string, ttl time.Duration) (bool, string, error) {
	if workflowID == "" || runnerID == "" {
		return false, "", fmt.Errorf("workflowID and runnerID are required")
	}
	ctx := context.Background()
	now, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		return false, "", fmt.Errorf("failed to read database clock for lease claim: %w", err)
	}

	var insertErr error
	for attempt := 0; attempt < 4; attempt++ {
		expiry := leaseExpiryAt(now, ttl)
		currentRunner, currentExpiry, gen, found, err := s.leaseClaimState(ctx, workflowID)
		if err != nil {
			return false, "", fmt.Errorf("failed to read lease: %w", err)
		}
		if found {
			if currentRunner != runnerID && !portableSQLTimeExpired(currentExpiry, now) {
				return false, currentRunner, nil
			}
			storageID, err := s.leaseStorageID(ctx, workflowID)
			if err != nil {
				return false, "", fmt.Errorf("failed to read lease entity: %w", err)
			}
			swapped, err := s.store.AttributeCompareAndSwap(ctx, storageID, leaseAttrClaim,
				leaseClaimValue(currentRunner, currentExpiry), leaseClaimValue(runnerID, expiry))
			if err != nil {
				return false, "", fmt.Errorf("failed to claim lease: %w", err)
			}
			if swapped {
				return true, "", nil
			}
			// A rival changed the claim between read and swap; re-read.
			time.Sleep(time.Duration(attempt+1) * time.Millisecond)
			continue
		}

		// No lease entity: the PK insert is the first ownership race.
		entity := entitystore.NewEntity()
		entity.SetID(leaseEntityID(workflowID))
		entity.SetType(leaseEntityType)
		insertErr = s.store.EntityCreate(ctx, entity)
		if insertErr == nil {
			genValue := gen
			if genValue == "" {
				genValue = "1"
			}
			if err := s.store.AttributesSet(ctx, leaseEntityID(workflowID), map[string]string{
				leaseAttrClaim:      leaseClaimValue(runnerID, expiry),
				leaseAttrGeneration: genValue,
				leaseAttrWorkflowID: workflowID,
			}); err != nil {
				return false, "", fmt.Errorf("failed to write lease claim: %w", err)
			}
			return true, "", nil
		}
		// Duplicate-id race with another claimant — loop re-reads the
		// winner's entity. Backoff also gives SQLite's writer lock time.
		time.Sleep(time.Duration(attempt+1) * time.Millisecond)
	}

	currentRunner, _, _, found, err := s.leaseClaimState(ctx, workflowID)
	if err == nil && found {
		if currentRunner == runnerID {
			return true, "", nil
		}
		return false, currentRunner, nil
	}
	if insertErr != nil {
		return false, "", fmt.Errorf("failed to insert lease: %w", insertErr)
	}
	return false, "", fmt.Errorf("failed to claim lease after concurrent retries")
}

// RenewLease extends the lease expiry. ok=false means the lease was
// lost (expired and claimed by another runner, or released).
func (s *EntityLeaseStore) RenewLease(workflowID, runnerID string, ttl time.Duration) (bool, error) {
	renewed, _, err := s.RenewLeaseWithValidity(workflowID, runnerID, ttl)
	return renewed, err
}

// RenewLeaseWithValidity extends the lease expiry and reports how long the
// renewed lease remained valid when the database confirmed the write. The
// compare-and-swap alone cannot provide that bound: the write may complete
// after the deadline calculated before it began. Callers that are about to
// activate work can require enough remaining validity for their first
// heartbeat instead of treating a stale successful write as safe ownership.
func (s *EntityLeaseStore) RenewLeaseWithValidity(workflowID, runnerID string, ttl time.Duration) (bool, time.Duration, error) {
	ctx := context.Background()
	now, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		return false, 0, fmt.Errorf("failed to read database clock for lease renewal: %w", err)
	}
	currentRunner, currentExpiry, _, found, err := s.leaseClaimState(ctx, workflowID)
	if err != nil {
		return false, 0, fmt.Errorf("failed to read lease for renewal: %w", err)
	}
	if !found || currentRunner != runnerID {
		return false, 0, nil
	}
	newExpiry := leaseExpiryAt(now, ttl)
	if currentExpiry != newExpiry {
		storageID, err := s.leaseStorageID(ctx, workflowID)
		if err != nil {
			return false, 0, fmt.Errorf("failed to read lease entity: %w", err)
		}
		swapped, err := s.store.AttributeCompareAndSwap(ctx, storageID, leaseAttrClaim,
			leaseClaimValue(currentRunner, currentExpiry), leaseClaimValue(runnerID, newExpiry))
		if err != nil {
			return false, 0, fmt.Errorf("failed to renew lease: %w", err)
		}
		if !swapped {
			return false, 0, nil
		}
	}

	completedAt, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		return false, 0, fmt.Errorf("failed to confirm database clock after lease renewal: %w", err)
	}
	expiresAt, ok := parsePortableSQLTime(newExpiry)
	if !ok {
		return false, 0, nil
	}
	// Some backends (notably SQLite and MySQL's default CURRENT_TIMESTAMP)
	// expose only whole-second precision. completedAt may therefore be the
	// start of the current second, while the write actually confirmed almost
	// one second later. Use the end of that resolution window as the
	// conservative confirmation time rather than overstating the lifetime.
	validFor := expiresAt.Sub(completedAt.Add(time.Second))
	if validFor <= 0 {
		return false, 0, nil
	}
	return true, validFor, nil
}

// ReleaseLease drops the lease if (and only if) runnerID owns it.
func (s *EntityLeaseStore) ReleaseLease(workflowID, runnerID string) error {
	ctx := context.Background()
	currentRunner, _, _, found, err := s.leaseClaimState(ctx, workflowID)
	if err != nil {
		return fmt.Errorf("failed to read lease for release: %w", err)
	}
	if !found || currentRunner != runnerID {
		return nil
	}
	storageID, err := s.leaseStorageID(ctx, workflowID)
	if err != nil {
		return fmt.Errorf("failed to read lease entity: %w", err)
	}
	if _, err := s.store.EntityDelete(ctx, storageID); err != nil {
		return fmt.Errorf("failed to release lease: %w", err)
	}
	return nil
}

// ListLeases returns all workflow leases (expired ones included).
func (s *EntityLeaseStore) ListLeases() ([]WorkflowLease, error) {
	ctx := context.Background()
	entities, err := s.store.EntityList(ctx, entitystore.EntityQuery().
		WithEntityType(leaseEntityType))
	if err != nil {
		return nil, fmt.Errorf("failed to list leases: %w", err)
	}
	leases := make([]WorkflowLease, 0, len(entities))
	for _, e := range entities {
		workflowID, err := s.leaseWorkflowID(ctx, e.ID())
		if err != nil {
			return nil, fmt.Errorf("failed to resolve lease workflow %s: %w", e.ID(), err)
		}
		runnerID, expiresAt, gen, found, err := s.leaseClaimState(ctx, workflowID)
		if err != nil {
			return nil, fmt.Errorf("failed to read lease %s: %w", e.ID(), err)
		}
		if !found {
			continue
		}
		generation, _ := strconv.ParseInt(gen, 10, 64)
		leases = append(leases, WorkflowLease{
			WorkflowID: workflowID,
			RunnerID:   runnerID,
			ExpiresAt:  parseLeaseTime(expiresAt),
			Generation: generation,
		})
	}
	return leases, nil
}

// UpsertRunner registers/refreshes a runner heartbeat entity.
func (s *EntityLeaseStore) UpsertRunner(r Runner) error {
	if r.RunnerID == "" {
		return fmt.Errorf("runner ID is required")
	}
	ctx := context.Background()
	attrs := map[string]string{
		runnerAttrHostname:     r.Hostname,
		runnerAttrVersion:      r.Version,
		runnerAttrLastSeen:     formatPortableSQLTime(time.Now().UTC()),
		runnerAttrRunningCount: strconv.Itoa(r.RunningCount),
	}
	entity, err := s.store.EntityFindByID(ctx, r.RunnerID)
	if err != nil {
		return fmt.Errorf("failed to read runner: %w", err)
	}
	if entity != nil && entity.GetType() == runnerEntityType {
		if err := s.store.AttributesSet(ctx, r.RunnerID, attrs); err != nil {
			return fmt.Errorf("failed to upsert runner: %w", err)
		}
		return nil
	}
	newEntity := entitystore.NewEntity()
	newEntity.SetID(r.RunnerID)
	newEntity.SetType(runnerEntityType)
	if err := s.store.EntityCreate(ctx, newEntity); err != nil {
		return fmt.Errorf("failed to insert runner: %w", err)
	}
	if err := s.store.AttributesSet(ctx, r.RunnerID, attrs); err != nil {
		return fmt.Errorf("failed to write runner attributes: %w", err)
	}
	return nil
}

// ListRunners returns all known runners.
func (s *EntityLeaseStore) ListRunners() ([]Runner, error) {
	ctx := context.Background()
	entities, err := s.store.EntityList(ctx, entitystore.EntityQuery().
		WithEntityType(runnerEntityType))
	if err != nil {
		return nil, fmt.Errorf("failed to list runners: %w", err)
	}
	runners := make([]Runner, 0, len(entities))
	for _, e := range entities {
		attrs, err := s.store.EntityAttributeList(ctx, e.ID())
		if err != nil {
			return nil, fmt.Errorf("failed to read runner %s: %w", e.ID(), err)
		}
		m := map[string]string{}
		for _, a := range attrs {
			m[a.GetKey()] = a.GetValue()
		}
		count, _ := strconv.Atoi(m[runnerAttrRunningCount])
		runners = append(runners, Runner{
			RunnerID:     e.ID(),
			Hostname:     m[runnerAttrHostname],
			Version:      m[runnerAttrVersion],
			LastSeen:     parseLeaseTime(m[runnerAttrLastSeen]),
			RunningCount: count,
		})
	}
	return runners, nil
}

// NewEntityLeaseStoreFromDB builds both the entitystore store and the
// lease store on one *sql.DB — the ergonomic constructor for callers
// that do not already hold a StoreInterface.
func NewEntityLeaseStoreFromDB(sqlDB *sql.DB) (*EntityLeaseStore, error) {
	if sqlDB == nil {
		return nil, fmt.Errorf("entity lease store: sqlDB is nil")
	}
	st, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 sqlDB,
		EntityTableName:    "node_entity",
		AttributeTableName: "node_attribute",
		AutomigrateEnabled: true,
	})
	if err != nil {
		return nil, fmt.Errorf("entity lease store: %w", err)
	}
	return NewEntityLeaseStore(st, sqlDB), nil
}
