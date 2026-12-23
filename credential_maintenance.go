package nodestore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/dracory/entitystore"
)

// == ERRORS ==================================================================

// ErrCredentialRotationIncomplete is returned after an applied
// CredentialRotateKeys run when credential rows still carry a keyid
// other than the current key's — i.e. rows the cipher can still open
// but that were not re-sealed, or rows that failed outright. The
// retired key must stay in the caller's keyring until this is zero.
var ErrCredentialRotationIncomplete = errors.New(
	"credential rows remain under a non-current key after rotation")

// ErrPlaintextCredentialsRemain is returned after an applied
// CredentialResealPlaintext run when credential rows still hold
// non-sealed ATTRIBUTE_DATA values.
var ErrPlaintextCredentialsRemain = errors.New(
	"plaintext credential rows remain after reseal")

// == STATS ===================================================================

// CredentialRotateStats counts credential rows inspected and re-sealed
// by CredentialRotateKeys. It carries no secret material — only counts
// and the non-secret key fingerprint involved.
type CredentialRotateStats struct {
	// Total credential entities found in the store.
	Total int
	// CurrentKeyID is the fingerprint the store's cipher embeds in
	// new sealed values (CredentialCipher.KeyID).
	CurrentKeyID string
	// Stale rows whose stored key fingerprint differs from
	// CurrentKeyID — covers rows sealed under a retired key, legacy
	// "v1:" rows with no embedded keyid, and plaintext rows.
	Stale int
	// Rows already sealed under CurrentKeyID (untouched).
	Current int
	// Rows successfully rewritten under CurrentKeyID (apply only).
	Resealed int
	// Rows that failed to read or rewrite.
	Failed int
	// Stale rows still present after an applied rotation (0 = clean).
	Remaining int
}

// CredentialResealStats counts credential rows inspected and rewritten
// by CredentialResealPlaintext. It carries no secret material.
type CredentialResealStats struct {
	// Total credential entities found in the store.
	Total int
	// Plaintext credential entities whose ATTRIBUTE_DATA lacked the
	// sealed "v1:" prefix.
	Plaintext int
	// Rows successfully rewritten sealed (apply mode only).
	Resealed int
	// Rows that failed to read or rewrite.
	Failed int
	// Non-sealed rows still present after an applied reseal (0 = clean).
	Remaining int
}

// == STORE METHODS ===========================================================

// CredentialAuditPlaintext counts credential entities whose stored
// ATTRIBUTE_DATA is not cipher-sealed (missing or lacking the "v1:"
// prefix — legacy plaintext rows written before a cipher was
// configured). It is a read-only count: no values are inspected beyond
// the prefix and none are returned or logged. Boot paths use it to
// surface leftover plaintext rows loudly; it never fails on a nil
// cipher because counting needs no decryption.
func (st *Store) CredentialAuditPlaintext(ctx context.Context) (int, error) {
	ids, err := st.plaintextCredentialIDs(ctx)
	if err != nil {
		return 0, err
	}
	return len(ids), nil
}

// CredentialResealPlaintext finds every credential entity whose
// ATTRIBUTE_DATA attribute is not cipher-sealed and, when apply is
// true, rewrites each through CredentialUpdate so the store's
// CredentialCipher seals it at rest. When apply is false it is a dry
// run: counts only, writes nothing.
//
// Detection reads the raw attribute through the entity store because
// CredentialInterface only exposes decrypted values — the
// sealed/plaintext distinction is not visible above the entity layer.
// Secret values are never logged or returned; stats carry counts only.
//
// Apply requires a configured CredentialCipher: resealing under a nil
// cipher would rewrite rows as plaintext again, so the call returns an
// error (with the dry-run-style stats populated) instead.
//
// The operation is idempotent and resumable: sealed rows are skipped,
// so re-running after an interruption only touches what remains. After
// an applied run it re-scans and returns ErrPlaintextCredentialsRemain
// (with stats) if any non-sealed or failed row is left.
func (st *Store) CredentialResealPlaintext(ctx context.Context, apply bool) (*CredentialResealStats, error) {
	plaintextIDs, err := st.plaintextCredentialIDs(ctx)
	if err != nil {
		return nil, err
	}

	stats := &CredentialResealStats{Plaintext: len(plaintextIDs)}

	// Total count for reporting: plaintext + already-sealed rows.
	total, err := st.countCredentialEntities(ctx)
	if err != nil {
		return nil, err
	}
	stats.Total = total

	if !apply {
		return stats, nil
	}
	if st.credentialCipher == nil {
		return stats, errors.New(
			"credential reseal: store has no credential cipher — refusing to rewrite rows without sealing them")
	}

	if err := st.resealCredentialRows(ctx, plaintextIDs, stats); err != nil {
		return stats, err
	}

	// Verify: re-scan raw attributes — zero non-sealed rows must remain.
	remaining, err := st.plaintextCredentialIDs(ctx)
	if err != nil {
		return stats, err
	}
	stats.Remaining = len(remaining)
	if stats.Remaining > 0 || stats.Failed > 0 {
		return stats, fmt.Errorf("%w: %d plaintext row(s), %d failed",
			ErrPlaintextCredentialsRemain, stats.Remaining, stats.Failed)
	}
	return stats, nil
}

// CredentialRotateKeys re-seals every credential row that is not
// already under the key fingerprint the store's cipher embeds in new
// writes, rewriting each through CredentialUpdate so the cipher seals
// it under the current key with an embedded keyid. Rows sealed under
// retired keys remain readable throughout via a keyring cipher — this
// operation is what empties the ring.
//
// The target keyid is read from the cipher itself
// (CredentialCipher.KeyID), so callers never pass key material: the
// same cipher that opens old-key rows seals the rewrites under the
// current key. A nil cipher or a cipher that does not expose KeyID()
// returns an error — rotation cannot verify what "current" means.
//
// Detection reads the raw attribute via the entity store because
// CredentialInterface only exposes decrypted values — the stored key
// fingerprint is not visible above the entity layer. Only keyids
// (non-secret fingerprints) and counts are inspected or logged; secret
// values never leave this layer.
//
// The operation is idempotent and resumable: rows already under the
// current key are skipped, so re-running after an interruption only
// touches what remains. When apply is false the call is a dry run: it
// counts stale rows and writes nothing. After an applied run it
// re-scans and returns ErrCredentialRotationIncomplete (with stats) if
// any row still carries a non-current keyid or failed to rewrite — the
// retired key must stay configured until Remaining is zero.
func (st *Store) CredentialRotateKeys(ctx context.Context, apply bool) (*CredentialRotateStats, error) {
	currentKeyID, err := st.credentialSealKeyID()
	if err != nil {
		return nil, err
	}

	staleIDs, current, err := st.credentialKeyIDCounts(ctx, currentKeyID)
	if err != nil {
		return nil, err
	}

	stats := &CredentialRotateStats{
		Total:        current + len(staleIDs),
		CurrentKeyID: currentKeyID,
		Stale:        len(staleIDs),
		Current:      current,
	}

	if !apply {
		return stats, nil
	}

	if err := st.resealCredentialRows(ctx, staleIDs, stats); err != nil {
		return stats, err
	}

	// Verify: re-scan raw attributes — zero rows under a non-current
	// keyid must remain before the old key can leave the ring.
	remainingIDs, _, err := st.credentialKeyIDCounts(ctx, currentKeyID)
	if err != nil {
		return stats, err
	}
	stats.Remaining = len(remainingIDs)
	if stats.Remaining > 0 || stats.Failed > 0 {
		return stats, fmt.Errorf("%w: %d row(s) still under a non-current keyid, %d failed",
			ErrCredentialRotationIncomplete, stats.Remaining, stats.Failed)
	}
	return stats, nil
}

// credentialSealKeyID returns the fingerprint the store's cipher
// embeds in new sealed values. Rotation needs it to classify stored
// rows; ciphers that cannot report a key fingerprint are rejected.
func (st *Store) credentialSealKeyID() (string, error) {
	if st.credentialCipher == nil {
		return "", errors.New(
			"credential rotate: store has no credential cipher — configure one before rotating keys")
	}
	type keyIDer interface{ KeyID() string }
	k, ok := st.credentialCipher.(keyIDer)
	if !ok {
		return "", errors.New(
			"credential rotate: credential cipher does not expose a key fingerprint (KeyID)")
	}
	if id := k.KeyID(); id != "" {
		return id, nil
	}
	return "", errors.New("credential rotate: credential cipher reports an empty key fingerprint")
}

// resealCredentialRows rewrites each listed credential through
// CredentialUpdate so the store's cipher re-marshals and seals it.
// GetValues already returns plaintext for rows sealed under any key in
// the ring or for legacy plaintext rows, so the round-trip is lossless.
// Per-row failures are counted on stats.Failed and logged via the
// store logger — entity IDs and error strings only, never values.
func (st *Store) resealCredentialRows(ctx context.Context, ids []string, stats resealStats) error {
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		credential, err := st.CredentialFindByID(ctx, id)
		if err != nil {
			stats.incFailed()
			st.logger.Warn("credential maintenance: failed to load credential entity",
				"entity_id", id, "error", err.Error())
			continue
		}
		if credential == nil {
			stats.incFailed()
			st.logger.Warn("credential maintenance: credential entity not found",
				"entity_id", id)
			continue
		}
		values := credential.GetValues()
		credential.SetValues(values)
		if err := st.CredentialUpdate(ctx, credential); err != nil {
			stats.incFailed()
			st.logger.Warn("credential maintenance: failed to reseal credential entity",
				"entity_id", id, "error", err.Error())
			continue
		}
		stats.incResealed()
	}
	return nil
}

// resealStats is the shared counter surface of CredentialResealStats
// and CredentialRotateStats (both carry Failed/Resealed).
type resealStats interface {
	incFailed()
	incResealed()
}

func (s *CredentialResealStats) incFailed()   { s.Failed++ }
func (s *CredentialResealStats) incResealed() { s.Resealed++ }
func (s *CredentialRotateStats) incFailed()   { s.Failed++ }
func (s *CredentialRotateStats) incResealed() { s.Resealed++ }

// credentialScanEntities lists all credential-type entities with
// attributes prefetched so GetTempKeys carries the raw (still
// sealed-or-plain) ATTRIBUTE_DATA value.
func (st *Store) credentialScanEntities(ctx context.Context) ([]entitystore.EntityInterface, error) {
	return st.entityStore.EntityList(ctx, entitystore.EntityQuery().
		WithEntityType(EntityTypeCredential).
		WithPrefetchAttributes())
}

// plaintextCredentialIDs returns the IDs of credential entities whose
// ATTRIBUTE_DATA value is missing or not "v1:"-prefixed (i.e. not
// cipher-sealed). Only IDs are returned — attribute values are secrets
// and must never leave this layer.
func (st *Store) plaintextCredentialIDs(ctx context.Context) ([]string, error) {
	entities, err := st.credentialScanEntities(ctx)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, entity := range entities {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data := entity.GetTempKeys()[ATTRIBUTE_DATA]
		if !strings.HasPrefix(data, credentialCipherPrefixV1) {
			ids = append(ids, entity.GetID())
		}
	}
	return ids, nil
}

// credentialKeyIDCounts scans every credential entity's raw
// ATTRIBUTE_DATA and returns the IDs of rows whose stored key
// fingerprint differs from currentKeyID (stale: retired key, legacy
// no-keyid, or plaintext) plus the count of rows already current.
// Only IDs and fingerprints are handled — never attribute values.
func (st *Store) credentialKeyIDCounts(ctx context.Context, currentKeyID string) (staleIDs []string, current int, err error) {
	entities, err := st.credentialScanEntities(ctx)
	if err != nil {
		return nil, 0, err
	}
	for _, entity := range entities {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		stored := entity.GetTempKeys()[ATTRIBUTE_DATA]
		if ParseStoredCredentialKeyID(stored) == currentKeyID {
			current++
			continue
		}
		staleIDs = append(staleIDs, entity.GetID())
	}
	return staleIDs, current, nil
}

func (st *Store) countCredentialEntities(ctx context.Context) (int, error) {
	entities, err := st.credentialScanEntities(ctx)
	if err != nil {
		return 0, err
	}
	return len(entities), nil
}
