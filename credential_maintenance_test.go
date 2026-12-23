package nodestore

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/dracory/entitystore"
	_ "modernc.org/sqlite"
)

// newMaintenanceTestStore builds an in-memory entitystore plus a
// nodestore Store with the given cipher (nil = plaintext legacy mode).
func newMaintenanceTestStore(t *testing.T, cipher CredentialCipher) (*Store, entitystore.StoreInterface) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	entityStore, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 db,
		EntityTableName:    "entity",
		AttributeTableName: "attribute",
		AutomigrateEnabled: true,
	})
	if err != nil {
		t.Fatalf("entitystore: %v", err)
	}
	st, err := NewStore(NewStoreOptions{EntityStore: entityStore, CredentialCipher: cipher})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close db: %v", err)
		}
	})
	return st, entityStore
}

// TestCredentialResealPlaintext covers the plaintext-reseal path:
// legacy plaintext credential rows are counted in dry-run, sealed on
// apply, verified clean afterwards, and values round-trip — without
// ever exposing secret material.
func TestCredentialResealPlaintext(t *testing.T) {
	key := mustKey(0x42)
	cipher, err := NewAESCredentialCipher(key)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	st, entityStore := newMaintenanceTestStore(t, cipher)
	ctx := context.Background()

	// Seed two plaintext credential rows plus one already-sealed row.
	plainJSON := `{"user":"u","password":"p"}`
	for i, nodeID := range []string{"node-a", "node-b"} {
		if _, err := entityStore.EntityCreateWithTypeAndAttributes(ctx,
			EntityTypeCredential, map[string]string{
				ATTRIBUTE_WORKFLOW_ID: "wf-1",
				ATTRIBUTE_NODE_ID:     nodeID,
				ATTRIBUTE_DATA:        plainJSON,
			}); err != nil {
			t.Fatalf("seed plaintext credential %d: %v", i, err)
		}
	}
	if err := st.CredentialCreate(ctx,
		NewCredential("wf-1", "node-c").SetValues(map[string]string{
			"user": "u", "password": "p",
		})); err != nil {
		t.Fatalf("seed sealed credential: %v", err)
	}

	// Audit agrees with the dry-run count.
	if n, err := st.CredentialAuditPlaintext(ctx); err != nil || n != 2 {
		t.Fatalf("audit = %d, %v; want 2, nil", n, err)
	}

	// Dry run: counts plaintext rows, writes nothing.
	stats, err := st.CredentialResealPlaintext(ctx, false)
	if err != nil {
		t.Fatalf("dry-run reseal: %v", err)
	}
	if stats.Total != 3 || stats.Plaintext != 2 || stats.Resealed != 0 {
		t.Fatalf("unexpected dry-run stats: %+v", stats)
	}
	if stats.Remaining != 0 {
		t.Fatalf("dry-run must not report remaining rows, got %+v", stats)
	}

	// Apply: plaintext rows are rewritten sealed.
	stats, err = st.CredentialResealPlaintext(ctx, true)
	if err != nil {
		t.Fatalf("apply reseal: %v", err)
	}
	if stats.Resealed != 2 || stats.Failed != 0 || stats.Remaining != 0 {
		t.Fatalf("unexpected apply stats: %+v", stats)
	}

	// Values still round-trip through the credential store.
	cred, err := st.CredentialFindByNode(ctx, "wf-1", "node-a")
	if err != nil {
		t.Fatalf("CredentialFindByNode: %v", err)
	}
	if cred == nil {
		t.Fatal("resealed credential not found")
	}
	if cred.GetValue("user") != "u" || cred.GetValue("password") != "p" {
		t.Fatal("resealed credential values did not round-trip")
	}

	// Idempotent: a second apply finds nothing to do.
	stats, err = st.CredentialResealPlaintext(ctx, true)
	if err != nil {
		t.Fatalf("second apply: %v", err)
	}
	if stats.Plaintext != 0 || stats.Resealed != 0 {
		t.Fatalf("expected clean second apply, got %+v", stats)
	}
}

// TestCredentialResealPlaintextRequiresCipher ensures the reseal path
// cannot report success without a credential cipher — resealing under
// plaintext storage would rewrite rows as plaintext again.
func TestCredentialResealPlaintextRequiresCipher(t *testing.T) {
	st, entityStore := newMaintenanceTestStore(t, nil)
	ctx := context.Background()

	if _, err := entityStore.EntityCreateWithTypeAndAttributes(ctx,
		EntityTypeCredential, map[string]string{
			ATTRIBUTE_WORKFLOW_ID: "wf-1",
			ATTRIBUTE_NODE_ID:     "node-a",
			ATTRIBUTE_DATA:        `{"user":"u"}`,
		}); err != nil {
		t.Fatalf("seed credential: %v", err)
	}

	stats, err := st.CredentialResealPlaintext(ctx, true)
	if err == nil {
		t.Fatal("expected reseal under nil cipher to fail")
	}
	if stats == nil || stats.Plaintext != 1 {
		t.Fatalf("expected plaintext count reported, got %+v", stats)
	}
	if !strings.Contains(err.Error(), "cipher") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestCredentialRotateKeys covers the key-rotation path end to end:
// rows sealed under K1 (with keyid), a legacy no-keyid row, and a
// plaintext row are all counted stale, re-sealed under K2 on apply,
// verified clean, and decryptable after K1 leaves the keyring.
func TestCredentialRotateKeys(t *testing.T) {
	ctx := context.Background()
	oldKey, newKey := mustKey(0x11), mustKey(0x22)
	oldKeyID, newKeyID := CredentialKeyID(oldKey), CredentialKeyID(newKey)

	oldCipher, err := NewAESCredentialCipher(oldKey)
	if err != nil {
		t.Fatalf("old cipher: %v", err)
	}
	stOld, entityStore := newMaintenanceTestStore(t, oldCipher)

	// Seed one K1-sealed credential.
	if err := stOld.CredentialCreate(ctx,
		NewCredential("wf-1", "node-a").SetValues(map[string]string{
			"user": "u", "password": "p",
		})); err != nil {
		t.Fatalf("seed K1 credential: %v", err)
	}

	// Seed a legacy no-keyid "v1:" row and a plaintext row directly at
	// the entity layer (values are test fixtures, not real secrets).
	credA, err := stOld.CredentialFindByNode(ctx, "wf-1", "node-a")
	if err != nil || credA == nil {
		t.Fatalf("find seeded credential: %v", err)
	}
	attrs, err := entityStore.EntityAttributeList(ctx, credA.GetID())
	if err != nil {
		t.Fatalf("EntityAttributeList: %v", err)
	}
	var sealedK1 string
	for _, a := range attrs {
		if a.GetKey() == ATTRIBUTE_DATA {
			sealedK1 = a.GetValue()
		}
	}
	if ParseStoredCredentialKeyID(sealedK1) != oldKeyID {
		t.Fatalf("seeded row keyid = %q, want %q",
			ParseStoredCredentialKeyID(sealedK1), oldKeyID)
	}
	legacyJSON := stripKeyIDForTest(t, sealedK1)
	for i, data := range []string{legacyJSON, `{"user":"u","password":"p"}`} {
		nodeID := []string{"node-legacy", "node-plain"}[i]
		if _, err := entityStore.EntityCreateWithTypeAndAttributes(ctx,
			EntityTypeCredential, map[string]string{
				ATTRIBUTE_WORKFLOW_ID: "wf-1",
				ATTRIBUTE_NODE_ID:     nodeID,
				ATTRIBUTE_DATA:        data,
			}); err != nil {
			t.Fatalf("seed row %d: %v", i, err)
		}
	}

	// Phase 2: K2 current, K1 retained in the keyring.
	ring, err := NewKeyringCredentialCipher(newKey, map[string][]byte{oldKeyID: oldKey})
	if err != nil {
		t.Fatalf("keyring cipher: %v", err)
	}
	stNew, err := NewStore(NewStoreOptions{EntityStore: entityStore, CredentialCipher: ring})
	if err != nil {
		t.Fatalf("NewStore (K2+ring): %v", err)
	}

	// Dry run: all three rows are stale, nothing written.
	stats, err := stNew.CredentialRotateKeys(ctx, false)
	if err != nil {
		t.Fatalf("dry-run rotate: %v", err)
	}
	if stats.Total != 3 || stats.Stale != 3 || stats.Current != 0 || stats.Resealed != 0 {
		t.Fatalf("unexpected dry-run stats: %+v", stats)
	}
	if stats.CurrentKeyID != newKeyID {
		t.Fatalf("CurrentKeyID = %q, want %q", stats.CurrentKeyID, newKeyID)
	}

	// Apply: every stale row re-seals under K2.
	stats, err = stNew.CredentialRotateKeys(ctx, true)
	if err != nil {
		t.Fatalf("apply rotate: %v", err)
	}
	if stats.Resealed != 3 || stats.Failed != 0 || stats.Remaining != 0 {
		t.Fatalf("unexpected apply stats: %+v", stats)
	}

	// Values round-trip through the keyring store.
	for _, nodeID := range []string{"node-a", "node-legacy", "node-plain"} {
		cred, err := stNew.CredentialFindByNode(ctx, "wf-1", nodeID)
		if err != nil {
			t.Fatalf("CredentialFindByNode %s: %v", nodeID, err)
		}
		if cred == nil {
			t.Fatalf("credential %s not found after rotate", nodeID)
		}
		if cred.GetValue("user") != "u" || cred.GetValue("password") != "p" {
			t.Fatalf("credential %s values did not round-trip: %v", nodeID, cred.GetValues())
		}
	}

	// Idempotent: a second apply finds nothing stale.
	stats, err = stNew.CredentialRotateKeys(ctx, true)
	if err != nil {
		t.Fatalf("second apply: %v", err)
	}
	if stats.Stale != 0 || stats.Resealed != 0 || stats.Remaining != 0 {
		t.Fatalf("expected clean second apply, got %+v", stats)
	}

	// Phase 3: K1 retired — a K2-only store must still open every row,
	// proving they were genuinely re-sealed (not just ring-readable).
	finalCipher, err := NewAESCredentialCipher(newKey)
	if err != nil {
		t.Fatalf("final cipher: %v", err)
	}
	stFinal, err := NewStore(NewStoreOptions{EntityStore: entityStore, CredentialCipher: finalCipher})
	if err != nil {
		t.Fatalf("NewStore (K2 only): %v", err)
	}
	cred, err := stFinal.CredentialFindByNode(ctx, "wf-1", "node-a")
	if err != nil {
		t.Fatalf("decrypt after K1 retired: %v", err)
	}
	if cred == nil || cred.GetValue("password") != "p" {
		t.Fatal("credential unreadable after K1 retired — row was not re-sealed under K2")
	}
}

// TestCredentialRotateKeysRequiresKeyID ensures rotation refuses to
// run when the cipher cannot report which key new writes carry.
func TestCredentialRotateKeysRequiresKeyID(t *testing.T) {
	st, _ := newMaintenanceTestStore(t, nil)
	if _, err := st.CredentialRotateKeys(context.Background(), false); err == nil {
		t.Fatal("expected rotate under nil cipher to fail")
	}

	// A cipher without KeyID() is rejected even though it can seal.
	st2, _ := newMaintenanceTestStore(t, &noKeyIDCipher{CredentialCipher: mustAES(t)})
	if _, err := st2.CredentialRotateKeys(context.Background(), false); err == nil {
		t.Fatal("expected rotate with keyid-less cipher to fail")
	}
}

// noKeyIDCipher wraps a CredentialCipher hiding its KeyID method.
type noKeyIDCipher struct{ CredentialCipher }

func mustAES(t *testing.T) CredentialCipher {
	t.Helper()
	c, err := NewAESCredentialCipher(mustKey(0x01))
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	return c
}

// TestCredentialAuditPlaintext covers the store-level audit count: it
// reports unsealed credential rows and is cipher-agnostic.
func TestCredentialAuditPlaintext(t *testing.T) {
	cipher, err := NewAESCredentialCipher(mustKey(0x07))
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	st, entityStore := newMaintenanceTestStore(t, cipher)
	ctx := context.Background()

	if n, err := st.CredentialAuditPlaintext(ctx); err != nil || n != 0 {
		t.Fatalf("empty audit = %d, %v; want 0, nil", n, err)
	}
	if _, err := entityStore.EntityCreateWithTypeAndAttributes(ctx,
		EntityTypeCredential, map[string]string{
			ATTRIBUTE_WORKFLOW_ID: "wf-1",
			ATTRIBUTE_NODE_ID:     "node-plain",
			ATTRIBUTE_DATA:        `{"user":"u"}`,
		}); err != nil {
		t.Fatalf("seed plaintext row: %v", err)
	}
	if err := st.CredentialCreate(ctx,
		NewCredential("wf-1", "node-sealed").SetValues(map[string]string{
			"user": "u",
		})); err != nil {
		t.Fatalf("seed sealed row: %v", err)
	}
	if n, err := st.CredentialAuditPlaintext(ctx); err != nil || n != 1 {
		t.Fatalf("audit = %d, %v; want 1, nil", n, err)
	}
}
