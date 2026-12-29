package nodestore

import (
	"context"
	"database/sql"
	"testing"

	"github.com/dracory/entitystore"
	_ "modernc.org/sqlite"
)

// newAutoResealTestEntityStore builds an in-memory entitystore shared
// by the auto-reseal tests; the caller seeds plaintext rows before
// constructing the nodestore so NewStore's boot-time scan sees them.
func newAutoResealTestEntityStore(t *testing.T) (entitystore.StoreInterface, *sql.DB) {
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
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close db: %v", err)
		}
	})
	return entityStore, db
}

// seedPlaintextCredential writes a legacy plaintext credential row
// directly through the entity layer (bypassing the cipher).
func seedPlaintextCredential(t *testing.T, entityStore entitystore.StoreInterface, nodeID string) {
	t.Helper()
	if _, err := entityStore.EntityCreateWithTypeAndAttributes(context.Background(),
		EntityTypeCredential, map[string]string{
			ATTRIBUTE_WORKFLOW_ID: "wf-1",
			ATTRIBUTE_NODE_ID:     nodeID,
			ATTRIBUTE_DATA:        `{"user":"u","password":"p"}`,
		}); err != nil {
		t.Fatalf("seed plaintext credential: %v", err)
	}
}

// TestCredentialAutoResealSealsOnConstruction covers the opt-in boot
// path: a store constructed with CredentialAutoReseal and a cipher
// seals pre-existing plaintext rows before NewStore returns.
func TestCredentialAutoResealSealsOnConstruction(t *testing.T) {
	key := mustKey(0x43)
	cipher, err := NewAESCredentialCipher(key)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	entityStore, _ := newAutoResealTestEntityStore(t)
	seedPlaintextCredential(t, entityStore, "node-a")
	seedPlaintextCredential(t, entityStore, "node-b")

	st, err := NewStore(NewStoreOptions{
		EntityStore:          entityStore,
		CredentialCipher:     cipher,
		CredentialAutoReseal: true,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	ctx := context.Background()
	if n, err := st.CredentialAuditPlaintext(ctx); err != nil || n != 0 {
		t.Fatalf("audit after auto-reseal = %d, %v; want 0, nil", n, err)
	}

	// Values round-trip through the credential store.
	cred, err := st.CredentialFindByNode(ctx, "wf-1", "node-a")
	if err != nil {
		t.Fatalf("CredentialFindByNode: %v", err)
	}
	if cred == nil {
		t.Fatal("auto-resealed credential not found")
	}
	if cred.GetValue("user") != "u" || cred.GetValue("password") != "p" {
		t.Fatal("auto-resealed credential values did not round-trip")
	}
}

// TestCredentialAutoResealDisabledLeavesPlaintext covers the default:
// without the opt-in, construction must not touch plaintext rows.
func TestCredentialAutoResealDisabledLeavesPlaintext(t *testing.T) {
	key := mustKey(0x44)
	cipher, err := NewAESCredentialCipher(key)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	entityStore, _ := newAutoResealTestEntityStore(t)
	seedPlaintextCredential(t, entityStore, "node-a")

	st, err := NewStore(NewStoreOptions{
		EntityStore:      entityStore,
		CredentialCipher: cipher,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if n, err := st.CredentialAuditPlaintext(context.Background()); err != nil || n != 1 {
		t.Fatalf("audit without auto-reseal = %d, %v; want 1, nil", n, err)
	}
}

// TestCredentialAutoResealNoCipherIsNoOp documents the nil-cipher
// contract: with CredentialAutoReseal on but no cipher configured the
// scan is skipped entirely (nothing can be sealed without a cipher)
// and construction succeeds.
func TestCredentialAutoResealNoCipherIsNoOp(t *testing.T) {
	entityStore, _ := newAutoResealTestEntityStore(t)
	seedPlaintextCredential(t, entityStore, "node-a")

	st, err := NewStore(NewStoreOptions{
		EntityStore:          entityStore,
		CredentialAutoReseal: true,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if n, err := st.CredentialAuditPlaintext(context.Background()); err != nil || n != 1 {
		t.Fatalf("audit with nil cipher = %d, %v; want 1, nil", n, err)
	}
}

// TestCredentialAutoResealIdempotent covers the no-op cost path: a
// second store constructed on the same (already sealed) tables finds
// zero plaintext rows and still comes up clean.
func TestCredentialAutoResealIdempotent(t *testing.T) {
	key := mustKey(0x45)
	cipher, err := NewAESCredentialCipher(key)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	entityStore, _ := newAutoResealTestEntityStore(t)
	seedPlaintextCredential(t, entityStore, "node-a")

	opts := NewStoreOptions{
		EntityStore:          entityStore,
		CredentialCipher:     cipher,
		CredentialAutoReseal: true,
	}
	if _, err := NewStore(opts); err != nil {
		t.Fatalf("first NewStore: %v", err)
	}
	st, err := NewStore(opts)
	if err != nil {
		t.Fatalf("second NewStore: %v", err)
	}
	if n, err := st.CredentialAuditPlaintext(context.Background()); err != nil || n != 0 {
		t.Fatalf("audit after second construction = %d, %v; want 0, nil", n, err)
	}
}
