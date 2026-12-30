package nodestore

import (
	"strings"
	"testing"
)

func TestCredentialKeyFromPassphrase(t *testing.T) {
	key := CredentialKeyFromPassphrase("test-passphrase")
	if len(key) != 32 {
		t.Fatalf("key length = %d, want 32", len(key))
	}
	// Deterministic derivation.
	again := CredentialKeyFromPassphrase("test-passphrase")
	if string(key) != string(again) {
		t.Fatal("passphrase derivation is not deterministic")
	}
	// Different passphrases derive different keys.
	other := CredentialKeyFromPassphrase("other-passphrase")
	if string(key) == string(other) {
		t.Fatal("different passphrases derived the same key")
	}
}

func TestCredentialKeyIDFromPassphrase(t *testing.T) {
	id := CredentialKeyIDFromPassphrase("test-passphrase")
	want := CredentialKeyID(CredentialKeyFromPassphrase("test-passphrase"))
	if id != want {
		t.Fatalf("CredentialKeyIDFromPassphrase = %q, want %q", id, want)
	}
}

func TestParseCredentialKeyring(t *testing.T) {
	// Empty values yield no ring.
	for _, v := range []string{"", "   "} {
		ring, err := ParseCredentialKeyring(v)
		if err != nil || ring != nil {
			t.Fatalf("ParseCredentialKeyring(%q) = %v, %v; want nil, nil", v, ring, err)
		}
	}

	pass := "retired-passphrase"
	keyID := CredentialKeyIDFromPassphrase(pass)
	ring, err := ParseCredentialKeyring(`{"` + keyID + `":"` + pass + `"}`)
	if err != nil {
		t.Fatalf("valid keyring rejected: %v", err)
	}
	if len(ring) != 1 {
		t.Fatalf("ring size = %d, want 1", len(ring))
	}
	got := ring[keyID]
	want := CredentialKeyFromPassphrase(pass)
	if string(got) != string(want) {
		t.Fatal("ring key does not match passphrase derivation")
	}

	// Malformed JSON fails.
	if _, err := ParseCredentialKeyring(`{not json`); err == nil {
		t.Fatal("malformed keyring JSON accepted")
	}

	// A keyid that does not match the passphrase's fingerprint fails.
	if _, err := ParseCredentialKeyring(`{"00000000":"some-passphrase"}`); err == nil {
		t.Fatal("keyring entry with mismatched keyid accepted")
	}
	if _, err := ParseCredentialKeyring(`{"` + strings.Repeat("a", 8) + `":"x"}`); err == nil {
		t.Fatal("keyring entry with wrong fingerprint accepted")
	}
}
