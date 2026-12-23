package nodestore

import (
	"strings"
	"testing"
)

func mustKey(b byte) []byte {
	k := make([]byte, 32)
	for i := range k {
		k[i] = b
	}
	return k
}

func TestCredentialKeyIDFormat(t *testing.T) {
	key := mustKey(0x01)
	id := CredentialKeyID(key)
	if len(id) != credentialKeyIDLen {
		t.Fatalf("keyid length = %d, want %d", len(id), credentialKeyIDLen)
	}
	for _, c := range id {
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			t.Fatalf("keyid %q is not lowercase hex", id)
		}
	}
	if CredentialKeyID(mustKey(0x02)) == id {
		t.Fatal("distinct keys produced the same keyid")
	}
}

func TestParseStoredCredentialKeyID(t *testing.T) {
	cipher, err := NewAESCredentialCipher(mustKey(0x01))
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	sealed, err := cipher.Encrypt([]byte(`{"a":"b"}`))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	want := CredentialKeyID(mustKey(0x01))
	if got := ParseStoredCredentialKeyID(sealed); got != want {
		t.Fatalf("ParseStoredCredentialKeyID = %q, want %q (sealed %q...)", got, want, sealed[:12])
	}
	// Legacy "v1:" value without keyid.
	stripped := stripKeyIDForTest(t, sealed)
	if got := ParseStoredCredentialKeyID(stripped); got != "" {
		t.Fatalf("legacy value keyid = %q, want empty", got)
	}
	// Plaintext and empty values carry no keyid.
	for _, v := range []string{`{"a":"b"}`, "", "not-a-sealed-value"} {
		if got := ParseStoredCredentialKeyID(v); got != "" {
			t.Fatalf("ParseStoredCredentialKeyID(%q) = %q, want empty", v, got)
		}
	}
}

// stripKeyIDForTest converts a "v1:<keyid>:<b64>" value into the legacy
// "v1:<b64>" form (same ciphertext, no embedded keyid) — exactly what
// rows written before key rotation support look like.
func stripKeyIDForTest(t *testing.T, sealed string) string {
	t.Helper()
	rest := strings.TrimPrefix(sealed, credentialCipherPrefixV1)
	idx := strings.Index(rest, ":")
	if idx < 0 {
		t.Fatalf("sealed value has no keyid segment: %q", sealed)
	}
	return credentialCipherPrefixV1 + rest[idx+1:]
}

func TestLegacyV1Decrypt(t *testing.T) {
	key := mustKey(0x0a)
	cipher, err := NewAESCredentialCipher(key)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	sealed, err := cipher.Encrypt([]byte(`{"password":"hunter2"}`))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	legacy := stripKeyIDForTest(t, sealed)
	if ParseStoredCredentialKeyID(legacy) != "" {
		t.Fatal("stripped value still carries a keyid")
	}
	back, err := cipher.Decrypt(legacy)
	if err != nil {
		t.Fatalf("legacy v1 decrypt: %v", err)
	}
	if string(back) != `{"password":"hunter2"}` {
		t.Fatalf("legacy round trip mismatch: %s", back)
	}
	// Single-key cipher rejects a value sealed under a different keyid.
	other, err := NewAESCredentialCipher(mustKey(0x0b))
	if err != nil {
		t.Fatalf("other cipher: %v", err)
	}
	if _, err := other.Decrypt(sealed); err == nil {
		t.Fatal("single-key cipher decrypted a value sealed under another keyid")
	}
}

func TestKeyringCredentialCipher(t *testing.T) {
	oldKey, newKey := mustKey(0x11), mustKey(0x22)
	oldKeyID, newKeyID := CredentialKeyID(oldKey), CredentialKeyID(newKey)

	oldCipher, err := NewAESCredentialCipher(oldKey)
	if err != nil {
		t.Fatalf("old cipher: %v", err)
	}
	sealedOld, err := oldCipher.Encrypt([]byte(`{"token":"old-secret"}`))
	if err != nil {
		t.Fatalf("encrypt old: %v", err)
	}
	legacyOld := stripKeyIDForTest(t, sealedOld)

	// Ring: current = newKey; old key still present for reads.
	ring, err := NewKeyringCredentialCipher(newKey, map[string][]byte{
		oldKeyID: oldKey,
	})
	if err != nil {
		t.Fatalf("keyring cipher: %v", err)
	}

	// New writes carry the current keyid.
	sealedNew, err := ring.Encrypt([]byte(`{"token":"new-secret"}`))
	if err != nil {
		t.Fatalf("encrypt new: %v", err)
	}
	if got := ParseStoredCredentialKeyID(sealedNew); got != newKeyID {
		t.Fatalf("new value keyid = %q, want current %q", got, newKeyID)
	}

	// Old-keyid value opens via the ring.
	back, err := ring.Decrypt(sealedOld)
	if err != nil {
		t.Fatalf("decrypt old-keyid value: %v", err)
	}
	if string(back) != `{"token":"old-secret"}` {
		t.Fatalf("old-keyid round trip mismatch: %s", back)
	}

	// Legacy no-keyid value sealed under the OLD key opens via ring fallback.
	back, err = ring.Decrypt(legacyOld)
	if err != nil {
		t.Fatalf("decrypt legacy no-keyid value: %v", err)
	}
	if string(back) != `{"token":"old-secret"}` {
		t.Fatalf("legacy round trip mismatch: %s", back)
	}

	// Legacy no-keyid value sealed under the CURRENT key also opens.
	currentSingle, err := NewAESCredentialCipher(newKey)
	if err != nil {
		t.Fatalf("current cipher: %v", err)
	}
	sealedCur, err := currentSingle.Encrypt([]byte(`{"token":"cur"}`))
	if err != nil {
		t.Fatalf("encrypt current: %v", err)
	}
	if _, err := ring.Decrypt(stripKeyIDForTest(t, sealedCur)); err != nil {
		t.Fatalf("decrypt legacy value under current key: %v", err)
	}

	// A keyid absent from the ring fails closed.
	stranger, err := NewAESCredentialCipher(mustKey(0x33))
	if err != nil {
		t.Fatalf("stranger cipher: %v", err)
	}
	sealedStranger, err := stranger.Encrypt([]byte(`{"x":"y"}`))
	if err != nil {
		t.Fatalf("encrypt stranger: %v", err)
	}
	if _, err := ring.Decrypt(sealedStranger); err == nil {
		t.Fatal("keyring decrypted a value under an unknown keyid")
	}

	// Plaintext still passes through.
	plain, err := ring.Decrypt(`{"token":"plain"}`)
	if err != nil || string(plain) != `{"token":"plain"}` {
		t.Fatalf("plaintext passthrough failed: %q %v", plain, err)
	}
}

func TestKeyringCredentialCipherValidation(t *testing.T) {
	if _, err := NewKeyringCredentialCipher(mustKey(0x01), map[string][]byte{
		"bad": mustKey(0x02)[:16],
	}); err == nil {
		t.Fatal("short ring key accepted")
	}
	// A ring entry claiming the current keyid with DIFFERENT key bytes
	// is rejected — Encrypt would otherwise seal under a key that does
	// not match its advertised fingerprint.
	k := mustKey(0x05)
	kid := CredentialKeyID(k)
	if _, err := NewKeyringCredentialCipher(k, map[string][]byte{kid: mustKey(0x06)}); err == nil {
		t.Fatal("ring entry colliding with current keyid but different key accepted")
	}
	// The same keyid with identical bytes is fine.
	if _, err := NewKeyringCredentialCipher(k, map[string][]byte{kid: k}); err != nil {
		t.Fatalf("ring entry matching current key rejected: %v", err)
	}
}
