package nodestore

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// CredentialKeyFromPassphrase derives the 32-byte AES-256 key a
// CredentialCipher needs from a human-supplied passphrase: the
// passphrase is SHA-256'd, so any high-entropy passphrase works and no
// separate key file is required. This is a key-derivation convention,
// not a KDF — callers needing memory-hard derivation should derive the
// passphrase elsewhere and pass the result here.
func CredentialKeyFromPassphrase(passphrase string) []byte {
	sum := sha256.Sum256([]byte(passphrase))
	key := make([]byte, 32)
	copy(key, sum[:])
	return key
}

// CredentialKeyIDFromPassphrase returns the non-secret fingerprint
// (CredentialKeyID) of the key derived from passphrase — the value
// sealed rows carry as their keyid and rotation tooling verifies
// against.
func CredentialKeyIDFromPassphrase(passphrase string) string {
	return CredentialKeyID(CredentialKeyFromPassphrase(passphrase))
}

// ParseCredentialKeyring parses a credential keyring — a JSON object
// mapping each retired key's fingerprint (the "keyid" embedded in
// sealed values, see CredentialKeyID) to the secret that produced the
// key — into the keyid→32-byte-key map NewKeyringCredentialCipher
// expects. Old keys in the ring remain usable for decryption only.
//
// Values are passphrases by default. The explicit tagged forms are:
//
//   - "passphrase:<text>" — derive with CredentialKeyFromPassphrase
//   - "hex:<64 hex chars>" — use the decoded 32-byte key directly
//   - "base64:<base64>" — use the decoded 32-byte key directly
//   - "raw:<32 bytes>" — use the exact 32-byte string directly
//
// Unprefixed values remain passphrases for backward compatibility. If a
// passphrase itself starts with one of the tags above, prefix it with
// "passphrase:" to preserve passphrase semantics.
//
// Every entry's keyid MUST equal the fingerprint of the resulting key —
// mismatches fail loudly at parse time rather than silently failing to
// decrypt later. An empty or whitespace value yields a nil map (no
// ring). Examples:
//
//	{"a1b2c3d4":"old-passphrase"}
//	{"e5f60708":"hex:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
func ParseCredentialKeyring(keyringJSON string) (map[string][]byte, error) {
	raw := strings.TrimSpace(keyringJSON)
	if raw == "" {
		return nil, nil
	}
	var secrets map[string]string
	if err := json.Unmarshal([]byte(raw), &secrets); err != nil {
		return nil, fmt.Errorf("credential keyring is not a valid JSON object of keyid→secret: %w", err)
	}
	if len(secrets) == 0 {
		return nil, nil
	}
	ring := make(map[string][]byte, len(secrets))
	for keyID, secret := range secrets {
		key, err := credentialKeyringKey(secret)
		if err != nil {
			return nil, fmt.Errorf("credential keyring entry keyid %q: %w", keyID, err)
		}
		if derived := CredentialKeyID(key); derived != keyID {
			return nil, fmt.Errorf("credential keyring entry keyid %q does not match the fingerprint %q derived from its secret — fix the keyid or the secret", keyID, derived)
		}
		ring[keyID] = key
	}
	return ring, nil
}

func credentialKeyringKey(secret string) ([]byte, error) {
	if passphrase, ok := strings.CutPrefix(secret, "passphrase:"); ok {
		return CredentialKeyFromPassphrase(passphrase), nil
	}
	if encoded, ok := strings.CutPrefix(secret, "hex:"); ok {
		return decodeCredentialKeyringKey("hex", encoded, hex.DecodeString)
	}
	if encoded, ok := strings.CutPrefix(secret, "base64:"); ok {
		return decodeCredentialKeyringKey("base64", encoded, base64.StdEncoding.DecodeString)
	}
	if raw, ok := strings.CutPrefix(secret, "raw:"); ok {
		if len(raw) != 32 {
			return nil, fmt.Errorf("raw key must be exactly 32 bytes, got %d", len(raw))
		}
		return []byte(raw), nil
	}
	return CredentialKeyFromPassphrase(secret), nil
}

func decodeCredentialKeyringKey(format, encoded string, decode func(string) ([]byte, error)) ([]byte, error) {
	key, err := decode(strings.TrimSpace(encoded))
	if err != nil {
		return nil, fmt.Errorf("%s key is not valid %s encoding", format, format)
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("%s key must decode to exactly 32 bytes, got %d", format, len(key))
	}
	return key, nil
}
