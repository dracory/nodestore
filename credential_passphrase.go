package nodestore

import (
	"crypto/sha256"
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
// sealed values, see CredentialKeyID) to the passphrase it was derived
// from — into the keyid→32-byte-key map NewKeyringCredentialCipher
// expects. Old keys in the ring remain usable for decryption only.
//
// Every entry's keyid MUST equal the fingerprint derived from its
// passphrase — mismatches fail loudly at parse time rather than
// silently failing to decrypt later. An empty or whitespace value
// yields a nil map (no ring). Example:
//
//	{"a1b2c3d4":"old-passphrase"}
func ParseCredentialKeyring(keyringJSON string) (map[string][]byte, error) {
	raw := strings.TrimSpace(keyringJSON)
	if raw == "" {
		return nil, nil
	}
	var passphrases map[string]string
	if err := json.Unmarshal([]byte(raw), &passphrases); err != nil {
		return nil, fmt.Errorf("credential keyring is not a valid JSON object of keyid→passphrase: %w", err)
	}
	if len(passphrases) == 0 {
		return nil, nil
	}
	ring := make(map[string][]byte, len(passphrases))
	for keyID, passphrase := range passphrases {
		key := CredentialKeyFromPassphrase(passphrase)
		if derived := CredentialKeyID(key); derived != keyID {
			return nil, fmt.Errorf("credential keyring entry keyid %q does not match the fingerprint %q derived from its passphrase — fix the keyid or the passphrase", keyID, derived)
		}
		ring[keyID] = key
	}
	return ring, nil
}
