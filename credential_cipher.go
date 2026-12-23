package nodestore

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// CredentialCipher seals the credential value map before it is
// persisted into the entity attribute (encryption at rest) and opens
// it on read. The Node-RED analogue is flows_cred.json's
// credentialSecret.
type CredentialCipher interface {
	// Encrypt returns the sealed (self-describing) form of plaintext.
	Encrypt(plaintext []byte) (string, error)
	// Decrypt opens a sealed value. Implementations must pass
	// through values that are not in their sealed format so legacy
	// plaintext rows still decode.
	Decrypt(sealed string) ([]byte, error)
	// KeyID is OPTIONAL: implementations that seal under an
	// identifiable key should expose KeyID() string returning the
	// non-secret fingerprint embedded in sealed values (see
	// CredentialKeyID). Store maintenance operations such as
	// CredentialRotateKeys require it; ciphers without it cannot
	// report which key new writes carry.
}

// Sealed credential formats:
//
//	v1:<keyid>:<base64(nonce||ct||tag)>  current format; keyid identifies
//	                                     which keyring key sealed it
//	v1:<base64(nonce||ct||tag)>          legacy format written before
//	                                     key rotation support; the keyid
//	                                     is implicit (the then-current key)
//
// Plaintext JSON rows carry no "v1:" prefix at all and pass through
// Decrypt unchanged. The version tag lets a future cipher change
// coexist with rows written today.
const (
	credentialCipherPrefixV1 = "v1:"
	// credentialKeyIDLen is the length of the non-secret key
	// fingerprint embedded in sealed values (8 hex chars = 32 bits of
	// SHA-256(key)).
	credentialKeyIDLen = 8
)

// CredentialKeyID returns the non-secret fingerprint of a 32-byte
// cipher key: the first 8 hex characters of SHA-256(key). It is safe to
// log and embed in sealed values — it identifies which key sealed a
// row without revealing the key.
func CredentialKeyID(key []byte) string {
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:])[:credentialKeyIDLen]
}

// ParseStoredCredentialKeyID extracts the key fingerprint from a raw
// stored ATTRIBUTE_DATA value. It returns "" for plaintext rows and for
// legacy "v1:" values sealed before key rotation support (no embedded
// keyid). Only the keyid — never the sealed payload — is returned, so
// the result is safe to count and log.
func ParseStoredCredentialKeyID(stored string) string {
	if !strings.HasPrefix(stored, credentialCipherPrefixV1) {
		return ""
	}
	rest := strings.TrimPrefix(stored, credentialCipherPrefixV1)
	if len(rest) <= credentialKeyIDLen+1 || rest[credentialKeyIDLen] != ':' {
		return ""
	}
	candidate := rest[:credentialKeyIDLen]
	if !isHexString(candidate) {
		return ""
	}
	return candidate
}

func isHexString(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F') {
			return false
		}
	}
	return len(s) > 0
}

// aesGCMCredentialCipher seals credential payloads with AES-256-GCM:
// a fresh random nonce per write, prepended to the ciphertext and the
// whole blob base64'd behind the "v1:<keyid>:" prefix.
type aesGCMCredentialCipher struct {
	key   []byte
	keyID string
	gcm   cipher.AEAD
}

// NewAESCredentialCipher returns a CredentialCipher using AES-256-GCM
// with the given 32-byte key. The key is copied — callers may zero
// their buffer afterwards.
func NewAESCredentialCipher(key []byte) (CredentialCipher, error) {
	gcm, err := aesGCMForKey(key)
	if err != nil {
		return nil, err
	}
	k := make([]byte, 32)
	copy(k, key)
	return &aesGCMCredentialCipher{key: k, keyID: CredentialKeyID(k), gcm: gcm}, nil
}

// KeyID returns the non-secret fingerprint this cipher embeds in the
// values it seals — the same value ParseStoredCredentialKeyID extracts
// from stored rows. Store maintenance operations (rotation, reseal)
// use it to know which keyid new writes will carry; it is safe to log.
func (c *aesGCMCredentialCipher) KeyID() string { return c.keyID }

func (c *aesGCMCredentialCipher) Encrypt(plaintext []byte) (string, error) {
	nonce := make([]byte, c.gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	sealed := c.gcm.Seal(nonce, nonce, plaintext, nil)
	return credentialCipherPrefixV1 + c.keyID + ":" +
		base64.StdEncoding.EncodeToString(sealed), nil
}

func (c *aesGCMCredentialCipher) Decrypt(sealed string) ([]byte, error) {
	if !strings.HasPrefix(sealed, credentialCipherPrefixV1) {
		// Legacy plaintext row — returned as-is so it still decodes;
		// the next CredentialUpdate seals it.
		return []byte(sealed), nil
	}
	keyID, b64 := splitSealedValue(sealed)
	if keyID != "" {
		if keyID != c.keyID {
			return nil, fmt.Errorf("credential cipher: value sealed under unknown key id %q", keyID)
		}
		return openSealedValue(c.gcm, b64)
	}
	// Legacy "v1:" value with no embedded keyid: it can only have been
	// sealed by this single key.
	return openSealedValue(c.gcm, b64)
}

// splitSealedValue splits a "v1:"-prefixed value into its optional
// embedded keyid and the base64 payload. keyID is "" for the legacy
// no-keyid format.
func splitSealedValue(sealed string) (keyID, b64 string) {
	rest := strings.TrimPrefix(sealed, credentialCipherPrefixV1)
	if len(rest) > credentialKeyIDLen+1 && rest[credentialKeyIDLen] == ':' &&
		isHexString(rest[:credentialKeyIDLen]) {
		return rest[:credentialKeyIDLen], rest[credentialKeyIDLen+1:]
	}
	return "", rest
}

func openSealedValue(gcm cipher.AEAD, b64 string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return nil, fmt.Errorf("credential cipher: invalid sealed value: %w", err)
	}
	if len(raw) < gcm.NonceSize() {
		return nil, errors.New("credential cipher: sealed value too short")
	}
	plaintext, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], nil)
	if err != nil {
		return nil, fmt.Errorf("credential cipher: decryption failed (wrong key or corrupted data)")
	}
	return plaintext, nil
}

// keyringCredentialCipher is a CredentialCipher that seals new values
// under one current key while opening values sealed under any key in
// the ring — the read-side half of zero-downtime key rotation. Old keys
// stay in the ring until every row has been re-sealed under the
// current key (see cmd/credential-rotate).
type keyringCredentialCipher struct {
	currentKeyID string
	gcmByKeyID   map[string]cipher.AEAD
	// fallbackOrder lists keyids for legacy no-keyid values: the
	// current key first, then the remaining keys sorted for
	// determinism.
	fallbackOrder []string
}

// NewKeyringCredentialCipher returns a CredentialCipher backed by a
// keyring. currentKey (32 bytes) seals all new writes; keys maps every
// keyid — including the current key's — to its 32-byte key for
// decryption. The current key is added to the ring automatically when
// absent. Keys are copied; callers may zero their buffers.
func NewKeyringCredentialCipher(currentKey []byte, keys map[string][]byte) (CredentialCipher, error) {
	if len(currentKey) != 32 {
		return nil, fmt.Errorf("credential cipher: current key must be 32 bytes (AES-256), got %d", len(currentKey))
	}
	currentKeyID := CredentialKeyID(currentKey)
	ring := make(map[string][]byte, len(keys)+1)
	for id, k := range keys {
		if len(k) != 32 {
			return nil, fmt.Errorf("credential cipher: keyring key %q must be 32 bytes, got %d", id, len(k))
		}
		if _, exists := ring[id]; exists {
			return nil, fmt.Errorf("credential cipher: duplicate keyring entry %q", id)
		}
		cp := make([]byte, 32)
		copy(cp, k)
		ring[id] = cp
	}
	if existing, ok := ring[currentKeyID]; ok {
		// A ring entry claiming the current keyid must carry the same
		// key bytes — otherwise Encrypt would seal under a different
		// key than the fingerprint advertises.
		if !bytes.Equal(existing, currentKey) {
			return nil, fmt.Errorf("credential cipher: keyring entry %q does not match the current key", currentKeyID)
		}
	} else {
		cp := make([]byte, 32)
		copy(cp, currentKey)
		ring[currentKeyID] = cp
	}

	gcmByKeyID := make(map[string]cipher.AEAD, len(ring))
	for id, k := range ring {
		gcm, err := aesGCMForKey(k)
		if err != nil {
			return nil, fmt.Errorf("credential cipher: keyring key %q: %w", id, err)
		}
		gcmByKeyID[id] = gcm
	}

	order := make([]string, 0, len(ring))
	for id := range ring {
		if id != currentKeyID {
			order = append(order, id)
		}
	}
	sort.Strings(order)
	order = append([]string{currentKeyID}, order...)

	return &keyringCredentialCipher{
		currentKeyID:  currentKeyID,
		gcmByKeyID:    gcmByKeyID,
		fallbackOrder: order,
	}, nil
}

// KeyID returns the fingerprint of the CURRENT key — the key new
// writes are sealed under, matching the keyid embedded in Encrypt
// output. Retired ring keys are readable but never reported here.
func (c *keyringCredentialCipher) KeyID() string { return c.currentKeyID }

func (c *keyringCredentialCipher) Encrypt(plaintext []byte) (string, error) {
	gcm, ok := c.gcmByKeyID[c.currentKeyID]
	if !ok {
		return "", errors.New("credential cipher: current key missing from keyring")
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	sealed := gcm.Seal(nonce, nonce, plaintext, nil)
	return credentialCipherPrefixV1 + c.currentKeyID + ":" +
		base64.StdEncoding.EncodeToString(sealed), nil
}

func (c *keyringCredentialCipher) Decrypt(sealed string) ([]byte, error) {
	if !strings.HasPrefix(sealed, credentialCipherPrefixV1) {
		// Legacy plaintext row — returned as-is so it still decodes;
		// the next CredentialUpdate seals it.
		return []byte(sealed), nil
	}
	keyID, b64 := splitSealedValue(sealed)
	if keyID != "" {
		gcm, ok := c.gcmByKeyID[keyID]
		if !ok {
			return nil, fmt.Errorf("credential cipher: value sealed under unknown key id %q", keyID)
		}
		return openSealedValue(gcm, b64)
	}
	// Legacy "v1:" value with no embedded keyid: try each ring key,
	// current first, until one opens it.
	var lastErr error
	for _, id := range c.fallbackOrder {
		plaintext, err := openSealedValue(c.gcmByKeyID[id], b64)
		if err == nil {
			return plaintext, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

func aesGCMForKey(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, fmt.Errorf("credential cipher: key must be 32 bytes (AES-256), got %d", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
