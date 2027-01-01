# nodestore

Domain model and persistence for flow-based (Node-RED-style) workflows.
Everything crosses interfaces — consumers depend on the contracts,
never on the concrete `Store` or entity structs.

## What it provides

- `StoreInterface` — persistence contract for the whole domain, backed
  by `dracory/entitystore` (multi-database via `dracory/neat`: SQLite,
  Postgres, MySQL, …).
- `WorkflowInterface` — a workflow (flow) with its nodes, edges, view
  metadata, and deployed flag.
- `NodeInterface` — a node as a first-class entity: own ID and
  timestamps, `workflow_id` link, type, name, position, and a `Data`
  payload — never a JSON blob on the workflow.
- `EdgeInterface` — an edge as a first-class entity with its own ID,
  linking source node/port to target node.
- `MessageInterface` — the message envelope exchanged between nodes.
- `ContextStore` — node/flow/global context persistence.

Query builders (`WorkflowQuery`, `NodeQuery`, `EdgeQuery`,
`MessageQuery`) follow the same shape as taskstore/cmsstore: Interface
+ implementation + Query.

Also included:

- Node-RED flow JSON import/export (type-name mapping both ways)
- DOT/Graphviz workflow export via `ExportDOT(workflow, statuses)`: a pure,
  deterministic text transformation of the domain model with no I/O or
  rendering dependency. Pass `nil` for a structural graph, or a
  node-ID-to-status map to color nodes by runtime status.
- Component/child-flow composition helpers
- Key/value config store (global env, editor settings)

## Usage

```go
store, err := nodestore.NewStore(nodestore.NewStoreOptions{
    EntityStore: entityStore, // entitystore.StoreInterface (required)
})

wf := nodestore.NewWorkflow("my flow")
err = store.WorkflowCreate(ctx, wf)
```

## Credential encryption at rest

Credential values (Node-RED-style secrets attached to nodes) are sealed
before they are persisted and opened on read when a `CredentialCipher`
is configured. The cipher contract is the analogue of Node-RED's
`credentialSecret` in `flows_cred.json` — but enforced inside the
store, so every read/write path is covered uniformly.

Sealed format: `v1:<keyid>:<base64(nonce|ciphertext)>`

- AES-256-GCM with a fresh random nonce per write; the nonce is
  prepended to the ciphertext and the whole blob is base64-encoded.
- `<keyid>` is a non-secret fingerprint of the key — the first 8 hex
  characters of SHA-256(key). It identifies which key sealed a row
  without revealing key material, and is safe to log.
- Rows without the `v1:` prefix are legacy plaintext and pass through
  `Decrypt` unchanged; the next write seals them.

### Quick start

```go
// 32 bytes of key material — load from your secret manager or an
// environment variable, never hardcode. Example placeholder only:
key := make([]byte, 32) // e.g. hex/base64-decoded secret bytes

cipher, err := nodestore.NewAESCredentialCipher(key)
if err != nil {
    return err
}

store, err := nodestore.NewStore(nodestore.NewStoreOptions{
    EntityStore:      entityStore,
    CredentialCipher: cipher,
})
```

From then on `CredentialCreate`/`CredentialUpdate` seal at rest and all
read paths (`CredentialFindByID`, `CredentialMapForWorkflow`, …) open
transparently. When `CredentialCipher` is nil, values are stored as
plaintext — acceptable for tests, wrong for real secrets.

### Key rotation with a keyring

`NewKeyringCredentialCipher` seals new writes under one current key
while opening values sealed under any key in the ring — the read-side
half of zero-downtime rotation:

```go
cipher, err := nodestore.NewKeyringCredentialCipher(
    currentKey, // 32 bytes; seals all new writes
    map[string][]byte{
        // keyid -> retired key bytes, kept until every row is re-sealed
        nodestore.CredentialKeyID(oldKey): oldKey,
    },
)
```

The current key is added to the ring automatically; a ring entry
claiming the current keyid must carry the same key bytes.

`ParseCredentialKeyring` parses the canonical JSON keyring form for
configuration systems. It maps each retired keyid to either a passphrase
or an explicitly tagged raw key. Unprefixed values remain passphrases;
use `passphrase:` explicitly when the passphrase itself begins with one
of the raw-key tags.

```json
{
  "a1b2c3d4": "old-passphrase",
  "e5f60708": "hex:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "10203040": "base64:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=",
  "50607080": "raw:exactly-32-bytes-here............"
}
```

The tagged forms are `hex:` (64 hex characters), `base64:` (one 32-byte
value), and `raw:` (exactly 32 bytes). Parsing validates that each keyid
matches the decoded or derived key and fails before any decryption is
attempted when it does not.

### Boot-time automatic reseal

`NewStoreOptions.CredentialAutoReseal` opts into boot-time automatic
reseal: when true AND a `CredentialCipher` is configured, `NewStore`
scans credential rows once at construction and seals any plaintext row
inline — the same logic as `CredentialResealPlaintext` with
`apply=true`. It is idempotent: when zero plaintext rows exist the cost
is one scan per store construction. Counts only are logged at INFO
level (never secret values).

Fail-closed: if the reseal fails partway, `NewStore` returns the error
and no store — a store that cannot seal plaintext must not silently
serve unencrypted rows. When `CredentialCipher` is nil the option is a
no-op (nothing can be sealed without a cipher). Key rotation is NOT
automatic — `CredentialRotateKeys` stays a deliberate manual operation.

```go
store, err := nodestore.NewStore(nodestore.NewStoreOptions{
    EntityStore:          entityStore,
    CredentialCipher:     cipher,
    CredentialAutoReseal: true, // seal legacy plaintext rows at boot
})
```

### Maintenance operations

Three store methods manage at-rest hygiene. All are counts-only — no
secret material is ever returned or logged — idempotent, and resumable
(sealed rows are skipped, so re-running after an interruption only
touches what remains). `apply=false` is a dry run: counts only, writes
nothing.

```go
// Count rows still stored in plaintext (read-only, never needs a cipher).
n, err := store.CredentialAuditPlaintext(ctx)

// Seal plaintext rows through the configured cipher.
// Apply requires a configured CredentialCipher; afterwards it re-scans
// and returns ErrPlaintextCredentialsRemain if any row is left unsealed.
stats, err := store.CredentialResealPlaintext(ctx, true) // false = dry run

// Re-seal every row not carrying the current keyid under the current
// key — the write-side half of rotation. Afterwards it re-scans and
// returns ErrCredentialRotationIncomplete if rows remain under a
// non-current key: keep the retired key in the keyring until the
// count reaches zero.
rstats, err := store.CredentialRotateKeys(ctx, true) // false = dry run
```

Both sentinel errors are returned together with populated stats, so a
caller can report progress and retry.

### Legacy compatibility

- Plaintext rows (no `v1:` prefix) decrypt as pass-through plaintext
  and are sealed on their next write; `CredentialResealPlaintext`
  migrates them in bulk.
- Legacy `v1:` rows written before keyids were embedded carry no
  keyid. A keyring cipher opens them by trying each ring key, current
  first; a single-key cipher opens them with its own key.
- `ParseStoredCredentialKeyID` extracts the non-secret keyid from a raw
  stored value for audit tooling without touching secret material.

### Escrow warning

There is no key recovery. If every key that can open a sealed row is
lost, the credential values are unrecoverable — the ciphertext cannot
be brute-forced in practice. Escrow key material in a proper secret
manager, and during rotation keep retired keys until
`CredentialRotateKeys` reports zero remaining rows.

## Ecosystem

| Repo | Role |
|---|---|
| `nodebase` | Engine-agnostic node executors + the `NodeHost` contract |
| `noderun` | The reference workflow engine; implements `NodeHost` |
| `nodeadmin` | Mountable admin HTTP/UI |

Node executors embed `nodestore.NodeInterface` — identity, type and
`Data` live on the node entity, not on a parallel base struct.

## Rules

- Timestamps come from the entitystore entity (`created_at`,
  `updated_at`) — no duplicate timestamp fields or attributes.
- Import direction: engine (`noderun`) and admin (`nodeadmin`) may
  import `nodestore`, never the reverse.
