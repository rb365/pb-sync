# Gaps versus stock `jazz-run sync` (cojson 0.20.19)

The brief asked for the cojson sync protocol (`load`, `known`, `content`, `done`, per-session signed logs, known-state diffing). After reading upstream, two things in the brief do not match current Jazz, and the server intentionally stops short of the Rust verifier.

## What we followed instead of the brief

- **Classic cojson, not Jazz 2.0.** `github.com/garden-co/jazz` `main` is a 2.0 alpha (Rust core, SSE, a different protocol). The sync server the brief names (`jazz-run sync`, load/known/content/done) is cojson **0.20.19** (`gitHead 33c27053293b4801b968c61d5c4c989f93a67d13`). That is what this binary speaks.
- **`jazz-react` is not the current package.** `jazz-react` latest on npm is 0.14.28 and was folded into `jazz-tools/react`. The demo and tests import `jazz-tools` and `jazz-tools/react` at **0.20.19**.
- **The server does not verify signatures.** Stock `jazz-run` does. `LocalNode` is constructed without `disableTransactionVerification()`, and new transactions go through the Rust `SessionMap.add_transactions` (skipVerify defaults to false). We store and relay the raw header and transaction bytes. Receiving clients still verify. This is the parity gap that matters. Porting that check means either reimplementing cojson-core's canonical encoding plus Ed25519, or shelling out to the wasm/napi module. Either one gives up the single static Go binary or duplicates a large crypto crate. Effort: large, and it is the only change that would make the server reject a dishonest peer. Honest clients already reject bad bytes on receive, which is what the chat demo needs.
- **No decryption.** The brief asked for a relay and a durable store. Private transaction bodies stay opaque. Same as a sync server that only verifies structure: message text inside a CoList is encrypted, so the server cannot see child message ids. The client loads those after it decrypts the list. That extra round trip is stock behavior, not a shortcut.

## Protocol pieces that are partial

| Gap | What stock does | What we do | Effort to close |
| --- | --- | --- | --- |
| `shortHash` | blake3, first 19 bytes, base58, prefix `shortHash_z`, over `stableStringify(sessions)`. Used by storage reconciliation. | Reconcile still runs. Every stored entry is treated as a hash mismatch, so we answer `load` with our frontier, then `reconcile-ack` when the peer answers. Default clients leave `enableFullStorageReconciliation` off, so this path is idle in the demo. | Medium. The hash is small, but it has to match canonical key order exactly. |
| Deleted CoValue erasure | After a delete, storage keeps a tombstone and erases the other sessions. A delete that arrives in the same content message clears `validNewContent` and persists only the delete session. | Known-state and outbound content advertise only delete sessions, matching the wire format. Bytes for earlier sessions in that same message are kept (stricter durability, same wire). No background eraser, no `deletedCoValues` queue. | Medium. Chat does not delete. |
| Streaming `expectContentUntil` | Inbound from a **client** peer is stripped (jazz-run's sockets are role `client`; the comment says client-to-client streaming is unfinished). Multi-piece outbound sets `expectContentUntil`. | Same strip on input. Outbound pieces set `expectContentUntil` when there is more than one piece. We do not keep a separate streaming frontier beyond the stored log. | Medium for true streaming. Large CoValues still chunk on `signatureAfter` checkpoints at 100KB, same threshold as `TRANSACTION_CONFIG.MAX_RECOMMENDED_TX_SIZE`. |
| Priority queues | Account/group headers are priority 0, ordinary values 3, costream binary 6, and storage streaming is scheduled by priority. | Priority is computed and sent on content messages. Inbound handling is one mutex, in arrival order. | Small. Invisible for the chat. |
| Mesh, sharding, server peers | A node can sync upstream and ignore unknown ids from other shards. | This process is the only store. Connected sockets are role `client`. | Large, and it is a different product. |
| Reconciliation scheduler | Persistent server peers can walk storage in batches of 100 and take a lock. | The `reconcile` / `reconcile-ack` messages are implemented. Nothing walks storage on a timer. | Small once `shortHash` exists. |
| Garbage collection of cold CoValues | The local node can unmount and keep known-state only. | A CoValue stays in memory after the first read for the life of the process. SQLite is the source after restart. | Small. |
| Telemetry | OpenTelemetry histograms for transaction size and ingress bytes. | Not recorded. | Small. |
| Server-side permissions | Verification checks the group ruleset while accepting transactions. | Not enforced. A peer can store arbitrary `co_z…` bytes. Clients still enforce reads and writes. | Same work as signature verification. |

## Behavioral matches that are easy to miss

- `load` replaces the peer's known state. `known` merges by max counter and only upgrades `header` from false to true.
- Optimistic known state advances when we send content, and is dropped when the socket closes. Each connection gets a new peer id, matching `deletePeerStateOnClose: true` in `jazz-run`.
- A `load` subscribes the peer even when we have nothing, and we answer `{known, header:false, sessions:{}}`.
- A content gap (`after` greater than our length) does not store that session. We answer `known` with `isCorrection: true` and our frontier.
- Dependencies for a client peer are pushed first: `ownedByGroup` group id, `meta.source`, the account id in a session id, and trusting group `set` keys that are `parent_…` or `co_…`. `child_…` is not a dependency. Private transaction bodies are not scanned.
- `done` is ignored. A bad line in a newline-batched frame drops the frame. Pings are `{"type":"ping","time":<unix ms>,"dc":"unknown"}` immediately and every 1500ms. `batchingByDefault` is false.
- Transaction and header bytes are stored and sent unchanged. Re-encoding would break client signatures.
