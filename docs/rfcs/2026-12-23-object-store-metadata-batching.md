---
Feature Name: Object Store Metadata Backend — Request Batching and Immutable Batches
Tracking Issue: TBD
Date: 2026-12-23
Author: Alorun
Status: Draft for discussion
---

# Summary

This RFC proposes a commit protocol for the object store metadata backend in GreptimeDB Metasrv. The Leader groups concurrent metadata writes into an ordered, immutable batch. It stores the batch as a new object, then publishes the batch by conditionally replacing the Authority Head with a compare-and-swap (CAS).

**The successful Head CAS is the commit point for the entire batch.** Each transaction evaluates its own conditions and sees the effects of earlier requests in the batch. External readers see either the state before publication or the state after the whole batch takes effect. Once the Leader confirms publication, it can return results without waiting for the B-link Tree to apply the changes.

# Motivation

The [metadata transaction RFC](2023-08-13-metadata-txn.md) groups related metadata changes into a single transaction. Creating a table, for example, writes the table name mapping, table information, and routing information together. The object store provides conditional writes on individual objects. Updating these keys one at a time would expose a partially created table to readers.

The [Authority and Leader Election RFC](2026-11-10-object-store-metadata-leader-election.md) serializes changes in leadership through a single Head at a fixed path. Making publication and takeover compete for the same Head version lets the Leader publish a multi-key change atomically and prevents a former Leader from committing after takeover. Grouping independent requests into one publication amortizes the cost of the object store calls.

# Goals and scope

- Preserve transaction boundaries, comparisons, and return values for `KvBackend` and `TxnService`.
- Batch requests under load without making a lone request wait for more arrivals.
- Preserve the committed history across takeovers and let callers retrieve the original result using a stable operation ID.

This RFC defines request evaluation, the batch format, publication through the Head, and the read and recovery guarantees needed by the commit protocol. It retains the existing election protocol and public KV interfaces. Tree layout, checkpointing, history reclamation, and consistent reads on Followers are left to future RFCs.

# Design overview

Each active Leader term has one Commit Worker. It evaluates requests in queue order, encodes the batch, and uploads it. The existing Authority Writer serializes all Head mutations and gives priority to lease renewal. Keeping batch preparation outside the Writer allows renewal to proceed during a large upload.

```text
 KV writes / Txn --> FIFO --> Commit Worker ---- create ----> Batch B
                                |      ^                         ^
                commit(token, B)|      | confirmed               |
                                v      |                         |
     renew / takeover ----> Authority Writer ---- CAS ----> Head.last_batch
```

The pair `(committed_sequence, last_batch)` in the Head is the **commit tail**. Each batch links to its predecessor, forming a single committed chain reachable from the Head. The pair `(sequence, index)` orders all committed requests, where `index` is the zero-based position of a record within its batch.

# Request batching

## NoWait

When the queue is empty, the Worker waits for the first request. It then immediately drains available requests in FIFO order until the queue is empty or the batch reaches a limit. The Worker prepares and publishes one batch at a time.

```text
time -------------------------------------------------------->
arrivals     A       B C   D             E         F
worker       | prepare A | CAS A |
                                 | prepare B,C,D | CAS B,C,D |
                                                             | E,F ...
```

A commits on its own. B, C, and D arrive while the Worker waits for the object store to complete A's writes, so they share the next publication. NoWait avoids the fixed delay of a batching timer when traffic is sparse. Sustained overload still requires a bounded queue.

## Batch boundaries

The queue rejects new requests that would exceed the limit on outstanding requests or the memory budget. Each batch also has limits on request count and final encoded size. **A batch boundary can only fall between requests.** A single `batch_put` or transaction must take effect atomically.

For example, deleting a prefix may produce many deletes and previous values. If adding the request would exceed the batch limit, the Worker discards that request's tentative changes, commits the preceding requests, and evaluates the deletion again at the start of the next batch. If the request is too large even on its own, the Worker rejects it without deleting any keys.

# Transaction semantics

## The view within a batch

The Worker starts from a snapshot at the expected commit tail T. It processes requests in queue order. Reads consult changes in the batch first, with tombstones masking old values in the snapshot. Range deletes enumerate keys in this combined view. Once a request completes, its changes become visible to the next request.

For `TxnService::txn`, the Worker evaluates all comparisons against the view at the start of that transaction using `Compare::compare_value`. It then executes the selected branch in order. A result of `succeeded = false` means the transaction took the failure branch, which may itself contain writes. Using `Txn::merge` to batch independent transactions would incorrectly combine their conditions into one decision.

| Request | Result to record |
| --- | --- |
| `put`, `batch_put` | Previous values when requested, in input order for batch operations |
| `delete_range`, `batch_delete` | Previous values when requested, plus the deletion count for `delete_range` |
| `txn` | `succeeded` and the ordered Put, Get, and Delete responses from the selected branch |
| `compare_and_put` | The existing transaction response from which the adapter derives the success flag and previous value |

Standalone `get`, `range`, and `batch_get` calls use the read path. A Get inside a transaction contributes to its result. Every transaction admitted to the commit queue needs a result record, even if its selected branch makes no changes.

## Why retain the original response?

When a create condition fails, `TableMetadataManager::create_table_metadata` uses the table information and route returned by the failure branch to check whether an earlier creation matches the caller's intent. Consider three requests in one batch.

| Index | Request | Result |
| --- | --- | --- |
| 0 | A creates a table | The table is absent. A writes the name mapping, table information, and route R1. |
| 1 | B tries to create the same table | B sees A's writes and takes the failure branch, which returns the table information and R1. |
| 2 | C updates the route | C replaces R1 with R2. |

If the response to B is lost after publication, reading the route again returns R2. Neither the final key-value state nor a response digest can reconstruct R1. The batch therefore stores both the resolved changes and the original response for each request. Recovery replays the changes without re-evaluating comparisons.

# Immutable batch

## Object layout

Batch objects share the storage root and namespace defined by the election protocol.

```text
<root>/<store_key_prefix>/authority/head.json
<root>/<store_key_prefix>/batches/<batch_id>.json
```

The Worker assigns a fresh `batch_id` (UUID v4) whenever it prepares new content. Suppose Leader A uploads batch 42 and loses its term before publication. Leader B takes over at batch 41 and also prepares batch 42. The two objects have different paths, so B can proceed without overwriting A's object. Only the batch published through the Head enters the committed history.

A `BatchRef` contains the `batch_id`, the encoded byte length (`length`), and the SHA-256 digest of the complete object bytes (`sha256`). The first batch has `previous = null`. Every subsequent batch references the batch with the immediately preceding sequence number. Each batch also records the `epoch` in which it was prepared, its `sequence`, and an ordered array of `records`.

| Record field | Purpose |
| --- | --- |
| `operation_id` | Identify the same logical request across batches and Leader terms. |
| `request_digest` | Detect reuse of an ID for a different request. |
| `changes` | Record the Put and Delete operations that took effect, in execution order. The list may be empty. |
| `reply` | Reproduce the original response, including the selected branch, Get results, deletion counts, and requested previous values. |

## Encoding example

Batch v1 uses compact UTF-8 JSON. Binary keys and values use standard Base64 with padding, UUIDs use lowercase hyphenated strings, and digests use lowercase hexadecimal. The following request writes the value `1` to key `k` in an empty store and asks for the previous value.

```json
{"kind":"put","key":"aw==","value":"MQ==","prev_kv":true}
```

This request forms the first batch. The example is indented for readability. The object length and digest below use the compact encoding in the field order shown, without a trailing newline.

```json
{
  "format_version": 1,
  "batch_id": "1be93745-0a6d-4f77-81ab-05e31fab1ee3",
  "epoch": 7,
  "sequence": 1,
  "previous": null,
  "records": [{
    "operation_id": "409ab598-38f9-4c91-8565-64ed58ab515e",
    "request_digest": "0573aeaa40204e6b2326660c73690c846e1271caf9df84b1c0953433f614f20b",
    "changes": [{"kind": "put", "key": "aw==", "value": "MQ=="}],
    "reply": {"kind": "put", "prev_kv": null}
  }]
}
```

The Worker creates the batch with `if_not_exists(true)`. If the response is lost or the object already exists, the Worker reads the object back and proceeds only if its bytes exactly match the prepared batch. If it cannot verify the contents, it abandons the attempt without overwriting the object. A late create can leave only an unpublished object.

# Authority Head v2

A v1 writer may discard unknown fields when renewing the lease. Adding a commit tail therefore requires a new Head format version. Head v2 retains the election fields and requires `committed_sequence` and `last_batch`. An empty history has tail `(0, null)`. The following Head publishes the batch above.

```json
{
  "format_version": 2,
  "owner": {
    "addr": "meta-1.example.org:3002",
    "incarnation_id": "97dafb63-0446-4dc0-8dc1-4a951824bb17"
  },
  "epoch": 7,
  "lease_deadline_ms": 1797984010000,
  "write_seq": 19,
  "committed_sequence": 1,
  "last_batch": {
    "batch_id": "1be93745-0a6d-4f77-81ab-05e31fab1ee3",
    "length": 354,
    "sha256": "d1fee2bb99132499212d5c51c14303c2d6c71fb7bc64a0fc80bd2d51613b3b79"
  }
}
```

The three counters track distinct events.

| Operation | `epoch` | `write_seq` | `committed_sequence` and `last_batch` |
| --- | --- | --- | --- |
| Takeover | Increment | Increment | Preserve both |
| Renewal or resignation | Preserve | Increment | Preserve both |
| Commit | Preserve | Increment | Increment the sequence and reference the new batch atomically |

All increments check for overflow. After takeover, the latest batch may belong to an earlier epoch than the Head. Commit preserves the owner and diagnostic `lease_deadline_ms` and leaves the local lease deadline unchanged. A successful replacement still refreshes the store's `last_modified` timestamp, which affects when another node can take over.

# Commit protocol

## Publishing a batch

`ObjectStoreElection` owns the `Authority` used for election. This RFC proposes a restricted `commit` method on `ObjectStoreElection` that submits a commit to the same Head writer. The caller supplies the current `FencingToken` and a prepared batch carrying the expected tail and object reference.

```rust,ignore
struct CommitTail {
    sequence: u64,
    last_batch: Option<BatchRef>,
}

struct PreparedBatch {
    epoch: u64,
    expected: CommitTail,
    sequence: u64,
    object: BatchRef,
}
```

1. **Prepare.** The Worker obtains the term's token from `current_token()`, checks for duplicate requests at tail T, and evaluates the remaining requests against that same tail. It creates the batch with sequence `T.sequence + 1` and predecessor `T.last_batch`.
2. **Validate.** The Writer performs any due renewal first, then reads the Head and OpenDAL `Metadata` from the same object version. It checks that the local term is active and unexpired, the owner matches this process, the token and batch epochs match the Head epoch, and the commit tail still equals T.
3. **Publish.** The Writer advances `write_seq` and the commit tail on the Head it just read, then replaces it using `if_not_changed(&metadata)`. The store's version check ensures that no other write has changed the state the Writer validated.
4. **Confirm.** Once publication is confirmed, the Worker records each request's position and result and replies to each caller. A background task applies changes in batch order. The whole batch remains committed even if the process crashes after sending only some replies.

## Renewals, commits, and takeovers

Suppose the Worker prepares batch B in epoch 7 at tail `(41, A)`. The next action depends on what the Writer observes before publication.

| Observation | Action |
| --- | --- |
| Renewal changed `write_seq` and the object version, but the tail is still `(41, A)` | Reuse B and publish against the latest Head and Metadata. |
| The tail is `(42, B)` | Verify the reference and confirm that B has already committed. |
| Another batch C advanced the tail to `(42, C)` | Catch up with the committed history, check for duplicates again, and re-evaluate outstanding requests. |
| The owner or epoch changed, or the local lease expired | Stop publishing for the old term. Never substitute a new token for the original one. |

Checking only `write_seq` would invalidate a prepared batch on every renewal. Checking only the epoch would miss commits in the same term. Two different references for the same committed sequence indicate inconsistent history and must halt publication.

When a commit and a takeover compete for the same Head version, at most one conditional replacement succeeds. If takeover wins, the store rejects the former Leader's write. If the commit wins, the candidate must re-read the Head, reassess takeover eligibility using the new `last_modified`, and preserve the committed tail. If the store rejects a commit CAS because its version condition failed, the Writer follows the Authority's existing procedure to retire the term and read back the Head. It never automatically resends that CAS.

# Operation IDs and idempotent retries

## Interface and guarantees

The object store commit layer exposes two operations. Callers generate an `operation_id` (UUID v4) before the first submission and reuse it for retries in the same metadata namespace.

```rust,ignore
impl CommitService {
    async fn submit(&self, id: Uuid, request: WriteRequest) -> Result<Receipt> { /* ... */ }
    async fn lookup(&self, id: Uuid) -> Result<Lookup> { /* ... */ }
}
```

A `Receipt` contains the commit sequence, index within the batch, request digest, and original response. The read-only `lookup` operation returns `Committed(Receipt)` for a confirmed result, `Pending` for a request known to be in progress, or `Unknown` when it cannot establish the outcome.

The public `KvBackend`, `TxnService`, and RPC interfaces remain unchanged. An ordinary call receives an ID on entry to the commit layer and reuses it if the Worker rebuilds the batch. Two independent calls with identical contents may represent two legitimate writes. Callers that need deduplication across calls must retain their ID and use the explicit interface above.

## Deduplication

`request_digest` is the SHA-256 digest of the canonical request bytes. The canonical form uses compact JSON with a fixed field order. It covers the operation type, keys, values, response options, comparisons, and both transaction branches. It preserves array order and the distinction between null and empty values. It excludes the operation ID, epoch, and position in the batch.

| State for the same ID | Action |
| --- | --- |
| Matching digest, request in progress | Attach the caller to the existing request and produce one record. |
| Matching digest, request committed | Return the original receipt without re-evaluating the request. |
| Different digest | Return `IdConflict`. |
| An earlier attempt may still commit | Resolve that attempt before starting another execution. |

The Worker checks for duplicates at the same tail it uses for evaluation. If another attempt publishes first, the stale tail fails validation and the Worker must check again at the new tail. After takeover, the Leader rebuilds the index of committed IDs before accepting requests.

## Uncertain commit outcomes

**Problem.** A Head CAS can succeed even if its response is lost. A later commit or takeover can replace the Head again, so comparing the current Head with the expected value may no longer establish the outcome.

**Resolution.** Stop writes for the affected term and follow the published chain from the Head to find the original operation ID. Return the recorded result if the request digest matches. If the evidence is insufficient, return `Unknown` and avoid blind retries. A batch object alone cannot prove publication, and late confirmation cannot reactivate a retired term.

# Visibility and recovery

The initial read policy is **Wait for Apply**. For each read, the Leader obtains a coherent Head snapshot, waits until the local `applied_sequence` reaches at least the observed `committed_sequence`, and pins a complete snapshot. A range scan or batch read uses that snapshot for the entire request. If the wait times out or the Leader loses its term before pinning the snapshot, the Leader returns an error.

The next batch also needs a snapshot that exactly matches its expected tail. Although the Leader can acknowledge a write before applying it, a slow apply task can delay both reads and the next commit.

After takeover, the new Leader walks backward from `last_batch`, checking object lengths, digests, epochs, and sequence continuity. It then replays each record's Put and Delete operations in forward order and rebuilds the result index. The Leader serves requests only once both the view and the index have caught up to the current tail and the term is still active. Recovery ignores unreachable objects. A missing or corrupt link stops recovery. Object listings cannot establish which batch committed.

The initial implementation retains the complete chain to recover original responses. Historical storage and index size therefore grow with the number of commits. Future checkpointing must preserve results for IDs within the retry window. A tree snapshot alone cannot establish whether a past request executed.

# Trade-offs and compatibility

**Write cost.** The normal path creates one batch, reads the Head once, and conditionally replaces the Head once. With an average of `b` new requests per batch, each request accounts for `2/b` PUTs and `1/b` Head GETs, excluding data reads, renewals, and recovery. Batching reduces the number of storage calls, but each caller still waits for publication of the entire batch.

**Why not create one object per sequence?** A sequential slot at a fixed path needs only one conditional create. A Leader can pause after checking its epoch, resume after another node takes over, and still create the next vacant slot. The extra PUT to publish through the Head binds the epoch check and the commit to the same object version.

**Format upgrade.** Upgraded nodes continue to run elections in v1 mode and reject commits. After all election participants have upgraded, old writers have been fenced, and `owner` is null, an explicit conditional replacement upgrades the Head to v2. It preserves the epoch, increments `write_seq`, and initializes an empty tail. Normal startup must never upgrade the Head automatically. A namespace with published batches cannot downgrade to v1. Backups must capture the Head and all batches reachable from it at a single recovery point.

# Validation and implementation

| Goal | Scenarios and acceptance criteria |
| --- | --- |
| Transaction equivalence | Vary batch boundaries and compare every response and the final state with serial execution. Cover concurrent table creation, failure branches, range deletes, and duplicate IDs. |
| Atomic publication and fencing | Inject pauses during upload, renewal, commit, and takeover. Verify that unpublished data remains invisible and old tokens cannot publish after takeover. |
| Confirmation and recovery | Terminate the process before and after CAS, during response delivery, and during apply. After restart, each acknowledged ID must appear exactly once, original responses must be recoverable, and corrupt chains must fail recovery. |
| Storage and performance | Verify conditional creation of large objects and version-checked replacement on real backends. Compare storage call counts, end-to-end latency, renewal margins, and recovery time across workloads. |

Implement the persisted formats and the shared Writer's commit path first. Use an ordered in-memory view to validate transaction evaluation, batching, and recovery. Then run the shared KV backend tests and qualify the protocol on real object stores. A later B-link Tree implementation can replace the view and the apply task while preserving the commit point and replay semantics.
