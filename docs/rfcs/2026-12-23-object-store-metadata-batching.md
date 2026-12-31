---
Feature Name: Object Store Metadata Backend — Request Batching and WAL Commit Protocol
Tracking Issue: TBD
Date: 2026-12-23
Author: Alorun
Status: Draft for discussion
---

# Summary

The Metasrv Leader executes a batch of metadata requests tentatively in queue order, writes the original requests to an immutable write-ahead log (WAL) object, and publishes the batch by conditionally replacing the Authority Head. **The successful Head compare-and-swap (CAS) is the linearization point for the entire batch.** On the normal path, the Leader atomically installs the prepared in-memory view before replying to callers.

A successful reply guarantees that the batch is durable and subsequent reads see its effects or a later state. If the Leader crashes between CAS and installation, its successor finds the batch through the Head and replays it.

# Motivation

The [metadata transaction RFC](2023-08-13-metadata-txn.md) groups related metadata changes into a single transaction. Creating a table, for example, writes the table name mapping, table information, and routing information together. The object store provides conditional writes on individual objects. Updating these keys one at a time would expose a partially created table to readers.

The [Authority and Leader Election RFC](2026-11-10-object-store-metadata-leader-election.md) serializes changes in leadership through a single Head at a fixed path. Making publication and takeover compete for the same Head version lets the Leader publish a multi-key change atomically and prevents a former Leader from committing after takeover. Grouping independent requests into one publication amortizes the cost of the object store calls.

# Goals and scope

- Preserve transaction boundaries, comparisons, and return values for `KvBackend` and `TxnService`. Keep the public KV interfaces, RPCs, and election protocol unchanged.
- Batch requests under load without making a lone request wait for more arrivals.
- Validate atomic commits, Leader lease reads, and recovery against an ordered in-memory view. Define where replay starts once a physical tree exists. Tree layout, background materialization, checkpoint format, GC scheduling, and consistent reads on Followers are left to future RFCs.

# Design overview

Each active term has one Commit Worker preparing and publishing one batch at a time. The Worker evaluates requests and uploads the WAL outside the Authority Writer, which serializes all Head mutations and gives priority to lease renewal.

```text
KV writes / Txn --> FIFO --> Commit Worker ---- create ----> immutable WAL
                                |     ^
         commit(token, T, ref)  |     | confirmed
                                v     |
renew / takeover ----------> Authority Writer ---- CAS ----> Head.last_batch

Leader reads ---- pin ----> published view <---- install ---- Commit Worker
```

The Head's **commit tail** T is the pair `(committed_sequence, last_batch)`. Each WAL object holds one batch and links to its committed predecessor. Batch sequence numbers advance consecutively across terms. The pair `(sequence, index)` orders all requests, with a zero-based index within each batch.

# Request batching

## NoWait

When the queue is empty, the Worker waits for the first request. It then drains available requests in FIFO order until the queue is empty or the batch reaches a limit. For example, A commits alone. B, C, and D arrive during A's remote I/O and can share the next commit. No batching timer is needed.

## Batch boundaries

The queue bounds outstanding requests and their memory. It rejects overload before admission. The Worker can check the request count and encoded WAL size, including the header, before execution. Tentative changes and replies have a separate memory budget. **A batch boundary can only fall between requests.** A single `batch_put` or transaction stays intact.

A `delete_range` matching 100,000 keys still occupies one request in the WAL. With `prev_kv = true`, it may need to return many previous values. If tentative execution exceeds the batch budget, discard that request's tentative changes, commit the preceding requests, and evaluate the deletion again against the confirmed view. If it still exceeds the limit on its own, reject it without logging the request or deleting any keys.

# Transaction execution

## Tentative execution

The Worker starts from a snapshot at exactly T. Each request reads earlier changes in the batch first, with tombstones masking old values in the snapshot. Range operations merge the two sources in key order. Only a complete request that fits the budget contributes changes to the next request's view. External readers continue to use the published view.

Each transaction evaluates all comparisons against its starting view. Operations in the selected branch execute in order and see earlier writes in that branch. A result of `succeeded = false` means the transaction took the failure branch, which may itself contain writes. Combining independent requests with `Txn::merge` would give them a single decision.

| Request in FIFO order | Result for this call |
| --- | --- |
| A creates a table | A writes the name mapping, table information, and route R1. |
| B attempts the same creation | B sees A's writes and reads the table information and R1 in the failure branch. |
| C updates the route | C replaces R1 with R2. |

The Worker holds replies in memory, so B still receives R1 when the batch completes. Puts and deletes return previous values as requested, in input order for `batch_put` and `batch_delete`. Range deletes return the deletion count. Transactions preserve the branch result and response order. Standalone `get`, `range`, and `batch_get` use the read path. A Get inside a transaction stays in that transaction.

## Deterministic replay

Tentative execution and recovery share a deterministic executor. The WAL `format_version` specifies both the encoding and the request semantics. Upgrades must preserve the original semantics for each supported version. An unsupported version stops recovery.

Version 1 follows `Compare::compare_value` for byte comparisons, including the distinction between a missing value and empty bytes. Ranges follow `DeleteRangeRequest::range()`. The start is inclusive and the end exclusive. An empty end selects one key, a single zero byte as the end means no upper bound, and a single zero byte at both bounds selects all keys.

Replay evaluates comparisons again in order from the same starting state. It may omit response construction and must never reject committed requests under current admission limits. If resources are insufficient to finish replay, keep service closed. Never skip a request.

# Immutable WAL

## Object layout

```text
<root>/<store_key_prefix>/authority/head.json
<root>/<store_key_prefix>/wal/{sequence}-{epoch}.json
```

Both numbers are unsigned 64-bit integers padded to 20 decimal digits for sequence scans. Suppose the Leader in epoch 7 uploads batch 42 but loses its term before publication. Its successor in epoch 8 takes over at 41 and can prepare batch 42 under a different key. Only WAL objects reachable from the Head belong to the committed history.

A `BatchRef` contains `sequence`, `epoch`, the encoded byte length (`length`), and the SHA-256 digest of the complete object bytes (`sha256`). The first batch has `previous = null`. For each subsequent batch `n`, `previous` references batch `n - 1`.

## Request format

`requests` preserves the original requests in execution order, including response options, input order for bulk operations, and all comparisons and both branches for transactions. The KV adapter uses the existing transaction conversion for `compare_and_put`. Tentative changes and replies stay in memory.

WAL v1 uses compact UTF-8 JSON with padded standard Base64 for binary fields. This example sets key `k` to `1`, then compares it with `1` and writes `2` on success. The length and digest use the field order shown, without formatting whitespace or a trailing newline.

```json
{
  "format_version": 1,
  "epoch": 7,
  "sequence": 1,
  "previous": null,
  "requests": [
    {"kind": "put", "key": "aw==", "value": "MQ==", "prev_kv": true},
    {
      "kind": "txn",
      "compare": [{"key": "aw==", "op": "equal", "target": "MQ=="}],
      "success": [{"kind": "put", "key": "aw==", "value": "Mg=="}],
      "failure": [{"kind": "get", "key": "aw=="}]
    }
  ]
}
```

## Conditional creation

Before the first create attempt, freeze the WAL bytes and reference for `(sequence, epoch)`. The Worker uses `if_not_exists(true)`. If the response is lost or the object already exists, verify an exact byte match before proceeding. If the object is absent, retry only a conditional create with identical bytes. Never overwrite the object.

The Worker keeps the batch frozen after upload until it commits or the term retires. Cancellation only detaches the waiting caller, even if all callers cancel. If the bytes conflict, the creation budget expires without confirmation, or the Worker must otherwise abandon the batch, retire the term before discarding it. Never prepare different bytes for the same key.

# Authority Head

The initial [Authority Head format](2026-11-10-object-store-metadata-leader-election.md#encoding) includes two required fields, `committed_sequence` and `last_batch`. Only `(0, null)` represents an empty history. A missing field is an error. For a non-empty history the reference's sequence must equal the committed sequence and its epoch cannot exceed the Head epoch. The following Head publishes the example above.

```json
{
  "format_version": 1,
  "owner": {
    "addr": "meta-1.example.org:3002",
    "incarnation_id": "97dafb63-0446-4dc0-8dc1-4a951824bb17"
  },
  "epoch": 7,
  "lease_deadline_ms": 1797984010000,
  "write_seq": 19,
  "committed_sequence": 1,
  "last_batch": {
    "sequence": 1,
    "epoch": 7,
    "length": 296,
    "sha256": "104c65f82a371ebde236dca0ebfc66bee250648f54539315bb55ae8d388be34f"
  }
}
```

| Operation | `epoch` | `write_seq` | `committed_sequence` and `last_batch` |
| --- | --- | --- | --- |
| Takeover | Increment | Increment | Preserve both |
| Renewal or resignation | Preserve | Increment | Preserve both |
| Commit | Preserve | Increment | Increment the sequence and reference the new WAL object atomically |

All increments check for overflow. After takeover, the latest batch may belong to an earlier epoch than the Head. Commit preserves the owner and diagnostic `lease_deadline_ms` and leaves the local lease deadline unchanged. A successful replacement still refreshes the store's `last_modified` timestamp, which affects when another node can take over.

# Commit protocol

## Publishing a WAL batch

A restricted internal `commit` entry point on `ObjectStoreElection` passes the original term's `FencingToken`, the expected tail T, and the verified WAL reference to the same Authority Writer that handles election.

1. **Prepare.** The Worker obtains the term token from `current_token()`, validates the requests, executes them tentatively at T, and uploads a WAL object with sequence `T.committed_sequence + 1` and predecessor `T.last_batch`. The Writer remains free to renew throughout preparation.
2. **Validate.** The Writer reads the Head and OpenDAL `Metadata` from the same version. On a transient Head GET failure, keep the frozen batch and retry the GET with backoff, subject to both an attempt limit and a time budget. If renewal is due at any point before CAS, renew first and repeat validation with a fresh read. Verify that the original term and lease are active, the owner identifies this process, the token and WAL epochs match the Head, and the tail still equals T.
3. **Commit.** Before sending the CAS, the Writer enters `Publishing` to prevent new reads from pinning a snapshot. The Writer advances `write_seq` and the tail on the Head it just read and replaces it using `if_not_changed(&metadata)`. A successful replacement commits the whole batch.
4. **Install.** After confirmation, the Worker checks the original term and lease, installs the prepared view, advances `applied_sequence` to the confirmed sequence, and reopens reads in `Ready`. This must be one atomic step with respect to retirement and publication by a newer term. Use `Authority::if_active_epoch` or an equivalent guard for this short local transition. Keep remote I/O outside the guard and send replies after releasing it. If the guard rejects the old term, leave the view, sequence, and read admission untouched and follow the [reply rules below](#uncertain-commit-outcomes). If installation fails, stop serving and recover before admitting reads.

## Renewals, commits, and takeovers

Renewal changes `write_seq` and the object version. If the term and tail still match, reuse the uploaded WAL with the latest Head and Metadata. If the pre-CAS retry budget runs out or the tail changes, retire the original term before abandoning the batch. Verify any changed history before re-evaluating requests known to be uncommitted. Conflicting references for the same committed sequence halt service. Never substitute a new token for the original one.

If takeover wins the race for a Head version, the old CAS fails. If commit wins, the candidate must reread the Head, reassess takeover eligibility using the new `last_modified`, and preserve the committed tail. On a condition conflict after sending the CAS, the Writer follows Authority's existing retirement and read-back procedure.

## Uncertain commit outcomes

If the Head CAS times out or may have persisted despite an error, retire the term immediately. Reject new requests and queued work for that term, and fail blocked reads. The Worker keeps the in-flight batch's per-request replies in memory while Authority reads back the Head within the original lease deadline. Never automatically resend the CAS.

- **Confirmed after retirement.** If the conditional version changed and the Head uniquely identifies this CAS, including the expected WAL reference, the Worker returns the prepared reply for each original call still pending, once per call. For example, B receives `succeeded = false` and R1 in the table creation example. The old term stays `Retired`. It neither installs the view nor resumes service. Its successor recovers the batch before serving reads.
- **Unresolved.** If read-back ends without proof, return `Unknown` to each remaining caller. An unchanged version can still advance later, and a subsequent update can erase evidence of the CAS.

A cancelled or completed call receives no further reply. Recovery restores the effects of committed requests, but cannot retrieve a lost reply for a new call. A new call may execute again under the existing KV retry contract. Callers should reconcile application state before retrying non-idempotent operations.

# Leader lease reads

Ordinary reads avoid a remote Head GET under the [election clock assumptions](2026-11-10-object-store-metadata-leader-election.md#expiration-test), provided the local monotonic clock accounts for elapsed lease time. Read admission requires both an active Authority term and a ready local view.

| View state | New reads |
| --- | --- |
| `Recovering` | Reject until recovery is complete and the term is still active. |
| `Ready` | Allow snapshots during tentative execution, WAL upload, and preparation of the CAS. |
| `Publishing` | Wait for installation and recheck eligibility. Fail on timeout or retirement. |
| `Retired` | Reject. Late results cannot reopen service. |

**A successful read linearizes when it pins a complete snapshot.** Capture the active term, pin the snapshot in `Ready`, then immediately recheck the same term and lease. Discard the snapshot if the check fails. Pinning a snapshot and entering `Publishing` must be mutually exclusive. Range scans and batch reads use one snapshot for the entire request.

For example, a read that pinned snapshot 41 can finish after batch 42 commits. Once the Writer closes admission before sending the CAS, new reads must wait through installation of view 42. They cannot return 41. Lease expiry and resignation close admission immediately, independently of event delivery.

# Recovery

## WAL discovery and replay

After takeover, enter `Recovering` and capture the commit tail from the Head. Walk back from `last_batch` through `previous`. Check each reference against the object path, contents, length, and digest. In forward order, sequences must be consecutive and epochs must never decrease or exceed the captured Head epoch. Missing or corrupt required objects stop recovery.

The first implementation can fetch by reference serially. Following Mito's `DeltaStorage::fetch_manifests`, recovery can also list candidates in the recovery range and fetch them with bounded concurrency. If two epochs uploaded sequence 42, only the one reachable from the Head counts. Fetch any required reference missing from LIST directly by key. Listings cannot establish commitment.

Replay verified batches in ascending sequence order and each batch in FIFO order. Once the view reaches the confirmed tail, use the same [guarded installation](#publishing-a-wal-batch) to publish the recovered view and reopen service. A stale recovery task cannot replace the active view, roll back `applied_sequence`, or reopen reads.

## Materialization and reclamation boundary

```text
committed_sequence >= applied_sequence >= materialized_sequence
```

These sequences track the contiguous prefixes committed through the Head, applied to the complete local view, and covered by the durable tree root. The first implementation keeps `materialized_sequence = 0`, retains the entire chain, and recovers from an empty view. In `Ready`, `applied_sequence` equals the locally confirmed commit sequence.

A future read can pin the tree root and its in-memory delta together, with tombstones masking older tree entries. Background materialization advances a contiguous prefix while preserving that logical view. With 120 committed, 110 applied, and 100 materialized, restart opens the tree at 100 and replays 101–120.

The tree root, materialized sequence, and corresponding WAL reference must be durably published together under fencing. Recovery can then stop walking back after matching the predecessor of 101 against that reference. WAL objects through 100 become reclaimable once recovery, backups, and other readers no longer depend on them.

# Trade-offs and compatibility

**Cost.** Each normal batch creates one WAL object, reads the Head once, and conditionally replaces it once. With `b` requests per batch, each request accounts for `2/b` PUTs and `1/b` Head GETs, excluding renewal and recovery. Lease reads avoid per-read remote calls but wait during publication. Storage and replay work grow with the retained history.

**Object names.** The epoch lets successive Leaders prepare the same sequence independently. A paused former Leader can still create an object, so Head CAS must decide commitment. A fixed key can force early retirement if creation remains unresolved.

**Experimental Head format.** The commit tail is part of version 1 before its first release. Use a fresh namespace for this format. Readers reject earlier experimental Heads without a tail. There is no automatic or explicit migration. Older writers can discard the tail when rewriting the Head, so mixed writers and downgrades are unsupported.

**Backup.** Backups must capture the Head and all WAL objects reachable from it at a single recovery point.

# Validation and implementation

| Goal | Scenarios and acceptance criteria |
| --- | --- |
| Transaction equivalence | Vary batch boundaries and compare replies and replayed state with serial execution. Cover concurrent creation, failure-branch writes, empty and missing values, and range boundaries. |
| Limits and compatibility | An oversized range delete leaves no partial changes or WAL entry for the rejected request. Use frozen examples to verify WAL replay across upgrades and the encoding of empty and published Heads. Reject missing or inconsistent commit fields. |
| Election and history | Preserve the tail across renewal, resignation, and takeover. Halt service if a read or a confirmed write proves a history conflict. A compatible delayed response cannot roll back the latest observed Head. |
| Publication and fencing | Lose create responses, inject conflicting contents, and race renewal and takeover. Verify frozen bytes, visibility of only reachable objects, and rejection of stale tokens. |
| Stale Worker installation | Pause the old Worker after a preliminary term check, before the guarded swap. Let a newer term install view 2 and acknowledge the write. Resume the old Worker. Reads must still see view 2 and `applied_sequence` must remain 2. Repeat while reads are gated and verify that the old Worker cannot reopen them. |
| WAL key reuse | After uploading A, inject transient Head GET failures and cancel callers. Verify that retries retain A's exact bytes and can commit A in the same term. If A must be abandoned, verify retirement before any new batch can claim that sequence. |
| Lease reads | Pause a reader across takeover. A reader that has yet to validate its snapshot must fail on term loss. A new read between CAS persistence and installation must wait or fail, never return the previous view. |
| Uncertain outcomes | Delay a CAS beyond timeout and let each side win the race with takeover. Verify bounded read-back and no CAS resend. Unresolved calls end with `Unknown`. |
| Confirmation after retirement | Lose the CAS response and confirm the exact Head on read-back. Each waiting caller receives its own prepared reply once. A cancelled call receives none. The old term never installs the view or resumes service. |
| Crash recovery | Crash before and after CAS, during view installation, and after some replies. Recover complete committed batches, reject broken chains, and fence old recovery tasks. |
| Storage and performance | Verify large conditional creates and versioned replacements on real backends. Measure request counts, read stalls during publication, renewal margins, and recovery time. |

Validate the persisted formats and shared Writer's commit path first. Use an ordered in-memory view to verify tentative execution, lease reads, and recovery. Then run the shared KV tests and qualify the protocol on real object stores.
