# `rados_percolator` — Multi-RADOS Object Transactions via Percolator

A formal P model of a **Percolator-style multi-RADOS object transaction layer** (`cls_percolator`) for Ceph, inspired by **TiKV's Percolator + Async Commit + 1PC** architecture and **PingCAP's published TLA+ specifications** (`pingcap/tla-plus`: `Percolator`, `ConcurrentPercolator`, `OptimizedCommitTS`).

## Motivation: Eliminating Multi-Object RGW/RADOS Bugs by Construction

RADOS provides strict single-object atomicity (`ObjectWriteOperation` + `cls_*`), but cross-object metadata mutations in Ceph RGW currently rely on hand-rolled, non-atomic multi-RPC sequences. Our formal models and live Ceph `main` (`e8673cb1f89`) reproducers show this pattern repeatedly causes severe defects:

- **Orphaned IAM Role Names:** `role::write()` writes `role_names` then `roles` as two separate RADOS ops; a crash between them permanently bricks the role name (`GetRole`/`DeleteRole` = `NoSuchEntity`, `CreateRole` = `EntityAlreadyExists`).
- **OLH / Bucket Index / IAM Group Drift:** Non-atomic updates across OLH heads, versioned heads, bucket index shards, and account group indices (`#75001`, `#81779`, `#83201`).

A Percolator layer implemented as an OSD object class (`cls_percolator`) plus a Mon/Mgr Timestamp Oracle (TSO) provides **ACID Snapshot Isolation + External Consistency across arbitrary RADOS objects** with zero core OSD write-path changes.

## Mapping TiKV Percolator onto RADOS Primitives

| TiKV Column Family | RADOS Per-Object Representation (`cls_percolator`) | Atomic Scope |
|---|---|---|
| `CF_LOCK` | Xattr `percolator.lock` or omap `L:<key>` (`primary`, `start_ts`, `ttl`, `min_commit_ts`, `use_async`, `secondaries[]`) | Single RADOS object (OSD PG primary) |
| `CF_WRITE` | Omap `W:<key>:<inv_commit_ts>` (`Put`/`Delete`/`Rollback`, `start_ts`, `overlapped_rollback`, short inline metadata) | Single RADOS object (reverse-sorted scan) |
| `CF_DEFAULT` | Omap `D:<key>:<inv_start_ts>` (metadata) or immutable content-addressed tail objects keyed by `start_ts` (large S3 payloads) | Single RADOS object / immutable blob |
| Concurrency Manager (`max_ts`) | Volatile per-PG/OSD high-water mark updated on every `Get` and `Prewrite`; **must sync from TSO during `PeeringState::activate()`** | Per PG primary OSD |
| PD Timestamp Oracle (TSO) | Mon/Mgr batched `(physical_ms << 18) \| logical` allocator (single Paxos-leased authority) | Cluster-wide monotonic `ts` |

## Formal Invariants (from Published TiKV TLA+ Models + Ceph RGW)

All 6 monitors live in [PSpec/Monitors.p](PSpec/Monitors.p):

1. **`SnapshotIsolation`** (`Percolator.tla` / `ConcurrentPercolator.tla`): Every read at `(obj, start_ts)` observes the exact latest committed write with `commit_ts <= start_ts` — no dirty reads, no future reads, no non-repeatable reads, evaluated at the exact atomic OSD linearization point (primary commit in 2PC/1PC; final secondary prewrite installation in Async Commit).
2. **`Atomicity`** (`Percolator.tla`): No transaction may simultaneously commit on one RADOS object and roll back on another, nor commit at two distinct `commit_ts` values, even under arbitrary client crashes and concurrent `CheckTxnStatus`/`ResolveLock`.
3. **`WriteWriteConflictFreedom`**: First-committer-wins — committed transactions writing the same RADOS object must have disjoint `[start_ts, commit_ts]` intervals.
4. **`ExternalConsistency`** (`OptimizedCommitTS.tla` / TiKV Async Commit Linearizability): If transaction `T1` acknowledges commit before `T2` is invoked, then `T2.start_ts >= T1.commit_ts`, guaranteeing `T2` observes `T1`.
5. **`NoLostCommittedWrite`** (TiKV Overlapped Rollback safety): Rolling back `T1` at `T1.start_ts` must never overwrite a committed `Write` record from another transaction `T2` whose `commit_ts == T1.start_ts`.
6. **`RgwMultiObjSafety`**: Application-level proof over Percolator:
   - `CreateRole` (`role_names` + `roles`): after crash + lock resolution, either both objects exist or neither exists.
   - `AddUserToGroup` vs `DeleteGroup` (`group_obj` + `user_obj`): a deleted group never leaves a dangling member (`#75001` class).
   - `DeleteObject(null)` vs suspended `PutObject` (`OLH/index` + `RADOS null head`): OLH/index and head payload always agree.

## Ceph-Specific Findings Modeled & Verified (Including CEGAR Refinement from Live Directed `max_ts` Tests)

- **PG Primary Failover `max_ts` Reset (`tcPercBugFailoverResetsMaxTs` vs `tcPercAsyncCommitFailover`):** When Ceph promotes a new primary OSD for a PG, durable RADOS `L`/`W`/`D` state survives via peering, but the new primary's in-memory Concurrency Manager `max_ts` resets.
- **Async Commit `max_commit_ts` TSO Bound (`tcPercBugAsyncNoMaxCommitTs`):** Discovered directly by PChecker while validating the model — if Async Commit or 1PC returns an acknowledgment for a locally computed `min_commit_ts` exceeding the TSO's current clock without falling back to 2PC, a subsequently invoked transaction receives `start_ts < commit_ts`, violating `ExternalConsistency`.
- **CEGAR Refinement from Live 3-OSD Directed `max_ts` Tests (`M1`–`M5`):** Running directed live failover tests against the initial `cls_percolator` prototype surfaced 5 real-OSD gaps where the initial model over-idealized `PeeringState::activate()`:
  1. **Stale Reader / 2PC Commit Poisoning After Restart (`tcPercBugRestartStaleReader` / `tcPercFixedRestartStaleReader`):** A naive `cur_max == 0` guard is bypassed when a stale reader `R_lo < w_start < r_hi` or an in-flight 2PC commit bumps `max_ts` to a non-zero value after OSD restart.
  2. **`A -> B -> A` Primary Failover Stale RAM (`tcPercBugAbaFailoverStaleRam` / `tcPercFixedAbaFailoverStaleRam`):** When `osd.A` stays UP while a PG moves `A -> B -> A` (or splits during `morepggrow`), `osd.A` retains stale RAM `max_ts` from before `R_hi` read on `osd.B`. Fixed by tagging Concurrency Manager entries with `(pg_seed, same_interval_since)` via `cls_get_pg_interval()` and requiring explicit post-interval `sync_max_ts(expected_pg_seed, expected_interval, fresh_tso)`.
  3. **RADOS `-ENOENT` Read Bypass (`tcPercBugEnoentReadBypass` / `tcPercFixedEnoentReadBypass`):** Reading a non-existent RADOS object returns `-ENOENT` before `cls_percolator::get` executes, skipping `max_ts` updates. Fixed by keeping newly created objects unsynced (`synced_interval = 0`) and requiring `assert_exists()` on `sync_max_ts`.
  4. **Partial Async Commit Fallback + Recovery Split-Brain (`tcPercBugPartialAsyncFallback`, `tcPercBugBadFallbackRollback`, `tcPercFixedPartialAsyncFallback`):** If Primary prewrites `use_async_commit=true` and a Secondary falls back to 2PC (`use_async_commit=false`), ignoring `!use_async_commit` in `CheckSecondaryLocks` causes split-brain `commit_ts` / retroactive SI violations, whereas naively rolling back the secondary inside `CheckSecondaryLocks` causes an **Atomicity violation** if Primary already committed via 2PC! Fixed by returning `STATUS_NON_ASYNC_LOCK` without rolling back secondary and re-running `CheckTxnStatus(primary, fallback_2pc=true)`.

## Scenarios (28 total: 16 sound `holds` + 12 paired buggy `violated`)

Includes 2 unscripted `choose(...)` P chaos suites (`tcPercChaosMultiTxn` and `tcPercChaosFailover`, verified across 40,000 Ramp-3 schedules each — 80,000 Ramp-3 / 100,000 cumulative schedules across `--sch-random`, `--sch-pct 5`, `--sch-pos`, and `--sch-feedbackpct 5` with 0 violations):

- **`tcPercChaosMultiTxn`**: 3 RADOS objects, 2 waves of concurrent 1PC / Async Commit / 2PC / Read-Modify-Write / snapshot-reader transactions with arbitrary key permutations, `-ENOENT` objects, mid-prewrite & post-ack crashes, staggered causal chains, lock resolution, and 3-phase MVCC GC.
- **`tcPercChaosFailover`**: All of the above combined with a concurrent `PercFailoverInjector` injecting OSD restarts (`ePgFailover`), `A -> B -> A` peering flaps (`ePgAbaLeave`/`ePgAbaReturn` restoring stale RAM), TSO clock bumps, interval-1 `sync_max_ts`, and partial Async Commit 2PC fallbacks.

Run with:

```bash
./run.sh rados_percolator 20000 16
```

See [expect.txt](expect.txt) for all 28 test cases.
