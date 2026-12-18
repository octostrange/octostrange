# `crimson_osd_pipeline` — Formal P Model for Crimson OSD Correctness & Data Safety

Models Crimson OSD's Seastar-native per-PG / per-OBC pipeline (`ClientRequest`, `ReplicatedBackend`, `ObjectContextLoader` / `obc_registry`, `SnapTrimObjSubEvent`, `ReplicatedRecoveryBackend`, `PG::handle_rep_op`, `LogMissingRequestReply`, `PGPCTRequest`, and peering interval changes) against clean upstream `ceph/ceph` `main` (`270313dc217a6254bfa06d68d50513edf42cf472`), CEGAR-refined against live 3-OSD Crimson + SeaStore (RBM) cluster reproduction.

## Verification Summary (`./run.sh crimson_osd_pipeline 20000 4`)

- **37 / 37 test cases match `expect.txt` at 20,000 schedules** (`12` live-confirmed `Main` violations + `4` CEGAR-falsified/mitigated `Main` guards + `16` `Fix` witnesses + `2` historical replay pairs `T39` `#72342` & `T40` `#70501` + `1` combined all-fixed stress test; `43` `@ceph-anchor`s).
- **12 / 16 upstream Crimson OSD defects confirmed live** on a 3-OSD Crimson SeaStore (RBM) cluster running `270313dc217` (zero-modification or cooperative Seastar SyncPoint scheduling latches).
- **4 / 16 initial candidates honestly CEGAR-falsified / mitigated** after live cluster execution and full static call-site audit (`#8`, `#10`, `#11`, `#12`); the model was refined to encode the exact C++ guards discovered.

## Properties Checked (`PSpec/Specs.p`)

- **`CrimsonOsdSafety`**:
  - **Failover Durability (`eOsdSpecDataLoss`)**: No replica with `last_complete >= v` and `oid ∉ missing` may lack the acknowledged data/version on disk after primary failover; OMAP recovery must never drop keys (including `""`).
  - **OBC Cache Coherency (`eOsdSpecObcStale`)**: Replica reads (`BALANCE_READS`/`LOCALIZE_READS`) must never observe uncommitted writes, torn `(obc.version != disk.version)` state, or permanently poison `obc_registry`.
  - **OBC Lock Mutual Exclusion (`eOsdSpecLockViolation`)**: No `RWREAD` lock may coexist with an active mutation of `head->snapset`/`obs`/`attr_cache` or clone deletion.
  - **PGLog Watermark Monotonicity (`eOsdSpecWatermarkViolation`)**: `pg_committed_to < min(in-flight uncommitted versions)`, `last_complete_ondisk <= durable disk version`, and stale-epoch `MOSDPGPCT` must never overwrite `pg_committed_to`.
  - **Crash / Abort Freedom (`eOsdSpecAbort`)**: No `request_committed()` out-of-bounds iterator dereference and no stale-epoch `LogMissingRequestReply` `ceph_abort_msg`.
  - **Recovery Liveness & Requeue Idempotence (`eOsdSpecRecoveryViolation`, `eOsdSpecReplyViolation`)**: Multi-chunk OMAP recovery must advance its cursor and terminate; `recovering` map must never leak entries; interval-change requeue must not duplicate `outdata`.

## Live Cluster Reproduction & CEGAR Results (`ceph/ceph` `main @ 270313dc217`)

### 12 Live-Confirmed Upstream Defects (+ 1 Bonus Whiteout `stat` Defect)

| # | Test Pair | Code Site (`270313dc217`) | Live Repro | Tracker | Defect & Live Cluster Witness |
|---|---|---|---|---|---|
| 1 | `tcOsdEmptyRepopCloneMain` / `Fix` | `pg.cc:1534-1545,1623-1639`, `replicated_backend.cc:178-192` | **Live (zero-mod)** | [#76233](https://tracker.ceph.com/issues/76233) *(updated)* | On `lb MIN` backfill target, empty `MOSDRepOp` (`[CLONE, MODIFY]`) runs `update_snap_map`, writing a bogus `SnapMapper` key for a nonexistent clone, flipping `!txn.empty()` (`transaction_applied=1`), and falsely rolling forward. |
| 2 | `tcOsdReplicaReadMain` / `Fix` | `client_request.cc:261-290,490`, `pg.cc:1545-1567,1623,1642` | **Live (SyncPoint)** | [#84641](https://tracker.ceph.com/issues/84641) | `RepRequest` clears `obc_registry` before `do_transaction(v2)` commits; concurrent `BALANCE_READ` caches stale `v1` (`size=10`) permanently on replica `osd.2` -> all subsequent `stat` calls return stale `size=10`, and full reads fail with **`-84 (-EILSEQ)`** (`full-object read crc ... != expected ...`). |
| 3 | `tcOsdCloneLockMain` / `Fix` | `object_context_loader.cc:76,78,137,158`, `snaptrim_event.cc:449,508`, `scrub_events.cc:482` | **Live (SyncPoint)** | [#84646](https://tracker.ceph.com/issues/84646) | `load_and_lock_clone` ignores `lock_type=RWWRITE` and hardcodes `RWREAD` on both head and clone; concurrent `ClientRequest` acquired `RWREAD` on `head` and executed `run_executer` 19 ms later while `SnapTrimObjSubEvent` was parked in `wait_repop`. |
| 4 | `tcOsdCommittedToMain` / `Fix` | `pg.h:867-883`, `pg.cc:1217,1227`, `logmissing_request.cc:103` | **Live (SyncPoint)** | [#84643](https://tracker.ceph.com/issues/84643) | `LogMissingRequest` (`create_excl` `-EEXIST`) bypasses `RepRequest` `send_reply` and calls `PG::complete_error_log -> complete_write(102'3)`, advancing `pg_committed_to` 5 s before earlier write `102'2` commits on replica (`dropping stale completion v 102'2 lc 94'1 pct 102'3`). |
| 5 | `tcOsdReqCommittedMain` / `Fix` | `replicated_backend.cc:315-343` | **Live (SyncPoint)** | [#84642](https://tracker.ceph.com/issues/84642) | Duplicate resend (`RETRY=1`) of error-logged op (`190'10`, absent from `pending_trans`) while `190'9` is in `pending_trans` walks `for (; iter->second.at_version < at_version; ++iter)` to `iter == pending_trans.end()` (OOB heap read in Release; `assert` `SIGABRT` in Debug/QA). |
| 6 | `tcOsdOmapRecovMain` / `Fix` | `replicated_recovery_backend.cc:763-810` | **Live (zero-mod)** | [#84638](https://tracker.ceph.com/issues/84638) | Multi-chunk `read_omap_for_push_op` leaves `new_progress.omap_recovered_to` unchanged on `STOP`, causing **64,675** infinite push/reply loops in 5 s and permanently wedging PG recovery. |
| 7 | `tcOsdOmapEmptyKeyMain` / `Fix` | `replicated_recovery_backend.cc:774-777` | **Live (zero-mod)** | [#84639](https://tracker.ceph.com/issues/84639) | `read_omap_for_push_op` seeks with `UPPER_BOUND` at `""`, silently dropping the empty-string OMAP key `""` during recovery (`found=2 -> found=1` after failover). |
| 9 | `tcOsdRequeueOutdataMain` / `Fix` | `client_request.cc:24-42`, `pg_backend.cc:505-513` | **Live (SyncPoint)** | [#84645](https://tracker.ceph.com/issues/84645) | `ClientRequest::Orderer::requeue` never clears `osd_op.outdata`; same-primary interval-change requeue doubles reply payloads (`stat` `16b -> 32b`, `getxattrs` `18b -> 36b`). |
| 13 | `tcOsdRecovLeakMain` / `Fix` | `replicated_recovery_backend.cc:50-73,129-131`, `pg_recovery.cc:628-649` | **Live (SyncPoint)** | [#84640](https://tracker.ceph.com/issues/84640) | `recover_object` early-returns on `!obc->obs.exists && !has_pushes()` without `on_global_recover` (leaking `recovering[soid]`), while `enqueue_push` still posts `ObjectPushed(soid)`. Deleting & recreating `o1` while an earlier object `o6` holds `last_backfill=MIN` completes backfill (`active+clean`) with **silent data loss (`-2 ENOENT`)** of `o1` on the backfilled OSD. |
| 14 | `tcOsdStaleLogMissMain` / `Fix` | `logmissing_request_reply.cc:59-77`, `pg.cc:1776-1806` | **Live `SIGABRT`** | [#75367](https://tracker.ceph.com/issues/75367) *(updated)* | `LogMissingRequestReply` omits `can_discard_replica_op`; stale-epoch `MOSDPGUpdateLogMissingReply` arriving after `PG::on_change` triggers `ceph_abort_msg("got reply ... on unknown tid 1")` and crashes the primary OSD. |
| 15 | `tcOsdStalePctMain` / `Fix` | `pgpct_request.cc:42-97`, `replicated_backend.cc:401-406`, `PeeringState.h:2298` | **Live (SyncPoint)** | [#84644](https://tracker.ceph.com/issues/84644) | `PGPCTRequest` omits `can_discard_replica_op` and `!is_primary()`, and `update_pct` assigns unconditionally; stale epoch-34 `MOSDPGPCT(34'1)` processed by promoted primary in epoch 36 **regressed `pg_committed_to` backwards from `36'3` to `34'1`**. |
| 16 | `tcOsdPrematureLcodMain` / `Fix` | `pg.cc:1567` | **Live (SyncPoint + zero-mod)** | [#84647](https://tracker.ceph.com/issues/84647) | `PG::handle_rep_op` calls `peering_state.update_last_complete_ondisk(lcod)` synchronously before `with_store_do_transaction` starts (5,000 ms early under delay). |
| Bonus | *(unlisted — live CEGAR)* | `pg_backend.cc:505-517` | **Live (zero-mod)** | [#84648](https://tracker.ceph.com/issues/84648) | `PGBackend::stat` ignores `os.oi.is_whiteout()` (`/* TODO: && !os.is_whiteout() */`), returning `rc=0, size=0` instead of `-ENOENT` on deleted snapshotted head objects. |

### 4 CEGAR-Falsified / Mitigated Candidates (`Main` now `holds` in `expect.txt`)

| # | Test Pair | Code Site (`270313dc217`) | CEGAR Verdict | Real C++ Guard Verified |
|---|---|---|---|---|
| 8 | `tcOsdRequeueAppendMain` | `pg_backend.cc:1009`, `src/os/Transaction.h:928` | **Falsified (latent smell)** | `Transaction::write` only accepts `const ceph::buffer::list&` (no `&&` overload); `std::move(osd_op.indata)` silently refcount-copies. Live requeued `append` succeeded (`rc=0`). |
| 10 | `tcOsdUnloadedLockMain` | `object_context_loader.h:280`, `object_context_loader.cc:132-153` | **Falsified (latent API bug)** | Only caller (`commit_clone_overlap_plan`) passes clone OIDs, and every clone insertion sets `loading_started=true` synchronously without `co_await`. |
| 11 | `tcOsdPushLockMain` | `replicated_recovery_backend.cc:977,1041,1173`, `pg_recovery.cc:193` | **Mitigated (latent footgun)** | `soid` stays in `local_missing`/`is_recovering` across chunks, blocking `ClientRequest`, `commit_clone_overlap_plan`, `start_primary_recovery_ops`, `SnapTrim`, and `Scrub`. |
| 12 | `tcOsdRecovDelObcMain` | `recovery_backend.cc:211`, `replicated_recovery_backend.cc:290`, `pg.cc:1901` | **Mitigated (latent hygiene)** | Stale `exists=true` OBC is left in `obc_registry` (confirmed in live `osd.0.log`), but `PG::on_change` calls `obc_registry.invalidate_on_interval_change()` when acting changes after backfill completes. |

### Historical Genetic-Memory Replay Regressions (`T39`–`T40`)

| Case | Test Pair | Tracker | Fix PR | Defect |
|---|---|---|---|---|
| `T39` | `tcOsdT_72342_Post` / `Fix` | [#72342](https://tracker.ceph.com/issues/72342) | [#70648](https://github.com/ceph/ceph/pull/70648) *(merged)* | `PG::complete_error_log` called `peering_state.complete_write()` directly out of version order ahead of uncommitted writes, advancing `pg_committed_to` (2.59y). |
| `T40` | `tcOsdT_70501_Post` / `Fix` | [#70501](https://tracker.ceph.com/issues/70501) | [#67925](https://github.com/ceph/ceph/pull/67925) *(merged)* | `BackfillState::enqueue_standalone_delete` omitted `maybe_flush()`, stranding ghost objects or deleting recreated objects after push (1.23y). |
