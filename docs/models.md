# Formal P Models

OctoStrange maintains **16 formal [P](https://p-org.github.io/P/) 3.1.0 models** (**87,812 P LOC** including `common/`, **1,302 verified scenarios**, and **921 `@ceph-anchor` bindings** — **all 16 models equipped with unscripted `choose(...)` chaos exploration** across **1,268,000+ cumulative 4-strategy PChecker schedules**) covering Ceph RGW, CephFS (RADOS fsync + Multi-Rank MDS), RBD, Classic OSD (peering/statechart/pool migration + Fast EC/`PrimaryLogPG`), Multi-RADOS Percolator transactions, Crimson OSD / SeaStore RBM & Cache, RADOS Objecter, and Classic/Crimson Messenger v2.

Each model faithfully encodes Ceph's implementation **as it is** behind configuration flags (`tCfg`), alongside toggleable mechanisms and proposed fixes. Every bug scenario is paired: a `violated` configuration proves the model can observe the failure, and a `holds` configuration verifies the fix under thousands of concurrent schedules.

## Model Catalog

| Model | Subsystem | P LOC | Scenarios (`holds` / `violated`) | `@ceph-anchor`s | Synced `ceph/ceph` SHA |
|---|---|---:|---:|---:|---|
| [`rgw_overwrite`](../rgw_overwrite/README.md) | RGW | 8,596 | 612 (`427` / `185`) | 22 | `e8673cb1f8` |
| [`rgw_olh`](../rgw_olh/README.md) | RGW | 3,742 | 61 (`33` / `28`) | 17 | `e8673cb1f8` |
| [`rgw_iam_sts`](../rgw_iam_sts/README.md) | RGW | 3,076 | 117 (`85` / `32`) | 14 | `e8673cb1f8` |
| [`rgw_multisite_sync`](../rgw_multisite_sync/README.md) | RGW | 3,214 | 28 (`16` / `12`) | 16 | `e8673cb1f8` |
| [`cephfs_rados_fsync`](../cephfs_rados_fsync/README.md) | CephFS | 1,678 | 26 (`14` / `12`) | 15 | `e8673cb1f8` |
| [`cephfs_mds_multirank`](../cephfs_mds_multirank/README.md) | CephFS | 5,505 | 43 (`23` / `20`) | 109 | `270313dc21` |
| [`pg_peering`](../pg_peering/README.md) | Classic OSD | 2,874 | 15 (`10` / `5`) | 16 | `86c0b88b68` |
| [`pg_statechart`](../pg_statechart/README.md) | Classic OSD | 12,105 | 100 (`61` / `39`) | 61 | `270313dc21` |
| [`osd_fast_ec`](../osd_fast_ec/README.md) | Classic OSD | 3,771 | 29 (`16` / `13`) | 99 | `270313dc21` |
| [`rados_percolator`](../rados_percolator/README.md) | RADOS Txn | 2,806 | 28 (`16` / `12`) | 2 | `e8673cb1f8` |
| [`crimson_seastore_rbm`](../crimson_seastore_rbm/README.md) | Crimson | 7,932 | 49 (`27` / `22`) | 132 | `270313dc21` |
| [`crimson_osd_pipeline`](../crimson_osd_pipeline/README.md) | Crimson | 3,882 | 39 (`25` / `14`) | 66 | `270313dc21` |
| [`objecter_client`](../objecter_client/README.md) | RADOS Client | 6,273 | 35 (`19` / `16`) | 72 | `270313dc21` |
| [`msgr_v2`](../msgr_v2/README.md) | Messenger v2 | 7,052 | 46 (`25` / `21`) | 66 | `270313dc21` |
| [`rbd_layering_snap`](../rbd_layering_snap/README.md) | RBD | 7,275 | 39 (`21` / `18`) | 114 | `270313dc21` |
| [`rbd_exclusive_lock`](../rbd_exclusive_lock/README.md) | RBD | 7,842 | 35 (`19` / `16`) | 100 | `270313dc21` |
| [`common/`](../common/) | Shared | 189 | — | — | — |
| **Total** | — | **87,812** | **1,302 (`837` / `465`)** | **921** | — |

Per-model upstream watermarks, promoted PRs, and tracked regressions live in [`baseline.yaml`](../baseline.yaml).

---

## RGW Models

### [`rgw_overwrite`](../rgw_overwrite/README.md)
Models concurrent writes, deletes, copies, multipart uploads, dedup, listings, resharding, and conditional requests against bucket keys and their RADOS heads, tails (`cls_refcount`), bucket index shards, and GC queues.

- **Scope:** `PutObject`, `DeleteObject`, `CopyObject` (including copy onto itself), `PutObjectTagging` / `set_attrs`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`, lifecycle multipart expiration, background dedup, bucket listing repair (`rgw_dir_suggest_changes`), sharded hashed/ordered resharding (`logrecord`), multi-RGW clock skew, pre-head timeouts, and conditional writes/deletes (`If-Match`, `If-None-Match`). Also covers the multipart completion recovery PR cluster (`#72098`, `#74065`, `#72103`, `#75026`), older-head retries (`#74317`), and historical Redmine replay cases (`T1`, `T5`, `T7`–`T19`).
- **Key properties:** `HeadIntact`, `IndexMatchesHead`, `BucketStats`, `NoOrphans`, `CompletionEtag`, `AllAnswered`, `CondSemantics`, `S3Answers` (checked against AWS's Smithy S3 API model), `AttrsKept`, `PutNotDroppedByTag`, `DelNotDroppedByTag`, `MtimePreserved`, `PartReadSpec`, `BiListMonotonic`.

### [`rgw_olh`](../rgw_olh/README.md)
Models versioned and versioning-suspended keys where the null version's RADOS head (`""`) also carries Object Logical Head (`RGW_ATTR_OLH_*`) xattrs alongside separate versioned instance heads.

- **Scope:** `RGWObjectCtx` `"null"` vs `""` cache-key duality (`#74094`), `RGW_ATTR_OLH_*` preservation across head resets (`#74758`), sibling callers (`transition_obj`, `write_cloud_tier`, `restore_obj_from_cloud`, `handle_obj_expiry`, `rewrite_obj`, `copy_obj`), conditional `If-None-Match: *` versioned/suspended creates (`#72118 × #74065`), suspended self-copy over non-null versions (`#72101`), OLH log null-delete races (`#72945`), pure-OLH index relink (`#72102`), and historical replay cases (`T2`–`T4`, `T20`–`T23`).
- **Key properties:** `HeadIntact`, `NoResurrectedNull`, `NoClobberedNull`, `OlhMatchesLatest`, `NoOlhOnInstance`, `NoOrphans`, `ValidCondAndCopyStatus`, `NullIndexMatchesData`.

### [`rgw_iam_sts`](../rgw_iam_sts/README.md)
Models RGW's IAM front end for one account and the STS operations that mint and validate temporary credentials, one RADOS operation at a time, with gateway crashes between ops.

- **Scope:** Roles, users, access keys, groups, group memberships, inline and managed policies, `AssumeRole`, `GetSessionToken`, and S3 requests signed with long-term or session credentials. Covers `rgw_put_system_obj` / `rgw_delete_system_obj` under `RGWObjVersionTracker`, `cls_user` account resource omaps, cross-PR IAM clusters (`#75000`–`#75002`, `#72468`, `#72501`, `#72511`), and replay cases (`H6`, `T6`, `T24`).
- **Key properties:** `DeleteNeedsEmpty`, `DeleteUserNeedsNoGroups`, `DeletesTakeEffect`, `IndexesMatch`, `LimitsHold`, `NamesUnique`, `NoLostUpdate`, `KeysHonored`, `TrustHonored`, `SessionsDieWithRole`, `IamAnswers` (checked against AWS's Smithy IAM and STS models), `NoCrash`.

### [`rgw_multisite_sync`](../rgw_multisite_sync/README.md)
Models a 2-zone active-active Ceph RGW multisite cluster (`Zone A` metadata master, `Zone B` secondary zone) under asynchronous network reordering, sync stalls, and concurrent active-active writes.

- **Scope:** Per-zone RADOS OLH heads and versioned bucket indices (`BIOLHEntry`, `pending_log`), bidirectional `DataSyncWorker` replication of `PutObject` / delete markers / `unlink_instance`, `mdlog` metadata sync (`MetaSyncWorker` for Roles, OIDC providers, Buckets), and secondary-to-master forwarded IAM/STS REST requests (`forward_iam_request_to_master`, `rgw_forward_request_to_master`, `STSEngine::authenticate`). Covers 6 closed multisite Redmine defects (`#68466`, `#75340`, `#73540`, `#64431`, `#71112`, `#71098`).
- **Key properties:** `OlhZonesConverge`, `MetadataZonesConverge`, `ForwardedS3IamContract`.

---

## CephFS Models

### [`cephfs_rados_fsync`](../cephfs_rados_fsync/README.md)
Models CephFS `Client`, `ObjectCacher`, `Filer`, `MDS Locker`, `RecoveryQueue`, and RADOS OSDs for "RADOS fsync" ([PR `#70356`](https://github.com/ceph/ceph/pull/70356) — `fsync()` without MDS participation).

- **Scope:** `change_attr` (`stx_version`), `mtime`, and `size` durability across client crashes, `ObjectCacher::Object::merge_left` / `split`, out-of-order `FwFx` writeback, `Locker::check_inode_max_size`, `Client::_do_setattr` / `check_caps` / `_fsync` flush ordering for `AUTH_EXCL` (`chmod`/`chown`), runtime config updates (`client_fsync_to_rados`), and mixed-version multi-MDS feature negotiation.
- **Key properties:** `CattrDurableAndMonotonic`, `MtimeAndSizeDurable`, `AuthMetadataDurable`, `NoClientCrash`.

### [`cephfs_mds_multirank`](../cephfs_mds_multirank/README.md)
Models multi-rank CephFS MDS coordination (`src/mds/{Migrator,MDCache,Locker,Server,CDir,CInode,MDSRank,journal}.{h,cc}`, `src/client/Client.cc`) across 2–3 MDS ranks and concurrent clients under subtree migrations, dirfrag splits/merges, cross-MDS renames/unlinks, and rank failovers (`up:rejoin`).

- **Scope:** Subtree export/import 2PC & abort (`IMPORT_LOGGINGSTART` crash/pin/session leaks, missing `tid` checks in `handle_export_cancel`/`handle_export_notify_ack`, `MExportCaps`), concurrent `prepare_force_open_sessions` session assertions, `export_remaining_imported_caps` (`#84822`), dirfrag split/merge & `rollback_uncommitted_fragments` (`#83858`, `#82968`), `ESubtreeMap`/`EImportFinish` replay (`#82971`), `Locker::handle_file_lock` during peer rejoin (`#84409`), `lock_cache` (`#69351`), `MDSRank::get_session` (`#60980`), cross-MDS rename rollback (`#83853`), stray snap invariants (`#60669`), `up:rejoin` (`#82399`, `#82990`, `#84179`, `#84224`, `#60986`, null `CInode*` `SIGSEGV` in `handle_cache_rejoin_weak`), and unscripted 4-strategy chaos (`tcMdsChaosExportLockFailover`, `tcMdsChaosRenameRejoin`, `48,000` schedules) (`43/43` verified).
- **Key properties:** `NoSplitBrainAuth`, `ClientCapsValid`, `DirfragVersionMatches`, `RefCountsBalanced`, `StrayFirstValid`, `LockStateValid`, `NoMdsAssertCrash`.

---

## Classic OSD Models

### [`pg_peering`](../pg_peering/README.md)
Models one replicated PG's peering protocol (`src/osd/PeeringState.cc`, `OSDMonitor`, `Objecter`) under OSD crashes, restarts, false mark-downs, `out`/`in` remapping, `min_size` changes, and `osd lost`.

- **Scope:** `AdvMap`/`ActMap` batching, `Reset`, `Stray`, `ReplicaActive`, `GetInfo`/`GetLog`/`GetMissing`, `WaitUpThru`, `Down`, `Incomplete`, `WaitActingChange`, `Active`, `PastIntervals` (`maybe_went_rw`, `up_thru`/`up_from`), `PriorSet`, `find_best_info`, `merge_log`, `old_peering_msg`, and `MOSDAlive`/`MOSDPGTemp`.
- **Key properties:** `AckedWritesSurvive`, `PgGoesActive` (liveness), `WritesComplete` (liveness), `MapsSettle`.

### [`pg_statechart`](../pg_statechart/README.md)
A complete machine-checked translation of `PeeringState`'s `boost::statechart` (all **41 states**, **82 events**, and **231 reactions / 178 custom**), generated directly from `src/osd/PeeringState.h` and `src/osd/PGPeeringEvent.h` via [`pg_statechart/chartgen.py`](../pg_statechart/chartgen.py).

- **Scope:** Everything after peering activation: client writes/repops/log trimming, log-based recovery (`MissingLoc`, pull/push, unfound objects), backfill (scan, digest, `BackfillTooFull`), **pool migration** (`MigratingSource`/`MigratingTarget`/`WaitLocalPoolMigrationReserved`/`WaitRemotePoolMigrationReserved`/`RepWaitPoolMigrationReserved`, `#84777` + 8 live-confirmed new pool-migration/`#44248` regression bugs), local/remote `AsyncReserver` with preemption, PG deletion (`ToDelete`/`Deleting`, `#77753`), `mgr` fast commands (`#83878`), `osd_max_pg_per_osd_hard_ratio` withheld PG creation, PG merge reservations (`#81632`), cluster network link failures and heartbeats, PG read leases (`#84704`, `#84826`–`#84829`, `#84289`, `#54932`), plus 5 historical Redmine peering regressions and unscripted read-lease & pool-migration chaos (`108,000+` schedules across 4 strategies) (`100/100` verified).
- **Key properties:** Zero `Crashed` state transitions (`ceph_abort`) and zero failed `ceph_assert`s, `AckedWritesDurable`, `PgGoesActive`, `PgGoesClean`, `WritesComplete`, `ReservationsReleased`, `SpaceReleased`, `MapsSettle`, `Slots`, `LeaseSafety`, `ReplicaLeaseSafety`, `PriorLeaseSafety`, `PgLeaseAdvances`.

### [`osd_fast_ec`](../osd_fast_ec/README.md)
Models Classic OSD Fast EC (`allow_ec_optimizations=true`) and `PrimaryLogPG` write, partial-write rollback (`pwlc`), peering/recovery, and mClock scheduling pipelines (`src/osd/{PrimaryLogPG,ECBackend,ECCommon,ECExtentCache,PeeringState,PGLog,OSD}.{h,cc}`).

- **Scope:** `eval_repop` / `waiting_for_ondisk` ordering (`#84325`), EC log-only (no-op/error) write dup detection (`#84324`), partial-write log commit (`pwlc`) rollback gaps (`#83363`), EC replica `BALANCE_READS` (`#83357`), `GetMissing` divergent rewind (`#82691`), `calc_ec_acting` empty-acting backfill bug (`#81183` / `#59995`), mClock `MOSDPGBackfillRemove` overtaking repops (`#83645`), degraded-clone rollback ordering (`#80806`), plus 5 newly discovered defects (`ReplicaActive::react(MTrim)` dead-clamp `SIGABRT`, Fast EC OMAP `""` drop, compound `[READ, ROLLBACK]` double-dispatch `SIGABRT`, out-of-order `pg_committed_to` regression, `on_failed_pull()` unblocking degraded-snap rollback) and unscripted 4-strategy chaos (`48,000` schedules) (`29/29` verified).
- **Key properties:** `EcDataDurableAndConsistent`, `WaitingForOndiskInOrder`, `PwlcInvariant`, `BackfillTargetValid`, `NoStaleBackfillRemove`, `PerObjectOrderPreserved`, `NoOsdAssertCrash`.

---

## Multi-RADOS Transactions

### [`rados_percolator`](../rados_percolator/README.md)
Models a TiKV-inspired **Percolator + Async Commit + 1PC** multi-RADOS object transaction layer (`cls_percolator` + Mon/Mgr Timestamp Oracle) designed to eliminate multi-object RGW metadata/index races by construction.

- **Scope:** Per-object RADOS `Lock`/`Write`/`Data` records, Concurrency Manager `max_ts`, TSO `max_commit_ts` bounds, Overlapped Rollback, MVCC GC, Ceph PG primary failover (`A -> B -> A` stale RAM, stale reader / 2PC commit poisoning, RADOS `-ENOENT` read bypass, non-blocking interval-checked `sync_max_ts`), partial Async Commit fallback (`ST_NON_ASYNC_LOCK -> fallback_2pc`), and RGW multi-object composition (`CreateRole`, `AddUserToGroup` vs `DeleteGroup`, OLH/null head). Refined via CEGAR from live 3-OSD directed failover tests (`M1`–`M5`) alongside a live Ceph `cls_percolator` + RGW prototype ([PR `#75316`](https://github.com/ceph/ceph/pull/75316), [PR `#75344`](https://github.com/ceph/ceph/pull/75344), [PRs `#75465`–`#75469`](https://github.com/ceph/ceph/pulls?q=is%3Apr+author%3Ammgaggle+Percolator)).
- **Key properties:** `SnapshotIsolation`, `Atomicity`, `WriteWriteConflictFreedom`, `ExternalConsistency`, `NoLostCommittedWrite`, `RgwMultiObjSafety`.

---

## Crimson & SeaStore Models

### [`crimson_seastore_rbm`](../crimson_seastore_rbm/README.md)
Models Crimson SeaStore's default single-device RandomBlockManager (`BlockRBManager`, `RBMCleaner`, `RandomBlockOolWriter`, `CircularBoundedJournal`, `CircularJournalSpace`, `RecordSubmitter`, `RecordScanner`, `Cache`, `TransactionManager`, `JournalTrimmerImpl`, and `KernelNVMeIODriver` / `SPDKNVMeIODriver`) over a powerloss-capable async NVMe `BlockDevice`.

- **Scope:** Out-of-order NVMe IO settlement, volatile write cache (VWC) reordering and missing FUA/flush, single-block CBJ header tears, RAM vs disk `dirty_tail` ordering, `MUTATE`/`DELETE` stale journal tail aborts, no-op `CircularBoundedJournal::flush()`, multi-tier `alloc_tail` wrap-around, post-roll pipelined `committed_to` cold-mount silent data loss (`RBM-BUG-10`, live-confirmed [#84825](https://tracker.ceph.com/issues/84825)), SIGTERM `RecordSubmitter::close()` shutdown abort (`#83624`), `ObjectDataHandler::clone_range()` silent zero corruption in default & delta-overwrite configs (live-confirmed Release), SeaStore `Cache` extent-lifecycle & `no_conflict_publish` races (`#84577`, `#84539`, `#82533`, `LogNode` Release `SIGABRT`, `PROMOTE` vs `CLEANER_COLD` data loss, `DEMOTE` vs `CLEANER_MAIN` double-free `SIGABRT`), multi-device `TransactionManager` cleaner wiring (`T41` `#75598`), delta-based inplace overwrite races (`seastore_data_delta_based_overwrite > 0`), and 4 unscripted chaos suites (`124,000+` schedules) (`49/49` verified).
- **Key properties (`SeastoreRbmSafety`, `SeastoreCacheSafety`):** Post-powerloss durability and byte integrity (`eSpecPostCrashExt`), live read integrity (`eSpecReadResult`, `eCacheReadCheck`), crash/abort/UAF freedom & mountability (`eSpecAbort`, `eCacheAbort`), and journal space integrity (`eSpecAllocTailOverwritten`).

### [`crimson_osd_pipeline`](../crimson_osd_pipeline/README.md)
Models Crimson OSD's Seastar-native per-PG / per-OBC pipeline (`ClientRequest`, `ReplicatedBackend`, `ObjectContextLoader` / `obc_registry`, `SnapTrimObjSubEvent`, `ReplicatedRecoveryBackend`, `PG::handle_rep_op`, `LogMissingRequestReply`, `PGPCTRequest`, and peering interval changes).

- **Scope:** Empty `MOSDRepOp` clone handling, replica reads (`BALANCE_READS`/`LOCALIZE_READS`) vs repops, clone RW-lock downgrade, `pg_committed_to` and `last_complete_ondisk` watermarks, `request_committed` iterator bounds, multi-chunk OMAP recovery cursors & empty-string `""` keys, interval-change requeue `indata`/`outdata` handling, unloaded OBC `lock_excl_sync()` aborts, recovery delete cache eviction, `recovering` map leaks, stale-epoch replica replies, historical replay regressions `T39` (`#72342`) & `T40` (`#70501`), and unscripted client/recovery/peering/backfill chaos (`tcOsdChaosClientRecovery`, `tcOsdChaosPeeringBackfill`, `60,000` schedules) (`39/39` verified).
- **Key properties (`CrimsonOsdSafety`):** Failover durability (`eOsdSpecDataLoss`), OBC cache coherency (`eOsdSpecObcStale`), OBC lock mutual exclusion (`eOsdSpecLockViolation`), PGLog watermark monotonicity (`eOsdSpecWatermarkViolation`), crash/abort freedom (`eOsdSpecAbort`), and recovery liveness & requeue idempotence (`eOsdSpecRecoveryViolation`, `eOsdSpecReplyViolation`).

---

## RADOS Client & Messenger v2 Models

### [`objecter_client`](../objecter_client/README.md)
Models Ceph's RADOS client `Objecter` (`src/osdc/Objecter.{h,cc}`, `SplitOp.{h,cc}`, `ceph_timer.h`), including shared/unique `rwlock` lock-drop windows, `osd_sessions` / `homeless_session` / `splitop_session`, `check_latest_map_ops`, `num_in_flight` accounting, multi-epoch `handle_osd_map()`, pool `FLAG_EIO` & migration watermarks, `MOSDBackoff` priority/pause races, `LingerOp` watch/reconnect/cancel lifecycles, `CommandOp` timeout timers, and Boost.Asio / `subsystem_cancel` / `op_cancel_writes` cancellation.

- **Scope:** 14 paired upstream `Main` vs `Fix` scenarios + 2 historical replay pairs (`T36` `#80754`, `T37` `#81205`) + 1 all-fixed concurrent stress test + 2 unscripted `choose(...)` chaos exploration scenarios (`35/35` verified; `80,000` chaos schedules across `--sch-random`, `--sch-pct 5`, `--sch-pos`, and `--sch-feedbackpct 5`).
- **Key properties (`ObjecterSafety`):** Crash/assert freedom (`eObjSpecAbort`), lock/lifetime safety (`eObjSpecDataRace`), inflight accounting (`eObjSpecAccounting`), fencing/cancellation/EIO safety (`eObjSpecSafety`), backoff/cancel/timeout liveness (`eObjSpecLiveness`), and watch callback integrity (`eObjSpecCallback`).

### [`msgr_v2`](../msgr_v2/README.md)
Models **both** Classic `AsyncMessenger` v2 (`src/msg/async/{ProtocolV2,AsyncConnection,AsyncMessenger}.{h,cc}`) and Crimson Seastar Messenger v2 (`src/crimson/net/{ProtocolV2,io_handler,SocketConnection,SocketMessenger,FrameAssemblerV2,Socket}.{h,cc}`), plus **Classic ↔ Crimson msgr2 wire interoperability**.

- **Scope:** 20 paired upstream `Main` vs `Fix` scenarios (9 Classic, 9 Crimson cross-core `ProtocolV2`↔`IOHandler` including 2 bugs discovered by P chaos, 2 Classic↔Crimson interop & shared protocol) + 1 historical replay pair (`T38` `#55851`) + 1 all-fixed concurrent stress test + 3 unscripted `choose(...)` chaos exploration scenarios (`46/46` verified; `240,000` chaos schedules across all 4 PChecker strategies). Covers `server_cookie` session validation, `lossless_peer` `out_seq` & stale `connect_seq` resets, cross-worker `EventCenter` / `reuse_connection` races, old-message RX wedge, `STANDBY` keepalives, `handle_message_ack` > 128 drain, `STATE_SHUTTING_DOWN`, `peer_addrs` drift zombie connections, Crimson `to_new_sid`/`cleanup_prv_shard`/`protocol_is_connected`/`mark_down`/stale `notify_out_fault`/inverted `trigger_replacing` & `close_io` dispatcher ordering, and Classic `lossy_client` interop.
- **Key properties (`MsgrV2Safety`):** Crash/abort freedom (`eMsgrSpecAbort`), contiguous per-session sequence & incarnation safety (`eMsgrSpecSeqViolation`), zero silent loss or double-free (`eMsgrSpecMsgLossOrDup`), dispatcher callback ordering (`eMsgrSpecOrderViolation`), RX/keepalive/ACK/reconnect liveness (`eMsgrSpecLiveness`), cross-worker/cross-core memory & socket safety (`eMsgrSpecRaceOrUaf`), and metadata integrity (`eMsgrSpecMetaCorrupt`).

---

## RBD Models

### [`rbd_layering_snap`](../rbd_layering_snap/README.md)
Models Ceph's `librbd` + `cls_rbd` layering, v1/v2 clones (including 3-level chains `GP -> P -> GC`), snapshots (create, remove, rollback, protect/unprotect, rename, trash, limits), shallow and `DEEP_FLATTEN` flatten, `CopyupRequest`/`ObjectRequest` copy-up, `ObjectMap` & `FAST_DIFF`, resize/trim, trash, mirror-aware image removal, and deep-copy.

- **Scope:** 17 paired upstream `Main` vs `Fix` scenarios (including 3 upstream defects uncovered by unscripted P chaos and 1 live `main` bug uncovered by zero-leakage blinded modeling) + 1 historical replay pair (`T44` `#68998`) + 1 combined stress test + 2 unscripted `choose(...)` chaos suites (`39/39` verified; `40,000` chaos schedules green across `--sch-random`, `--sch-pct 5`, `--sch-pos`, and `--sch-feedbackpct 5`).
- **Key properties (`RbdLayeringSafety`):** Layered logical data integrity (`eRbdSpecDataCorruption`), `ObjectMap`/`FAST_DIFF` soundness (`eRbdSpecFastDiff`), clone/snapshot referential integrity (`eRbdSpecLayering`), `ObjectMap` memory safety (`eRbdSpecMemory`), write-blocker/`FlushTracker`/trash liveness (`eRbdSpecLiveness`), `snap_limit`/trash metadata integrity (`eRbdSpecMetadata`), and API/copy-up mutual exclusion (`eRbdSpecSafety`).

### [`rbd_exclusive_lock`](../rbd_exclusive_lock/README.md)
Models Ceph's `librbd` exclusive locking stack (`ManagedLock`, `ExclusiveLock`, `PreAcquireRequest`/`PostAcquireRequest`/`PreReleaseRequest`, `ImageDispatch`, `Watcher`/`ImageWatcher`/`RewatchRequest`/`Notifier`, `ImageState`, `RefreshRequest`/`SetSnapRequest`/`CloseRequest`, `Operations`, `DisableFeaturesRequest`, `cls_lock::set_cookie`, and `Objecter` `LingerOp` cookie reuse / `finish_strand`).

- **Scope:** 16 paired upstream `Main` vs `Fix` scenarios (including `#81663` Assertion 1 + 3 additional live-confirmed `~PreReleaseRequest()`, `PreAcquireRequest(-ESHUTDOWN)` ASan `Journal` UAF, and `DisableFeaturesRequest`/`EnableFeaturesRequest` deadlock discoveries) + 1 combined multi-client stress test + 2 unscripted `choose(...)` chaos suites (`35/35` verified; `80,000+` chaos schedules green across all 4 PChecker strategies).
- **Key properties (`RbdLockSafety`):** AB-BA mutex and circular queue deadlock freedom (`eRbdSpecDeadlock`), forwarded-RPC & `STATE_WAITING_FOR_REGISTER` liveness (`eRbdSpecLiveness`), heap UAF/double-free freedom (`eRbdSpecUaf`), exclusive-lock fencing & split-brain freedom (`eRbdSpecSplitBrain`), `ceph_assert` abort freedom (`eRbdSpecAbort`), and FIFO action-queue/watch-handle contract integrity (`eRbdSpecContract`).

---

## Shared Components (`common/`)

P has no generics, so shared files define structural contracts (types and machines) that each including model implements in its own `.pproj`:

- [`common/Common.p`](../common/Common.p) — Shared by all four RGW models (`rgw_overwrite`, `rgw_olh`, `rgw_iam_sts`, `rgw_multisite_sync`). Defines RGW return codes (`tRc`), the phased concurrent `Driver` machine (with inter-phase output-to-input `slots`, e.g., passing STS credentials from phase 1 to phase 2), and scenario script helpers (`One`, `Two`, `Three`).
- [`common/Rados.p`](../common/Rados.p) — Shared pure-function RADOS semantics used by `rgw_iam_sts`: metadata objects under `RGWObjVersionTracker` or exclusive creates (`SysPutRc`, `SysRmRc`) and `cls_user` account resource omaps (`OmapAdd`, `OmapRm`).

## Risk Domain Routing (`classifier.yaml`)

[`classifier.yaml`](../classifier.yaml) maps Ceph source paths and C++ symbols across **20 risk domains** (plus **11 static sibling-site / lifetime rules**) to the corresponding P model slices and fault-injection hooks:

| Domain | Risk | Mapped Model(s) |
|---|---|---|
| `rgw_write_meta` | Critical | `rgw_overwrite` |
| `rgw_multipart_complete` | Critical | `rgw_overwrite` |
| `rgw_olh_null_version` | Critical | `rgw_olh`, `rgw_overwrite` |
| `rgw_attr_and_copy` | High | `rgw_overwrite` |
| `rgw_reshard` | High | `rgw_overwrite` |
| `rgw_dedup` | High | `rgw_overwrite` |
| `rgw_iam_sts` | High | `rgw_iam_sts` |
| `rgw_s3_dispatch` | Medium | *(static sibling checks)* |
| `rgw_multisite_sync` | Critical | `rgw_multisite_sync` |
| `cephfs_rados_fsync` | Critical | `cephfs_rados_fsync` |
| `osd_peering` | Critical | `pg_peering`, `pg_statechart` |
| `rados_percolator` | Critical | `rados_percolator` |
| `crimson_seastore_rbm` | Critical | `crimson_seastore_rbm` |
| `crimson_osd_pipeline` | Critical | `crimson_osd_pipeline` |
| `objecter_client` | Critical | `objecter_client` |
| `msgr_v2` | Critical | `msgr_v2` |
| `rbd_layering_snap` | Critical | `rbd_layering_snap` |
| `rbd_exclusive_lock` | Critical | `rbd_exclusive_lock` |
| `cephfs_mds_multirank` | Critical | `cephfs_mds_multirank` |
| `osd_fast_ec` | Critical | `osd_fast_ec` |
