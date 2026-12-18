# Found Issues & Upstream Tracking

Issues, protocol races, and PR-review defects surfaced by OctoStrange's formal P models, static sibling sweeps, and live CEGAR/`vstart` verification against upstream [`ceph/ceph`](https://github.com/ceph/ceph). Every table separates **Tracker** ([`tracker.ceph.com`](https://tracker.ceph.com)) and **PR** ([`github.com/ceph/ceph/pull`](https://github.com/ceph/ceph/pulls)) links into distinct columns.

## Summary by Model

| Model | Mainline / Active Findings | PR-Review & Cluster Findings | Details |
|---|---:|---:|---|
| [`rgw_overwrite`](../rgw_overwrite/README.md) | 16 | 11 | [RGW Overwrites & Multipart](#rgw-overwrites-copies-multipart-dedup--conditional-requests-rgw_overwrite) |
| [`rgw_olh`](../rgw_olh/README.md) | 2 | 4 | [RGW OLH & Null-Version Duality](#rgw-olh--null-version-duality-rgw_olh) |
| [`rgw_iam_sts`](../rgw_iam_sts/README.md) | 11 | 6 | [RGW IAM & STS](#rgw-iam--sts-rgw_iam_sts) |
| [`pg_peering`](../pg_peering/README.md) & [`pg_statechart`](../pg_statechart/README.md) | 8 | — | [Classic OSD Peering & Statechart](#classic-osd-peering--statechart-pg_peering-pg_statechart) |
| [`cephfs_rados_fsync`](../cephfs_rados_fsync/README.md) | — | 9 | [CephFS "RADOS fsync"](#cephfs-rados-fsync-pr-review-cephfs_rados_fsync) |
| [`crimson_seastore_rbm`](../crimson_seastore_rbm/README.md) | 9 *(P-witnessed)* | — | [Crimson SeaStore RBM & CBJ](#crimson-seastore-rbm--cbj-crimson_seastore_rbm) |
| [`crimson_osd_pipeline`](../crimson_osd_pipeline/README.md) | 13 *(all 13 tracked)* | — | [Crimson OSD Seastar Pipeline](#crimson-osd-seastar-pipeline-crimson_osd_pipeline) |
| [`objecter_client`](../objecter_client/README.md) | 16 *(all 16 filed)* | 7 *(3 open PRs)* | [RADOS Client Objecter](#rados-client-objecter-objecter_client) |
| [`msgr_v2`](../msgr_v2/README.md) | 29 *(all 29 filed)* | 6 *(3 open PRs)* | [Classic & Crimson Messenger v2](#classic--crimson-messenger-v2-msgr_v2) |
| [`rbd_layering_snap`](../rbd_layering_snap/README.md) | 16 *(all 16 filed)* | — | [RBD Layering, Snapshots & ObjectMap](#rbd-layering-snapshots-objectmap--deep-copy-rbd_layering_snap) |
| [`rbd_exclusive_lock`](../rbd_exclusive_lock/README.md) | 12 *(all 12 filed)* | — | [RBD Exclusive Lock, Watcher & ImageState](#rbd-exclusive-lock-watcher--imagestate-rbd_exclusive_lock) |
| [`rados_percolator`](../rados_percolator/README.md) | 6 *(design / CEGAR)* | — | [Multi-RADOS Percolator](#multi-rados-percolator-protocol--osd-integration-rados_percolator) |
| Blinded evaluation controls | 3 *(RGW)* + 2 *(filed above: [#84704](https://tracker.ceph.com/issues/84704), [#84726](https://tracker.ceph.com/issues/84726))* | — | [Unpatched `main` C++ Defects from Blinded Evaluations](#unpatched-main-c-defects-surfaced-in-blinded-evaluations) |
| **Total** | **141** *(distinct active findings)* | **43** | **85** `tracker.ceph.com` issues filed by `octostrange` (plus 2 updated & prior RGW/OSD trackers) |

> Historical already-fixed upstream regressions modeled specifically for replay and regression gating (50 defects across 10 models, including the 6 multisite bugs in `rgw_multisite_sync`, 7 peering/read-lease bugs in `pg_statechart`, and 9 cross-subsystem/RBD regressions `T36`–`T44`) are listed separately in [Historical Regressions Modeled for Replay](#historical-regressions-modeled-for-replay).

---

## RGW Overwrites, Copies, Multipart, Dedup & Conditional Requests (`rgw_overwrite`)

### Mainline Findings (1–16)

Reproducers and fault-injection workunits for findings 2–7 and 9–14 are collected in [PR `#72096`](https://github.com/ceph/ceph/pull/72096).

| # | Finding | Violated Property | Tracker | PR |
|---:|---|---|---|---|
| 1 | Out-of-order/canceled bucket index completions lower `entry.ver`, leaving a stale or deleted entry listed permanently | `IndexMatchesHead` | [#80894](https://tracker.ceph.com/issues/80894) | [#72097](https://github.com/ceph/ceph/pull/72097) *(merged)* |
| 2 | Lifecycle `AbortIncompleteMultipartUpload` aborts without the completion lock, deleting a completing upload's data (and returning 404 `NoSuchKey`) | `HeadIntact`, `S3Answers` | [#80895](https://tracker.ceph.com/issues/80895) | [#72099](https://github.com/ceph/ceph/pull/72099) *(merged)* |
| 3 | Multipart completion that crashes or fails to delete its meta object lets a later abort or retry GC the completed object's parts | `HeadIntact` | [#80896](https://tracker.ceph.com/issues/80896) | [#72103](https://github.com/ceph/ceph/pull/72103), [#75026](https://github.com/ceph/ceph/pull/75026) |
| 4 | `CompleteMultipartUpload` losing the head race ignores `meta.canceled`, deletes its meta object, and leaks its parts | `NoOrphans` | [#80897](https://tracker.ceph.com/issues/80897) | [#72098](https://github.com/ceph/ceph/pull/72098) |
| 5 | `DeleteObject` no longer guards head removal on the ID tag it read; racing an overwrite leaks the new object's tail | `NoOrphans` | [#80898](https://tracker.ceph.com/issues/80898) | [#72945](https://github.com/ceph/ceph/pull/72945) *(supersedes [#72100](https://github.com/ceph/ceph/pull/72100))* |
| 6 | `CopyObject` losing the head race returns 0 without rolling back `cls_refcount` references, leaking the source tail | `NoOrphans` | [#80899](https://tracker.ceph.com/issues/80899) | [#72098](https://github.com/ceph/ceph/pull/72098) |
| 7 | `CopyObject` onto itself (`copy_itself`) writes a stale manifest back over a concurrent overwrite, resurrecting a GC'd tail | `HeadIntact` | [#80900](https://tracker.ceph.com/issues/80900) | [#72101](https://github.com/ceph/ceph/pull/72101) *(merged)*, [#75156](https://github.com/ceph/ceph/pull/75156) |
| 8 | Failed bucket index completion (e.g. FIFO bilog flush failure) after head write cancels and deletes the newly committed object's tail | `HeadIntact`, `IndexMatchesHead` | [#80902](https://tracker.ceph.com/issues/80902), [#83295](https://tracker.ceph.com/issues/83295) | [#72098](https://github.com/ceph/ceph/pull/72098), [#74065](https://github.com/ceph/ceph/pull/74065) |
| 9 | Background dedup rewrites manifest without rotating ID tag; concurrent writer passes guard and leaks source tail | `NoOrphans` | [#80901](https://tracker.ceph.com/issues/80901) | [#72579](https://github.com/ceph/ceph/pull/72579) |
| 10 | Dedup frees target's old tail immediately; racing `copy_itself` writes that freed tail back into the head | `HeadIntact` | [#80901](https://tracker.ceph.com/issues/80901) | [#72579](https://github.com/ceph/ceph/pull/72579) |
| 11 | Write stalling past `rgw_pending_bucket_index_op_expiration` (120 s) is dropped by listing repair and lost from the bucket index | `IndexMatchesHead` | [#80903](https://tracker.ceph.com/issues/80903) | [#72102](https://github.com/ceph/ceph/pull/72102) |
| 12 | Conditional `DeleteObject` (`If-Match`) checks ETag only on initial read and removes a newer object that fails the condition | `CondSemantics`, `NoOrphans` | [#80898](https://tracker.ceph.com/issues/80898) | [#72945](https://github.com/ceph/ceph/pull/72945) *(supersedes [#72100](https://github.com/ceph/ceph/pull/72100))* |
| 13 | Conditional request losing a head race is answered success (200/204) or 500 `UnknownError` instead of 409 `ConditionalRequestConflict` | `CondSemantics`, `S3Answers` | [#80906](https://tracker.ceph.com/issues/80906) | [#72109](https://github.com/ceph/ceph/pull/72109), [#72945](https://github.com/ceph/ceph/pull/72945) |
| 14 | Refused conditional `CompleteMultipartUpload` cancels index with `remove_objs`, dropping live parts from bucket index/quota | `CondSemantics`, `BucketStats` | [#80907](https://tracker.ceph.com/issues/80907) | [#72109](https://github.com/ceph/ceph/pull/72109) |
| 15 | Conditional `DeleteObject` finding no object answers 204 instead of 404 `NoSuchKey` | `S3Answers` | [#80922](https://tracker.ceph.com/issues/80922) | [#72115](https://github.com/ceph/ceph/pull/72115) |
| 16 | Refused completion GCs earlier parts' `past_prefixes` before head write; subsequent `UploadPart` fails permanently with 409 `BucketAlreadyExists` | `S3Answers` | [#80923](https://tracker.ceph.com/issues/80923) | [#72116](https://github.com/ceph/ceph/pull/72116) |

### PR-Review, Cross-PR Cluster & Static Audit Findings (`rgw_overwrite` / `rgw_s3_dispatch`)

| Finding | Property / Hazard | Tracker | PR |
|---|---|---|---|
| Ordered bucket index (OBI) reshard routes multipart entries by full index key name instead of object name, orphaning entries on the wrong shard (`tcSh*Idx*`) | `NoOrphans` | [#78858](https://tracker.ceph.com/issues/78858) | [#70053](https://github.com/ceph/ceph/pull/70053) |
| Self-copy retry clobbers concurrent `PutObjectTagging` when initial object already has tags (composition of `#70051` + `#72101`, `tcB_72101_SelfCopyTagsMain`) | `AttrsKept` | [#80900](https://tracker.ceph.com/issues/80900) | [#72101](https://github.com/ceph/ceph/pull/72101) *(merged)* → [#75156](https://github.com/ceph/ceph/pull/75156) |
| `#74065 × #72103/#75026`: clearing `RGW_ATTR_MP_COMPLETION_TAG` on any `ret != -ETIMEDOUT` deletes committed parts when `#74065` returns `-ERR_INTERNAL_ERROR` with `head_written = true` | `HeadIntact` | [#80896](https://tracker.ceph.com/issues/80896), [#80902](https://tracker.ceph.com/issues/80902) | [#74065](https://github.com/ceph/ceph/pull/74065), [#72103](https://github.com/ceph/ceph/pull/72103), [#75026](https://github.com/ceph/ceph/pull/75026) |
| `#75026` `check_completed()` compares `RGW_ATTR_ID_TAG` (rotated by `set_attrs`/`copy_itself`) instead of `TAIL_TAG`, and returns `std::optional<RadosObject>` by value (shallow copy → heap UAF) | `HeadIntact`, C++ UAF | [#80896](https://tracker.ceph.com/issues/80896) | [#75026](https://github.com/ceph/ceph/pull/75026) |
| `#75026` / `#73291` `check_deleted()` TOCTOU: paused `PutObject`/`DeleteObject` between head update and `SendGc` lets retry re-complete over parts about to be GC'd | `HeadIntact` | [#80896](https://tracker.ceph.com/issues/80896) | [#75026](https://github.com/ceph/ceph/pull/75026), [#73291](https://github.com/ceph/ceph/pull/73291) |
| `#72103` & `#75026` calling `cleanup_part_history()` before `check_completed()`/`write_meta()` GCs live re-uploaded parts; `#72116 × #75026` replay leaks filtered history | `HeadIntact`, `NoOrphans` | [#80896](https://tracker.ceph.com/issues/80896), [#80923](https://tracker.ceph.com/issues/80923) | [#72103](https://github.com/ceph/ceph/pull/72103), [#75026](https://github.com/ceph/ceph/pull/75026), [#72116](https://github.com/ceph/ceph/pull/72116) |
| `#74317` older-head retries: multi-RGW wall-clock skew still silently drops writes, and pre-head `get_state()` `-ETIMEDOUT` in `cancel_prepared()` leaks `PutObject` tails (`tcR_*`) | `PutNotDroppedByTag`, `NoOrphans` | [#83523](https://tracker.ceph.com/issues/83523) | [#74317](https://github.com/ceph/ceph/pull/74317) |
| `#72579` dedup self-copy pre-`get_state` window and stale-source retry (`tcB_72579_*`) | `HeadIntact` | [#80901](https://tracker.ceph.com/issues/80901) | [#72579](https://github.com/ceph/ceph/pull/72579) |
| `#72945` guarded `DeleteObject` without older-head retry is silently dropped by racing `PutObjectTagging`, plus non-atomic delete caller race (`tcB_72945_*`) | `DelNotDroppedByTag`, `NoOrphans` | [#80898](https://tracker.ceph.com/issues/80898) | [#72945](https://github.com/ceph/ceph/pull/72945) |
| `#72109` non-`*` `If-None-Match:<etag>` lost race missing 409 mapping (`tcB_72109_*`) | `CondSemantics`, `S3Answers` | [#80906](https://tracker.ceph.com/issues/80906) | [#72109](https://github.com/ceph/ceph/pull/72109) |
| `#72102` `relink_index_entry` omitting category on delete relink (`tcB_72102_*`), plus ETag prefix comparison across storage drivers (`etag_prefix_compare_drivers`) | `BucketStats`, S3 conformance | [#80903](https://tracker.ceph.com/issues/80903), [#80924](https://tracker.ceph.com/issues/80924), [#82230](https://tracker.ceph.com/issues/82230) | [#72102](https://github.com/ceph/ceph/pull/72102), [#72117](https://github.com/ceph/ceph/pull/72117), [#73201](https://github.com/ceph/ceph/pull/73201) |

---

## RGW OLH & Null-Version Duality (`rgw_olh`)

| Finding | Violated Property | Tracker | PR |
|---|---|---|---|
| Clearing `obj.key.instance` from `"null"` to `""` without copying cached `RGWObjectCtx` state makes `write_meta()` guard on the live head instead of the read head (`transition_obj` + sibling callers `write_cloud_tier`, `restore_obj_from_cloud`, `handle_obj_expiry`) | `NoResurrectedNull`, `NoClobberedNull` | [#83366](https://tracker.ceph.com/issues/83366) | [#74094](https://github.com/ceph/ceph/pull/74094) |
| Head-resetting callers pass read head xattrs back to `write_meta()` without `erase_olh_attrs()`, clobbering concurrent versioned PUTs/delete markers (`transition_obj`, `write_cloud_tier`, `rewrite_obj`, `copy_obj`) | `OlhMatchesLatest`, `NoOlhOnInstance` | [#83941](https://tracker.ceph.com/issues/83941) | [#74758](https://github.com/ceph/ceph/pull/74758) |
| Conditional `If-None-Match: *` creates in versioned and versioning-suspended buckets are not atomic (`#72118 × #74065` unlinked version leak & 500; pure-OLH suspended head unguarded) | `HeadIntact`, `NoOrphans`, `ValidCondAndCopyStatus` | [#80925](https://tracker.ceph.com/issues/80925) | [#72118](https://github.com/ceph/ceph/pull/72118), [#74065](https://github.com/ceph/ceph/pull/74065) |
| Versioning-suspended `CopyObject` onto itself over non-null current version `v1` falsely enters `copy_itself` and fails with 500 `InternalError` (`tcOlhB_72101_CopySelfSuspV1Main`) | `ValidCondAndCopyStatus` | [#80900](https://tracker.ceph.com/issues/80900) | [#72101](https://github.com/ceph/ceph/pull/72101) *(merged)* → [#75156](https://github.com/ceph/ceph/pull/75156) |
| `execute_olh_log_operations` executes unguarded `delete_obj(null)` before checking `OLH_VER`/null tag against a concurrent suspended-bucket `PUT` (`tcOlhB_72945_OlhLogDelNullMain`) | `HeadIntact`, `NoClobberedNull` | [#80898](https://tracker.ceph.com/issues/80898) | [#72945](https://github.com/ceph/ceph/pull/72945) |
| Expired pending-op `relink_index_entry` checks only `olh.present` on a pure OLH head and resurrects a phantom 0-byte null bucket index entry (`tcOlhB_72102_RelinkPureOlhMain`) | `NullIndexMatchesData` | [#80903](https://tracker.ceph.com/issues/80903) | [#72102](https://github.com/ceph/ceph/pull/72102) |

---

## RGW IAM & STS (`rgw_iam_sts`)

### Mainline Findings (1–11)

Mainline findings are filed on `tracker.ceph.com` (`#81345`–`#81354`).

| # | Finding | Violated Property | Tracker | PR |
|---:|---|---|---|---|
| 1 | `DeleteRole` checks policies on one read, then re-resolves by name and deletes whatever role holds the name (deleting attached policies or a recreated role) | `DeleteNeedsEmpty` | [#81345](https://tracker.ceph.com/issues/81345) | [#75000](https://github.com/ceph/ceph/pull/75000) |
| 2 | Role update (`PutRolePolicy`/`AttachRolePolicy`) racing `DeleteRole` treats missing info as a new role and answers unlisted `EntityAlreadyExists` | `IamAnswers` | [#81346](https://tracker.ceph.com/issues/81346) | [#75000](https://github.com/ceph/ceph/pull/75000) |
| 3 | Concurrent creates check a pre-read count and pass no limit to `cls_account_resource_add`, exceeding account role/user/group limits | `LimitsHold` | [#81347](https://tracker.ceph.com/issues/81347) | [#75002](https://github.com/ceph/ceph/pull/75002) |
| 4 | Non-exclusive account omap adds allow two users or two groups to obtain the same name | `NamesUnique`, `IndexesMatch` | [#81348](https://tracker.ceph.com/issues/81348) | [#72468](https://github.com/ceph/ceph/pull/72468), [#75002](https://github.com/ceph/ceph/pull/75002) |
| 5 | `DeleteGroup` racing `AddUserToGroup` deletes a group that has a member (`AddUserToGroup` does not bump group version) | `DeleteNeedsEmpty`, `IndexesMatch` | [#81349](https://tracker.ceph.com/issues/81349) | [#75001](https://github.com/ceph/ceph/pull/75001) |
| 6 | Renaming a user (`UpdateUser`) leaves group member entries under the old display name | `IndexesMatch` | [#81350](https://tracker.ceph.com/issues/81350) | [#72511](https://github.com/ceph/ceph/pull/72511) |
| 7 | `DeleteGroup` checks only the first member entry (`max_items = 1`); a stale entry from finding 6 hides live members and lets the group be deleted | `DeleteNeedsEmpty` | [#81351](https://tracker.ceph.com/issues/81351) *(dup of [#81350](https://tracker.ceph.com/issues/81350))* | [#72511](https://github.com/ceph/ceph/pull/72511), [#75001](https://github.com/ceph/ceph/pull/75001) |
| 8 | `AssumeRole` for a nonexistent role answers `NoSuchEntity` instead of `AccessDenied` | `IamAnswers` | [#81352](https://tracker.ceph.com/issues/81352) | [#74998](https://github.com/ceph/ceph/pull/74998) |
| 9 | `DeleteUser` deletes a user still in groups instead of returning `DeleteConflict` | `DeleteUserNeedsNoGroups` | [#81353](https://tracker.ceph.com/issues/81353) | [#72501](https://github.com/ceph/ceph/pull/72501) |
| 10 | Read-modify-write ops exhausting 10 retries return `ConcurrentModification`, which inline/attach policy APIs do not list | `IamAnswers` | [#81354](https://tracker.ceph.com/issues/81354) | [#74993](https://github.com/ceph/ceph/pull/74993) *(conformance suite)* |
| 11 | RGW crash between multi-object RADOS writes leaves IAM indexes permanently inconsistent (e.g., bricked role name) | `IndexesMatch` | *(non-atomic design)* | [#75344](https://github.com/ceph/ceph/pull/75344) *(Percolator)* |

### In-Flight IAM PR Cluster Findings (`tcC_*`)

| Finding | Violated Property | Tracker | PR |
|---|---|---|---|
| `PutOperation::link_account_exclusive` missing `if (!excl && !hasOld)` guard unlinks a live user from `IX_USERS` on raced `PutUserPolicy` rollback (`tcC_75002_PolicyRollbackDup`) | `NamesUnique`, `IndexesMatch` | [#81347](https://tracker.ceph.com/issues/81347), [#81348](https://tracker.ceph.com/issues/81348) | [#75002](https://github.com/ceph/ceph/pull/75002) |
| `rgwrados::group::write` rollback deletes live group info object when `write_name` fails during `UpdateGroup` rename (`tcC_75002_GrpRenameFailDel`) | `IndexesMatch`, `NoLostUpdate` | [#81348](https://tracker.ceph.com/issues/81348) | [#75002](https://github.com/ceph/ceph/pull/75002), [#72468](https://github.com/ceph/ceph/pull/72468) |
| `#75001` missing `next_marker` pagination in `DeleteGroup` (`max_items = 1` ignores live member behind stale entry, `tcC_75001_DelGrpStaleLiveMain`) | `DeleteNeedsEmpty` | [#81349](https://tracker.ceph.com/issues/81349), [#81351](https://tracker.ceph.com/issues/81351) | [#75001](https://github.com/ceph/ceph/pull/75001) |
| `#75001` stale `already_member` skip racing `RemoveUserFromGroup` leaves group index mismatched (`tcC_75001_AddVsRemoveMain`) | `IndexesMatch` | [#81349](https://tracker.ceph.com/issues/81349) | [#75001](https://github.com/ceph/ceph/pull/75001) |
| `#75001 × #72511`: `AddUserToGroup` retry racing `UpdateUser` rename leaks old-name member entry (`tcC_75001_72511_AddVsRenameMain`) | `IndexesMatch` | [#81349](https://tracker.ceph.com/issues/81349), [#81350](https://tracker.ceph.com/issues/81350) | [#75001](https://github.com/ceph/ceph/pull/75001), [#72511](https://github.com/ceph/ceph/pull/72511) |
| `#72511 × DeleteGroup`: sole-member rename remove-before-add window lets `DeleteGroup` delete an occupied group (`tcC_72511_RenameVsDelGrpMain`) | `DeleteNeedsEmpty` | [#81350](https://tracker.ceph.com/issues/81350) | [#72511](https://github.com/ceph/ceph/pull/72511) |

---

## Classic OSD Peering & Statechart (`pg_peering`, `pg_statechart`)

| Model | Finding | Verification | Tracker | PR |
|---|---|---|---|---|
| `pg_peering` | `GetInfo::react(MNotifyRec)` erases sender from `peer_info_requested` before `proc_replica_notify` discards a stale notify from a flapped OSD, activating without acked writes (`tcScriptStaleNotify`) | Confirmed in `unittest_peeringstate` (`StaleNotifyCompletesGetInfo`) | [#80927](https://tracker.ceph.com/issues/80927) *(relates [#12990](https://tracker.ceph.com/issues/12990))* | [#72113](https://github.com/ceph/ceph/pull/72113) |
| `pg_statechart` | Backfill target at `osd_max_pg_per_osd_hard_ratio` has withheld PG creation discarded by `consume_map` (not in acting), plus single-acting `twiddle` no-op — PG stuck `activating+remapped` (`tcMaxPgBackfillTarget`, `tcMaxPgSingle`) | Confirmed live on `vstart` + `qa/standalone` | [#23117](https://tracker.ceph.com/issues/23117) | [#72112](https://github.com/ceph/ceph/pull/72112) |
| `pg_statechart` | `mgr` fast commands (`force-recovery`, `force-backfill`, `scrub`, `deep-scrub`, `repair`) reaching a PG in `Reset` transition to `Crashed` (`ceph_abort`) (`tcCmdReset`, `tcCommands`) | Confirmed in `unittest_peeringstate` (`CommandInResetIsIgnored`) | — | — |
| `pg_statechart` | Stale `RemoteBackfillReserved` grant with 2 backfill targets is counted in the next reservation round; real grant arrives in `Backfilling` → `Crashed` (`tcBf2StaleGrant`) | Confirmed in `unittest_peeringstate` (`StaleBackfillGrantCountedInNextRound`) | — *(relates [#44248](https://tracker.ceph.com/issues/44248))* | — |
| `pg_statechart` | Local/remote reservation preemption dropped while waiting in `WaitRemote*Reserved`, allowing OSD to exceed `osd_max_backfills` (`tcRecSlotLost`, `tcBfSlotLost`) | PChecker witness | — | — |
| `pg_statechart` | `ToDelete::react(ActMap)` reprioritizing while a `DeleteReserved` grant is queued delivers a second grant in `Deleting` → `Crashed` (`tcDeleteRePriority`) | Confirmed in `unittest_peeringstate` (`DeleteReprioritizedWithGrantQueued`) | — | — |
| `pg_statechart` | `Wait{Local,Remote}RecoveryReserved::react(AdvMap)` handlers are unregistered dead code, and registering them as written crashes the OSD (`tcFixRecWaitLocalFull`, `tcFixRecWaitRemoteFull`) | PChecker witness | [#70670](https://tracker.ceph.com/issues/70670) | [#63296](https://github.com/ceph/ceph/pull/63296) *(merged)* |
| `pg_statechart` | *(Blind-eval discovery)* `PeeringState::proc_lease` / `HeartbeatStamps::get_peer_clock_delta()` ignores `up_from` across primary OSD restart → stale clock delta violates PG read-lease `LeaseSafety` (`tcPgLeaseStaleDeltaMain`) | Confirmed live against unmodified `OSD.cc` + `PeeringState.cc` (`270313dc217`) | [#84704](https://tracker.ceph.com/issues/84704) | — |

---

## CephFS "RADOS fsync" PR Review (`cephfs_rados_fsync`)

All **9 defects** were surfaced in review of [PR `#70356`](https://github.com/ceph/ceph/pull/70356) (*"RADOS fsync", an fsync which does not require MDS participation*), each backed by paired `Pr70356` vs `Fix` P scenarios.

| # | Finding | Code Site in PR `#70356` | Violated Property | Tracker | PR |
|---:|---|---|---|---|---|
| 1 | Writes send pre-write `in->change_attr` (0 on new files, `C` instead of `C+1`) to RADOS before `_write_success` increments it → crash recovery rolls back `change_attr` (`tcRfOffByOnePr70356`) | `Client.cc:12771,12786` | `CattrDurableAndMonotonic` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |
| 2 | `ObjectCacher::Object::merge_left()` merges `last_write` but drops `right->change_attr` (`tcRfOcMergePr70356`) | `ObjectCacher.cc:177` | `CattrDurableAndMonotonic` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |
| 3 | `ObjectCacher::Object::split()` creates `right` without copying `left->change_attr` or `left->last_write` (epoch `0`) (`tcRfOcSplitPr70356`) | `ObjectCacher.cc:115` | `CattrDurableAndMonotonic`, `MtimeAndSizeDurable` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |
| 4 | Unconditional `setxattr("cattr")` + OSD `mtime` lets out-of-order concurrent `FwFx` writes overwrite `cattr`/`mtime` backwards (`tcRfOooWritePr70356`) | `ObjecterWriteback.h:674`, `Filer.cc:980` | `CattrDurableAndMonotonic`, `MtimeAndSizeDurable` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |
| 5 | `Locker::check_inode_max_size()` skips update when `size` and `mtime` match without comparing `change_attr` (`tcRfLockerCattrPr70356`) | `Locker.cc:3106` | `CattrDurableAndMonotonic` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |
| 6 | `_do_setattr()` omits `dirty_setattr = true` on `AUTH_EXCL`/`XATTR_EXCL`, losing `chmod`/`chown` when background `check_caps()` flushes before `write()+fsync()` (`tcRfAuthFlushPr70356`) | `Client.cc:8869,8905,13456` | `AuthMetadataDurable` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |
| 7 | `_fsync()` skips `wait_sync_caps` when `dirty_caps == 0` while `dirty_setattr` is still in `flushing_cap_tids` (`tcRfCleanFlushPr70356`) | `Client.cc:13456` | `AuthMetadataDurable` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |
| 8 | `handle_conf_change()` calls `mds_sessions.at(0)` → `std::out_of_range` crash when rank 0 is absent (`tcRfConfCrashPr70356`) | `Client.cc:19184` | `NoClientCrash` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |
| 9 | Single global `do_rados_fsync` flag overwritten by last MDS handshake breaks mixed-version multi-MDS upgrades (`tcRfMixedMdsPr70356`) | `Client.cc:2696` | `CattrDurableAndMonotonic` | — | [#70356](https://github.com/ceph/ceph/pull/70356) |

---

## Crimson SeaStore RBM & CBJ (`crimson_seastore_rbm`)

All **9 defects** were witnessed on upstream `ceph/ceph` `main` (`270313dc217`) via paired `Main` vs `Fix` PChecker runs (**21 / 21** tests including historical replay pair `T41` `#75598` and combined stress, 20,000 PCT-3 schedules each) and anchored to exact C++ lines (hardware/`dm-flakey` power-cut live reproduction pending).

| # | Finding | Config Scope | Code Site (`main @ 270313dc217`) | Tracker | PR |
|---:|---|---|---|---|---|
| 1 | `update_journal_tail()` advances RAM `cjs.header.dirty_tail` before `write_header()` lands on disk; wrap-around overwrites `old_dirty_tail` with gen `g+1` → powerloss silently drops committed writes (`tcRbmHdrOrderMain`) | Default RBM+CBJ | `circular_bounded_journal.cc:132,136-140`, `circular_journal_space.h:240-250` | — | — |
| 2 | `write_header()` overwrites single CBJ header block in place (no A/B double-buffering); powerloss tear makes `read_header()` return `std::nullopt` and `replay()` dereferences `*p` → UB / unmountable OSD (`tcRbmHdrTearMain`) | Default RBM+CBJ | `circular_journal_space.cc:178-237`, `circular_bounded_journal.cc:337-342` | — | — |
| 3 | `MUTATE`/`DELETE` advances `trimmer.journal_dirty_tail` while `submit_record()` updates CBJ header only on `is_trim_transaction` → `ceph_abort_msg("should be impossible with EPM reservation")` (`tcRbmMutateStaleTailMain`) | Default RBM+CBJ | `transaction_manager.cc:915`, `circular_bounded_journal.cc:136-140` | — | — |
| 4 | `CircularBoundedJournal::flush()` is a no-op `// TODO return seastar::now();` — powerloss after `flush()` loses queued transactions (`tcRbmFlushNoopMain`) | Default RBM+CBJ | `circular_bounded_journal.h:89-94`, `seastore.cc:2426-2444` | — | — |
| 5 | `get_records_used_size()` checks `dirty_tail` only and ignores `alloc_tail`, letting unthrottled direct writes wrap over live `alloc_tail` slots (`tcRbmAllocTailWrapMain`) | Multi-tier RBM (`tail_include_alloc=true`) | `circular_journal_space.h:180-210`, `circular_journal_space.cc:57` | — | — |
| 6 | `SPDKNVMeIODriver` ignores `open_flags::dsync` and `KernelNVMeIODriver::nvme_write` sends `fua=0` with no `NVME_CMD_FLUSH` → VWC powerloss drops writes or reorders CBJ ahead of OOL (`tcRbmVwcReorderMain`) | SPDK / Kernel PI | `spdk_nvme_io_driver.cc:45,120-138`, `nvme_io_driver.cc:219-240` | — | — |
| 7 | `mark_transaction_conflicted` skips `pre_inplace_rewrite_list`; slow conflicted `TRIM_DIRTY` inplace write races `DELETE` → `CREATE` reusing `P`, causing cross-object corruption (`tcRbmInplaceDelRaceMain`, no powerloss needed) | `seastore_data_delta_based_overwrite > 0` | `cache.cc:1211-1230,2238`, `extent_placement_manager.cc:1296-1319` | — | — |
| 8 | In-place `TRIM_DIRTY` sets no `io_wait` and does not serialize per `paddr`; slow conflicted `TRIM_DIRTY #1` settles after `MUTATE(v2)` + `TRIM_DIRTY #2`, silently rolling disk data back to `v1` (`tcRbmInplaceMutRaceMain`, no powerloss needed) | `seastore_data_delta_based_overwrite > 0` | `cache.cc:1942-1961`, `extent_placement_manager.cc:1296-1319` | — | — |
| 9 | `RandomBlockOolWriter::do_write()` pushes `ex->get_bptr()` instead of `bp` on adjacent merge (and `get_modified_region()` spans unjournaled gap blocks without `awupf`) → powerloss tear causes permanent mount CRC abort (`tcRbmInplaceTearMain`) | `seastore_data_delta_based_overwrite > 0` | `extent_placement_manager.cc:1350-1385`, `object_data_handler.h:285-291` | — | — |

---

## Crimson OSD Seastar Pipeline (`crimson_osd_pipeline`)

Of the **16 initial candidates** surfaced by `crimson_osd_pipeline` (**37 / 37** P tests including historical replay pairs `T39`/`T40`) on upstream `ceph/ceph` `main` (`270313dc217`), **12 / 16 reproduced live** on a 3-OSD Crimson SeaStore (RBM) cluster (4 with zero modifications to `crimson-osd`, 8 via pure cooperative Seastar SyncPoint scheduling latches using `injectors/octostrange_seastar_sync_point.h`), plus **1 unlisted zero-modification defect** discovered during live CEGAR validation (`PGBackend::stat` whiteout). All **13 live-confirmed defects** are tracked on `tracker.ceph.com` (**11 newly filed** `#84638`–`#84648` and **2 updated** on existing open bugs `#76233` and `#75367`).

The remaining **4 / 16 candidates** (`#8`, `#10`, `#11`, `#12`) were **CEGAR-falsified or mitigated** by real C++ guards on `main`; the model was refined to encode those guards (`expect.txt` updated to `holds`) and no trackers were filed for them.

### 13 Live-Confirmed Upstream Defects

| # | Finding | Live Repro | Code Site (`main @ 270313dc217`) | Tracker | PR |
|---:|---|---|---|---|---|
| 1 | Empty `MOSDRepOp` (`send_op=false`) carrying `[CLONE, MODIFY]` runs `update_snap_map` before checking `!txn.empty()`, writing a bogus `SnapMapper` key for a nonexistent clone, flipping `transaction_applied=1`, and falsely rolling forward on backfill/async-recovery targets (`tcOsdEmptyRepopCloneMain`) | Zero-mod | `pg.cc:1534-1545,1623-1639`, `replicated_backend.cc:178-192` | [#76233](https://tracker.ceph.com/issues/76233) *(updated)* | [#68572](https://github.com/ceph/ceph/pull/68572) *(closed stale, incomplete)* |
| 2 | `PG::handle_rep_op` takes no OBC lock and calls `clear_repop_obc` before `with_store_do_transaction` commits; concurrent `BALANCE_READ` permanently poisons `obc_registry` with stale metadata → stale `stat` and permanent `-84 (-EILSEQ)` CRC read errors (`tcOsdReplicaReadMain`) | SyncPoint | `client_request.cc:261-290,490`, `pg.cc:1545-1567,1623,1642` | [#84641](https://tracker.ceph.com/issues/84641) | — |
| 3 | `ObjectContextLoader::load_and_lock_clone` ignores `lock_type=RWWRITE` and hardcodes `RWREAD` on both head and clone, letting `SnapTrimObjSubEvent`/`ScrubDigestUpdate` mutate `snapset`/clones concurrently with readers (`tcOsdCloneLockMain`) | SyncPoint | `object_context_loader.cc:76,78,137,158`, `snaptrim_event.cc:449,508`, `scrub_events.cc:482` | [#84646](https://tracker.ceph.com/issues/84646) | — |
| 4 | `LogMissingRequest` (`create_excl` `-EEXIST`) bypasses `repop_pipeline.send_reply` and calls `PG::complete_error_log -> complete_write`, advancing `pg_committed_to` past an earlier uncommitted write (`tcOsdCommittedToMain`) | SyncPoint | `pg.h:867-883`, `pg.cc:1217,1227`, `logmissing_request.cc:103` | [#84643](https://tracker.ceph.com/issues/84643) | — |
| 5 | `ReplicatedBackend::request_committed` loops `iter->second.at_version < at_version` without `iter != pending_trans.end()` → OOB heap dereference (Release) / `assert` `SIGABRT` (Debug) on duplicate error-logged `RETRY=1` request (`tcOsdReqCommittedMain`) | SyncPoint | `replicated_backend.cc:315-343` | [#84642](https://tracker.ceph.com/issues/84642) | — |
| 6 | Multi-chunk `read_omap_for_push_op` sets `omap_complete=false` on chunk `STOP` without updating `new_progress.omap_recovered_to` → permanent recovery livelock (`64,675` pushes/5 s, `tcOsdOmapRecovMain`) | Zero-mod | `replicated_recovery_backend.cc:763-810` | [#84638](https://tracker.ceph.com/issues/84638) | — |
| 7 | `read_omap_for_push_op` seeks with `UPPER_BOUND` at `""` (`key > ""`), silently dropping valid empty-string OMAP key `""` during recovery (`tcOsdOmapEmptyKeyMain`) | Zero-mod | `replicated_recovery_backend.cc:774-777` | [#84639](https://tracker.ceph.com/issues/84639) | — |
| 9 | `ClientRequest::Orderer::requeue` never clears `osd_op.outdata`/`rval`, returning corrupted 2× reply payloads (`stat`, `getxattrs`, etc.) on same-primary interval change (`tcOsdRequeueOutdataMain`) | SyncPoint | `client_request.cc:24-42`, `pg_backend.cc:505-513` | [#84645](https://tracker.ceph.com/issues/84645) | — |
| 13 | `recover_object` early return on concurrent backfill delete skips `on_global_recover` (leaking `recovering[soid]`) while `enqueue_push` still posts `ObjectPushed`, causing silent permanent data loss (`-ENOENT`) on an `active+clean` replica (`tcOsdRecovLeakMain`) | SyncPoint | `replicated_recovery_backend.cc:50-73,129-131`, `pg_recovery.cc:628-649` | [#84640](https://tracker.ceph.com/issues/84640) | — |
| 14 | `LogMissingRequestReply` omits `can_discard_replica_op` and passes `pg->get_osdmap_epoch()` to `with_interruption`; stale-epoch `MOSDPGUpdateLogMissingReply` after `PG::on_change` aborts primary OSD (`SIGABRT`, `tcOsdStaleLogMissMain`) | SyncPoint | `logmissing_request_reply.cc:59-77`, `pg.cc:1776-1806` | [#75367](https://tracker.ceph.com/issues/75367) *(updated)* | — |
| 15 | `PGPCTRequest` omits `can_discard_replica_op` and `!is_primary()`, and `PeeringState::update_pct` is non-monotonic; stale-epoch `MOSDPGPCT` regresses `pg_committed_to` backwards on a promoted primary (`tcOsdStalePctMain`) | SyncPoint | `pgpct_request.cc:42-97`, `replicated_backend.cc:401-406`, `PeeringState.h:2298` | [#84644](https://tracker.ceph.com/issues/84644) | — |
| 16 | `PG::handle_rep_op` calls `peering_state.update_last_complete_ondisk` synchronously before `with_store_do_transaction` commits on disk (`tcOsdPrematureLcodMain`) | SyncPoint + Zero-mod log | `pg.cc:1554-1573` | [#84647](https://tracker.ceph.com/issues/84647) | — |
| Bonus | `PGBackend::stat` ignores the whiteout flag (`/* TODO: && !os.is_whiteout() */`), returning `rc=0, size=0` instead of `-ENOENT` on deleted snapshotted head objects | Zero-mod | `pg_backend.cc:505-517` | [#84648](https://tracker.ceph.com/issues/84648) | — |

### CEGAR-Falsified / Mitigated Candidates (`#8`, `#10`, `#11`, `#12` — No Trackers Filed)

| # | Candidate | Code Site (`main @ 270313dc217`) | CEGAR Verdict & Real C++ Guard |
|---:|---|---|---|
| 8 | `PGBackend::append` `std::move(osd_op.indata)` on requeue (`tcOsdRequeueAppendMain`) | `pg_backend.cc:1009`, `src/os/Transaction.h:928` | **Falsified** — `Transaction::write` only accepts `const bufferlist&` (no `&&` overload), so `std::move` refcount-copies. |
| 10 | `try_lock_cached_obc_for_read` missing `loading_started` check (`tcOsdUnloadedLockMain`) | `object_context_loader.h:280`, `object_context_loader.cc:132-153` | **Falsified** — only caller (`commit_clone_overlap_plan`) passes clone OIDs, and every clone insertion sets `loading_started=true` synchronously without `co_await`. |
| 11 | Multi-chunk push/pull `lock_excl_sync()` abort (`tcOsdPushLockMain`) | `replicated_recovery_backend.cc:977,1041,1173`, `pg_recovery.cc:193` | **Mitigated** — `soid` remains in `local_missing`/`is_recovering` across chunks, blocking concurrent readers, `SnapTrim`, and `Scrub`. |
| 12 | `handle_backfill_remove` omits `obc_registry` eviction (`tcOsdRecovDelObcMain`) | `recovery_backend.cc:211`, `replicated_recovery_backend.cc:290`, `pg.cc:1901` | **Mitigated** — stale OBC stays cached during backfill, but `PG::on_change` calls `obc_registry.invalidate_on_interval_change()` when acting changes upon completion. |

---

## RADOS Client Objecter (`objecter_client`)

Surfaced during codebase auditing, formal modeling, and live CEGAR verification of `src/osdc/Objecter.{h,cc}` & `SplitOp.{h,cc}` on unmodified upstream `ceph/ceph` `main` (`270313dc217`). All **16 defects** are live-confirmed (deterministic unit / ASan / TSan / SIGSEGV / SIGABRT / live loopback wire proofs) and filed on `tracker.ceph.com` (`#84652`–`#84658`, `#84672`–`#84680`). The P suite passes **35 / 35** tests (14 paired `Main` vs `Fix` scenarios + 2 historical replay pairs `T36`/`C13`, `T37` + 1 stress + 2 unscripted `choose(...)` chaos workloads verified across **80,000 schedules** over all 4 PChecker strategies with `0` residual bugs).

| # | Finding | Code Site (`main @ 270313dc217`) | Model Scenario | Tracker | PR |
|---:|---|---|---|---|---|
| 1 | `_finish_op()` calls `check_latest_map_ops.find()` after `sul.unlock()` in `handle_osd_op_reply()` / `op_post_split_op_complete()`, racing concurrent `rwlock` writers (ASan UAF + TSan data race) | `Objecter.cc:4309,4376,3815,2512` | `tcObjFinishMapCheckRaceMain` | [#84672](https://tracker.ceph.com/issues/84672) | — |
| 2 | `num_in_flight` underflows to `UINT_MAX` on every `-EAGAIN`/redirect resubmission (regression of `#81631` / `1f5468d3f93b`) and leaks `+1` on SplitOp `-EAGAIN -> POOL_EIO` | `Objecter.cc:2567-2579,4157,4221,4264,4293,3839` | `tcObjInflightUnderflowMain` | [#84652](https://tracker.ceph.com/issues/84652) *(regresses [#81631](https://tracker.ceph.com/issues/81631))* | — |
| 3 | `subsystem_cancel()` omits `sl.lock()` on `homeless_session` and `splitop_session` (throwing `std::system_error(EPERM)`) and deadlocks on `splitop_session` | `Objecter.cc:2942-2967,2871-2889` | `tcObjSubsysCancelCrashMain` | [#84653](https://tracker.ceph.com/issues/84653) | — |
| 4 | `~ECSplitOp()` → `assemble_buffer_read()` / `assemble_buffer_sparse_read()` accesses `objecter.osdmap->get_pg_pool()` outside `rwlock` (UAF + `SIGABRT` `ceph_assert(pi)` on pool delete) | `SplitOp.cc:77-78,136-137,557-559` | `tcObjSplitAssembleRaceMain` | [#84673](https://tracker.ceph.com/issues/84673) | — |
| 5 | `SplitOp::create()` relock window causes `pi` and `sub_op` ASan UAFs, missed cancellation before `tids` populate, and lost timeout on `-EAGAIN` redrive | `SplitOp.cc:1209,1323-1364`, `Objecter.cc:2498-2524,2553,2763` | `tcObjSplitCreateRelockMain` | [#84674](https://tracker.ceph.com/issues/84674) | — |
| 6 | Multi-epoch `handle_osd_map()` appends raw `LingerOp*` to `need_resend_linger` on epoch 1, cancels it on epoch 2 (`POOL_EIO`/`POOL_DNE`), then crashes `ceph_assert(op->session)` / ASan UAF post-loop | `Objecter.cc:1234-1254,1323,1528-1536` | `tcObjMultiEpochLingerMain` | [#84675](https://tracker.ceph.com/issues/84675) | — |
| 7 | `linger_watch`/`linger_notify` on `FLAG_EIO` pool returns with `info->session == nullptr` (`SIGSEGV` in `_linger_cancel()`) and wrong `pool_dne` error code | `Objecter.cc:988-996,1913-1928,870-874` | `tcObjLingerEioNullMain` | [#84654](https://tracker.ceph.com/issues/84654) | — |
| 8 | `_check_op_pool_eio()` omits `_op_cancel_map_check()` (`ceph_assert` crash in `_finish_op()`), and `_op_submit()` relock / `need_resend` ignore `POOL_EIO` | `Objecter.cc:1784-1813,3815,2772,1477` | `tcObjPoolEioMapCheckMain` | [#84655](https://tracker.ceph.com/issues/84655) | — |
| 9 | `handle_osd_backoff(UNBLOCK)` calls `_send_op()` without checking `!op->target.paused`, bypassing `epoch_barrier`, `PAUSERD`, `PAUSEWR`, and `FULL` | `Objecter.cc:4468-4479,3862` | `tcObjBackoffBypassPauseMain` | [#84676](https://tracker.ceph.com/issues/84676) | — |
| 10 | `MOSDBackoff(ACK_BLOCK)` queued at default priority 63 overtaken by custom high-priority `MOSDOp` (196) after `UNBLOCK` → OSD drops op in `STATE_DELETING` → permanent op hang | `Objecter.cc:4434-4439,3883-3886`, `ProtocolV2.h:103`, `osd/Session.cc:80-108` | `tcObjBackoffPrioInvertMain` | [#84677](https://tracker.ceph.com/issues/84677) | — |
| 11 | Stale `_linger_reconnect()` (missing `register_gen`) clobbers `last_error` to `0` (duplicate `watch_error`), failed `_linger_commit()` sets `registered = true`, `_linger_cancel()` leaks map checks | `Objecter.cc:694-776,866-885,1839-1870` | `tcObjLingerReconnectMain` | [#84678](https://tracker.ceph.com/issues/84678) | — |
| 12 | `_op_submit()` relock checks only `orig_epoch != osdmap->epoch` (ignoring same-epoch `pool_migration_watermarks` advance) → `ceph_assert(found)` `SIGABRT` on redirect | `Objecter.cc:2762-2779,4213-4239` | `tcObjMigrationRelockMain` | [#84679](https://tracker.ceph.com/issues/84679) | — |
| 13 | Timeout timer lambdas capture raw `CommandOp*`/`PoolOp*` across `ceph::timer`'s unlocked callback window → live `SIGSEGV` (`nullptr` session) + TSan UAF | `Objecter.cc:5028,5185,5289,5831-5837`, `ceph_timer.h:126-135` | `tcObjTimerRawPtrUafMain` | [#84680](https://tracker.ceph.com/issues/84680) | — |
| 14 | `op_cancellation` passes positive `asio::error::operation_aborted` (`+125`) to `op_cancel()` → `osdcode(125)` completes canceled Asio ops with `success` | `Objecter.cc:200-202,2711-2718,2894,2581-2590` | `tcObjAsioCancelSuccessMain` | [#84656](https://tracker.ceph.com/issues/84656) | — |
| 15 | `op_cancel_writes()` omits `homeless_session`, letting canceled writes execute after recovery; plus unlocked `osdmap`/null `pool` in `_nlist_reply`/`_enumerate_reply` and unlocked `dump_ops`/`_dump_active` | `Objecter.cc:3056-3096,4653-4712,5503-5572,6274-6322` | `tcObjAsioCancelSuccessMain` | [#84657](https://tracker.ceph.com/issues/84657), [#84658](https://tracker.ceph.com/issues/84658) | — |

### Open Upstream PR Audits (`objecter_client` / `ceph-mds` — 9/9 Live Reproducers Confirmed)

| Finding | Property / Hazard | Tracker | PR |
|---|---|---|---|
| Directly backports `num_in_flight` underflow to `UINT_MAX` on every `handle_osd_op_reply()` retry/redirect (`-EAGAIN`, migration, tier) | `eObjSpecAccounting` | [#84652](https://tracker.ceph.com/issues/84652) | [#73859](https://github.com/ceph/ceph/pull/73859) *(umbrella backport)* |
| `_finish_unsent_op()` leaks `num_in_flight` (`+1`) on SplitOp `-EAGAIN` redrive → `FLAG_EIO`; `SplitOp::create()` relock leaves `FLAG_EIO` bypass & ASan `sub_op` heap-use-after-free (`SplitOp.cc:1363`) | `eObjSpecAccounting`, ASan UAF | [#84652](https://tracker.ceph.com/issues/84652), [#84674](https://tracker.ceph.com/issues/84674) | [#73859](https://github.com/ceph/ceph/pull/73859) |
| `_backoff_unblock()` omits `!op->target.paused` and duplicates the same bug into new `_backoff_reset_con()` (transmitting `PAUSEWR` and `epoch_barrier`-paused ops); leaves `ACK_BLOCK` vs high-priority `MOSDOp` priority inversion unfixed | `eObjSpecSafety`, `eObjSpecLiveness` | [#84676](https://tracker.ceph.com/issues/84676), [#84677](https://tracker.ceph.com/issues/84677) | [#74735](https://github.com/ceph/ceph/pull/74735) |
| Narrower-range `UNBLOCK` deletes the entire PG backoff and permanently strands held ops outside `[m.begin, m.end)`; colliding `(con, m.id)` at different `(pgid, begin)` orphans `OSDBackoff` | `eObjSpecLiveness` | — | [#74735](https://github.com/ceph/ceph/pull/74735) |
| Clean `ceph-mds` shutdown ASan heap-use-after-free of freed `AsyncMessenger` (`AsyncConnection.cc:164`) when `~io_context_pool()` unwinds queued session-strand lambdas after `delete msgr` | ASan UAF | — *(relates [#84548](https://tracker.ceph.com/issues/84548))* | [#75447](https://github.com/ceph/ceph/pull/75447) |
| 2-thread `ctxpool(2)` ↔ `mds_lock` deadlock (`C_IO_DataUninlined` vs `MDBalancer::localize_balancer()`) + ASan `stack-use-after-return` at `Cond.h:65` on `op_cancel()` `-ENOENT` timeout | Deadlock, ASan stack UAF | — *(relates [#84548](https://tracker.ceph.com/issues/84548))* | [#75447](https://github.com/ceph/ceph/pull/75447) |
| Inline `MOSDMap(PAUSEWR)` overtakes strand-queued `MOSDBackoff(UNBLOCK)`, widening `#84676` paused-op bypass | `eObjSpecSafety` | [#84676](https://tracker.ceph.com/issues/84676) | [#75447](https://github.com/ceph/ceph/pull/75447) |

---

## Classic & Crimson Messenger v2 (`msgr_v2`)

Surfaced during codebase auditing, formal modeling, unscripted P chaos exploration (**240,000 schedules** across all 4 PChecker strategies, directly discovering 2 new Crimson protocol bugs `#84695`–`#84696`), and live CEGAR verification (discovering 2 additional Release `SIGABRT` bugs `#84697`–`#84698`) on unmodified upstream `ceph/ceph` `main` (`270313dc217`). All **29 defects** are live-confirmed and filed on `tracker.ceph.com` (`#84659`–`#84669`, `#84681`–`#84698`). The P suite passes **46 / 46** tests (20 paired `Main` vs `Fix` scenarios + 1 historical replay pair `T38`/`C14` + 1 stress + 3 unscripted `choose(...)` chaos workloads).

| # | Scope | Finding | Code Site (`main @ 270313dc217`) | Model Scenario | Tracker | PR |
|---:|---|---|---|---|---|---|
| 1 | Classic | `handle_reconnect()` never checks `exproto->server_cookie == reconnect.server_cookie()`, splicing distinct session incarnations | `msg/async/ProtocolV2.cc:2614-2636` | `tcMsgClassicServerCookieMain` | [#84681](https://tracker.ceph.com/issues/84681) | — |
| 2 | Classic | Cross-worker `reuse_connection()` async `reset_recv_state()` executes after `exproto->auth_meta`/`comp_meta` assignment, wiping newly negotiated metadata | `msg/async/ProtocolV2.cc:262-282,2842,2863-2864,2974` | `tcMsgClassicReuseMetaWipeMain` | [#84682](https://tracker.ceph.com/issues/84682) | — |
| 3 | Classic | `send_keepalive()` and `shutdown()` lack `!replacing` guard during cross-worker `reuse_connection()`, crashing `EventCenter::in_thread()` during `existing->center` switch (`SIGABRT`) | `msg/async/ProtocolV2.cc:484-491,2917-2927`, `AsyncConnection.cc:345,818-844` | `tcMsgClassicCenterAffinityMain` | [#84683](https://tracker.ceph.com/issues/84683) | — |
| 4 | Classic | Under `lossless_peer` (`resetcheck=false`), `discard_requeued_up_to(out_seq, 0)` and `handle_session_reset(false)` leave `out_seq > 0` → `skipped incoming seq` `SIGABRT` | `msg/async/ProtocolV2.cc:228-249,2066-2075,2982` | `tcMsgClassicLosslessSeqMain` | [#84684](https://tracker.ceph.com/issues/84684) | — |
| 5 | Classic | Discarding old/duplicate `MESSAGE (seq <= in_seq)` returns `nullptr` in `READ_MESSAGE_COMPLETE`, permanently wedging RX and leaking `dispatch_throttler` | `msg/async/ProtocolV2.cc:1470,1504-1514` | `tcMsgClassicOldMsgWedgeMain` | [#84659](https://tracker.ceph.com/issues/84659) | — |
| 6 | Classic | `is_queued()` and `ready()` ignore `keepalive`, silently stalling `send_keepalive()` in `STANDBY` and during handshake | `msg/async/ProtocolV2.cc:760-765,788-791,1363-1369` | `tcMsgClassicKeepaliveLostMain` | [#84660](https://tracker.ceph.com/issues/84660) | — |
| 7 | Classic | Unlocked `accept_conn()` window in `send_server_ident()` calls `unregister_conn()` on a live replaced connection (`state == NONE`) and underflows `total_active_conns` | `msg/async/ProtocolV2.cc:3015-3039` | `tcMsgClassicAcceptUnregMain` | [#84685](https://tracker.ceph.com/issues/84685) | — |
| 8 | Classic | `write_message()` manual `m->put()` on `const MessageRef&` causes double-free / UAF on `TxHandlerError`, plus unlocked `write_event()` `outgoing_bl` race vs `reset_session()` (`SIGSEGV` + TSan race) | `msg/async/ProtocolV2.cc:561-564,689-712,164-179` | `tcMsgClassicWriteRaceUafMain` | [#84661](https://tracker.ceph.com/issues/84661), [#84686](https://tracker.ceph.com/issues/84686) | — |
| 9 | Classic | `handle_message_ack()` stops at `max_pending = 128` without looping, stranding acked messages in `sent` (false stall faults / hung graceful shutdown) | `msg/async/ProtocolV2.cc:623-643` | `tcMsgClassicWriteRaceUafMain` | [#84662](https://tracker.ceph.com/issues/84662) | — |
| 10 | Classic | `AsyncConnection::process()` omits `case STATE_SHUTTING_DOWN`, corrupting RX framing or wedging graceful `shutdown()` | `msg/async/AsyncConnection.cc:424-529,823` | `tcMsgClassicWriteRaceUafMain` | [#84663](https://tracker.ceph.com/issues/84663) | — |
| 11 | Classic | `handle_server_ident()` mutates `peer_addrs` without re-keying `AsyncMessenger::conns`, permanently poisoning `_lookup_conn()` with a dead `CLOSED` zombie connection after `reap_dead()` | `msg/async/ProtocolV2.cc:2198`, `AsyncMessenger.cc:872,1207-1216` | `tcMsgClassicAddrDriftMain` | [#84664](https://tracker.ceph.com/issues/84664) | — |
| 12 | Classic | `handle_hello()` drops first accepted conn on `0.0.0.0` (`state != HELLO_CONNECTING`) and `AUTH_ACCEPTING_MORE` bad-method fallback omits `state = AUTH_ACCEPTING` | `msg/async/ProtocolV2.cc:1092-1127,2279-2355` | *(static audit)* | [#84665](https://tracker.ceph.com/issues/84665) | — |
| 13 | Crimson | Unawaited background `cleanup_prv_shard()` crashes consecutive `IOHandler::to_new_sid()` shard migrations (`ceph_assert_always(maybe_prv_shard_states == nullptr)`) | `crimson/net/io_handler.cc:674-685,749-790` | `tcMsgCrimsonShardCleanupMain` | [#84688](https://tracker.ceph.com/issues/84688) | — |
| 14 | Crimson | `IOHandler::protocol_is_connected` is never cleared on `ESTABLISHING`/`REPLACING` fault, aborting next `dispatch_connect()` on `ceph_assert_always(protocol_is_connected == false)` | `crimson/net/io_handler.cc:384-398,725-738`, `ProtocolV2.cc:1917-1942,2089-2180` | `tcMsgCrimsonProtoConnMain` | [#84689](https://tracker.ceph.com/issues/84689) | — |
| 15 | Crimson | `FrameAssemblerV2::shutdown_socket<true>` `[this]` race vs `replace_shutdown_socket()` (`Socket.cc:245`), plus `trigger_replacing()` calling `mover.socket->close()` directly on `msgr_sid` without `smp::submit_to()` | `crimson/net/FrameAssemblerV2.cc:190-221`, `ProtocolV2.cc:2111-2119`, `Socket.cc:245,267` | `tcMsgCrimsonSockShutdownMain` | [#84666](https://tracker.ceph.com/issues/84666), [#84690](https://tracker.ceph.com/issues/84690) | — |
| 16 | Crimson | `SocketMessenger::mark_down()` / `mark_down_all_ports()` submits `mark_down()` without shard-recheck, aborting `this_shard_id() == get_shard_id()` on concurrent shard migration | `crimson/net/SocketMessenger.h:167-178`, `SocketMessenger.cc:286-290`, `io_handler.cc:303-305` | `tcMsgCrimsonMarkDownRaceMain` | [#84691](https://tracker.ceph.com/issues/84691) | — |
| 17 | Crimson | Unversioned stale `notify_out_fault()` via Seastar `_pending` SMP queue tears down healthy replacement `READY` socket and overwrites `io_states.in_seq` | `crimson/net/ProtocolV2.cc:290-311,2186-2207`, `io_handler.cc:1018-1027` | `tcMsgCrimsonStaleFaultMain` | [#84692](https://tracker.ceph.com/issues/84692) | — |
| 18 | Crimson | `trigger_replacing()` fires `ms_handle_accept` before `reset_session(true)` (`ms_handle_remote_reset` + `out_pending_msgs.clear()` + `set_features`), inverting callbacks and silently dropping messages; `wait_io_exit_dispatching()` races `ms_dispatch` vs `ms_handle_reset` and lossy replace inverts `accept`/`reset`; `do_out_dispatch()` aborts on `ETIMEDOUT`/`TxHandlerError` | `crimson/net/ProtocolV2.cc:2085-2163,1879-1919`, `io_handler.cc:453-495,997-1005,1314-1352` | `tcMsgCrimsonReplaceOrderMain`, `tcMsgCrimsonCloseDispatchMain` | [#84667](https://tracker.ceph.com/issues/84667), [#84693](https://tracker.ceph.com/issues/84693), [#84694](https://tracker.ceph.com/issues/84694) | — |
| 19 | Interop / Crimson | Classic `lossy_client` (`client_cookie == 0`) trips Crimson `execute_ready()` assert; Crimson ignores `register_lossy_clients = false` on `stateless_server`; `decode_message()` leaks `Message*` on old-message discard; unbounded pre-auth coroutine recursion in `server_auth`/`client_auth` | `crimson/net/ProtocolV2.cc:1155-1261,1494,1523,2211`, `io_handler.cc:1122-1150` | `tcMsgInteropLossyCookieMain` | [#84668](https://tracker.ceph.com/issues/84668), [#84669](https://tracker.ceph.com/issues/84669) | — |
| 20 | Shared | Stale `connect_seq` after `resetcheck=false` replacement + missing `STANDBY` check in `handle_reconnect()` / `server_reconnect()` causes guaranteed `ms_max_backoff` `WAIT` stall | `msg/async/ProtocolV2.cc:2659-2679,2979`, `crimson/net/ProtocolV2.cc:1396,1696-1715,1949` | `tcMsgSharedStaleCsWaitMain` | [#84687](https://tracker.ceph.com/issues/84687) | — |
| 21 | Crimson *(P Chaos)* | Under `lossless_peer`, `IOHandler::reset_session(false)` + `requeue_out_sent()` leaves `out_seq > 0` after `ResetFrame(full=false)`, crashing peer on `skipped incoming seq` (`io_handler.cc:1155`) | `crimson/net/ProtocolV2.cc:799-810,927-935`, `io_handler.cc:514-518,563-583,608,1155` | `tcMsgCrimsonLosslessSeqMain` | [#84695](https://tracker.ceph.com/issues/84695) | — |
| 22 | Crimson *(P Chaos)* | `ProtocolV2::server_reconnect()` never validates `reconnect.server_cookie()` against `existing_proto->server_cookie`, accepting arbitrary/zero cookies with `SESSION_RECONNECT_OK` | `crimson/net/ProtocolV2.cc:1586-1729` | `tcMsgCrimsonServerCookieMain` | [#84696](https://tracker.ceph.com/issues/84696) | — |
| 23 | Crimson *(Live CEGAR)* | `IOHandler::to_new_sid()` + `conn->mark_down()` inside `ms_handle_shard_change()` calls `Gated::close()` cross-shard in `shard_states_t::create_from_previous()` (`gated.h:66` Release `SIGABRT`) | `crimson/net/io_handler.cc:716-757,1410-1421`, `crimson/common/gated.h:66` | *(live CEGAR)* | [#84697](https://tracker.ceph.com/issues/84697) | — |
| 24 | Crimson *(Live CEGAR)* | `lossless_peer` `ProtocolV2::trigger_replacing()` aborts on `ceph_assert(has_socket || state == state_t::CONNECTING)` after `connect()` `ECONNREFUSED -> STANDBY` (`ProtocolV2.cc:2017` Release `SIGABRT`) | `crimson/net/ProtocolV2.cc:335-352,2015-2017` | *(live CEGAR)* | [#84698](https://tracker.ceph.com/issues/84698) | — |

### Open Upstream PR Audits (`msgr_v2` — 6/6 Live Reproducers Confirmed)

| Finding | Property / Hazard | Tracker | PR |
|---|---|---|---|
| `skip_reconnect_backoff()` omits `conn->state == STATE_CONNECTING` guard → immediate null-deref `SIGSEGV` (`Stack.h:115`) on `STATE_SHUTTING_DOWN`; `STANDBY` survivors never woken & `lossless_peer` (`resetcheck=false`) still stalls `O(peer_global_seq * ms_max_backoff)`; no Crimson counterpart | `SIGSEGV`, `eMsgrSpecLiveness` | [#84663](https://tracker.ceph.com/issues/84663) *(relates [#80327](https://tracker.ceph.com/issues/80327))* | [#75081](https://github.com/ceph/ceph/pull/75081) |
| Rewritten `SocketMessenger::mark_down()` preserves Crimson shard-recheck `ceph_assert` abort on main-listener lossless conns; unsynchronized cross-shard `my_addrs` read in `accept_on_primary()` *(per-core listener lifecycle & shutdown ordering verified clean)* | `eMsgrSpecAbort` | [#84691](https://tracker.ceph.com/issues/84691) | [#75322](https://github.com/ceph/ceph/pull/75322) |
| Cross-worker TSan data race on `exproto->peer_supported_features` (`ProtocolV2.cc:2850` vs unlocked `maybe_update_tx_key()`) | TSan data race | — | [#74488](https://github.com/ceph/ceph/pull/74488) |
| `maybe_update_tx_key()` failure triggers `write_message()` bogus manual `m->put()` → ASan `heap-use-after-free` (`RefCountedObj.cc:19`) / double-free | ASan UAF | [#84661](https://tracker.ceph.com/issues/84661) | [#74488](https://github.com/ceph/ceph/pull/74488) |
| Uncaught `std::exception` in `derive_stream_secret()` / `rxtx_t::create_handler_pair()` escapes `run_continuation()` → `std::terminate()` (`SIGABRT`) | `SIGABRT` | — | [#74488](https://github.com/ceph/ceph/pull/74488) |
| Off-by-one HKDF `info` period in `doc/dev/msgr2.rst` (`le64(0)` vs `crypto_onwire.cc` `le64(1)` throws `MsgAuthError`); cross-worker `reuse_connection()` still wipes `con_mode`/`key_exchange` to `"unknown"`/`"none"` under live AES-256-GCM | Spec mismatch, `eMsgrSpecMetaCorrupt` | [#84682](https://tracker.ceph.com/issues/84682) | [#74488](https://github.com/ceph/ceph/pull/74488) |

---

## RBD Layering, Snapshots, ObjectMap & Deep-Copy (`rbd_layering_snap`)

Surfaced during codebase auditing, formal P modeling, unscripted P chaos exploration (**40,000 schedules** across all 4 PChecker strategies, discovering 3 new upstream bugs), and zero-leakage blinded historical modeling (discovering `#84726`) on unmodified upstream `ceph/ceph` `main` (`270313dc217`). All **16 defect groups** (`20/20` individual sub-defects) are live-confirmed against unmodified C++ (real `librados.so.2`, ASan UAF, 2-thread rwlock deadlock, and `cls_rbd.cc` probes) and filed on `tracker.ceph.com` (`#84711`–`#84726`). The P suite passes **39 / 39** tests (`17` paired `Main` vs `Fix` + `1` historical replay pair `T44`/`C15` + `1` stress + `2` chaos suites).

| # | Finding | Code Site (`main @ 270313dc217`) | Model Scenario | Tracker | PR |
|---:|---|---|---|---|---|
| 1 | `ImageCtx::add_snap()` appends to back of descending `snaps` vector → real `librados.so.2` `selfmanaged_snap_set_write_ctx()` fails `-22 (-EINVAL)` (masked in `TestIoCtxImpl`) & inverts `CopyupRequest` fast-diff | `ImageCtx.cc:511-524`, `SnapshotCreateRequest.cc:420-435`, `CopyupRequest.cc:240-243` | `tcRbdLayerSnapcOrderMain` | [#84711](https://tracker.ceph.com/issues/84711) | — |
| 2 | `SnapshotRemoveRequest::detach_child()` detaches child from parent BEFORE checking `m_child_attached`, destroying live grandchild's backing parent snapshot | `SnapshotRemoveRequest.cc:143,202-233,253-293,312-319` | `tcRbdLayerSnapRmDetachMain` | [#84712](https://tracker.ceph.com/issues/84712) | — |
| 3 | `SnapshotRollbackRequest` copies `OBJECT_EXISTS_CLEAN` verbatim over HEAD (breaking fast-diff), drops invalid flags, and overwrites HEAD object map before rolling back objects | `object_map/SnapshotRollbackRequest.cc:80-116`, `operation/SnapshotRollbackRequest.cc:191-283` | `tcRbdLayerRollbackFastDiffMain` | [#84713](https://tracker.ceph.com/issues/84713) | — |
| 4 | `Operations::m_in_flight_ops` allows concurrent `SNAP_REMOVE` + `SNAP_CREATE` (stale `m_next_snap_id`) and unserialized `FLATTEN`/`RESIZE`; `SnapshotRemoveRequest` omits `RBD_FLAG_FAST_DIFF_INVALID` check | `Operations.cc:443-451`, `object_map/SnapshotRemoveRequest.cc:22-35,80-126` | `tcRbdLayerSnapRmVsCreateMain`, `tcRbdLayerFlattenVsSnapMain` | [#84714](https://tracker.ceph.com/issues/84714) | — |
| 5 | *(+ P Chaos)* `cls_rbd::set_protection_status()` lacks CAS transitions (v1 clone data-loss race) and allows protecting `SNAPSHOT_NAMESPACE_TYPE_TRASH` snapshots (permanent undeletable trash wedge) | `cls/rbd/cls_rbd.cc:1149-1202`, `SnapshotProtectRequest.cc:94-106`, `SnapshotUnprotectRequest.cc:239-349` | `tcRbdLayerUnprotectRaceMain` | [#84715](https://tracker.ceph.com/issues/84715) | — |
| 6 | `object_map::SnapshotCreateRequest` error path skips invalidation and returns `0`, chaining with `SnapshotRemoveRequest` ignoring `-ENOENT` into silent fast-diff corruption | `object_map/Request.cc:20-73`, `object_map/SnapshotCreateRequest.cc:47-57`, `object_map/SnapshotRemoveRequest.cc:61-65,111-125` | `tcRbdLayerSnapObjMapErrMain` | [#84716](https://tracker.ceph.com/issues/84716) | — |
| 7 | `WriteBlockImageDispatch` leaks `m_write_blockers` (permanent write hang) & swallows flush errors; 32-bit `FlushTracker::m_next_flush_tid` wraps at `2^32` IOs | `io/WriteBlockImageDispatch.cc:56-78,252-265`, `SnapshotCreateRequest.cc:131-145`, `io/FlushTracker.h:46` | `tcRbdLayerWriteBlockHangMain` | [#84717](https://tracker.ceph.com/issues/84717) | — |
| 8 | `ObjectMap::aio_update()` lacks refcount → ASan `heap-use-after-free` (`UpdateRequest.cc:110`) & `AsyncOpTracker.cc:13` `SIGABRT` on `SnapshotRollbackRequest`; `UpdateRequest` mutates in-memory map on OSD error | `ObjectMap.h:94-125`, `object_map/UpdateRequest.cc:74-110`, `SnapshotRollbackRequest.cc:413-421` | `tcRbdLayerCorObjMapUafMain` | [#84718](https://tracker.ceph.com/issues/84718) | — |
| 9 | *(+ P Chaos)* `object_map::DiffRequest` shrink→snap→grow deterministically returns `DIFF_STATE_HOLE` instead of `DIFF_STATE_HOLE_UPDATED`; HEAD diff racing `SnapCreate` skips writes | `object_map/DiffRequest.cc:100-170,269-362`, `api/DiffIterate.cc:251-258,398-420` | `tcRbdLayerDiffVsSnapCreateMain` | [#84719](https://tracker.ceph.com/issues/84719) | — |
| 10 | `cls_rbd::snapshot_add()` bypasses `snap_limit == 0`; `snapshot_remove`/`rename`/`trash_add` ignore non-`ENOENT` `read_key()` errors (bypassing protection & `child_count` on `-EIO`) | `cls/rbd/cls_rbd.cc:2376-2400,2484-2489,2535-2538,2640-2643`, `SnapshotCreateRequest.cc:249-251` | `tcRbdLayerClsRbdGuardsMain` | [#84720](https://tracker.ceph.com/issues/84720) | — |
| 11 | `FlattenRequest::detach_parent()` checks `!image_ctx.parent` instead of `parent_md.spec.pool_id == -1`, leaving unopenable snapshots after shrink-to-0 flatten | `operation/FlattenRequest.cc:163-192,210-239`, `image/RefreshParentRequest.cc:65-77` | `tcRbdLayerFlattenShrinkMain` | [#84721](https://tracker.ceph.com/issues/84721) | — |
| 12 | *(+ P Chaos)* `handle_copyup(-ERESTART)` skips `pre_write_object_map_update` (fast-diff loss); `CopyupRequest` drops `CREATE_EXCLUSIVE`; concurrent `Write \|\| Discard` hides committed writes behind `OBJECT_NONEXISTENT` | `io/ObjectRequest.cc:440-472,588-661`, `io/CopyupRequest.cc:145-155,349-367,450-457`, `ObjectMap.cc:113-123` | `tcRbdLayerRestartFastDiffMain` | [#84722](https://tracker.ceph.com/issues/84722) | — |
| 13 | `RemoveRequest::handle_disable_mirror()` overwrites `m_ret_val = -ENOTEMPTY` with `0` in `send_close_image(0)`, deleting image header while snapshots/clones still exist | `image/RemoveRequest.cc:213-244`, `mirror/DisableRequest.cc:352-369` | `tcRbdLayerRemoveMirrorMain` | [#84723](https://tracker.ceph.com/issues/84723) | — |
| 14 | `deep_copy::ObjectCopyRequest` computes `hide_parent` from `src->parent` (parent resurrection / orphan objects), `SnapshotCopyRequest` passes `overlap=0` (`-EINVAL`), `ObjectListSnapsRequest` ignores parent `-EIO` | `deep_copy/ObjectCopyRequest.cc:316-319,631-634`, `deep_copy/SnapshotCopyRequest.cc:581-591`, `deep_copy/ObjectListSnapsRequest.cc` | `tcRbdLayerDeepCopyCryptoMain` | [#84724](https://tracker.ceph.com/issues/84724) | — |
| 15 | `api::Trash::move()` sets `TRASH_IMAGE_STATE_NORMAL` on error (live image deletion); `CloneRequest` returns `0` on v1 collision; `RebuildObjectMapRequest` recursively locks `owner_lock` (2-thread deadlock) | `api/Trash.cc:249-267,717-737`, `image/CloneRequest.cc:268-276,314-326`, `operation/RebuildObjectMapRequest.cc:41,131` | `tcRbdLayerTrashAndCloneMain` | [#84725](https://tracker.ceph.com/issues/84725) | — |
| 16 | *(Blind-eval discovery)* `CopyupRequest::remove_from_list()` omits `it->second == this` check while `handle_copyup(r < 0)` calls `complete_requests()` twice, evicting active replacement `CopyupRequest` | `io/CopyupRequest.cc:519-579` | `tcRbdLayerCopyupEvictMain` | [#84726](https://tracker.ceph.com/issues/84726) | — |

---

## RBD Exclusive Lock, Watcher & ImageState (`rbd_exclusive_lock`)

Surfaced during codebase auditing, formal P modeling, and unscripted P chaos exploration (**40,000 schedules** across all 4 PChecker strategies, discovering 3 new upstream bugs) on unmodified upstream `ceph/ceph` `main` (`270313dc217`). All **12 defect groups** (`15/15` individual sub-defects) are live-confirmed against unmodified C++ (2-thread `ceph::mutex` AB-BA deadlocks, ASan `heap-use-after-free`, Release `SIGABRT`, and real `libcls_lock.so`) and filed on `tracker.ceph.com` (`#84727`–`#84738`). The P suite passes **27 / 27** tests (`12` paired `Main` vs `Fix` + `1` stress + `2` chaos suites).

| # | Finding | Code Site (`main @ 270313dc217`) | Model Scenario | Tracker | PR |
|---:|---|---|---|---|---|
| 1 | `ImageWatcher::m_async_complete` permanent hang on retried completed forwarded RPCs (`r == 0`) & tight infinite livelock on cached `-ERESTART` | `ImageWatcher.cc:795-819,935-963`, `Operations.cc:323-342,428-433` | `tcRbdLockRpcCompleteHangMain` | [#84727](https://tracker.ceph.com/issues/84727) | — |
| 2 | Circular deadlock between `ImageState` and `ManagedLock` action queues, plus broken `ExclusiveLock::shut_down()` in `STATE_WAITING_FOR_LOCK` | `RefreshRequest.cc:1150-1165`, `PreReleaseRequest.cc:104-160`, `ExclusiveLock.cc:173-197,271-279` | `tcRbdLockStateQueueDeadlockMain` | [#84728](https://tracker.ceph.com/issues/84728) | — |
| 3 | AB-BA mutex deadlock between `ManagedLock::m_lock` and `ImageWatcher::m_owner_client_id_lock` via `send_reacquire_lock()` sync no-op path | `ManagedLock.cc:578-610`, `ImageWatcher.cc:1056-1072` | `tcRbdLockOwnerIdDeadlockMain` | [#84729](https://tracker.ceph.com/issues/84729) | — |
| 4 | AB-BA mutex deadlock between `ManagedLock::m_lock` and `ImageCtx::owner_lock` in `ExclusiveLock::post_acquire_lock_handler(r < 0)` | `ExclusiveLock.cc:264-268`, `SetSnapRequest.cc:112` | `tcRbdLockOwnerLockDeadlockMain` | [#84730](https://tracker.ceph.com/issues/84730) | — |
| 5 | Heap UAF (`ASan`) & `SIGABRT` in `exclusive_lock::ImageDispatch::handle_acquire_lock()` racing `ExclusiveLock::shut_down()` | `exclusive_lock/ImageDispatch.cc:241-317`, `io/Dispatcher.h:222-241` | `tcRbdLockDispatchUafMain` | [#84731](https://tracker.ceph.com/issues/84731) | — |
| 6 | *(+ P Chaos)* `ManagedLock::reacquire_lock()` dropped in `STATE_REACQUIRING`/`PRE_RELEASING`; `LingerOp` cookie reuse skips OSD check (split-brain) or fails `cls_lock::set_cookie(C,C)` (`-EBUSY`) | `ManagedLock.cc:206-233,602-645`, `cls_lock.cc:596-607`, `Objecter.cc:897` | `tcRbdLockRewatchDropMain`, `tcRbdLockCookieReuseMain` | [#84732](https://tracker.ceph.com/issues/84732) | — |
| 7 | *(+ P Chaos)* `Watcher::unregister_watch()` skips `aio_watch_flush()` when `m_watch_handle == 0` (UAF); `Watcher::handle_error()` omits handle check; `ImageWatcher::handle_error()` wipes `m_owner_client_id` (livelock) | `Watcher.cc:160-188,230-246`, `ImageWatcher.cc:1505-1515`, `RewatchRequest.cc:46-54` | `tcRbdLockUnwatchUafMain` | [#84733](https://tracker.ceph.com/issues/84733) | — |
| 8 | `PostAcquireRequest::apply()` double-free / ASan UAF on `Journal`/`ObjectMap` & `ManagedLock::revert_to_unlock_state()` split-brain window in `STATE_POST_ACQUIRING` | `PostAcquireRequest.cc:106-136,245,331-359`, `ManagedLock.cc:563-575` | `tcRbdLockPostAcquireRevertMain` | [#84734](https://tracker.ceph.com/issues/84734) | — |
| 9 | *(+ P Chaos)* `PreReleaseRequest` plugin/cache error → `CloseRequest` `SIGABRT` (unclosed `journal`/`object_map`); `ManagedLock` transitions to `STATE_UNLOCKED` on `-ENOENT`/`-EBLOCKLISTED` without releasing OSD lock | `PreReleaseRequest.cc:183-225`, `ManagedLock.cc:707-732,789-811`, `CloseRequest.cc:165-166` | `tcRbdLockPreReleaseCrashMain` | [#84735](https://tracker.ceph.com/issues/84735) | — |
| 10 | `CloseRequest` vs `ImageWatcher::notify_async_complete()` / `RemoteProgressContext` aborts on `ceph_assert(m_pending_aio_notifies == 0)` / `AsyncOpTracker` | `CloseRequest.cc:191-207,276-289,325-351`, `ImageWatcher.cc:153-161`, `Notifier.cc:49` | `tcRbdLockCloseNotifyUafMain` | [#84736](https://tracker.ceph.com/issues/84736) | — |
| 11 | `ManagedLock::shut_down()` permanent hang in `STATE_WAITING_FOR_REGISTER`, `-ENOENT` watch death stall, and `append_context()` out-of-order FIFO coalescing | `ManagedLock.cc:130-146,375-392,482-496`, `Watcher.cc:295-296,332-333` | `tcRbdLockWaitRegHangMain` | [#84737](https://tracker.ceph.com/issues/84737) | — |
| 12 | `DisableFeaturesRequest` missing `return nullptr` (ASan UAF + `unblock_writes` `SIGABRT`), `RefreshRequest::handle_v2_refresh_parent` `SIGABRT`, and `Operations::prepare_image_update` `unblock_requests` `SIGABRT` | `DisableFeaturesRequest.cc:522-539`, `WriteBlockImageDispatch.cc:88`, `RefreshRequest.cc:877-883,1222`, `Operations.cc:1895-1919` | `tcRbdLockWaitRegHangMain` | [#84738](https://tracker.ceph.com/issues/84738) | — |

---

## Multi-RADOS Percolator Protocol & OSD Integration (`rados_percolator`)

Protocol and Ceph-OSD integration defects discovered during PChecker verification and live 3-OSD CEGAR testing (`M1`–`M5`), fixed in the model (`26/26` at 20,000 PCT-3 schedules) and the live Ceph prototype PR stack.

| Finding | Violated Property | Tracker | PR |
|---|---|---|---|
| Async Commit / 1PC returning locally computed `min_commit_ts` exceeding TSO clock without 2PC fallback breaks linearizability (`tcPercBugAsyncNoMaxCommitTs`) | `ExternalConsistency` | — | [#75316](https://github.com/ceph/ceph/pull/75316), [#75344](https://github.com/ceph/ceph/pull/75344) |
| PG primary failover resets volatile per-PG Concurrency Manager `max_ts` while durable RADOS locks/writes survive peering (`tcPercBugFailoverResetsMaxTs`) | `SnapshotIsolation`, `ExternalConsistency` | — | [#75344](https://github.com/ceph/ceph/pull/75344) |
| Stale reader / in-flight 2PC commit after OSD restart bypasses naive `cur_max == 0` guard (`tcPercBugRestartStaleReader`) | `SnapshotIsolation` | — | [#75344](https://github.com/ceph/ceph/pull/75344) |
| `A -> B -> A` primary failover retains stale RAM `max_ts` on `osd.A` (fixed by `(pg_seed, same_interval_since)` tagging + `sync_max_ts`, `tcPercBugAbaFailoverStaleRam`) | `SnapshotIsolation` | — | [#75344](https://github.com/ceph/ceph/pull/75344) |
| RADOS `-ENOENT` read returns before `cls_percolator::get`, skipping `max_ts` update (`tcPercBugEnoentReadBypass`) | `SnapshotIsolation` | — | [#75344](https://github.com/ceph/ceph/pull/75344) |
| Partial Async Commit fallback: ignoring `!use_async_commit` in `CheckSecondaryLocks` causes split-brain `commit_ts`, while naively rolling back secondary violates `Atomicity` (`tcPercBugPartialAsyncFallback`, `tcPercBugBadFallbackRollback`) | `Atomicity`, `SnapshotIsolation` | — | [#75344](https://github.com/ceph/ceph/pull/75344) |

Opt-in RGW Percolator integrations built on `#75316` + `#75344` (eliminating multi-RADOS RGW races across 17/17 live SyncPoint reproducers): [#75465](https://github.com/ceph/ceph/pull/75465) (multipart completions), [#75466](https://github.com/ceph/ceph/pull/75466) (notifications), [#75467](https://github.com/ceph/ceph/pull/75467) (bucket/reshard), [#75468](https://github.com/ceph/ceph/pull/75468) (object/OLH/LC), [#75469](https://github.com/ceph/ceph/pull/75469) (dedup).

---

## Unpatched `main` C++ Defects Surfaced in Blinded Evaluations

During the two zero-leakage blinded evaluations (the 26-case RGW study and the 22-case 7-subsystem genetic-memory study), reviewing historical PRs and clean-fix controls uncovered **5 genuine unpatched C++ defects** still present on `ceph/ceph` `main` (plus blindly catching 2 still-live incomplete fixes on PR `#72043` -> [#84674](https://tracker.ceph.com/issues/84674) and PR `#70648` -> [#84643](https://tracker.ceph.com/issues/84643)):

| Defect Surfaced | Blinded Case Context | Tracker | PR |
|---|---|---|---|
| MPU completion lock renewal omits `cls_lock` cookie verification and has a Boost.Asio `stop_renewal` use-after-free | Control PR for MPU lock renewal ([#75375](https://tracker.ceph.com/issues/75375)) | — *(relates [#75375](https://tracker.ceph.com/issues/75375))* | [#67696](https://github.com/ceph/ceph/pull/67696) *(merged)* |
| `guard_reshard` `-ENOENT` retry path omits `try_refresh_bucket_info` | Control PR for deleted-shard retry ([#74144](https://tracker.ceph.com/issues/74144)) | — *(relates [#74144](https://tracker.ceph.com/issues/74144))* | [#66553](https://github.com/ceph/ceph/pull/66553) *(merged)* |
| Missed `transition_to_cloud` sibling passing `std::optional<uint64_t>(0)` (same noncurrent promotion bug class as `#83201`) | Control PR for failed-restore fix ([#83201](https://tracker.ceph.com/issues/83201)) | — *(relates [#83201](https://tracker.ceph.com/issues/83201))* | [#73916](https://github.com/ceph/ceph/pull/73916) *(merged)* |
| `PeeringState::proc_lease` / `HeartbeatStamps::get_peer_clock_delta()` ignores `up_from` across primary OSD restart → PG read-lease `LeaseSafety` violation | Blinded modeling of PR `#29236` (`pg_statechart`) | [#84704](https://tracker.ceph.com/issues/84704) *(live-confirmed)* | — |
| `librbd::io::CopyupRequest::remove_from_list()` omits `it->second == this` while `handle_copyup(r < 0)` calls `complete_requests()` twice, evicting active replacement `CopyupRequest` | Blinded modeling of `31ed673a74` (`rbd_layering_snap`) | [#84726](https://tracker.ceph.com/issues/84726) *(live-confirmed)* | — |

---

## Historical Regressions Modeled for Replay

Beyond newly discovered defects, OctoStrange models **50 already-fixed historical upstream regressions** (2013–2026) alongside **15 clean-fix controls** in [`replay_cases.yaml`](../replay_cases.yaml) (65 cases across 10 models) to validate routing, expressiveness, and regression gating. Representative subsystems:

### RGW Multisite Active-Active Sync (`rgw_multisite_sync`)

| Defect | Summary | Tracker | Fix PR |
|---|---|---|---|
| Sequential OLH epoch collision | Active-active writes across zones collide on sequential OLH epochs and diverge | [#68466](https://tracker.ceph.com/issues/68466) | [#62469](https://github.com/ceph/ceph/pull/62469) *(merged)* |
| Unlink zero-epoch bump | `rgw_bucket_unlink_instance` with `olh_epoch == 0` bumps `olh.epoch = now`, rejecting remote sync | [#75340](https://tracker.ceph.com/issues/75340) | [#67661](https://github.com/ceph/ceph/pull/67661) *(merged)* |
| Suspended delete-marker sync | `RGWAsyncRemoveObj` drops `BUCKET_VERSIONS_SUSPENDED`, minting random version IDs instead of null delete markers | [#73540](https://tracker.ceph.com/issues/73540) | [#65948](https://github.com/ceph/ceph/pull/65948) *(merged)* |
| OIDC metadata replication | `CreateOpenIDConnectProvider` lacked `RGWMetadataHandler`/`mdlog` sync and master forwarding | [#64431](https://tracker.ceph.com/issues/64431) | [#67536](https://github.com/ceph/ceph/pull/67536) *(merged)* |
| Forwarded STS system signature | `STSEngine::authenticate` rejected secondary-forwarded system-signed STS writes with 403 | [#71112](https://tracker.ceph.com/issues/71112) | [#56576](https://github.com/ceph/ceph/pull/56576) *(merged)* |
| Forwarded IAM/S3 error body | Mapping forwarded master 409 `DeleteConflict` through `-ENOTEMPTY` corrupted error to `BucketNotEmpty` | [#71098](https://tracker.ceph.com/issues/71098) | [#62993](https://github.com/ceph/ceph/pull/62993) *(merged)* |

### Historical OSD Peering Regressions (`pg_statechart`)

| Defect | Summary | Tracker | Fix PR |
|---|---|---|---|
| Replica `BackfillTooFull` abort | `ReplicaActive` / `RepWaitBackfillReserved` lacked `BackfillTooFull` reactions | [#76751](https://tracker.ceph.com/issues/76751) | [#69048](https://github.com/ceph/ceph/pull/69048) *(merged)* |
| `RemoteReservationRevoked` stuck `backfill_wait` | Set `PG_STATE_BACKFILL_WAIT` before checking `needs_backfill()` on clean PG | [#71493](https://tracker.ceph.com/issues/71493) | [#67122](https://github.com/ceph/ceph/pull/67122) *(merged)* |
| `DeferBackfill` stuck `backfill_wait` | Set `PG_STATE_BACKFILL_WAIT` unconditionally before checking `needs_backfill()` | [#71010](https://tracker.ceph.com/issues/71010) | [#63572](https://github.com/ceph/ceph/pull/63572) *(merged)* |
| Stale `RemoteBackfillReserved` in `WaitLocalBackfillReserved` | Missing discard reaction aborted OSD on stale grant across retries | [#44248](https://tracker.ceph.com/issues/44248) | [#33525](https://github.com/ceph/ceph/pull/33525) *(merged)* |
| Spurious `backfill_toofull` on revoke | `WaitRemoteBackfillReserved::retry` marked `BACKFILL_TOOFULL` on non-full preemptions | [#41255](https://tracker.ceph.com/issues/41255) | [#29857](https://github.com/ceph/ceph/pull/29857) *(merged)* |

### Cross-Subsystem & RBD Genetic-Memory Regressions (`T36`–`T44`)

| Case | Model | Defect | Tracker | Fix PR |
|---|---|---|---|---|
| `T36` / `C13` | `objecter_client` | Resubmitted op retains old `tid` in timeout timer lambda, stranding op forever | [#80754](https://tracker.ceph.com/issues/80754) | [#72043](https://github.com/ceph/ceph/pull/72043) *(merged)* |
| `T37` | `objecter_client` | `target_should_be_paused` gated `respects_full()` behind `CEPH_OSD_FLAG_WRITE`, dropping `RWORDERED` on reads (6.74y) | [#81205](https://tracker.ceph.com/issues/81205) | [#72289](https://github.com/ceph/ceph/pull/72289) *(merged)* |
| `T38` / `C14` | `msgr_v2` | Cross-worker `reuse_connection` called `tx_frame_asm.set_is_rev1()` during unlocked `write_message` (`SIGABRT`, 2.14y) | [#55851](https://tracker.ceph.com/issues/55851) | [#47301](https://github.com/ceph/ceph/pull/47301) *(merged)* |
| `T39` | `crimson_osd_pipeline` | `PG::complete_error_log` called `complete_write()` out of version order, advancing `pg_committed_to` (2.59y) | [#72342](https://tracker.ceph.com/issues/72342) | [#70648](https://github.com/ceph/ceph/pull/70648) *(merged)* |
| `T40` | `crimson_osd_pipeline` | `BackfillState::enqueue_standalone_delete` omitted `maybe_flush()`, stranding ghost/recreated objects (1.23y) | [#70501](https://tracker.ceph.com/issues/70501) | [#67925](https://github.com/ceph/ceph/pull/67925) *(merged)* |
| `T41` | `crimson_seastore_rbm` | `make_transaction_manager` dropped secondary `SEGMENTED` sms and instantiated stub `RBMCleaner` (3.58y) | [#75598](https://tracker.ceph.com/issues/75598) | [#69153](https://github.com/ceph/ceph/pull/69153) *(merged)* |
| `T42` | `pg_statechart` | Replica echoed stale `readable_until_ub_from_primary` across intervals, breaking PG read-lease `LeaseSafety` | [#54932](https://tracker.ceph.com/issues/54932) | [#70233](https://github.com/ceph/ceph/pull/70233) *(merged)* |
| `T43` | `pg_statechart` | Former replica promoted to primary permanently wedged read-lease renewal | [#54932](https://tracker.ceph.com/issues/54932) | [#70233](https://github.com/ceph/ceph/pull/70233) *(merged)* |
| `T44` / `C15` | `rbd_layering_snap` | `ObjectMap::object_may_not_exist()` treated `OBJECT_EXISTS`/`OBJECT_EXISTS_CLEAN` as guaranteed RADOS existence during flatten (6.27y) | [#68998](https://tracker.ceph.com/issues/68998) | [#61129](https://github.com/ceph/ceph/pull/61129) *(merged)* |

See [`replay_cases.yaml`](../replay_cases.yaml) for the complete 65-case replay manifest (50 defects across 10 models + 15 clean-fix controls).
