# Found Issues & Upstream Tracking

Issues, protocol races, and PR-review defects surfaced by OctoStrange's formal P models, static sibling sweeps, and live CEGAR/`vstart` verification against upstream [`ceph/ceph`](https://github.com/ceph/ceph). Every table separates **Tracker** ([`tracker.ceph.com`](https://tracker.ceph.com)) and **PR** ([`github.com/ceph/ceph/pull`](https://github.com/ceph/ceph/pulls)) links into distinct columns.

## Summary by Model

| Model | Mainline / Active Findings | PR-Review & Cluster Findings | Details |
|---|---:|---:|---|
| [`rgw_overwrite`](../rgw_overwrite/README.md) | 16 | 11 | [RGW Overwrites & Multipart](#rgw-overwrites-copies-multipart-dedup--conditional-requests-rgw_overwrite) |
| [`rgw_olh`](../rgw_olh/README.md) | 2 | 4 | [RGW OLH & Null-Version Duality](#rgw-olh--null-version-duality-rgw_olh) |
| [`rgw_iam_sts`](../rgw_iam_sts/README.md) | 11 | 6 | [RGW IAM & STS](#rgw-iam--sts-rgw_iam_sts) |
| [`pg_peering`](../pg_peering/README.md) & [`pg_statechart`](../pg_statechart/README.md) | 7 | — | [Classic OSD Peering & Statechart](#classic-osd-peering--statechart-pg_peering-pg_statechart) |
| [`cephfs_rados_fsync`](../cephfs_rados_fsync/README.md) | — | 9 | [CephFS "RADOS fsync"](#cephfs-rados-fsync-pr-review-cephfs_rados_fsync) |
| [`crimson_seastore_rbm`](../crimson_seastore_rbm/README.md) | 9 | — | [Crimson SeaStore RBM & CBJ](#crimson-seastore-rbm--cbj-crimson_seastore_rbm) |
| [`crimson_osd_pipeline`](../crimson_osd_pipeline/README.md) | 13 *(live-confirmed)* | — | [Crimson OSD Seastar Pipeline](#crimson-osd-seastar-pipeline-crimson_osd_pipeline) |
| [`rados_percolator`](../rados_percolator/README.md) | 6 *(design / CEGAR)* | — | [Multi-RADOS Percolator](#multi-rados-percolator-protocol--osd-integration-rados_percolator) |
| Blinded evaluation controls | 3 | — | [Unpatched `main` C++ Defects from Blinded Controls](#unpatched-main-c-defects-surfaced-in-blinded-controls) |

> Historical already-fixed upstream regressions modeled specifically for replay and regression gating (including the 6 multisite bugs in `rgw_multisite_sync` and 5 peering bugs in `pg_statechart`) are listed separately in [Historical Regressions Modeled for Replay](#historical-regressions-modeled-for-replay).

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

All **9 defects** were witnessed on upstream `ceph/ceph` `main` (`270313dc217`) via paired `Main` vs `Fix` PChecker runs (20,000 PCT-3 schedules each) and anchored to exact C++ lines.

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

Of the **16 initial candidates** surfaced by `crimson_osd_pipeline` on upstream `ceph/ceph` `main` (`270313dc217`), **12 / 16 reproduced live** on a 3-OSD Crimson SeaStore (RBM) cluster (4 with zero modifications to `crimson-osd`, 8 via pure cooperative Seastar SyncPoint scheduling latches using `injectors/octostrange_seastar_sync_point.h`), plus **1 unlisted zero-modification defect** discovered during live CEGAR validation (`PGBackend::stat` whiteout). All **13 live-confirmed defects** are tracked on `tracker.ceph.com` (**11 newly filed** `#84638`–`#84648` and **2 updated** on existing open bugs `#76233` and `#75367`).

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

## Unpatched `main` C++ Defects Surfaced in Blinded Controls

During the 26-case zero-leakage blinded evaluation, reviewing 6 merged 2026 clean-fix control PRs uncovered **3 genuine unpatched C++ defects** still present on `ceph/ceph` `main`:

| Defect Surfaced | Control PR Context | Tracker | PR |
|---|---|---|---|
| MPU completion lock renewal omits `cls_lock` cookie verification and has a Boost.Asio `stop_renewal` use-after-free | Follow-up to MPU lock renewal ([#75375](https://tracker.ceph.com/issues/75375)) | — *(relates [#75375](https://tracker.ceph.com/issues/75375))* | [#67696](https://github.com/ceph/ceph/pull/67696) *(merged)* |
| `guard_reshard` `-ENOENT` retry path omits `try_refresh_bucket_info` | Follow-up to deleted-shard retry ([#74144](https://tracker.ceph.com/issues/74144)) | — *(relates [#74144](https://tracker.ceph.com/issues/74144))* | [#66553](https://github.com/ceph/ceph/pull/66553) *(merged)* |
| Missed `transition_to_cloud` sibling passing `std::optional<uint64_t>(0)` (same noncurrent promotion bug class as `#83201`) | Sibling of failed-restore fix ([#83201](https://tracker.ceph.com/issues/83201)) | — *(relates [#83201](https://tracker.ceph.com/issues/83201))* | [#73916](https://github.com/ceph/ceph/pull/73916) *(merged)* |

---

## Historical Regressions Modeled for Replay

Beyond newly discovered defects, OctoStrange models **41 already-fixed historical upstream regressions** (2013–2026) in [`replay_cases.yaml`](../replay_cases.yaml) to validate routing, expressiveness, and regression gating. Two dedicated subsystems below illustrate these historical cases:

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

See [`replay_cases.yaml`](../replay_cases.yaml) for the complete 53-case replay manifest (36 RGW defects + 5 OSD peering defects + 12 clean-fix controls).
