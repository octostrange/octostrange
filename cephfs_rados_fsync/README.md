# `cephfs_rados_fsync` — Formal P Model for CephFS "RADOS fsync" (PR #70356)

Models CephFS `Client`, `ObjectCacher`, `Filer`, `MDS Locker`, `RecoveryQueue`, and `RADOS OSDs` for [ceph/ceph#70356](https://github.com/ceph/ceph/pull/70356) (*"RADOS fsync", an fsync which does not require MDS participation*).

## Properties Checked (`PSpec/Specs.p`)

- **`CattrDurableAndMonotonic`**: After `fsync()` returns `0`, `change_attr` (`stx_version`) recovered by MDS `RecoveryQueue` / `Filer::probe()` after a client crash must never regress below what `statx()` exposed to applications / NFS clients (preventing NFS stale-cache collisions).
- **`MtimeAndSizeDurable`**: Durable file `size` and `mtime` recovered after `fsync()` + crash never regress below the synced snapshot.
- **`AuthMetadataDurable`**: `chmod`/`chown` (`CEPH_CAP_AUTH_EXCL`) metadata committed prior to `fsync()` must survive client crash.
- **`NoClientCrash`**: Runtime configuration changes (`client_fsync_to_rados`) must never abort on multi-MDS session maps.

## 9 Defects Surfaced in PR #70356 (Paired `Pr70356` vs `Fix` Scenarios)

| # | Test Pair | Code Site in PR #70356 | Defect |
|---|---|---|---|
| 1 | `tcRfOffByOnePr70356` / `Fix` | `Client.cc:12771,12786` vs `_write_success` | Writes pass pre-write `in->change_attr` (0 on brand-new files, `C` instead of `C+1`) to RADOS, then bump `in->change_attr++` afterwards -> crash recovery rolls back `change_attr` by `>=1` (and by `K` for `K` concurrent writes). |
| 2 | `tcRfOcMergePr70356` / `Fix` | `ObjectCacher.cc:177` (`merge_left`) | `Object::merge_left()` merges `last_write` but drops `right->change_attr`, losing the newer `change_attr` on adjacent buffered writes. |
| 3 | `tcRfOcSplitPr70356` / `Fix` | `ObjectCacher.cc:115` (`split`) | `Object::split()` creates `right` without copying `left->change_attr` or `left->last_write` (epoch `0`), regressing OSD `mtime`/`cattr` if `right` flushes after `left`. |
| 4 | `tcRfOooWritePr70356` / `Fix` | `ObjecterWriteback.h:674`, `Filer.cc:980` | Unconditional `setxattr("cattr")` + OSD `mtime` lets out-of-order concurrent writes from a single `FwFx` client (e.g., Ganesha worker threads) overwrite OSD `mtime`/`cattr` backwards. |
| 5 | `tcRfLockerCattrPr70356` / `Fix` | `Locker.cc:3106` (`check_inode_max_size`) | `if (latest->size == new_size && latest->mtime == new_mtime) update_size = false;` omits `latest->change_attr == new_change_attr`, dropping `change_attr` recovery on same-size/same-tick overwrites. |
| 6 | `tcRfAuthFlushPr70356` / `Fix` | `Client.cc:8869,8905,13456` | `_do_setattr()` omits `dirty_setattr = true` on `AUTH_EXCL`/`XATTR_EXCL`; if background `check_caps()` moves `chmod`/`chown` to `flushing_cap_tids` before `write()+fsync()`, `unflushed_setattr_tid (0) < flushing_cap_tids.begin()->first` skips waiting and loses `chmod`/`chown` on crash. |
| 7 | `tcRfCleanFlushPr70356` / `Fix` | `Client.cc:13456` (`_fsync`) | If background `check_caps()` moved `dirty_setattr` into `flushing_cap_tids` leaving `dirty_caps == 0`, `_fsync()` skips `wait_sync_caps` completely and returns `0` before the setattr commits. |
| 8 | `tcRfConfCrashPr70356` / `Fix` | `Client.cc:19184` (`handle_conf_change`) | `mds_sessions.at(0)` throws `std::out_of_range` when rank 0 is absent from `mds_sessions`. |
| 9 | `tcRfMixedMdsPr70356` / `Fix` | `Client.cc:2696` (`reinit_mds_features`) | Single global `do_rados_fsync` overwritten by last MDS handshake enables RADOS fsync for inodes hosted on an older MDS rank lacking `CEPHFS_FEATURE_RADOS_FSYNC`. |
