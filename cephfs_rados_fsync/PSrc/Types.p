// Types, configuration flags, and events for CephFS "RADOS fsync" (PR #70356)

enum tOpKind {
  OP_WRITE_DIRECT,        // O_DIRECT / non-buffered Filer::write_trunc
  OP_WRITE_BUFFERED,      // Buffered ObjectCacher::file_write (adjacent merge)
  OP_WRITE_SPLIT_OVERLAP, // Buffered partial overwrite splitting an existing dirty BH
  OP_SETATTR_FILE,        // _do_setattr (size/mtime under CEPH_CAP_FILE_EXCL)
  OP_SETATTR_AUTH,        // _do_setattr (chmod/chown under CEPH_CAP_AUTH_EXCL)
  OP_BG_CAP_FLUSH,        // Background check_caps -> mark_caps_flushing
  OP_FSYNC,               // Client::_fsync / C_nonblocking_fsync_state
  OP_CONF_CHANGE_RANK1,   // handle_conf_change when only MDS rank 1 session exists
  OP_CONF_SET_RADOS_FSYNC,// runtime handle_conf_change("client_fsync_to_rados", oid != 0)
  OP_MDS_HANDSHAKE,       // multi-MDS session handshake / rolling feature update (oid: 0=rank0, 1=rank1, 2=rank1-upgrade)
  OP_CRASH_AND_RECOVER    // Client crash -> MDS RecoveryQueue -> Filer::probe -> Locker
}

type tCfg = (
  // Toggle PR #70356 bugs (false = PR #70356 as written, true = fixed):
  // 1. Pre-increment in->change_attr BEFORE dispatching RADOS write (fixes off-by-one / concurrent gap)
  preIncrementCattr: bool,
  // 2. ObjectCacher::Object::merge_left() takes max(left->change_attr, right->change_attr)
  ocMergePreservesCattr: bool,
  // 3. ObjectCacher::Object::split() copies change_attr & last_write to right BH
  ocSplitPreservesMeta: bool,
  // 4. OSD write preserves max(mtime) & max(cattr) instead of unconditional setxattr/mtime overwrite
  osdMonotonicCattrMtime: bool,
  // 5. Locker::check_inode_max_size() checks latest->change_attr == new_change_attr before update_size=false
  lockerChecksCattrInUpdate: bool,
  // 6. _do_setattr() sets dirty_setattr=true (or _fsync checks flushing_cap_tids) for AUTH_EXCL/XATTR_EXCL
  dirtySetattrTracksAuthXattr: bool,
  // 7. _fsync() waits on unflushed_setattr_tid even when in->dirty_caps == 0
  fsyncWaitsFlushingWhenClean: bool,
  // 8. handle_conf_change() iterates mds_sessions instead of mds_sessions.at(0)
  confChangeSafeRankLookup: bool,
  // 9. Per-MDS / all-MDS feature intersection instead of single global do_rados_fsync from last handshake
  perMdsFeatureCheck: bool,
  // 10. _fsync() waits on flushing_cap_tids even for pure write caps when !doRadosFsync (or non-RADOS write tid)
  fsyncWaitsFlushingWhenNoRados: bool,
  // 11. Track dirty writes issued with sentCattr==0 across runtime doRadosFsync false->true transitions
  trackNonRadosDirtyWrites: bool,
  // Topology flags:
  mixedMdsCluster: bool,   // rank 0 has CEPHFS_FEATURE_RADOS_FSYNC, rank 1 (inode auth) does NOT
  onlyRank1Session: bool,  // client only holds session to rank 1 (rank 0 absent from mds_sessions)
  initSize: int,           // initial MDS journaled file size
  initMtime: int,          // initial MDS journaled mtime (e.g. future utimensat mtime)
  initCattr: int           // initial inode change_attr (0 for brand-new file in Server.cc:3808)
);

type tReq = (
  kind: tOpKind,
  oid: int,       // target RADOS object (0 or 1) or BH segment (0 or 1)
  endSize: int,   // new EOF size if write/setattr
  opMtime: int,   // client-stamped write/setattr mtime
  newMode: int    // mode value for OP_SETATTR_AUTH
);

type tBh = (
  present: bool,
  dirty: bool,
  endSize: int,
  lastWrite: int,
  cattr: int
);

type tObjState = (
  present: bool,
  size: int,
  mtime: int,
  cattr: int
);

type tDurableSnap = (
  size: int,
  mtime: int,
  cattr: int,
  mode: int
);

// Client <-> RadosOsds events
event eOsdWrite: (reply: machine, rid: int, oid: int, endSize: int, mtime: int, cattr: int);
event eOsdWriteAck: (rid: int, ok: bool);
event eOsdProbe: (reply: machine, maxObj: int, probeCattr: bool);
event eOsdProbeDone: (size: int, mtime: int, cattr: int);

// Client <-> Mds events
event eMdsCapFlush: (reply: machine, tid: int, capsMask: int, size: int, mtime: int, cattr: int, mode: int);
event eMdsCapFlushAck: int;
event eMdsFlushPending;
event eMdsUpgradeRadosFsync;
event eMdsClientCrash: machine;
event eMdsRecovered: tDurableSnap;

// Driver <-> Client events
event eRunOp: (reply: machine, rid: int, req: tReq);
event eOpDone: (rid: int, ok: bool);

// Spec monitor events
event eSpecFsyncCommitted: tDurableSnap;
event eSpecPostCrashRecovered: tDurableSnap;
event eSpecClientCrashBug: string;
