// Types, configuration flags, and events for Crimson OSD pipeline, OBC, replication, and recovery model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/crimson/osd/pg.{h,cc}
// @ceph-anchor src/crimson/osd/replicated_backend.{h,cc}
// @ceph-anchor src/crimson/osd/replicated_recovery_backend.{h,cc}
// @ceph-anchor src/crimson/osd/object_context.{h,cc}
// @ceph-anchor src/crimson/osd/object_context_loader.{h,cc}
// @ceph-anchor src/crimson/osd/pg_backend.cc
// @ceph-anchor src/crimson/osd/osd_operations/{client_request,replicated_request,logmissing_request_reply,pgpct_request,snaptrim_event}.cc

enum tRole {
  ROLE_PRIMARY,
  ROLE_REPLICA,
  ROLE_BACKFILL_TARGET
}

enum tLockMode {
  LOCK_NONE,
  LOCK_READ,
  LOCK_WRITE,
  LOCK_EXCL
}

enum tOsdOpKind {
  OSD_OP_WRITE,          // Regular write to head object
  OSD_OP_CLONE_WRITE,    // Write creating snapshot clone + modifying head
  OSD_OP_APPEND,         // PGBackend::append (moves osd_op.indata in main!)
  OSD_OP_STAT_READ,      // Read/stat (appends to osd_op.outdata)
  OSD_OP_BALANCE_READ,   // Replica read (BALANCE_READS) directed to replica OSD
  OSD_OP_DUP_REQ,        // Duplicate client reqid hitting PG::already_complete -> request_committed
  OSD_OP_ERROR_LOG_WRITE,// Write failing with logged error (PG::submit_error_log -> MOSDPGUpdateLogMissing)
  OSD_OP_ERROR_LOG_PRIMARY,// Primary submit_error_log -> do_transaction -> complete_error_log path (#72342)
  OSD_OP_SNAPTRIM_CLONE, // SnapTrimObjSubEvent mutating head snapset + deleting clone (RWWRITE)
  OSD_OP_CLONE_READ,     // Concurrent client snap read on clone (RWREAD)
  OSD_OP_RECOVERY_OMAP,  // Multi-chunk OMAP recovery (read_omap_for_push_op)
  OSD_OP_RECOVERY_PUSH,  // Multi-chunk push recovery (handle_push + lock_excl_sync)
  OSD_OP_RECOVERY_DEL,   // Recovery/backfill delete (local_recover_delete / handle_backfill_remove)
  OSD_OP_RECOVERY_LEAK,  // Urgent recovery racing with delete (!obc->obs.exists && !has_pushes)
  OSD_OP_CLONE_OVERLAP,  // commit_clone_overlap_plan calling try_lock_cached_obc_for_read
  OSD_OP_INTERVAL_CHANGE,// Same-primary peering interval change (requeue + epoch bump)
  OSD_OP_PRIMARY_FAILOVER,// Primary crash -> promote replica/backfill target and verify durability
  OSD_OP_BACKFILL_INIT,  // Initialize backfill target with outdated oid 0 (val=0: 1 chunk; val=1: 2 chunks)
  OSD_OP_BACKFILL_START, // Trigger BackfillState FSM on backfill target
  OSD_OP_BACKFILL_DELETE,// Client DELETE racing with BackfillState::Enqueuing::update_on_peers
  OSD_OP_BACKFILL_RECREATE,// Client CREATE/WRITE queued behind DELETE before recover_object acquires RWREAD
  OSD_OP_BACKFILL_VERIFY, // Verify replica disk consistency & recovery state after backfill completes
  OSD_OP_SCRUB_CHUNK,     // ScrubReserveRange + PGScrubber::await_update + ScrubScan on primary/replica
  OSD_OP_SCRUB_DIGEST     // ScrubDigestUpdate::run taking RWWRITE on head/clone (scrub_events.cc:482)
}

// Configuration toggles: false = upstream Ceph main @ 270313dc217, true = fixed
type tOsdCfg = (
  // OSD BUG-1: pg.cc:1557-1568,1656-1662 (empty repop + clone update_snap_map before !txn.empty())
  fixEmptyRepopSnapmap: bool,

  // OSD BUG-2: client_request.cc:251-287,483 + pg.cc:1561-1587,1644-1647 (replica read vs clear_repop_obc)
  fixReplicaReadObcRace: bool,

  // OSD BUG-3: object_context_loader.cc:76-78,136-159 (load_and_lock_clone hardcodes RWREAD)
  fixCloneLockType: bool,

  // OSD BUG-4a: pg.h:867-883 + replicated_backend.cc:235,292 (out-of-order complete_write advances pg_committed_to)
  fixCommittedToWatermark: bool,

  // OSD BUG-4b: replicated_backend.cc:315-343 (request_committed OOB iterator dereference)
  fixRequestCommittedBounds: bool,

  // OSD BUG-5: replicated_recovery_backend.cc:764-837 (read_omap_for_push_op infinite loop + empty key loss)
  fixOmapRecoveryCursor: bool,

  // OSD BUG-7: pg_backend.cc:1009 + client_request.cc:24-42 (requeue destroys APPEND indata & duplicates outdata)
  fixRequeueAppendAndOutdata: bool,

  // OSD BUG-9 & BUG-10: object_context_loader.h:280-292 + replicated_recovery_backend.cc:1006,1203 + recovery_backend.cc:211-230
  fixUnloadedAndPushLockExcl: bool,

  // OSD BUG-11: replicated_recovery_backend.cc:57-80,129-131 (recovering map leaks -> permanent client hang)
  fixRecoveringMapLeaks: bool,

  // OSD BUG-12 & BUG-13: logmissing_request_reply.cc:59-77 + pgpct_request.cc:54-73 + pg.cc:1589-1595
  fixStaleEpochAndLcod: bool,

  // Historical #72342 (b44c41f0 / fix PR #70648 50dedec41e): submit_error_log / complete_error_log
  fixErrorLogInterruptible: bool,
  fixErrorLogSubmitCaptures: bool,

  // Historical #70501 (360e6503 / fix PR #67925 011f9d6c9c): BackfillState::enqueue_standalone_delete missing maybe_flush()
  fixStandaloneDeleteFlush: bool,
  fixRecoverObjectEnoent: bool,

  // Topology: replica is a backfill target (receives empty repop on clone write)
  replicaIsBackfillTarget: bool
);

type tOsdReq = (
  kind: tOsdOpKind,
  oid: int,         // 0 = head 0, 1 = clone of head 0, 2 = head 1
  val: int,         // write/append payload value
  reqId: int,       // client osd_reqid_t for duplicate detection
  targetShard: int  // 0 = primary, 1 = replica
);

// On-disk object state in SeaStore
type tDiskObj = (
  present: bool,
  version: int,
  val: int,
  omapEmptyKey: bool,   // OMAP key "" present
  omapKeyCount: int     // number of normal OMAP keys (0..3)
);

// Cached ObjectContext in obc_registry
type tObc = (
  inCache: bool,
  loadingStarted: bool,
  fullyLoaded: bool,
  invalidated: bool,
  readers: int,
  writers: int,
  excl: bool,
  mutating: bool,       // actively mutating obs/snapset/attr_cache or deleting
  version: int,
  val: int,
  present: bool,
  snapCount: int
);

// Events between Cluster/OSD nodes and Driver
event eOsdRunOp: (reply: machine, opId: int, req: tOsdReq);
event eOsdOpDone: (opId: int, ok: bool, rval: int, version: int, val: int, outCount: int);

// Internal asynchronous network / SeaStore / timer events inside CrimsonCluster
event eNetRepOp: (
  epoch: int,
  tid: int,
  oid: int,
  cloneOid: int,
  hasClone: bool,
  atVersion: int,
  val: int,
  sendOp: bool,
  isDelete: bool,
  pgCommittedTo: int
);
event eNetRepOpReply: (
  epoch: int,
  tid: int,
  fromShard: int,
  atVersion: int,
  lcod: int
);
event eNetUpdateLogMissing: (
  epoch: int,
  tid: int,
  oid: int,
  atVersion: int
);
event eNetUpdateLogMissingReply: (
  epoch: int,
  tid: int,
  fromShard: int
);
event eNetPct: (
  epoch: int,
  pgCommittedTo: int
);
event eStoreCommit: (
  shard: int,
  commitId: int
);
event eAsyncResume: int; // generic Seastar continuation yield (fiberId)

// BackfillState / PGRecovery async events (#70501)
event eBackfillObjectPushed: int;
event eNetBackfillRemove: (epoch: int, oid: int);
event eNetBackfillPush: (epoch: int, oid: int, version: int, val: int);
event eNetBackfillPushReply: (epoch: int, oid: int);
event eNetBackfillFinish: int;
event eNetBackfillFinishAck: int;
event eBackfillRecoverObj: int;

// Safety monitor events
event eOsdSpecAbort: string;
event eOsdSpecDataLoss: string;
event eOsdSpecLockViolation: string;
event eOsdSpecWatermarkViolation: string;
event eOsdSpecRecoveryViolation: string;
event eOsdSpecReplyViolation: string;
event eOsdSpecObcStale: string;
