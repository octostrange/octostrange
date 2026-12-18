// Faithful concurrent P 3.1.0 model of Ceph librbd + cls_rbd
// Layering, Clones (v1 & v2), Snapshots, Flatten, Copy-up, ObjectMap & Fast-Diff,
// Resize/Trim, Trash, Remove/Mirroring, and DeepCopy.
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// Architecture:
//   - Multi-image RADOS storage:
//       * RadosHeader (per-image header, features, parent_md, snaps, snap_limit, cls_rbd ops)
//       * RadosObjectMap (HEAD & snap object maps with NONEXISTENT/EXISTS/PENDING/EXISTS_CLEAN + invalid flags)
//       * RadosDataStore (per-object SnapSet with real snapc CoW semantics, copyup, create_excl, assert_exists, remove, selfmanaged_snap_rollback)
//       * RadosPoolMeta (RBD_DIRECTORY, rbd_id, v1 old_header, RBD_CHILDREN v1, RBD_TRASH, RBD_MIRRORING, selfmanaged snap pool)
//   - Client state & async op pipelines:
//       * ImageCtx (snaps list with push_back vs descending sort, snapc, data_ctx.snapc, parent_md, parentOpened,
//                   heap-tracked ObjectMap instances, copyup_list, Operations::m_in_flight_ops,
//                   WriteBlockImageDispatch, FlushTracker)
//       * Concurrent RbdWorker state machines scheduled step-by-step by PChecker PCT-3 / chaos strategies.

// ============================================================================
// Storage & Client Record Types
// ============================================================================

type tParentSpec = (
  poolId: int,           // -1 = none
  imgId: int,            // -1 = none
  snapId: int,           // -1 = none
  overlap: int,          // overlap in objects (0..3)
  hasHeadOverlap: bool   // true if HEAD still carries parent link (normalized cls_rbd_parent)
);

type tDiskSnap = (
  snapId: int,
  name: int,
  nsType: tSnapNsType,
  size: int,
  prot: tProtStatus,
  parent: tParentSpec,
  childCount: int,
  children: set[int],
  objMapInvalid: bool,
  fastDiffInvalid: bool
);

type tRadosHeader = (
  present: bool,
  imgId: int,
  poolId: int,
  name: int,
  oldFormat: bool,
  size: int,
  featLayering: bool,
  featObjectMap: bool,
  featFastDiff: bool,
  featDeepFlatten: bool,
  featExclusiveLock: bool,
  featCloneChild: bool,
  featSnapTrash: bool,
  featEncrypted: bool,
  featMirroring: bool,
  snapSeq: int,
  snapLimit: int,        // -1 = unlimited, 0 = limit 0, >0 = limit N
  parent: tParentSpec,
  snaps: map[int, tDiskSnap],
  headObjMapInvalid: bool,
  headFastDiffInvalid: bool
);

type tObjMapObj = (
  present: bool,
  states: seq[tObjMapState]
);

type tRadosClone = (
  cloneSnapId: int,
  present: bool,
  payload: int              // -1 = explicit whiteout (size 0), 0 = zeros, >0 = version
);

type tRadosObj = (
  headExists: bool,
  headData: int,         // -1 = explicit whiteout, 0 = zeros, >0 = version
  headCryptoCorrupt: bool,
  snapsetSeq: int,
  clones: seq[tRadosClone]
);

type tTrashEntry = (
  imgId: int,
  name: int,
  tState: tTrashState
);

type tPoolMeta = (
  poolId: int,
  rbdDirectory: map[int, int],       // name -> imgId
  rbdIdObjs: map[int, int],          // name -> imgId
  v1Headers: map[int, int],          // name -> imgId (old_header_name)
  rbdChildrenV1: map[int, set[int]], // (parentImgId*1000 + parentSnapId) -> set[childImgId]
  rbdTrash: map[int, tTrashEntry],   // imgId -> trash entry
  rbdMirroring: map[int, bool]       // imgId -> mirroring enabled
);

type tMemObjMap = (
  ptrId: int,
  imgId: int,
  alive: bool,
  refCount: int,
  inFlightUpdates: int,
  states: seq[tObjMapState]
);

type tCopyupState = (
  cid: int,
  imgId: int,
  objNo: int,
  ownerWid: int,
  appendPermitted: bool,
  isCoR: bool,
  isFlatten: bool,
  deepFlatten: bool,
  parentData: int,
  parentExists: bool,
  pendingOmUpdates: int,
  snapIds: seq[int],
  pendingWriters: seq[int],
  restartWriters: seq[int],
  done: bool,
  rc: tRbdErr
);

type tClientSnapInfo = (
  snapId: int,
  name: int,
  nsType: tSnapNsType,
  size: int,
  prot: tProtStatus,
  parent: tParentSpec,
  objMapInvalid: bool,
  fastDiffInvalid: bool
);

type tImageCtx = (
  imgId: int,
  poolId: int,
  open: bool,
  size: int,
  featLayering: bool,
  featObjectMap: bool,
  featFastDiff: bool,
  featDeepFlatten: bool,
  featExclusiveLock: bool,
  featCloneChild: bool,
  featEncrypted: bool,
  featMirroring: bool,
  snaps: seq[int],
  snapInfo: map[int, tClientSnapInfo],
  snapcSeq: int,
  snapcSnaps: seq[int],
  dataCtxSnapcSeq: int,
  dataCtxSnapcSnaps: seq[int],
  parentMd: tParentSpec,
  parentOpened: bool,
  headObjMapInvalid: bool,
  headFastDiffInvalid: bool,
  objMapPtrId: int,
  copyupList: map[int, int],
  // Operations serialization
  inFlightOps: set[tOpEnum],
  queuedOpWids: map[tOpEnum, seq[int]],
  metaOpHolder: int,
  metaOpWaiters: seq[int],
  // WriteBlockImageDispatch
  writeBlockers: int,
  inFlightWrites: int,
  inFlightCopyups: int,
  blockedWriteWaiters: seq[int],
  writeBlockerWaiters: seq[int],
  // FlushTracker
  flushNextTid: int,
  flushWrapMod: int,
  flushInFlight: set[int],
  flushWaiters: map[int, seq[int]]
);

enum tWorkerKind {
  WK_CREATE_IMAGE,
  WK_WRITE,
  WK_DISCARD,
  WK_COR_READ,
  WK_COPYUP,
  WK_OBJMAP_UPDATE,
  WK_SNAP_CREATE,
  WK_SNAP_REMOVE,
  WK_SNAP_ROLLBACK,
  WK_SNAP_PROTECT,
  WK_SNAP_UNPROTECT,
  WK_SNAP_TRASH_ADD,
  WK_SNAP_RENAME,
  WK_SET_SNAP_LIMIT,
  WK_CLONE,
  WK_FLATTEN,
  WK_RESIZE_SHRINK,
  WK_RESIZE_GROW,
  WK_REOPEN,
  WK_DIFF_ITERATE,
  WK_REMOVE_IMAGE,
  WK_TRASH_MOVE,
  WK_TRASH_RESTORE,
  WK_TRASH_PURGE,
  WK_DEEP_COPY,
  WK_FLUSH_WRAP,
  WK_VERIFY_ALL,
  WK_CHECK_OBJ_MAY_NOT_EXIST
}

type tWorkerState = (
  wid: int,
  actor: machine,
  kind: tWorkerKind,
  step: int,
  imgId: int,
  poolId: int,
  objNo: int,
  val: int,
  aux: int,
  flagA: bool,
  flagB: bool,
  flagC: bool,
  // Working locals persisted across async steps
  snapId: int,
  nextSnapId: int,
  sizeSnap: int,
  parentSnap: tParentSpec,
  opEnum: tOpEnum,
  holdsOp: bool,
  holdsMetaOp: bool,
  writesBlocked: bool,
  childAttached: bool,
  trashedSnap: bool,
  objMayExist: bool,
  copyupId: int,
  memOmPtrId: int,
  oldMemOmPtrId: int,
  savedRc: tRbdErr,
  savedBool: bool,
  savedInt: int,
  savedInt2: int,
  savedSeq: seq[int],
  savedOmStates: seq[tObjMapState],
  savedDiffStates: seq[tDiffState],
  savedTruth: seq[int],
  savedFlags: bool,
  savedFastDiffInv: bool
);

// ============================================================================
// Lightweight Concurrent Worker Machine (scheduled by PChecker)
// ============================================================================

machine RbdWorker {
  var cluster: RbdCluster;
  var wid: int;

  start state Running {
    entry (p: (cluster: RbdCluster, wid: int)) {
      cluster = p.cluster;
      wid = p.wid;
      send cluster, eRbdWorkerStep, wid;
    }

    on eRbdWorkerContinue do {
      send cluster, eRbdWorkerStep, wid;
    }

    on eRbdWorkerStop do {
      goto Done;
    }
  }

  state Done {
    ignore eRbdWorkerContinue, eRbdWorkerStop;
  }
}

// ============================================================================
// Main Multi-Image RADOS + librbd Cluster Machine
// ============================================================================

machine RbdCluster {
  var cfg: tRbdCfg;

  // Phase orchestration
  var driverReply: machine;
  var phaseActive: bool;
  var checkQuiescent: bool;
  var activeWorkers: int;
  var runnableWorkers: int;
  var nextWid: int;
  var workers: map[int, tWorkerState];

  // Global ID generators
  var nextSnapIdGen: int;
  var nextMemOmPtrId: int;
  var nextCopyupId: int;

  // Multi-image RADOS storage
  var headers: map[int, tRadosHeader];
  var diskObjMaps: map[int, map[int, tObjMapObj]]; // imgId -> snapId (0=HEAD) -> objMap
  var dataObjs: map[int, map[int, tRadosObj]];     // imgId -> objNo -> RadosObj
  var pools: map[int, tPoolMeta];                  // poolId (1..2) -> PoolMeta
  var allocatedSnaps: map[int, int];               // selfmanaged snapId -> imgId

  // Client state
  var clients: map[int, tImageCtx];
  var memObjMaps: map[int, tMemObjMap];
  var copyups: map[int, tCopyupState];

  // Ground-truth logical content oracle
  var truthHead: map[int, seq[int]];               // imgId -> [obj0, obj1, ...]
  var truthSnaps: map[int, map[int, seq[int]]];    // imgId -> snapId -> [obj0, ...]
  var removedWithSnaps: bool;

  // --------------------------------------------------------------------------
  // Basic Utility Helpers
  // --------------------------------------------------------------------------

  fun NoParent(): tParentSpec {
    return (poolId = -1, imgId = -1, snapId = -1, overlap = 0, hasHeadOverlap = false);
  }

  fun SameParent(a: tParentSpec, b: tParentSpec): bool {
    return a.poolId == b.poolId && a.imgId == b.imgId && a.snapId == b.snapId;
  }

  fun ParentChildKey(pImg: int, pSnap: int): int {
    return pImg * 1000 + pSnap;
  }

  fun MakeEmptyObjMap(sz: int): seq[tObjMapState] {
    var s: seq[tObjMapState];
    var i: int;
    i = 0;
    while (i < sz) {
      s += (sizeof(s), OM_NONEXISTENT);
      i = i + 1;
    }
    return s;
  }

  fun MakeZeroTruth(sz: int): seq[int] {
    var s: seq[int];
    var i: int;
    i = 0;
    while (i < sz) {
      s += (sizeof(s), 0);
      i = i + 1;
    }
    return s;
  }

  fun DefaultRadosObj(): tRadosObj {
    var emptyClones: seq[tRadosClone];
    return (
      headExists = false,
      headData = 0,
      headCryptoCorrupt = false,
      snapsetSeq = 0,
      clones = emptyClones
    );
  }

  fun DefaultWorker(wid: int, actor: machine, kind: tWorkerKind): tWorkerState {
    var emptySeq: seq[int];
    var emptyOm: seq[tObjMapState];
    var emptyDiff: seq[tDiffState];
    return (
      wid = wid,
      actor = actor,
      kind = kind,
      step = 0,
      imgId = 1,
      poolId = 1,
      objNo = 0,
      val = 0,
      aux = 0,
      flagA = false,
      flagB = false,
      flagC = false,
      snapId = 0,
      nextSnapId = 0,
      sizeSnap = 0,
      parentSnap = NoParent(),
      opEnum = OP_NONE,
      holdsOp = false,
      holdsMetaOp = false,
      writesBlocked = false,
      childAttached = false,
      trashedSnap = false,
      objMayExist = false,
      copyupId = 0,
      memOmPtrId = -1,
      oldMemOmPtrId = -1,
      savedRc = RBD_OK,
      savedBool = false,
      savedInt = 0,
      savedInt2 = 0,
      savedSeq = emptySeq,
      savedOmStates = emptyOm,
      savedDiffStates = emptyDiff,
      savedTruth = emptySeq,
      savedFlags = false,
      savedFastDiffInv = false
    );
  }

  fun SpawnWorker(w: tWorkerState): int {
    var wid: int;
    var act: RbdWorker;
    nextWid = nextWid + 1;
    wid = nextWid;
    w.wid = wid;
    activeWorkers = activeWorkers + 1;
    runnableWorkers = runnableWorkers + 1;
    act = new RbdWorker((cluster = this, wid = wid));
    w.actor = act;
    workers[wid] = w;
    return wid;
  }

  fun ContinueWorker(wid: int) {
    if (wid in workers) {
      send workers[wid].actor, eRbdWorkerContinue;
    }
  }

  fun BlockWorker(wid: int) {
    runnableWorkers = runnableWorkers - 1;
  }

  fun WakeWorker(wid: int) {
    if (!(wid in workers)) {
      return;
    }
    runnableWorkers = runnableWorkers + 1;
    send workers[wid].actor, eRbdWorkerContinue;
  }

  fun FinishWorker(wid: int) {
    var w: tWorkerState;
    if (!(wid in workers)) {
      return;
    }
    w = workers[wid];
    if (w.holdsOp) {
      ReleaseOpSlot(w.imgId, w.opEnum, wid);
      w = workers[wid];
    }
    if (w.holdsMetaOp) {
      ReleaseMetaOpSlot(w.imgId, wid);
      w = workers[wid];
    }
    send w.actor, eRbdWorkerStop;
    workers -= (wid);
    runnableWorkers = runnableWorkers - 1;
    activeWorkers = activeWorkers - 1;
  }

  fun CheckPhaseEnd() {
    if (!phaseActive) {
      return;
    }
    if (activeWorkers == 0) {
      phaseActive = false;
      CheckGlobalInvariants(checkQuiescent);
      send driverReply, eRbdPhaseDone;
      return;
    }
    if (runnableWorkers == 0) {
      ReportDeadlock();
    }
  }

  fun ReportDeadlock() {
    var imgId: int;
    var ic: tImageCtx;
    foreach (imgId in keys(clients)) {
      ic = clients[imgId];
      if (ic.writeBlockers > 0 && sizeof(ic.blockedWriteWaiters) > 0) {
        announce eRbdSpecLiveness, format("write_block_hang: permanent deadlock on img {0} (writeBlockers={1}, blockedWrites={2})",
          imgId, ic.writeBlockers, sizeof(ic.blockedWriteWaiters));
        return;
      }
      if (sizeof(ic.flushWaiters) > 0) {
        announce eRbdSpecLiveness, format("write_block_hang: FlushTracker 32-bit tid wraparound deadlock on img {0}", imgId);
        return;
      }
    }
    announce eRbdSpecLiveness, format("deadlock: {0} active workers stuck with 0 runnable", activeWorkers);
  }

  fun InitPools() {
    var p: int;
    var emptyDir: map[int, int];
    var emptyId: map[int, int];
    var emptyV1: map[int, int];
    var emptyCh: map[int, set[int]];
    var emptyTr: map[int, tTrashEntry];
    var emptyMir: map[int, bool];
    p = 1;
    while (p <= 2) {
      pools[p] = (
        poolId = p,
        rbdDirectory = emptyDir,
        rbdIdObjs = emptyId,
        v1Headers = emptyV1,
        rbdChildrenV1 = emptyCh,
        rbdTrash = emptyTr,
        rbdMirroring = emptyMir
      );
      p = p + 1;
    }
  }

  // --------------------------------------------------------------------------
  // Operations Serialization (Operations::m_in_flight_ops)
  // --------------------------------------------------------------------------

  // @ceph-anchor src/librbd/Operations.cc:start_op
  fun AcquireOpSlot(imgId: int, op: tOpEnum, wid: int): bool {
    var ic: tImageCtx;
    var w: tWorkerState;
    var q: seq[int];
    if (wid in workers && workers[wid].holdsOp) {
      return true;
    }
    if (!(imgId in clients)) {
      return true;
    }
    ic = clients[imgId];
    if (op in ic.inFlightOps) {
      if (op in ic.queuedOpWids) {
        q = ic.queuedOpWids[op];
      }
      q += (sizeof(q), wid);
      ic.queuedOpWids[op] = q;
      clients[imgId] = ic;
      BlockWorker(wid);
      return false;
    }
    ic.inFlightOps += (op);
    clients[imgId] = ic;
    w = workers[wid];
    w.opEnum = op;
    w.holdsOp = true;
    workers[wid] = w;
    return true;
  }

  // @ceph-anchor src/librbd/Operations.cc:finish_op
  fun ReleaseOpSlot(imgId: int, op: tOpEnum, wid: int) {
    var ic: tImageCtx;
    var w: tWorkerState;
    var q: seq[int];
    var nextW: int;
    if (wid in workers) {
      w = workers[wid];
      w.holdsOp = false;
      workers[wid] = w;
    }
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    if (op in ic.queuedOpWids && sizeof(ic.queuedOpWids[op]) > 0) {
      q = ic.queuedOpWids[op];
      nextW = q[0];
      q -= (0);
      ic.queuedOpWids[op] = q;
      clients[imgId] = ic;
      if (nextW in workers) {
        w = workers[nextW];
        w.opEnum = op;
        w.holdsOp = true;
        workers[nextW] = w;
        WakeWorker(nextW);
      }
      return;
    }
    if (op in ic.inFlightOps) {
      ic.inFlightOps -= (op);
    }
    clients[imgId] = ic;
  }

  // Cross-operation metadata serialization (enabled by fixSnapRmVsCreate / fixFlattenVsSnap)
  fun AcquireMetaOpSlot(imgId: int, wid: int): bool {
    var ic: tImageCtx;
    var w: tWorkerState;
    if (wid in workers && workers[wid].holdsMetaOp) {
      return true;
    }
    if (!(imgId in clients)) {
      return true;
    }
    ic = clients[imgId];
    if (ic.metaOpHolder != -1 && ic.metaOpHolder != wid) {
      ic.metaOpWaiters += (sizeof(ic.metaOpWaiters), wid);
      clients[imgId] = ic;
      BlockWorker(wid);
      return false;
    }
    ic.metaOpHolder = wid;
    clients[imgId] = ic;
    w = workers[wid];
    w.holdsMetaOp = true;
    workers[wid] = w;
    return true;
  }

  fun ReleaseMetaOpSlot(imgId: int, wid: int) {
    var ic: tImageCtx;
    var w: tWorkerState;
    var nextW: int;
    if (wid in workers) {
      w = workers[wid];
      w.holdsMetaOp = false;
      workers[wid] = w;
    }
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    if (ic.metaOpHolder != wid) {
      return;
    }
    if (sizeof(ic.metaOpWaiters) > 0) {
      nextW = ic.metaOpWaiters[0];
      ic.metaOpWaiters -= (0);
      ic.metaOpHolder = nextW;
      clients[imgId] = ic;
      if (nextW in workers) {
        w = workers[nextW];
        w.holdsMetaOp = true;
        workers[nextW] = w;
        WakeWorker(nextW);
      }
      return;
    }
    ic.metaOpHolder = -1;
    clients[imgId] = ic;
  }

  // --------------------------------------------------------------------------
  // WriteBlockImageDispatch & FlushTracker
  // --------------------------------------------------------------------------

  // @ceph-anchor src/librbd/io/WriteBlockImageDispatch.cc:block_writes
  fun WriteBlockStart(imgId: int, wid: int, blockCopyups: bool): bool {
    var ic: tImageCtx;
    if (!(imgId in clients)) {
      return true;
    }
    ic = clients[imgId];
    ic.writeBlockers = ic.writeBlockers + 1;
    if (sizeof(ic.writeBlockerWaiters) > 0 || ic.inFlightWrites > 0 ||
        (blockCopyups && ic.inFlightCopyups > 0)) {
      ic.writeBlockerWaiters += (sizeof(ic.writeBlockerWaiters), wid);
      clients[imgId] = ic;
      BlockWorker(wid);
      return false;
    }
    clients[imgId] = ic;
    return true;
  }

  // @ceph-anchor src/librbd/io/WriteBlockImageDispatch.cc:unblock_writes
  fun WriteBlockUnblock(imgId: int) {
    var ic: tImageCtx;
    var waiters: seq[int];
    var i: int;
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    if (ic.writeBlockers <= 0) {
      return;
    }
    ic.writeBlockers = ic.writeBlockers - 1;
    if (ic.writeBlockers == 0) {
      waiters = ic.blockedWriteWaiters;
      ic.blockedWriteWaiters = default(seq[int]);
    }
    clients[imgId] = ic;
    i = 0;
    while (i < sizeof(waiters)) {
      WakeWorker(waiters[i]);
      i = i + 1;
    }
  }

  fun WriteBlockTryEnterIo(imgId: int, wid: int): bool {
    var ic: tImageCtx;
    if (!(imgId in clients)) {
      return true;
    }
    ic = clients[imgId];
    if (ic.writeBlockers > 0 || sizeof(ic.blockedWriteWaiters) > 0) {
      ic.blockedWriteWaiters += (sizeof(ic.blockedWriteWaiters), wid);
      clients[imgId] = ic;
      BlockWorker(wid);
      return false;
    }
    ic.inFlightWrites = ic.inFlightWrites + 1;
    clients[imgId] = ic;
    return true;
  }

  // @ceph-anchor src/librbd/io/WriteBlockImageDispatch.cc:handle_blocked_writes
  fun WriteBlockFinishIo(imgId: int, injectFlushErr: bool) {
    var ic: tImageCtx;
    var waiters: seq[int];
    var i: int;
    var w: tWorkerState;
    var needCopyupWait: bool;
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    if (ic.inFlightWrites > 0) {
      ic.inFlightWrites = ic.inFlightWrites - 1;
    }
    needCopyupWait = (cfg.fixCorObjMapUaf || cfg.fixFlattenVsSnap) && ic.inFlightCopyups > 0;
    if (ic.writeBlockers > 0 && ic.inFlightWrites == 0 && !needCopyupWait &&
        sizeof(ic.writeBlockerWaiters) > 0) {
      waiters = ic.writeBlockerWaiters;
      ic.writeBlockerWaiters = default(seq[int]);
      clients[imgId] = ic;
      i = 0;
      while (i < sizeof(waiters)) {
        if (waiters[i] in workers) {
          w = workers[waiters[i]];
          if (injectFlushErr) {
            if (!cfg.fixWriteBlockHang) {
              announce eRbdSpecSafety, format("write_block_hang: handle_blocked_writes swallowed flush error -EIO on img {0}", imgId);
              w.savedRc = RBD_OK;
            } else {
              w.savedRc = RBD_EIO;
            }
          } else {
            w.savedRc = RBD_OK;
          }
          workers[waiters[i]] = w;
          WakeWorker(waiters[i]);
        }
        i = i + 1;
      }
      return;
    }
    clients[imgId] = ic;
  }

  fun NotifyCopyupDrained(imgId: int) {
    var ic: tImageCtx;
    var waiters: seq[int];
    var i: int;
    var w: tWorkerState;
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    if (ic.inFlightCopyups > 0) {
      ic.inFlightCopyups = ic.inFlightCopyups - 1;
    }
    if (ic.writeBlockers > 0 && ic.inFlightWrites == 0 && ic.inFlightCopyups == 0 &&
        sizeof(ic.writeBlockerWaiters) > 0) {
      waiters = ic.writeBlockerWaiters;
      ic.writeBlockerWaiters = default(seq[int]);
      clients[imgId] = ic;
      i = 0;
      while (i < sizeof(waiters)) {
        if (waiters[i] in workers) {
          w = workers[waiters[i]];
          w.savedRc = RBD_OK;
          workers[waiters[i]] = w;
          WakeWorker(waiters[i]);
        }
        i = i + 1;
      }
      return;
    }
    clients[imgId] = ic;
  }

  // @ceph-anchor src/librbd/io/FlushTracker.h:m_next_flush_tid
  // @ceph-anchor src/librbd/io/FlushTracker.cc:start_io
  fun FlushTrackerStartIo(imgId: int): int {
    var ic: tImageCtx;
    var ftid: int;
    ic = clients[imgId];
    ic.flushNextTid = ic.flushNextTid + 1;
    if (!cfg.fixWriteBlockHang && ic.flushWrapMod > 0) {
      ic.flushNextTid = ic.flushNextTid % ic.flushWrapMod;
    }
    ftid = ic.flushNextTid;
    if (ftid in ic.flushInFlight) {
      announce eRbdSpecLiveness, format("write_block_hang: FlushTracker 32-bit tid wraparound collision on tid {0}", ftid);
    }
    ic.flushInFlight += (ftid);
    clients[imgId] = ic;
    return ftid;
  }

  // @ceph-anchor src/librbd/io/FlushTracker.cc:flush
  fun FlushTrackerFlush(imgId: int, wid: int): bool {
    var ic: tImageCtx;
    var maxTid: int;
    var t: int;
    var q: seq[int];
    ic = clients[imgId];
    if (sizeof(ic.flushInFlight) == 0) {
      return true;
    }
    maxTid = -1;
    foreach (t in ic.flushInFlight) {
      if (t > maxTid) {
        maxTid = t;
      }
    }
    if (maxTid in ic.flushWaiters) {
      q = ic.flushWaiters[maxTid];
    }
    q += (sizeof(q), wid);
    ic.flushWaiters[maxTid] = q;
    clients[imgId] = ic;
    BlockWorker(wid);
    return false;
  }

  // @ceph-anchor src/librbd/io/FlushTracker.cc:finish_io
  fun FlushTrackerFinishIo(imgId: int, ftid: int) {
    var ic: tImageCtx;
    var oldest: int;
    var t: int;
    var wakeList: seq[int];
    var doneKeys: seq[int];
    var k: int;
    var q: seq[int];
    var i: int;
    ic = clients[imgId];
    if (ftid in ic.flushInFlight) {
      ic.flushInFlight -= (ftid);
    }
    if (sizeof(ic.flushInFlight) == 0) {
      oldest = 99999999;
    } else {
      oldest = 99999999;
      foreach (t in ic.flushInFlight) {
        if (t < oldest) {
          oldest = t;
        }
      }
    }
    foreach (k in keys(ic.flushWaiters)) {
      if (k < oldest) {
        doneKeys += (sizeof(doneKeys), k);
      }
    }
    i = 0;
    while (i < sizeof(doneKeys)) {
      k = doneKeys[i];
      q = ic.flushWaiters[k];
      ic.flushWaiters -= (k);
      t = 0;
      while (t < sizeof(q)) {
        wakeList += (sizeof(wakeList), q[t]);
        t = t + 1;
      }
      i = i + 1;
    }
    clients[imgId] = ic;
    i = 0;
    while (i < sizeof(wakeList)) {
      WakeWorker(wakeList[i]);
      i = i + 1;
    }
  }

  // --------------------------------------------------------------------------
  // RADOS Data Store (Real SnapSet CoW Semantics)
  // --------------------------------------------------------------------------

  fun SnapcIsDescending(snaps: seq[int]): bool {
    var i: int;
    i = 1;
    while (i < sizeof(snaps)) {
      if (snaps[i - 1] <= snaps[i]) {
        return false;
      }
      i = i + 1;
    }
    return true;
  }

  fun GetRadosObj(imgId: int, objNo: int): tRadosObj {
    var m: map[int, tRadosObj];
    if (imgId in dataObjs) {
      m = dataObjs[imgId];
      if (objNo in m) {
        return m[objNo];
      }
    }
    return DefaultRadosObj();
  }

  fun PutRadosObj(imgId: int, objNo: int, obj: tRadosObj) {
    var m: map[int, tRadosObj];
    if (imgId in dataObjs) {
      m = dataObjs[imgId];
    }
    m[objNo] = obj;
    dataObjs[imgId] = m;
  }

  fun RadosApplyCoW(obj: tRadosObj, snapcSeq: int, snapcSnaps: seq[int]): tRadosObj {
    var highestNewSnap: int;
    var i: int;
    var s: int;
    var cl: tRadosClone;
    if (snapcSeq <= obj.snapsetSeq) {
      return obj;
    }
    highestNewSnap = 0;
    i = 0;
    while (i < sizeof(snapcSnaps)) {
      s = snapcSnaps[i];
      if (s > obj.snapsetSeq && s > highestNewSnap) {
        highestNewSnap = s;
      }
      i = i + 1;
    }
    if (highestNewSnap > 0) {
      cl = (cloneSnapId = highestNewSnap, present = obj.headExists, payload = obj.headData);
      obj.clones += (sizeof(obj.clones), cl);
    }
    obj.snapsetSeq = snapcSeq;
    return obj;
  }

  fun RadosRead(imgId: int, objNo: int, snapId: int): (present: bool, payload: int) {
    var obj: tRadosObj;
    var i: int;
    var cl: tRadosClone;
    obj = GetRadosObj(imgId, objNo);
    if (snapId == 0) {
      return (present = obj.headExists, payload = obj.headData);
    }
    i = 0;
    while (i < sizeof(obj.clones)) {
      cl = obj.clones[i];
      if (snapId <= cl.cloneSnapId) {
        return (present = cl.present, payload = cl.payload);
      }
      i = i + 1;
    }
    if (snapId > obj.snapsetSeq) {
      return (present = obj.headExists, payload = obj.headData);
    }
    return (present = false, payload = 0);
  }

  fun RadosWrite(
    imgId: int,
    objNo: int,
    newData: int,
    snapcSeq: int,
    snapcSnaps: seq[int],
    assertExists: bool,
    createExcl: bool
  ): tRbdErr {
    var obj: tRadosObj;
    obj = GetRadosObj(imgId, objNo);
    if (assertExists && !obj.headExists) {
      return RBD_ENOENT;
    }
    if (createExcl && obj.headExists) {
      return RBD_EEXIST;
    }
    obj = RadosApplyCoW(obj, snapcSeq, snapcSnaps);
    obj.headExists = true;
    obj.headData = newData;
    PutRadosObj(imgId, objNo, obj);
    return RBD_OK;
  }

  fun RadosRemove(
    imgId: int,
    objNo: int,
    snapcSeq: int,
    snapcSnaps: seq[int]
  ): tRbdErr {
    var obj: tRadosObj;
    obj = GetRadosObj(imgId, objNo);
    if (!obj.headExists) {
      return RBD_ENOENT;
    }
    obj = RadosApplyCoW(obj, snapcSeq, snapcSnaps);
    obj.headExists = false;
    obj.headData = 0;
    PutRadosObj(imgId, objNo, obj);
    return RBD_OK;
  }

  fun RadosCopyup(imgId: int, objNo: int, parentData: int, createExcl: bool): tRbdErr {
    var obj: tRadosObj;
    obj = GetRadosObj(imgId, objNo);
    if (createExcl && obj.headExists) {
      return RBD_EEXIST;
    }
    if (!obj.headExists) {
      obj.headExists = true;
      obj.headData = parentData;
      PutRadosObj(imgId, objNo, obj);
    }
    return RBD_OK;
  }

  fun RadosRollback(imgId: int, objNo: int, targetSnapId: int, snapcSeq: int, snapcSnaps: seq[int]): tRbdErr {
    var obj: tRadosObj;
    var snapState: (present: bool, payload: int);
    obj = GetRadosObj(imgId, objNo);
    snapState = RadosRead(imgId, objNo, targetSnapId);
    obj = RadosApplyCoW(obj, snapcSeq, snapcSnaps);
    obj.headExists = snapState.present;
    obj.headData = snapState.payload;
    PutRadosObj(imgId, objNo, obj);
    return RBD_OK;
  }

  // --------------------------------------------------------------------------
  // RADOS ObjectMap Storage Helpers (cls_rbd object_map_* ops)
  // --------------------------------------------------------------------------

  fun GetDiskObjMap(imgId: int, snapId: int): tObjMapObj {
    var m: map[int, tObjMapObj];
    var empty: seq[tObjMapState];
    if (imgId in diskObjMaps) {
      m = diskObjMaps[imgId];
      if (snapId in m) {
        return m[snapId];
      }
    }
    return (present = false, states = empty);
  }

  fun PutDiskObjMap(imgId: int, snapId: int, om: tObjMapObj) {
    var m: map[int, tObjMapObj];
    if (imgId in diskObjMaps) {
      m = diskObjMaps[imgId];
    }
    m[snapId] = om;
    diskObjMaps[imgId] = m;
  }

  fun DeleteDiskObjMap(imgId: int, snapId: int) {
    var m: map[int, tObjMapObj];
    if (imgId in diskObjMaps) {
      m = diskObjMaps[imgId];
      if (snapId in m) {
        m -= (snapId);
        diskObjMaps[imgId] = m;
      }
    }
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:object_map_snap_add
  fun ClsObjectMapSnapAdd(imgId: int): tRbdErr {
    var om: tObjMapObj;
    var i: int;
    om = GetDiskObjMap(imgId, 0);
    if (!om.present) {
      return RBD_ENOENT;
    }
    i = 0;
    while (i < sizeof(om.states)) {
      if (om.states[i] == OM_EXISTS) {
        om.states[i] = OM_EXISTS_CLEAN;
      }
      i = i + 1;
    }
    PutDiskObjMap(imgId, 0, om);
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:object_map_snap_remove
  fun ClsObjectMapSnapRemove(imgId: int, dstSnapId: int, srcStates: seq[tObjMapState]): tRbdErr {
    var dst: tObjMapObj;
    var i: int;
    dst = GetDiskObjMap(imgId, dstSnapId);
    if (!dst.present) {
      return RBD_ENOENT;
    }
    i = 0;
    while (i < sizeof(dst.states)) {
      if (dst.states[i] == OM_EXISTS_CLEAN &&
          (i >= sizeof(srcStates) || srcStates[i] == OM_EXISTS)) {
        dst.states[i] = OM_EXISTS;
      }
      i = i + 1;
    }
    PutDiskObjMap(imgId, dstSnapId, dst);
    return RBD_OK;
  }

  fun ClsObjectMapUpdate(
    imgId: int,
    snapId: int,
    objNo: int,
    newState: tObjMapState,
    hasCurFilter: bool,
    curFilter: tObjMapState
  ): tRbdErr {
    var om: tObjMapObj;
    om = GetDiskObjMap(imgId, snapId);
    if (!om.present) {
      return RBD_ENOENT;
    }
    if (objNo >= 0 && objNo < sizeof(om.states)) {
      if (!hasCurFilter || om.states[objNo] == curFilter) {
        om.states[objNo] = newState;
      }
    }
    PutDiskObjMap(imgId, snapId, om);
    return RBD_OK;
  }

  fun ClsObjectMapResize(imgId: int, newSize: int) {
    var om: tObjMapObj;
    var ns: seq[tObjMapState];
    var i: int;
    om = GetDiskObjMap(imgId, 0);
    if (!om.present) {
      return;
    }
    i = 0;
    while (i < newSize) {
      if (i < sizeof(om.states)) {
        ns += (sizeof(ns), om.states[i]);
      } else {
        ns += (sizeof(ns), OM_NONEXISTENT);
      }
      i = i + 1;
    }
    om.states = ns;
    PutDiskObjMap(imgId, 0, om);
  }

  fun AllocMemObjMap(imgId: int, states: seq[tObjMapState]): int {
    var pid: int;
    nextMemOmPtrId = nextMemOmPtrId + 1;
    pid = nextMemOmPtrId;
    memObjMaps[pid] = (
      ptrId = pid,
      imgId = imgId,
      alive = true,
      refCount = 1,
      inFlightUpdates = 0,
      states = states
    );
    return pid;
  }

  fun FreeOrReleaseMemObjMap(pid: int) {
    var m: tMemObjMap;
    if (pid < 0 || !(pid in memObjMaps)) {
      return;
    }
    m = memObjMaps[pid];
    if (!cfg.fixCorObjMapUaf) {
      m.refCount = m.refCount - 1;
      if (m.refCount <= 0) {
        m.alive = false;
      }
    } else {
      m.refCount = m.refCount - 1;
      if (m.refCount <= 0 && m.inFlightUpdates == 0) {
        m.alive = false;
      }
    }
    memObjMaps[pid] = m;
  }

  // --------------------------------------------------------------------------
  // Client ImageCtx Helpers (ImageCtx.cc)
  // --------------------------------------------------------------------------

  // @ceph-anchor src/librbd/ImageCtx.cc:add_snap
  fun ClientAddSnap(
    imgId: int,
    snapId: int,
    snapName: int,
    nsType: tSnapNsType,
    sz: int,
    par: tParentSpec,
    prot: tProtStatus,
    omInv: bool,
    fdInv: bool
  ) {
    var ic: tImageCtx;
    var ns: seq[int];
    var i: int;
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    if (!cfg.fixSnapcOrder) {
      // Upstream ImageCtx.cc:519: snaps.push_back(id) produces ASCENDING order [S1, S2]!
      ic.snaps += (sizeof(ic.snaps), snapId);
    } else {
      // Fix: maintain strictly DESCENDING order [S2, S1] matching cls_rbd::get_snapcontext!
      ns += (0, snapId);
      i = 0;
      while (i < sizeof(ic.snaps)) {
        ns += (sizeof(ns), ic.snaps[i]);
        i = i + 1;
      }
      ic.snaps = ns;
    }
    ic.snapInfo[snapId] = (
      snapId = snapId,
      name = snapName,
      nsType = nsType,
      size = sz,
      prot = prot,
      parent = par,
      objMapInvalid = omInv,
      fastDiffInvalid = fdInv
    );
    clients[imgId] = ic;
  }

  // @ceph-anchor src/librbd/ImageCtx.cc:rm_snap
  fun ClientRmSnap(imgId: int, snapId: int) {
    var ic: tImageCtx;
    var ns: seq[int];
    var i: int;
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    i = 0;
    while (i < sizeof(ic.snaps)) {
      if (ic.snaps[i] != snapId) {
        ns += (sizeof(ns), ic.snaps[i]);
      }
      i = i + 1;
    }
    ic.snaps = ns;
    if (snapId in ic.snapInfo) {
      ic.snapInfo -= (snapId);
    }
    clients[imgId] = ic;
  }

  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:update_snap_context
  fun ClientUpdateSnapContext(
    imgId: int,
    snapId: int,
    snapName: int,
    nsType: tSnapNsType,
    sz: int,
    par: tParentSpec,
    omInv: bool,
    fdInv: bool
  ) {
    var ic: tImageCtx;
    var newSnapc: seq[int];
    var i: int;
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    if (snapId in ic.snapInfo) {
      return;
    }
    ClientAddSnap(imgId, snapId, snapName, nsType, sz, par, PROT_UNPROTECTED, omInv, fdInv);
    ic = clients[imgId];

    newSnapc += (0, snapId);
    i = 0;
    while (i < sizeof(ic.snapcSnaps)) {
      newSnapc += (sizeof(newSnapc), ic.snapcSnaps[i]);
      i = i + 1;
    }
    ic.snapcSeq = snapId;
    ic.snapcSnaps = newSnapc;

    // Upstream SnapshotCreateRequest.cc:433-434:
    //   image_ctx.data_ctx.selfmanaged_snap_set_write_ctx(image_ctx.snapc.seq, image_ctx.snaps);
    // librados rejects ascending snap vector with -EINVAL and leaves data_ctx.snapc stale!
    if (!cfg.fixSnapcOrder) {
      if (SnapcIsDescending(ic.snaps)) {
        ic.dataCtxSnapcSeq = ic.snapcSeq;
        ic.dataCtxSnapcSnaps = ic.snaps;
      }
    } else {
      ic.dataCtxSnapcSeq = ic.snapcSeq;
      ic.dataCtxSnapcSnaps = ic.snapcSnaps;
    }
    clients[imgId] = ic;
  }

  // @ceph-anchor src/librbd/image/RefreshParentRequest.cc:does_parent_exist
  fun RefreshParentDoesExist(par: tParentSpec): bool {
    return par.poolId > -1 && par.overlap > 0 && par.hasHeadOverlap;
  }

  fun RefreshClientFromHeader(imgId: int) {
    var h: tRadosHeader;
    var ic: tImageCtx;
    var sortedDesc: seq[int];
    var sid: int;
    var i: int;
    var inserted: bool;
    var tmp: seq[int];
    var ds: tDiskSnap;
    var om: tObjMapObj;
    var oldPid: int;
    var emptySnapInfo: map[int, tClientSnapInfo];
    if (!(imgId in headers) || !headers[imgId].present) {
      return;
    }
    h = headers[imgId];
    ic = clients[imgId];
    ic.open = true;
    ic.size = h.size;
    ic.featLayering = h.featLayering;
    ic.featObjectMap = h.featObjectMap;
    ic.featFastDiff = h.featFastDiff;
    ic.featDeepFlatten = h.featDeepFlatten;
    ic.featExclusiveLock = h.featExclusiveLock;
    ic.featCloneChild = h.featCloneChild;
    ic.featEncrypted = h.featEncrypted;
    ic.featMirroring = h.featMirroring;
    ic.parentMd = h.parent;
    ic.parentOpened = RefreshParentDoesExist(h.parent);
    ic.headObjMapInvalid = h.headObjMapInvalid;
    ic.headFastDiffInvalid = h.headFastDiffInvalid;

    foreach (sid in keys(h.snaps)) {
      tmp = default(seq[int]);
      inserted = false;
      i = 0;
      while (i < sizeof(sortedDesc)) {
        if (!inserted && sid > sortedDesc[i]) {
          tmp += (sizeof(tmp), sid);
          inserted = true;
        }
        tmp += (sizeof(tmp), sortedDesc[i]);
        i = i + 1;
      }
      if (!inserted) {
        tmp += (sizeof(tmp), sid);
      }
      sortedDesc = tmp;
    }
    ic.snaps = sortedDesc;
    ic.snapInfo = emptySnapInfo;
    foreach (sid in keys(h.snaps)) {
      ds = h.snaps[sid];
      ic.snapInfo[sid] = (
        snapId = ds.snapId,
        name = ds.name,
        nsType = ds.nsType,
        size = ds.size,
        prot = ds.prot,
        parent = ds.parent,
        objMapInvalid = ds.objMapInvalid,
        fastDiffInvalid = ds.fastDiffInvalid
      );
    }
    ic.snapcSeq = h.snapSeq;
    ic.snapcSnaps = sortedDesc;
    ic.dataCtxSnapcSeq = h.snapSeq;
    ic.dataCtxSnapcSnaps = sortedDesc;

    if (h.featObjectMap) {
      om = GetDiskObjMap(imgId, 0);
      oldPid = ic.objMapPtrId;
      if (om.present) {
        ic.objMapPtrId = AllocMemObjMap(imgId, om.states);
      } else {
        ic.objMapPtrId = AllocMemObjMap(imgId, MakeEmptyObjMap(h.size));
      }
      if (oldPid >= 0) {
        FreeOrReleaseMemObjMap(oldPid);
      }
    }
    clients[imgId] = ic;
  }

  // --------------------------------------------------------------------------
  // cls_rbd Server-Side Methods (src/cls/rbd/cls_rbd.cc)
  // --------------------------------------------------------------------------

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:set_protection_status
  fun ClsSetProtectionStatus(
    imgId: int,
    snapId: int,
    newStatus: tProtStatus,
    hasExpected: bool,
    expectedStatus: tProtStatus
  ): tRbdErr {
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var ic: tImageCtx;
    var ci: tClientSnapInfo;
    if (!(imgId in headers) || !headers[imgId].present) {
      return RBD_ENOENT;
    }
    h = headers[imgId];
    if (!h.featLayering || snapId == 0 || !(snapId in h.snaps)) {
      return RBD_ENOENT;
    }
    ds = h.snaps[snapId];
    if (cfg.fixUnprotectRace) {
      // Chaos-discovered upstream bug fix (cls_rbd.cc:1186-1201):
      // Reject set_protection_status on non-USER (e.g. SNAP_NS_TRASH) snapshots!
      if (ds.nsType != SNAP_NS_USER) {
        return RBD_EINVAL;
      }
      if (hasExpected && ds.prot != expectedStatus) {
        return RBD_EBUSY;
      }
      if (newStatus == PROT_UNPROTECTED && ds.prot != PROT_UNPROTECTING) {
        return RBD_EINVAL;
      }
      if (newStatus == PROT_PROTECTED && ds.prot == PROT_UNPROTECTING && !hasExpected) {
        return RBD_EBUSY;
      }
    }
    ds.prot = newStatus;
    h.snaps[snapId] = ds;
    headers[imgId] = h;
    if (imgId in clients && snapId in clients[imgId].snapInfo) {
      ic = clients[imgId];
      ci = ic.snapInfo[snapId];
      ci.prot = newStatus;
      ic.snapInfo[snapId] = ci;
      clients[imgId] = ic;
    }
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:snapshot_add
  fun ClsSnapshotAdd(imgId: int, snapId: int, snapName: int, nsType: tSnapNsType, injectEstale: bool): tRbdErr {
    var h: tRadosHeader;
    var totalRead: int;
    var sid: int;
    var existing: tDiskSnap;
    var snapPar: tParentSpec;
    var emptyCh: set[int];
    var tsMap: map[int, seq[int]];
    if (!(imgId in headers) || !headers[imgId].present) {
      return RBD_ENOENT;
    }
    h = headers[imgId];
    if (injectEstale || snapId <= h.snapSeq) {
      return RBD_ESTALE;
    }
    if (cfg.fixClsRbdGuards && h.snapLimit == 0) {
      return RBD_EDQUOT;
    }
    totalRead = 0;
    foreach (sid in keys(h.snaps)) {
      existing = h.snaps[sid];
      totalRead = totalRead + 1;
      if (h.snapLimit >= 0 && totalRead >= h.snapLimit) {
        return RBD_EDQUOT;
      }
      if ((existing.name == snapName && existing.nsType == nsType) || existing.snapId == snapId) {
        return RBD_EEXIST;
      }
    }
    if (h.snapLimit == 0) {
      announce eRbdSpecMetadata, format("cls_rbd_guards: snap_limit == 0 bypassed in snapshot_add on img {0}", imgId);
    }

    if (h.parent.poolId != -1 && h.parent.hasHeadOverlap) {
      snapPar = h.parent;
    } else {
      snapPar = NoParent();
    }
    if (nsType == SNAP_NS_TRASH) {
      h.featSnapTrash = true;
    }
    h.snapSeq = snapId;
    h.snaps[snapId] = (
      snapId = snapId,
      name = snapName,
      nsType = nsType,
      size = h.size,
      prot = PROT_UNPROTECTED,
      parent = snapPar,
      childCount = 0,
      children = emptyCh,
      objMapInvalid = h.headObjMapInvalid,
      fastDiffInvalid = h.headFastDiffInvalid
    );
    headers[imgId] = h;

    if (imgId in truthHead) {
      if (imgId in truthSnaps) {
        tsMap = truthSnaps[imgId];
      }
      tsMap[snapId] = truthHead[imgId];
      truthSnaps[imgId] = tsMap;
    }
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:snapshot_remove
  fun ClsSnapshotRemove(imgId: int, snapId: int, injectReadKeyEio: bool): tRbdErr {
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var sid: int;
    var other: tDiskSnap;
    var hasChildSnaps: bool;
    var hasTrashSnaps: bool;
    var tsMap: map[int, seq[int]];
    if (!(imgId in headers) || !headers[imgId].present) {
      return RBD_ENOENT;
    }
    h = headers[imgId];
    if (!(snapId in h.snaps)) {
      return RBD_ENOENT;
    }
    ds = h.snaps[snapId];
    if (injectReadKeyEio) {
      if (cfg.fixClsRbdGuards) {
        return RBD_EIO;
      }
      if (ds.prot != PROT_UNPROTECTED || ds.childCount > 0) {
        announce eRbdSpecLayering, format("cls_rbd_guards: read_key -EIO bypassed protection/child_count guard in snapshot_remove img {0} snap {1}", imgId, snapId);
      }
    } else {
      if (ds.prot != PROT_UNPROTECTED) {
        return RBD_EBUSY;
      }
      if (ds.childCount > 0) {
        return RBD_EBUSY;
      }
    }
    h.snaps -= (snapId);
    hasChildSnaps = false;
    hasTrashSnaps = false;
    foreach (sid in keys(h.snaps)) {
      other = h.snaps[sid];
      if (other.parent.poolId != -1) {
        hasChildSnaps = true;
      }
      if (other.nsType == SNAP_NS_TRASH) {
        hasTrashSnaps = true;
      }
    }
    if (h.parent.poolId != -1 && !h.parent.hasHeadOverlap && !hasChildSnaps) {
      h.parent = NoParent();
    }
    if (!hasChildSnaps && !(h.parent.poolId != -1 && h.parent.hasHeadOverlap)) {
      h.featCloneChild = false;
    }
    if (!hasTrashSnaps) {
      h.featSnapTrash = false;
    }
    headers[imgId] = h;
    if (imgId in truthSnaps && snapId in truthSnaps[imgId]) {
      tsMap = truthSnaps[imgId];
      tsMap -= (snapId);
      truthSnaps[imgId] = tsMap;
    }
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:snapshot_rename
  fun ClsSnapshotRename(imgId: int, snapId: int, newName: int, injectReadKeyEio: bool): tRbdErr {
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var sid: int;
    if (!(imgId in headers) || !headers[imgId].present) {
      return RBD_ENOENT;
    }
    h = headers[imgId];
    foreach (sid in keys(h.snaps)) {
      if (h.snaps[sid].nsType == SNAP_NS_USER && h.snaps[sid].name == newName) {
        return RBD_EEXIST;
      }
    }
    if (!(snapId in h.snaps)) {
      return RBD_ENOENT;
    }
    ds = h.snaps[snapId];
    if (injectReadKeyEio) {
      if (cfg.fixClsRbdGuards) {
        return RBD_EIO;
      }
      announce eRbdSpecMetadata, format("cls_rbd_guards: read_key -EIO bypassed error check in snapshot_rename img {0} snap {1}", imgId, snapId);
      return RBD_OK;
    }
    if (ds.nsType != SNAP_NS_USER) {
      return RBD_EINVAL;
    }
    ds.name = newName;
    h.snaps[snapId] = ds;
    headers[imgId] = h;
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:snapshot_trash_add
  fun ClsSnapshotTrashAdd(imgId: int, snapId: int, injectReadKeyEio: bool): tRbdErr {
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var ic: tImageCtx;
    var ci: tClientSnapInfo;
    if (!(imgId in headers) || !headers[imgId].present) {
      return RBD_ENOENT;
    }
    h = headers[imgId];
    if (!(snapId in h.snaps)) {
      return RBD_ENOENT;
    }
    ds = h.snaps[snapId];
    if (injectReadKeyEio) {
      if (cfg.fixClsRbdGuards) {
        return RBD_EIO;
      }
      if (ds.prot != PROT_UNPROTECTED) {
        announce eRbdSpecLayering, format("cls_rbd_guards: read_key -EIO bypassed protection guard in snapshot_trash_add img {0} snap {1}", imgId, snapId);
      }
    } else {
      if (ds.prot != PROT_UNPROTECTED) {
        return RBD_EBUSY;
      }
      if (ds.nsType == SNAP_NS_TRASH) {
        return RBD_EEXIST;
      }
    }
    h.featSnapTrash = true;
    ds.nsType = SNAP_NS_TRASH;
    h.snaps[snapId] = ds;
    headers[imgId] = h;
    if (imgId in clients && snapId in clients[imgId].snapInfo) {
      ic = clients[imgId];
      ci = ic.snapInfo[snapId];
      ci.nsType = SNAP_NS_TRASH;
      ic.snapInfo[snapId] = ci;
      clients[imgId] = ic;
    }
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:parent_attach
  fun ClsParentAttach(imgId: int, par: tParentSpec, reattach: bool): tRbdErr {
    var h: tRadosHeader;
    var ic: tImageCtx;
    if (!(imgId in headers) || !headers[imgId].present) {
      return RBD_ENOENT;
    }
    h = headers[imgId];
    if (!h.featLayering) {
      return RBD_EINVAL;
    }
    if (par.poolId == -1 || par.overlap <= 0) {
      return RBD_EINVAL;
    }
    if (h.parent.poolId != -1 && h.parent.hasHeadOverlap && !reattach) {
      return RBD_EEXIST;
    }
    if (par.overlap > h.size) {
      par.overlap = h.size;
    }
    par.hasHeadOverlap = true;
    h.parent = par;
    headers[imgId] = h;
    if (imgId in clients) {
      ic = clients[imgId];
      ic.parentMd = par;
      ic.parentOpened = RefreshParentDoesExist(par);
      clients[imgId] = ic;
    }
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:parent_detach
  fun ClsParentDetach(imgId: int, deepFlatten: bool): tRbdErr {
    var h: tRadosHeader;
    var sid: int;
    var ds: tDiskSnap;
    var hasChildSnaps: bool;
    var ic: tImageCtx;
    var ci: tClientSnapInfo;
    if (!(imgId in headers) || !headers[imgId].present) {
      return RBD_ENOENT;
    }
    h = headers[imgId];
    if (deepFlatten) {
      foreach (sid in keys(h.snaps)) {
        ds = h.snaps[sid];
        ds.parent = NoParent();
        h.snaps[sid] = ds;
      }
      h.parent = NoParent();
      h.featCloneChild = false;
    } else {
      hasChildSnaps = false;
      foreach (sid in keys(h.snaps)) {
        if (h.snaps[sid].parent.poolId != -1) {
          hasChildSnaps = true;
        }
      }
      if (hasChildSnaps) {
        h.parent.hasHeadOverlap = false;
        h.parent.overlap = 0;
      } else {
        h.parent = NoParent();
        h.featCloneChild = false;
      }
    }
    headers[imgId] = h;
    if (imgId in clients) {
      ic = clients[imgId];
      ic.parentMd = h.parent;
      ic.parentOpened = RefreshParentDoesExist(h.parent);
      ic.featCloneChild = h.featCloneChild;
      if (deepFlatten) {
        foreach (sid in keys(ic.snapInfo)) {
          ci = ic.snapInfo[sid];
          ci.parent = NoParent();
          ic.snapInfo[sid] = ci;
        }
      }
      clients[imgId] = ic;
    }
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:child_attach
  fun ClsChildAttach(parentImgId: int, parentSnapId: int, childImgId: int): tRbdErr {
    var h: tRadosHeader;
    var ds: tDiskSnap;
    if (!(parentImgId in headers) || !headers[parentImgId].present) {
      return RBD_ENOENT;
    }
    h = headers[parentImgId];
    if (!(parentSnapId in h.snaps)) {
      return RBD_ENOENT;
    }
    ds = h.snaps[parentSnapId];
    if (!(childImgId in ds.children)) {
      ds.children += (childImgId);
      ds.childCount = sizeof(ds.children);
    }
    h.snaps[parentSnapId] = ds;
    headers[parentImgId] = h;
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:child_detach
  fun ClsChildDetach(parentImgId: int, parentSnapId: int, childImgId: int): tRbdErr {
    var h: tRadosHeader;
    var ds: tDiskSnap;
    if (!(parentImgId in headers) || !headers[parentImgId].present) {
      return RBD_ENOENT;
    }
    h = headers[parentImgId];
    if (!(parentSnapId in h.snaps)) {
      return RBD_ENOENT;
    }
    ds = h.snaps[parentSnapId];
    if (childImgId in ds.children) {
      ds.children -= (childImgId);
      ds.childCount = sizeof(ds.children);
    }
    h.snaps[parentSnapId] = ds;
    headers[parentImgId] = h;
    return RBD_OK;
  }

  // @ceph-anchor src/cls/rbd/cls_rbd.cc:trash_state_set
  fun ClsTrashStateSet(poolId: int, imgId: int, newState: tTrashState, expectedState: tTrashState): tRbdErr {
    var pm: tPoolMeta;
    var te: tTrashEntry;
    pm = pools[poolId];
    if (!(imgId in pm.rbdTrash)) {
      return RBD_ENOENT;
    }
    te = pm.rbdTrash[imgId];
    if (te.tState != expectedState) {
      return RBD_EOPNOTSUPP;
    }
    te.tState = newState;
    pm.rbdTrash[imgId] = te;
    pools[poolId] = pm;
    return RBD_OK;
  }

  fun SetSnapInvalidFlags(imgId: int, snapId: int, omInv: bool, fdInv: bool) {
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var ic: tImageCtx;
    var ci: tClientSnapInfo;
    if (!(imgId in headers) || !headers[imgId].present) {
      return;
    }
    h = headers[imgId];
    if (snapId == 0) {
      if (omInv) { h.headObjMapInvalid = true; }
      if (fdInv) { h.headFastDiffInvalid = true; }
      headers[imgId] = h;
      if (imgId in clients) {
        ic = clients[imgId];
        if (omInv) { ic.headObjMapInvalid = true; }
        if (fdInv) { ic.headFastDiffInvalid = true; }
        clients[imgId] = ic;
      }
      return;
    }
    if (snapId in h.snaps) {
      ds = h.snaps[snapId];
      if (omInv) { ds.objMapInvalid = true; }
      if (fdInv) { ds.fastDiffInvalid = true; }
      h.snaps[snapId] = ds;
      headers[imgId] = h;
    }
    if (imgId in clients && snapId in clients[imgId].snapInfo) {
      ic = clients[imgId];
      ci = ic.snapInfo[snapId];
      if (omInv) { ci.objMapInvalid = true; }
      if (fdInv) { ci.fastDiffInvalid = true; }
      ic.snapInfo[snapId] = ci;
      clients[imgId] = ic;
    }
  }

  // --------------------------------------------------------------------------
  // Logical Layered Read & Ground-Truth Invariant Checker
  // --------------------------------------------------------------------------

  fun LogicalRead(imgId: int, snapId: int, objNo: int, depth: int): int {
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var curSize: int;
    var curParent: tParentSpec;
    var hasParentOverlap: bool;
    var omValid: bool;
    var om: tObjMapObj;
    var omState: tObjMapState;
    var rd: (present: bool, payload: int);
    if (depth > 6) {
      return -998;
    }
    if (!(imgId in headers) || !headers[imgId].present) {
      return -999;
    }
    h = headers[imgId];
    if (snapId == 0) {
      curSize = h.size;
      curParent = h.parent;
      hasParentOverlap = (curParent.poolId != -1 && curParent.hasHeadOverlap && objNo < curParent.overlap);
      omValid = h.featObjectMap && !h.headObjMapInvalid;
    } else {
      if (!(snapId in h.snaps)) {
        return -998;
      }
      ds = h.snaps[snapId];
      curSize = ds.size;
      curParent = ds.parent;
      hasParentOverlap = (curParent.poolId != -1 && objNo < curParent.overlap);
      omValid = h.featObjectMap && !ds.objMapInvalid;
    }
    if (objNo >= curSize) {
      return 0;
    }
    omState = OM_EXISTS;
    if (omValid) {
      om = GetDiskObjMap(imgId, snapId);
      if (om.present && objNo < sizeof(om.states)) {
        omState = om.states[objNo];
      } else {
        omState = OM_NONEXISTENT;
      }
    }
    if (omValid && omState == OM_NONEXISTENT) {
      if (hasParentOverlap) {
        return LogicalRead(curParent.imgId, curParent.snapId, objNo, depth + 1);
      }
      return 0;
    }
    rd = RadosRead(imgId, objNo, snapId);
    if (rd.present) {
      if (rd.payload < 0) {
        return 0;
      }
      return rd.payload;
    }
    if (hasParentOverlap) {
      return LogicalRead(curParent.imgId, curParent.snapId, objNo, depth + 1);
    }
    return 0;
  }

  fun HasAnySnapshotOrHeadParent(imgId: int, par: tParentSpec, excludeSnapId: int): bool {
    var h: tRadosHeader;
    var sid: int;
    if (!(imgId in headers) || !headers[imgId].present) {
      return false;
    }
    h = headers[imgId];
    if (h.parent.hasHeadOverlap && SameParent(h.parent, par)) {
      return true;
    }
    foreach (sid in keys(h.snaps)) {
      if (sid != excludeSnapId && SameParent(h.snaps[sid].parent, par)) {
        return true;
      }
    }
    return false;
  }

  fun HasAnySnapParent(imgId: int): bool {
    var h: tRadosHeader;
    var sid: int;
    if (!(imgId in headers) || !headers[imgId].present) {
      return false;
    }
    h = headers[imgId];
    foreach (sid in keys(h.snaps)) {
      if (h.snaps[sid].parent.poolId != -1) {
        return true;
      }
    }
    return false;
  }

  fun CheckGlobalInvariants(quiescent: bool) {
    var imgId: int;
    var h: tRadosHeader;
    var sid: int;
    var ds: tDiskSnap;
    var par: tParentSpec;
    var ph: tRadosHeader;
    var pds: tDiskSnap;
    var pId: int;
    var pm: tPoolMeta;
    var nm: int;
    var te: tTrashEntry;
    var objNo: int;
    var got: int;
    var exp: int;
    var tr: seq[int];
    var om: tObjMapObj;
    var obj: tRadosObj;
    var ic: tImageCtx;
    var snapAlive: bool;

    // 1. Pool metadata invariants (RBD_DIRECTORY vs RBD_TRASH)
    foreach (pId in keys(pools)) {
      pm = pools[pId];
      foreach (nm in keys(pm.rbdDirectory)) {
        imgId = pm.rbdDirectory[nm];
        if (imgId in pm.rbdTrash) {
          te = pm.rbdTrash[imgId];
          if (te.tState == TRASH_NORMAL) {
            announce eRbdSpecMetadata, format("trash_and_clone: live image {0} in RBD_DIRECTORY simultaneously in RBD_TRASH(NORMAL)", imgId);
            return;
          }
        }
      }
      if (quiescent) {
        foreach (imgId in keys(pm.rbdTrash)) {
          te = pm.rbdTrash[imgId];
          if (te.tState == TRASH_RESTORING) {
            announce eRbdSpecLiveness, format("trash_and_clone: Trash::restore leaked stuck TRASH_RESTORING state on img {0}", imgId);
            return;
          }
          if (te.tState == TRASH_MOVING) {
            announce eRbdSpecMetadata, format("trash_and_clone: Trash::move leaked stuck TRASH_MOVING state on img {0}", imgId);
            return;
          }
        }
      }
    }

    // 2. Per-image layering, ObjectMap, crypto, and logical data invariants
    foreach (imgId in keys(headers)) {
      h = headers[imgId];
      if (!h.present) {
        if (removedWithSnaps) {
          announce eRbdSpecLayering, format("remove_mirror: RemoveRequest::send_close_image overwrote m_ret_val=-ENOTEMPTY with 0 and deleted header img {0} with live snapshots", imgId);
          return;
        }
      } else {
        if (h.parent.poolId != -1 && h.parent.hasHeadOverlap) {
          par = h.parent;
          if (!(par.imgId in headers) || !headers[par.imgId].present || !(par.snapId in headers[par.imgId].snaps)) {
            announce eRbdSpecLayering, format("layering: img {0} HEAD references missing/destroyed parent img {1} snap {2}", imgId, par.imgId, par.snapId);
            return;
          }
          ph = headers[par.imgId];
          pds = ph.snaps[par.snapId];
          if (h.featCloneChild && !(imgId in pds.children)) {
            announce eRbdSpecLayering, format("layering: v2 clone img {0} HEAD not attached to parent img {1} snap {2}", imgId, par.imgId, par.snapId);
            return;
          }
          if (!h.featCloneChild && pds.prot == PROT_UNPROTECTED) {
            announce eRbdSpecLayering, format("unprotect_race: v1 clone img {0} parent img {1} snap {2} unprotected while clone alive", imgId, par.imgId, par.snapId);
            return;
          }
        }
        foreach (sid in keys(h.snaps)) {
          ds = h.snaps[sid];
          if (ds.parent.poolId != -1) {
            par = ds.parent;
            if (!(par.imgId in headers) || !headers[par.imgId].present || !(par.snapId in headers[par.imgId].snaps)) {
              announce eRbdSpecLayering, format("layering: img {0} snap {1} references destroyed parent img {2} snap {3}", imgId, sid, par.imgId, par.snapId);
              return;
            }
            ph = headers[par.imgId];
            pds = ph.snaps[par.snapId];
            if (h.featCloneChild && !(imgId in pds.children)) {
              announce eRbdSpecLayering, format("layering: img {0} snap {1} detached from parent img {2} snap {3} while snap still references it", imgId, sid, par.imgId, par.snapId);
              return;
            }
          }
          if (quiescent && h.featObjectMap && !ds.objMapInvalid) {
            om = GetDiskObjMap(imgId, sid);
            if (!om.present) {
              announce eRbdSpecFastDiff, format("snap_objmap_err: img {0} snap {1} missing on-disk object map without OBJECT_MAP_INVALID flag", imgId, sid);
              return;
            }
          }
        }

        objNo = 0;
        while (objNo < h.size) {
          obj = GetRadosObj(imgId, objNo);
          if (obj.headCryptoCorrupt) {
            announce eRbdSpecDataCorruption, format("deep_copy_crypto: CopyupRequest dropped OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE corrupting encrypted img {0} obj {1}", imgId, objNo);
            return;
          }
          objNo = objNo + 1;
        }

        if (quiescent) {
          if (imgId in truthHead) {
            tr = truthHead[imgId];
            objNo = 0;
            while (objNo < h.size && objNo < sizeof(tr)) {
              got = LogicalRead(imgId, 0, objNo, 0);
              exp = tr[objNo];
              if (got != exp) {
                announce eRbdSpecDataCorruption, format("data_corruption: img {0} HEAD obj {1} read={2} expected={3}", imgId, objNo, got, exp);
                return;
              }
              objNo = objNo + 1;
            }
          }
          if (imgId in truthSnaps) {
            foreach (sid in keys(h.snaps)) {
              if (sid in truthSnaps[imgId]) {
                tr = truthSnaps[imgId][sid];
                ds = h.snaps[sid];
                objNo = 0;
                while (objNo < ds.size && objNo < sizeof(tr)) {
                  got = LogicalRead(imgId, sid, objNo, 0);
                  exp = tr[objNo];
                  if (got != exp) {
                    announce eRbdSpecDataCorruption, format("data_corruption: img {0} snap {1} obj {2} read={3} expected={4}", imgId, sid, objNo, got, exp);
                    return;
                  }
                  objNo = objNo + 1;
                }
              }
            }
          }
        }
      }
    }

    // 3. Quiescent leak checks
    if (quiescent) {
      foreach (sid in keys(allocatedSnaps)) {
        imgId = allocatedSnaps[sid];
        snapAlive = false;
        if (imgId in headers && headers[imgId].present && (sid in headers[imgId].snaps)) {
          snapAlive = true;
        }
        if (!snapAlive) {
          announce eRbdSpecMetadata, format("cls_rbd_guards: -ESTALE retry leaked selfmanaged snap_id {0} for img {1}", sid, imgId);
          return;
        }
      }
      foreach (imgId in keys(clients)) {
        ic = clients[imgId];
        if (ic.open && ic.writeBlockers > 0) {
          announce eRbdSpecLiveness, format("write_block_hang: m_write_blockers={0} leaked at quiescence on img {1}", ic.writeBlockers, imgId);
          return;
        }
      }
    }
  }

  // --------------------------------------------------------------------------
  // Image Creation Helper
  // --------------------------------------------------------------------------

  fun CreateBaseImage(
    imgId: int,
    poolId: int,
    name: int,
    sz: int,
    featDeepFlatten: bool,
    featEncrypted: bool,
    featMirroring: bool,
    oldFormat: bool
  ) {
    var emptySnaps: map[int, tDiskSnap];
    var emptyClientSnaps: map[int, tClientSnapInfo];
    var emptySeq: seq[int];
    var emptyCopyups: map[int, int];
    var emptyOps: set[tOpEnum];
    var emptyQ: map[tOpEnum, seq[int]];
    var emptyFlushIn: set[int];
    var emptyFlushW: map[int, seq[int]];
    var pm: tPoolMeta;
    var omStates: seq[tObjMapState];
    var pid: int;

    headers[imgId] = (
      present = true,
      imgId = imgId,
      poolId = poolId,
      name = name,
      oldFormat = oldFormat,
      size = sz,
      featLayering = !oldFormat,
      featObjectMap = !oldFormat,
      featFastDiff = !oldFormat,
      featDeepFlatten = featDeepFlatten,
      featExclusiveLock = !oldFormat,
      featCloneChild = false,
      featSnapTrash = false,
      featEncrypted = featEncrypted,
      featMirroring = featMirroring,
      snapSeq = 0,
      snapLimit = -1,
      parent = NoParent(),
      snaps = emptySnaps,
      headObjMapInvalid = false,
      headFastDiffInvalid = false
    );

    pm = pools[poolId];
    if (oldFormat) {
      pm.v1Headers[name] = imgId;
    } else {
      pm.rbdDirectory[name] = imgId;
      pm.rbdIdObjs[name] = imgId;
    }
    if (featMirroring) {
      pm.rbdMirroring[imgId] = true;
    }
    pools[poolId] = pm;

    omStates = MakeEmptyObjMap(sz);
    pid = -1;
    if (!oldFormat) {
      PutDiskObjMap(imgId, 0, (present = true, states = omStates));
      pid = AllocMemObjMap(imgId, omStates);
    }

    clients[imgId] = (
      imgId = imgId,
      poolId = poolId,
      open = true,
      size = sz,
      featLayering = !oldFormat,
      featObjectMap = !oldFormat,
      featFastDiff = !oldFormat,
      featDeepFlatten = featDeepFlatten,
      featExclusiveLock = !oldFormat,
      featCloneChild = false,
      featEncrypted = featEncrypted,
      featMirroring = featMirroring,
      snaps = emptySeq,
      snapInfo = emptyClientSnaps,
      snapcSeq = 0,
      snapcSnaps = emptySeq,
      dataCtxSnapcSeq = 0,
      dataCtxSnapcSnaps = emptySeq,
      parentMd = NoParent(),
      parentOpened = false,
      headObjMapInvalid = false,
      headFastDiffInvalid = false,
      objMapPtrId = pid,
      copyupList = emptyCopyups,
      inFlightOps = emptyOps,
      queuedOpWids = emptyQ,
      metaOpHolder = -1,
      metaOpWaiters = emptySeq,
      writeBlockers = 0,
      inFlightWrites = 0,
      inFlightCopyups = 0,
      blockedWriteWaiters = emptySeq,
      writeBlockerWaiters = emptySeq,
      flushNextTid = 0,
      flushWrapMod = 0,
      flushInFlight = emptyFlushIn,
      flushWaiters = emptyFlushW
    );

    truthHead[imgId] = MakeZeroTruth(sz);
  }

  // --------------------------------------------------------------------------
  // Async Worker Step Handlers
  // --------------------------------------------------------------------------

  // 1. WK_CREATE_IMAGE
  fun StepCreateImage(wid: int) {
    var w: tWorkerState;
    w = workers[wid];
    CreateBaseImage(w.imgId, w.poolId, w.val, w.objNo, w.flagA, w.flagB, w.flagC, w.aux == 1);
    FinishWorker(wid);
  }

  // 2. WK_WRITE (AbstractObjectWriteRequest + ObjectWriteRequest)
  // @ceph-anchor src/librbd/io/ObjectRequest.cc:pre_write_object_map_update
  // @ceph-anchor src/librbd/io/ObjectRequest.cc:handle_copyup
  // @ceph-anchor src/librbd/io/ObjectRequest.cc:add_write_hint
  fun StepWrite(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var memOm: tMemObjMap;
    var cid: int;
    var cu: tCopyupState;
    var rc: tRbdErr;
    var copyupEnabled: bool;
    var assertExists: bool;
    var createExcl: bool;
    var obj: tRadosObj;
    var tr: seq[int];
    var cw: tWorkerState;

    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    ic = clients[w.imgId];

    if (w.step == 0) {
      if (w.objNo < 0 || w.objNo >= ic.size) {
        FinishWorker(wid);
        return;
      }
      if (!WriteBlockTryEnterIo(w.imgId, wid)) {
        return;
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      ic = clients[w.imgId];
      if (w.objNo >= ic.size) {
        WriteBlockFinishIo(w.imgId, false);
        FinishWorker(wid);
        return;
      }
      copyupEnabled = (ic.parentMd.poolId != -1 && ic.parentMd.hasHeadOverlap && w.objNo < ic.parentMd.overlap);
      // Full-object write with no snapshots (modeled when w.flagC=true && sizeof(ic.snaps)==0)
      // skips copyup and runs pre_write_object_map_update (OM_EXISTS) before write_full.
      if (w.flagC && sizeof(ic.snaps) == 0) {
        copyupEnabled = false;
      }
      if (ic.featObjectMap && !ic.headObjMapInvalid && ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps) {
        memOm = memObjMaps[ic.objMapPtrId];
        if (w.objNo < sizeof(memOm.states)) {
          w.objMayExist = (memOm.states[w.objNo] != OM_NONEXISTENT);
        } else {
          w.objMayExist = false;
        }
        // Upstream ObjectRequest.cc:450: if (!m_object_may_exist && m_copyup_enabled) -> copyup()!
        if (!w.objMayExist && copyupEnabled && !w.savedBool) {
          w.step = 3;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        if (w.objNo < sizeof(memOm.states) && memOm.states[w.objNo] != OM_EXISTS) {
          ClsObjectMapUpdate(w.imgId, 0, w.objNo, OM_EXISTS, false, OM_NONEXISTENT);
          memOm = memObjMaps[ic.objMapPtrId];
          if (w.objNo < sizeof(memOm.states)) {
            memOm.states[w.objNo] = OM_EXISTS;
            memObjMaps[ic.objMapPtrId] = memOm;
          }
        }
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      ic = clients[w.imgId];
      if (w.objNo >= ic.size) {
        WriteBlockFinishIo(w.imgId, false);
        FinishWorker(wid);
        return;
      }
      // Inject RADOS data-write failure (-ENOSPC/-EIO after pre_write_object_map_update)
      // when w.flagC=true && sizeof(ic.snaps)==0 (historical T44 / #68998).
      if (w.flagC && sizeof(ic.snaps) == 0) {
        WriteBlockFinishIo(w.imgId, w.flagB);
        FinishWorker(wid);
        return;
      }
      copyupEnabled = (ic.parentMd.poolId != -1 && ic.parentMd.hasHeadOverlap && w.objNo < ic.parentMd.overlap);
      assertExists = copyupEnabled;
      createExcl = w.flagA;
      if (createExcl && !copyupEnabled) {
        obj = GetRadosObj(w.imgId, w.objNo);
        if (obj.headExists) {
          createExcl = false;
        }
      }
      rc = RadosWrite(w.imgId, w.objNo, w.val, ic.snapcSeq, ic.snapcSnaps, assertExists, createExcl);
      if (rc == RBD_ENOENT && copyupEnabled) {
        w.step = 3;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      if (rc == RBD_OK) {
        tr = truthHead[w.imgId];
        if (w.objNo < sizeof(tr)) {
          tr[w.objNo] = w.val;
          truthHead[w.imgId] = tr;
        }
        // Chaos-discovered upstream bug fix (ObjectRequest.cc:440-472, 611-637):
        // If a concurrent ObjectDiscardRequest transitioned HEAD[objNo] to OM_PENDING after our
        // pre_write_object_map_update saw OM_EXISTS, restore OM_PENDING -> OM_EXISTS so Discard's
        // post_write_object_map_update(OM_PENDING -> OM_NONEXISTENT) cannot silently hide our write!
        if (cfg.fixCorObjMapUaf && ic.featObjectMap && !ic.headObjMapInvalid &&
            ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps && memObjMaps[ic.objMapPtrId].alive) {
          memOm = memObjMaps[ic.objMapPtrId];
          if (w.objNo < sizeof(memOm.states) &&
              (memOm.states[w.objNo] == OM_PENDING || memOm.states[w.objNo] == OM_NONEXISTENT)) {
            ClsObjectMapUpdate(w.imgId, 0, w.objNo, OM_EXISTS, false, OM_NONEXISTENT);
            memOm.states[w.objNo] = OM_EXISTS;
            memObjMaps[ic.objMapPtrId] = memOm;
          }
        }
      }
      WriteBlockFinishIo(w.imgId, w.flagB);
      FinishWorker(wid);
      return;
    }

    if (w.step == 3) {
      ic = clients[w.imgId];
      if (w.objNo in ic.copyupList) {
        cid = ic.copyupList[w.objNo];
        cu = copyups[cid];
        // @ceph-anchor src/librbd/io/CopyupRequest.cc:append_request
        if (cu.appendPermitted) {
          cu.pendingWriters += (sizeof(cu.pendingWriters), wid);
        } else {
          cu.restartWriters += (sizeof(cu.restartWriters), wid);
        }
        copyups[cid] = cu;
        w.copyupId = cid;
        w.step = 4;
        workers[wid] = w;
        BlockWorker(wid);
        return;
      }
      cid = SpawnCopyup(w.imgId, w.objNo, false, false, false, wid);
      if (w.flagC && cid in copyups) {
        cw = workers[copyups[cid].ownerWid];
        cw.flagC = true;
        workers[copyups[cid].ownerWid] = cw;
      }
      w.copyupId = cid;
      w.step = 4;
      workers[wid] = w;
      BlockWorker(wid);
      return;
    }

    if (w.step == 4) {
      if (w.savedRc == RBD_ERESTART) {
        // Defect 12: Upstream ObjectRequest.cc:602-604 jumps directly to write_object()
        // bypassing pre_write_object_map_update() after CoR marked HEAD OBJECT_EXISTS_CLEAN!
        if (!cfg.fixRestartFastDiff) {
          w.step = 2;
        } else {
          w.savedBool = true;
          w.step = 1;
        }
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      WriteBlockFinishIo(w.imgId, w.flagB);
      FinishWorker(wid);
      return;
    }
  }

  // 3. WK_DISCARD (ObjectDiscardRequest)
  fun StepDiscard(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var memOm: tMemObjMap;
    var hasParentOverlap: bool;
    var tr: seq[int];
    var rd: (present: bool, payload: int);
    var pData: int;
    var k: int;
    var sid: int;
    var snapSt: tObjMapState;
    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    ic = clients[w.imgId];
    if (w.step == 0) {
      if (w.objNo < 0 || w.objNo >= ic.size) {
        FinishWorker(wid);
        return;
      }
      if (!WriteBlockTryEnterIo(w.imgId, wid)) {
        return;
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }
    if (w.step == 1) {
      ic = clients[w.imgId];
      if (w.objNo >= ic.size) {
        WriteBlockFinishIo(w.imgId, false);
        FinishWorker(wid);
        return;
      }
      hasParentOverlap = (ic.parentMd.poolId != -1 && ic.parentMd.hasHeadOverlap && w.objNo < ic.parentMd.overlap);
      // Upstream ObjectRequest.cc:392-398: ObjectDiscardRequest triggers copyup when
      // has_parent() && !snapc.snaps.empty() so existing snapshots preserve parent data before whiteout!
      if (hasParentOverlap && sizeof(ic.snaps) > 0) {
        rd = RadosRead(w.imgId, w.objNo, 0);
        if (!rd.present) {
          pData = LogicalRead(ic.parentMd.imgId, ic.parentMd.snapId, w.objNo, 0);
          if (pData > 0) {
            RadosCopyup(w.imgId, w.objNo, pData, false);
            if (ic.featObjectMap) {
              k = sizeof(ic.snaps) - 1;
              while (k >= 0) {
                sid = ic.snaps[k];
                snapSt = OM_EXISTS;
                if (ic.featFastDiff && k < sizeof(ic.snaps) - 1) {
                  snapSt = OM_EXISTS_CLEAN;
                }
                ClsObjectMapUpdate(w.imgId, sid, w.objNo, snapSt, false, OM_NONEXISTENT);
                k = k - 1;
              }
            }
          }
        }
      }
      if (ic.featObjectMap && !ic.headObjMapInvalid && ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps) {
        memOm = memObjMaps[ic.objMapPtrId];
        if (hasParentOverlap) {
          ClsObjectMapUpdate(w.imgId, 0, w.objNo, OM_EXISTS, false, OM_NONEXISTENT);
          if (w.objNo < sizeof(memOm.states)) {
            memOm.states[w.objNo] = OM_EXISTS;
            memObjMaps[ic.objMapPtrId] = memOm;
          }
        } else {
          ClsObjectMapUpdate(w.imgId, 0, w.objNo, OM_PENDING, false, OM_NONEXISTENT);
          if (w.objNo < sizeof(memOm.states)) {
            memOm.states[w.objNo] = OM_PENDING;
            memObjMaps[ic.objMapPtrId] = memOm;
          }
        }
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }
    if (w.step == 2) {
      ic = clients[w.imgId];
      if (w.objNo >= ic.size) {
        WriteBlockFinishIo(w.imgId, false);
        FinishWorker(wid);
        return;
      }
      hasParentOverlap = (ic.parentMd.poolId != -1 && ic.parentMd.hasHeadOverlap && w.objNo < ic.parentMd.overlap);
      if (hasParentOverlap) {
        RadosWrite(w.imgId, w.objNo, -1, ic.snapcSeq, ic.snapcSnaps, false, false);
      } else {
        RadosRemove(w.imgId, w.objNo, ic.snapcSeq, ic.snapcSnaps);
      }
      tr = truthHead[w.imgId];
      if (w.objNo < sizeof(tr)) {
        tr[w.objNo] = 0;
        truthHead[w.imgId] = tr;
      }
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }
    if (w.step == 3) {
      ic = clients[w.imgId];
      hasParentOverlap = (ic.parentMd.poolId != -1 && ic.parentMd.hasHeadOverlap && w.objNo < ic.parentMd.overlap);
      if (!hasParentOverlap && ic.featObjectMap && !ic.headObjMapInvalid && ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps) {
        ClsObjectMapUpdate(w.imgId, 0, w.objNo, OM_NONEXISTENT, true, OM_PENDING);
        memOm = memObjMaps[ic.objMapPtrId];
        if (w.objNo < sizeof(memOm.states) && memOm.states[w.objNo] == OM_PENDING) {
          memOm.states[w.objNo] = OM_NONEXISTENT;
          memObjMaps[ic.objMapPtrId] = memOm;
        }
      }
      WriteBlockFinishIo(w.imgId, false);
      FinishWorker(wid);
      return;
    }
  }

  // 4. WK_COR_READ (Copy-on-Read triggering CopyupRequest without WriteBlockImageDispatch)
  fun StepCorRead(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var cid: int;
    var cw: tWorkerState;
    var rd: (present: bool, payload: int);
    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    ic = clients[w.imgId];
    if (w.objNo < 0 || w.objNo >= ic.size) {
      FinishWorker(wid);
      return;
    }
    if (ic.parentMd.poolId == -1 || !ic.parentMd.hasHeadOverlap || w.objNo >= ic.parentMd.overlap) {
      FinishWorker(wid);
      return;
    }
    if ((cfg.fixCorObjMapUaf || cfg.fixFlattenVsSnap) && ic.writeBlockers > 0) {
      // With fix enabled, do not start CoR copyup while writes/copyups are blocked!
      FinishWorker(wid);
      return;
    }
    rd = RadosRead(w.imgId, w.objNo, 0);
    if (rd.present) {
      FinishWorker(wid);
      return;
    }
    if (w.objNo in ic.copyupList) {
      FinishWorker(wid);
      return;
    }
    cid = SpawnCopyup(w.imgId, w.objNo, true, false, false, -1);
    if (w.flagA && cid in copyups) {
      cw = workers[copyups[cid].ownerWid];
      cw.flagA = true;
      workers[copyups[cid].ownerWid] = cw;
    }
    FinishWorker(wid);
  }

  fun SpawnCopyup(
    imgId: int,
    objNo: int,
    isCoR: bool,
    isFlatten: bool,
    deepFlatten: bool,
    firstWriterWid: int
  ): int {
    var cid: int;
    var w: tWorkerState;
    var cwid: int;
    var ic: tImageCtx;
    var emptySeq: seq[int];
    var pend: seq[int];

    nextCopyupId = nextCopyupId + 1;
    cid = nextCopyupId;
    if (firstWriterWid != -1) {
      pend += (0, firstWriterWid);
    }

    w = DefaultWorker(0, this, WK_COPYUP);
    w.imgId = imgId;
    w.objNo = objNo;
    w.copyupId = cid;
    cwid = SpawnWorker(w);

    copyups[cid] = (
      cid = cid,
      imgId = imgId,
      objNo = objNo,
      ownerWid = cwid,
      appendPermitted = true,
      isCoR = isCoR,
      isFlatten = isFlatten,
      deepFlatten = deepFlatten,
      parentData = 0,
      parentExists = false,
      pendingOmUpdates = 0,
      snapIds = emptySeq,
      pendingWriters = pend,
      restartWriters = emptySeq,
      done = false,
      rc = RBD_OK
    );

    ic = clients[imgId];
    ic.copyupList[objNo] = cid;
    ic.inFlightCopyups = ic.inFlightCopyups + 1;
    clients[imgId] = ic;
    return cid;
  }

  // 5. WK_COPYUP (CopyupRequest state machine)
  // @ceph-anchor src/librbd/io/CopyupRequest.cc:handle_read_from_parent
  // @ceph-anchor src/librbd/io/CopyupRequest.cc:update_object_maps
  // @ceph-anchor src/librbd/io/CopyupRequest.cc:copyup
  fun StepCopyup(wid: int) {
    var w: tWorkerState;
    var cu: tCopyupState;
    var ic: tImageCtx;
    var pData: int;
    var i: int;
    var sid: int;
    var headState: tObjMapState;
    var snapState: tObjMapState;
    var copyOnRead: bool;
    var memOm: tMemObjMap;
    var uw: tWorkerState;
    var uwid: int;
    var wrWid: int;
    var wrW: tWorkerState;
    var obj: tRadosObj;
    var tr: seq[int];
    var rc: tRbdErr;
    var spawnedUpdates: int;

    w = workers[wid];
    if (!(w.copyupId in copyups)) {
      FinishWorker(wid);
      return;
    }
    cu = copyups[w.copyupId];
    if (!(cu.imgId in clients) || !(cu.imgId in headers) || !headers[cu.imgId].present) {
      FinishCopyup(w.copyupId, RBD_ENOENT);
      FinishWorker(wid);
      return;
    }
    ic = clients[cu.imgId];

    if (w.step == 0) {
      if (ic.parentMd.poolId != -1 && ic.parentMd.hasHeadOverlap && cu.objNo < ic.parentMd.overlap) {
        pData = LogicalRead(ic.parentMd.imgId, ic.parentMd.snapId, cu.objNo, 0);
        if (pData < 0) {
          FinishCopyup(cu.cid, RBD_ENOENT);
          FinishWorker(wid);
          return;
        }
        cu.parentData = pData;
        cu.parentExists = (pData > 0);
      } else {
        cu.parentData = 0;
        cu.parentExists = false;
      }

      // disable_append_requests() — subsequent writers go to m_restart_requests!
      cu.appendPermitted = false;

      // Capture m_snap_ids using image_ctx->snaps.rbegin()..rend()
      if (cu.parentData > 0) {
        i = sizeof(ic.snaps) - 1;
        while (i >= 0) {
          cu.snapIds += (sizeof(cu.snapIds), ic.snaps[i]);
          i = i - 1;
        }
      }
      copyups[cu.cid] = cu;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      ic = clients[cu.imgId];
      if (!ic.featObjectMap || ic.objMapPtrId < 0) {
        w.step = 2;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      copyOnRead = (sizeof(cu.pendingWriters) == 0);
      headState = OM_EXISTS;
      if (copyOnRead && sizeof(cu.snapIds) > 0 && ic.featFastDiff) {
        headState = OM_EXISTS_CLEAN;
      }
      if (ic.featFastDiff && sizeof(cu.snapIds) >= 2 && cu.snapIds[0] > cu.snapIds[1]) {
        announce eRbdSpecFastDiff, format("snapc_order: copyup inverted FAST_DIFF states on img {0} obj {1} (first snap {2} > second snap {3})",
          cu.imgId, cu.objNo, cu.snapIds[0], cu.snapIds[1]);
      }

      spawnedUpdates = 0;
      i = 0;
      while (i < sizeof(cu.snapIds)) {
        sid = cu.snapIds[i];
        snapState = OM_EXISTS;
        if (ic.featFastDiff && i > 0) {
          snapState = OM_EXISTS_CLEAN;
        }
        uw = DefaultWorker(0, this, WK_OBJMAP_UPDATE);
        uw.imgId = cu.imgId;
        uw.snapId = sid;
        uw.objNo = cu.objNo;
        uw.copyupId = cu.cid;
        uw.val = 1;
        if (snapState == OM_EXISTS_CLEAN) {
          uw.val = 3;
        }
        uw.memOmPtrId = ic.objMapPtrId;
        uw.flagA = w.flagA;
        if (ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps) {
          memOm = memObjMaps[ic.objMapPtrId];
          memOm.inFlightUpdates = memOm.inFlightUpdates + 1;
          if (cfg.fixCorObjMapUaf) {
            memOm.refCount = memOm.refCount + 1;
          }
          memObjMaps[ic.objMapPtrId] = memOm;
        }
        uwid = SpawnWorker(uw);
        spawnedUpdates = spawnedUpdates + 1;
        i = i + 1;
      }

      if (cu.parentData > 0 || sizeof(cu.pendingWriters) > 0) {
        uw = DefaultWorker(0, this, WK_OBJMAP_UPDATE);
        uw.imgId = cu.imgId;
        uw.snapId = 0;
        uw.objNo = cu.objNo;
        uw.copyupId = cu.cid;
        uw.val = 1;
        if (headState == OM_EXISTS_CLEAN) {
          uw.val = 3;
        }
        uw.memOmPtrId = ic.objMapPtrId;
        uw.flagA = w.flagA;
        if (ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps) {
          memOm = memObjMaps[ic.objMapPtrId];
          memOm.inFlightUpdates = memOm.inFlightUpdates + 1;
          if (cfg.fixCorObjMapUaf) {
            memOm.refCount = memOm.refCount + 1;
          }
          memObjMaps[ic.objMapPtrId] = memOm;
        }
        uwid = SpawnWorker(uw);
        spawnedUpdates = spawnedUpdates + 1;
      }

      if (spawnedUpdates > 0) {
        cu = copyups[cu.cid];
        cu.pendingOmUpdates = spawnedUpdates;
        copyups[cu.cid] = cu;
        w.step = 2;
        workers[wid] = w;
        BlockWorker(wid);
        return;
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // handle_update_object_maps(r) -> copyup()
      if (cu.rc != RBD_OK) {
        FinishCopyup(cu.cid, cu.rc);
        FinishWorker(wid);
        return;
      }
      if (w.flagC) {
        // RADOS copyup op failed with -EIO in CopyupRequest::handle_copyup(r < 0)
        // @ceph-anchor src/librbd/io/CopyupRequest.cc:handle_copyup
        if (!cfg.fixCopyupRemoveGuard) {
          // Upstream CopyupRequest.cc:523,526: calls complete_requests(false, r) -> remove_from_list() (#1)
          // BEFORE finish(0) -> complete_requests(true, 0) -> remove_from_list() (#2)
          CompleteCopyupRequests(cu.cid, false, RBD_EIO);
          w.step = 3;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        } else {
          // Fixed: wait until pending_copyups == 0 and run remove_from_list() / complete_requests() once
          cu.rc = RBD_EIO;
          copyups[cu.cid] = cu;
          w.step = 3;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
      }
      ic = clients[cu.imgId];
      if (cu.parentData > 0) {
        RadosCopyup(cu.imgId, cu.objNo, cu.parentData, false);
      } else if (sizeof(cu.pendingWriters) > 0) {
        RadosCopyup(cu.imgId, cu.objNo, 0, false);
      }

      if (sizeof(cu.pendingWriters) > 0) {
        i = 0;
        while (i < sizeof(cu.pendingWriters)) {
          wrWid = cu.pendingWriters[i];
          if (wrWid in workers) {
            wrW = workers[wrWid];
            if (wrW.flagA && ic.featEncrypted) {
              obj = GetRadosObj(cu.imgId, cu.objNo);
              if (!cfg.fixDeepCopyCrypto) {
                obj.headCryptoCorrupt = true;
                PutRadosObj(cu.imgId, cu.objNo, obj);
              } else {
                if (obj.headExists && obj.headData != cu.parentData && cu.parentData == 0) {
                  wrW.savedRc = RBD_EEXIST;
                  workers[wrWid] = wrW;
                }
              }
            }
            if (wrW.savedRc == RBD_OK) {
              rc = RadosWrite(cu.imgId, cu.objNo, wrW.val, ic.snapcSeq, ic.snapcSnaps, false, false);
              if (rc == RBD_OK) {
                tr = truthHead[cu.imgId];
                if (cu.objNo < sizeof(tr)) {
                  tr[cu.objNo] = wrW.val;
                  truthHead[cu.imgId] = tr;
                }
              }
            }
          }
          i = i + 1;
        }
      }

      FinishCopyup(cu.cid, RBD_OK);
      FinishWorker(wid);
      return;
    }

    if (w.step == 3) {
      // CopyupRequest::handle_copyup pending_copyups == 0 -> finish(0) -> complete_requests(true, 0) -> remove_from_list() (#2)
      FinishCopyup(cu.cid, RBD_EIO);
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/io/CopyupRequest.cc:remove_from_list
  fun RemoveCopyupFromList(imgId: int, objNo: int, cid: int) {
    var ic: tImageCtx;
    var victimCid: int;
    if (!(imgId in clients)) {
      return;
    }
    ic = clients[imgId];
    if (objNo in ic.copyupList) {
      victimCid = ic.copyupList[objNo];
      if (!cfg.fixCopyupRemoveGuard) {
        // Upstream CopyupRequest.cc:572-579: missing it->second == this guard
        ic.copyupList -= (objNo);
        clients[imgId] = ic;
        if (victimCid != cid) {
          announce eRbdSpecSafety, format("copyup_remove_guard: CopyupRequest {0} erased active CopyupRequest {1} from copyup_list on img {2} obj {3}",
            cid, victimCid, imgId, objNo);
        }
        return;
      }
      if (victimCid == cid) {
        ic.copyupList -= (objNo);
        clients[imgId] = ic;
      }
    }
  }

  // @ceph-anchor src/librbd/io/CopyupRequest.cc:complete_requests
  fun CompleteCopyupRequests(cid: int, overrideRestartRetval: bool, rc: tRbdErr) {
    var cu: tCopyupState;
    var i: int;
    var wid: int;
    var w: tWorkerState;
    var restartRc: tRbdErr;
    var emptySeq: seq[int];
    if (!(cid in copyups)) {
      return;
    }
    cu = copyups[cid];
    RemoveCopyupFromList(cu.imgId, cu.objNo, cid);

    i = 0;
    while (i < sizeof(cu.pendingWriters)) {
      wid = cu.pendingWriters[i];
      if (wid in workers) {
        w = workers[wid];
        w.savedRc = rc;
        workers[wid] = w;
        WakeWorker(wid);
      }
      i = i + 1;
    }
    cu.pendingWriters = emptySeq;

    restartRc = rc;
    if (overrideRestartRetval) {
      restartRc = RBD_ERESTART;
    }
    i = 0;
    while (i < sizeof(cu.restartWriters)) {
      wid = cu.restartWriters[i];
      if (wid in workers) {
        w = workers[wid];
        w.savedRc = restartRc;
        workers[wid] = w;
        WakeWorker(wid);
      }
      i = i + 1;
    }
    cu.restartWriters = emptySeq;
    copyups[cid] = cu;
  }

  fun FinishCopyup(cid: int, rc: tRbdErr) {
    var cu: tCopyupState;
    if (!(cid in copyups)) {
      return;
    }
    cu = copyups[cid];
    cu.done = true;
    cu.rc = rc;
    copyups[cid] = cu;

    CompleteCopyupRequests(cid, true, rc);
    if (cu.imgId in clients) {
      NotifyCopyupDrained(cu.imgId);
    }
    copyups -= (cid);
  }

  // 6. WK_OBJMAP_UPDATE (object_map::UpdateRequest)
  // @ceph-anchor src/librbd/object_map/UpdateRequest.cc:handle_update_object_map
  // @ceph-anchor src/librbd/object_map/UpdateRequest.cc:update_in_memory_object_map
  fun StepObjMapUpdate(wid: int) {
    var w: tWorkerState;
    var memOm: tMemObjMap;
    var newState: tObjMapState;
    var rc: tRbdErr;
    var cu: tCopyupState;
    w = workers[wid];
    newState = OM_EXISTS;
    if (w.val == 0) { newState = OM_NONEXISTENT; }
    else if (w.val == 2) { newState = OM_PENDING; }
    else if (w.val == 3) { newState = OM_EXISTS_CLEAN; }

    if (w.step == 0) {
      if (w.flagA) {
        rc = RBD_EIO;
      } else {
        rc = ClsObjectMapUpdate(w.imgId, w.snapId, w.objNo, newState, false, OM_NONEXISTENT);
      }
      w.savedRc = rc;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (w.memOmPtrId >= 0 && w.memOmPtrId in memObjMaps) {
        memOm = memObjMaps[w.memOmPtrId];
        if (!memOm.alive) {
          announce eRbdSpecMemory, format("cor_objmap_uaf: UpdateRequest dereferenced freed ObjectMap ptr {0} on img {1} after SnapshotRollback::apply",
            w.memOmPtrId, w.imgId);
          NotifyCopyupOmUpdateDone(w.copyupId, w.savedRc);
          FinishWorker(wid);
          return;
        }

        if (w.savedRc != RBD_OK) {
          // object_map::Request::should_complete(r < 0) -> Request::invalidate()
          SetSnapInvalidFlags(w.imgId, w.snapId, true, true);
        }

        if (w.snapId == 0) {
          if (w.savedRc != RBD_OK) {
            if (!cfg.fixCorObjMapUaf) {
              if (w.objNo < sizeof(memOm.states)) {
                memOm.states[w.objNo] = newState;
                memObjMaps[w.memOmPtrId] = memOm;
              }
              announce eRbdSpecFastDiff, format("cor_objmap_uaf: UpdateRequest mutated in-memory ObjectMap on RADOS error on img {0} obj {1}",
                w.imgId, w.objNo);
            }
          } else {
            if (w.objNo < sizeof(memOm.states)) {
              memOm.states[w.objNo] = newState;
              memObjMaps[w.memOmPtrId] = memOm;
            }
          }
        }

        memOm = memObjMaps[w.memOmPtrId];
        memOm.inFlightUpdates = memOm.inFlightUpdates - 1;
        if (cfg.fixCorObjMapUaf) {
          memOm.refCount = memOm.refCount - 1;
          if (memOm.refCount <= 0 && memOm.inFlightUpdates == 0) {
            memOm.alive = false;
          }
        }
        memObjMaps[w.memOmPtrId] = memOm;
      }
      NotifyCopyupOmUpdateDone(w.copyupId, w.savedRc);
      FinishWorker(wid);
      return;
    }
  }

  fun NotifyCopyupOmUpdateDone(cid: int, rc: tRbdErr) {
    var cu: tCopyupState;
    if (cid <= 0 || !(cid in copyups)) {
      return;
    }
    cu = copyups[cid];
    if (rc != RBD_OK && cu.rc == RBD_OK) {
      cu.rc = rc;
    }
    if (cu.pendingOmUpdates > 0) {
      cu.pendingOmUpdates = cu.pendingOmUpdates - 1;
      copyups[cid] = cu;
      if (cu.pendingOmUpdates == 0) {
        WakeWorker(cu.ownerWid);
      }
    }
  }

  // 7. WK_SNAP_CREATE (operation::SnapshotCreateRequest + object_map::SnapshotCreateRequest)
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:send_suspend_requests
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:send_suspend_aio
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:handle_suspend_aio
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:send_allocate_snap_id
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:send_create_snap
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:handle_create_snap
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:send_create_object_map
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:send_release_snap_id
  // @ceph-anchor src/librbd/operation/SnapshotCreateRequest.cc:send_notify_unquiesce
  // @ceph-anchor src/librbd/object_map/SnapshotCreateRequest.cc:send_write_map
  // @ceph-anchor src/librbd/object_map/SnapshotCreateRequest.cc:send_add_snapshot
  // @ceph-anchor src/librbd/object_map/Request.cc:should_complete
  // @ceph-anchor src/librbd/object_map/Request.cc:invalidate
  // @ceph-anchor src/librbd/object_map/Request.h:filter_return_code
  fun StepSnapCreate(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var rc: tRbdErr;
    var headOm: tObjMapObj;
    var memOm: tMemObjMap;
    var nsType: tSnapNsType;
    var i: int;

    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }

    if (w.step == 0) {
      if (!AcquireOpSlot(w.imgId, OP_SNAP_CREATE, wid)) {
        return;
      }
      if (cfg.fixSnapRmVsCreate || cfg.fixFlattenVsSnap) {
        if (!AcquireMetaOpSlot(w.imgId, wid)) {
          return;
        }
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (!WriteBlockStart(w.imgId, wid, cfg.fixFlattenVsSnap || cfg.fixCorObjMapUaf)) {
        w = workers[wid];
        w.step = 2;
        workers[wid] = w;
        return;
      }
      w = workers[wid];
      if (w.flagB) {
        w.savedRc = RBD_EIO;
      } else {
        w.savedRc = RBD_OK;
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      if (w.savedRc != RBD_OK) {
        if (cfg.fixWriteBlockHang) {
          WriteBlockUnblock(w.imgId);
        }
        FinishWorker(wid);
        return;
      }
      w.writesBlocked = true;
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      nextSnapIdGen = nextSnapIdGen + 1;
      w.snapId = nextSnapIdGen;
      allocatedSnaps[w.snapId] = w.imgId;
      w.step = 4;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 4) {
      ic = clients[w.imgId];
      w.sizeSnap = ic.size;
      w.parentSnap = ic.parentMd;
      nsType = SNAP_NS_USER;
      if (w.aux == 2) {
        nsType = SNAP_NS_MIRROR;
      }
      rc = ClsSnapshotAdd(w.imgId, w.snapId, w.val, nsType, w.flagC);
      if (rc == RBD_ESTALE) {
        w.flagC = false;
        if (cfg.fixClsRbdGuards) {
          if (w.snapId in allocatedSnaps) {
            allocatedSnaps -= (w.snapId);
          }
        }
        w.step = 3;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      if (rc != RBD_OK) {
        if (w.snapId in allocatedSnaps) {
          allocatedSnaps -= (w.snapId);
        }
        if (w.writesBlocked) {
          WriteBlockUnblock(w.imgId);
        }
        FinishWorker(wid);
        return;
      }
      w.step = 5;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 5) {
      ic = clients[w.imgId];
      if (!ic.featObjectMap) {
        w.step = 7;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      headOm = GetDiskObjMap(w.imgId, 0);
      w.savedOmStates = headOm.states;
      w.step = 6;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 6) {
      ic = clients[w.imgId];
      if (w.flagA) {
        if (!cfg.fixSnapObjMapErr) {
          w.savedRc = RBD_OK;
        } else {
          SetSnapInvalidFlags(w.imgId, w.snapId, true, ic.featFastDiff);
          if (ic.featFastDiff) {
            SetSnapInvalidFlags(w.imgId, 0, false, true);
          }
          w.savedRc = RBD_EIO;
        }
        w.step = 7;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      PutDiskObjMap(w.imgId, w.snapId, (present = true, states = w.savedOmStates));

      if (ic.featFastDiff) {
        ClsObjectMapSnapAdd(w.imgId);
        if (ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps && memObjMaps[ic.objMapPtrId].alive) {
          memOm = memObjMaps[ic.objMapPtrId];
          i = 0;
          while (i < sizeof(memOm.states)) {
            if (memOm.states[i] == OM_EXISTS) {
              memOm.states[i] = OM_EXISTS_CLEAN;
            }
            i = i + 1;
          }
          memObjMaps[ic.objMapPtrId] = memOm;
        }
      }
      w.step = 7;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 7) {
      h = headers[w.imgId];
      nsType = SNAP_NS_USER;
      if (w.aux == 2) {
        nsType = SNAP_NS_MIRROR;
      }
      if (w.snapId in h.snaps) {
        ds = h.snaps[w.snapId];
        ClientUpdateSnapContext(w.imgId, w.snapId, w.val, nsType, ds.size, ds.parent, ds.objMapInvalid, ds.fastDiffInvalid);
      }
      if (w.writesBlocked) {
        WriteBlockUnblock(w.imgId);
        w.writesBlocked = false;
        workers[wid] = w;
      }
      FinishWorker(wid);
      return;
    }
  }

  // 8. WK_SNAP_REMOVE (operation::SnapshotRemoveRequest + object_map::SnapshotRemoveRequest + image::DetachChildRequest)
  // @ceph-anchor src/librbd/operation/SnapshotRemoveRequest.cc:handle_get_snap
  // @ceph-anchor src/librbd/operation/SnapshotRemoveRequest.cc:list_children
  // @ceph-anchor src/librbd/operation/SnapshotRemoveRequest.cc:detach_stale_child
  // @ceph-anchor src/librbd/operation/SnapshotRemoveRequest.cc:detach_child
  // @ceph-anchor src/librbd/operation/SnapshotRemoveRequest.cc:remove_object_map
  // @ceph-anchor src/librbd/image/DetachChildRequest.cc:clone_v2_child_detach
  // @ceph-anchor src/librbd/image/DetachChildRequest.cc:handle_clone_v2_get_snapshot
  // @ceph-anchor src/librbd/object_map/SnapshotRemoveRequest.cc:handle_load_map
  // @ceph-anchor src/librbd/object_map/SnapshotRemoveRequest.cc:remove_snapshot
  // @ceph-anchor src/librbd/object_map/SnapshotRemoveRequest.cc:handle_remove_snapshot
  fun StepSnapRemove(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var ph: tRadosHeader;
    var pds: tDiskSnap;
    var par: tParentSpec;
    var sid: int;
    var bestNext: int;
    var snapOm: tObjMapObj;
    var rc: tRbdErr;
    var memOm: tMemObjMap;
    var pm: tPoolMeta;
    var pkey: int;
    var chSet: set[int];
    var i: int;

    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }

    if (w.step == 0) {
      if (!AcquireOpSlot(w.imgId, OP_SNAP_REMOVE, wid)) {
        return;
      }
      if (cfg.fixSnapRmVsCreate) {
        if (!AcquireMetaOpSlot(w.imgId, wid)) {
          return;
        }
      }
      w = workers[wid];
      h = headers[w.imgId];
      w.snapId = 0;
      if (w.aux > 0 && w.aux in h.snaps) {
        w.snapId = w.aux;
      } else {
        foreach (sid in keys(h.snaps)) {
          if (h.snaps[sid].name == w.val) {
            w.snapId = sid;
          }
        }
      }
      if (w.snapId == 0) {
        FinishWorker(wid);
        return;
      }
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      h = headers[w.imgId];
      if (!(w.snapId in h.snaps)) {
        FinishWorker(wid);
        return;
      }
      ds = h.snaps[w.snapId];
      if (w.flagA) {
        // Direct cls_rbd::snapshot_remove() read_key -EIO test (Defect 10B)
        w.step = 6;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      if (ds.prot != PROT_UNPROTECTED) {
        FinishWorker(wid);
        return;
      }
      // Upstream SnapshotRemoveRequest::trash_snap() (SnapshotRemoveRequest.cc:67-111):
      // ALWAYS move snapshot to SNAP_NS_TRASH before get_snap() / remove_object_map()
      // so concurrent v2 CloneRequest (cls_rbd::child_attach) rejects it with -ENOENT!
      if (ds.nsType == SNAP_NS_USER) {
        rc = ClsSnapshotTrashAdd(w.imgId, w.snapId, false);
        if (rc != RBD_OK && rc != RBD_EEXIST) {
          FinishWorker(wid);
          return;
        }
        w.trashedSnap = true;
      } else {
        w.trashedSnap = (ds.nsType == SNAP_NS_TRASH);
      }
      h = headers[w.imgId];
      if (!(w.snapId in h.snaps)) {
        FinishWorker(wid);
        return;
      }
      ds = h.snaps[w.snapId];
      w.childAttached = (ds.childCount > 0);
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      if (cfg.fixSnapRmDetach && w.childAttached) {
        FinishWorker(wid);
        return;
      }
      h = headers[w.imgId];
      if (!(w.snapId in h.snaps)) {
        FinishWorker(wid);
        return;
      }
      ds = h.snaps[w.snapId];
      par = ds.parent;
      if (par.poolId != -1 && !HasAnySnapshotOrHeadParent(w.imgId, par, w.snapId)) {
        if (h.featCloneChild) {
          ClsChildDetach(par.imgId, par.snapId, w.imgId);
          if (par.imgId in headers && headers[par.imgId].present && par.snapId in headers[par.imgId].snaps) {
            ph = headers[par.imgId];
            pds = ph.snaps[par.snapId];
            if (pds.nsType == SNAP_NS_TRASH && pds.childCount == 0) {
              ClsSnapshotRemove(par.imgId, par.snapId, false);
              DeleteDiskObjMap(par.imgId, par.snapId);
              ClientRmSnap(par.imgId, par.snapId);
              if (par.snapId in allocatedSnaps) {
                allocatedSnaps -= (par.snapId);
              }
            }
          }
          if (w.childAttached) {
            announce eRbdSpecLayering, format("snap_rm_detach: detached parent img {0} snap {1} from img {2} while live child still attached to snap {3}",
              par.imgId, par.snapId, w.imgId, w.snapId);
          }
        } else {
          pm = pools[h.poolId];
          pkey = ParentChildKey(par.imgId, par.snapId);
          if (pkey in pm.rbdChildrenV1) {
            chSet = pm.rbdChildrenV1[pkey];
            if (w.imgId in chSet) {
              chSet -= (w.imgId);
            }
            pm.rbdChildrenV1[pkey] = chSet;
            pools[h.poolId] = pm;
          }
        }
      }
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      if (!w.flagA && w.childAttached) {
        FinishWorker(wid);
        return;
      }
      ic = clients[w.imgId];
      h = headers[w.imgId];
      if (!(w.snapId in h.snaps)) {
        FinishWorker(wid);
        return;
      }
      ds = h.snaps[w.snapId];
      if (!ic.featObjectMap) {
        w.step = 6;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      w.savedFlags = ds.objMapInvalid;
      w.savedFastDiffInv = ds.fastDiffInvalid;
      if (w.flagC) {
        w.savedFastDiffInv = true;
      }
      bestNext = 0;
      foreach (sid in keys(ic.snapInfo)) {
        if (sid > w.snapId) {
          if (bestNext == 0 || sid < bestNext) {
            bestNext = sid;
          }
        }
      }
      w.nextSnapId = bestNext;
      w.step = 4;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 4) {
      ic = clients[w.imgId];
      if (!ic.featFastDiff) {
        DeleteDiskObjMap(w.imgId, w.snapId);
        w.step = 6;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      snapOm = GetDiskObjMap(w.imgId, w.snapId);
      if (!snapOm.present) {
        if (!cfg.fixSnapObjMapErr) {
          w.step = 6;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        SetSnapInvalidFlags(w.imgId, w.nextSnapId, false, true);
        w.step = 6;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      w.savedOmStates = snapOm.states;
      w.step = 5;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 5) {
      ic = clients[w.imgId];
      if (w.savedFlags || (cfg.fixSnapRmVsCreate && w.savedFastDiffInv)) {
        SetSnapInvalidFlags(w.imgId, w.nextSnapId, false, true);
        DeleteDiskObjMap(w.imgId, w.snapId);
        w.step = 6;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      if (!cfg.fixSnapRmVsCreate && w.savedFastDiffInv) {
        announce eRbdSpecFastDiff, format("fast_diff: snap_rm_vs_create SnapshotRemoveRequest ignored RBD_FLAG_FAST_DIFF_INVALID on img {0} snap {1}", w.imgId, w.snapId);
      }

      rc = ClsObjectMapSnapRemove(w.imgId, w.nextSnapId, w.savedOmStates);
      if (rc == RBD_ENOENT) {
        if (cfg.fixSnapObjMapErr) {
          SetSnapInvalidFlags(w.imgId, w.nextSnapId, false, true);
        }
      } else if (rc == RBD_OK && w.nextSnapId == 0 && ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps && memObjMaps[ic.objMapPtrId].alive) {
        memOm = memObjMaps[ic.objMapPtrId];
        i = 0;
        while (i < sizeof(memOm.states)) {
          if (memOm.states[i] == OM_EXISTS_CLEAN &&
              (i >= sizeof(w.savedOmStates) || w.savedOmStates[i] == OM_EXISTS)) {
            memOm.states[i] = OM_EXISTS;
          }
          i = i + 1;
        }
        memObjMaps[ic.objMapPtrId] = memOm;
      }
      DeleteDiskObjMap(w.imgId, w.snapId);
      w.step = 6;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 6) {
      rc = ClsSnapshotRemove(w.imgId, w.snapId, w.flagA);
      if (rc == RBD_OK) {
        ClientRmSnap(w.imgId, w.snapId);
        if (w.snapId in allocatedSnaps) {
          allocatedSnaps -= (w.snapId);
        }
      }
      FinishWorker(wid);
      return;
    }
  }

  // 9. WK_SNAP_ROLLBACK (operation::SnapshotRollbackRequest + object_map::SnapshotRollbackRequest)
  // @ceph-anchor src/librbd/operation/SnapshotRollbackRequest.cc:send_get_snap_object_map
  // @ceph-anchor src/librbd/operation/SnapshotRollbackRequest.cc:send_rollback_object_map
  // @ceph-anchor src/librbd/operation/SnapshotRollbackRequest.cc:send_rollback_objects
  // @ceph-anchor src/librbd/operation/SnapshotRollbackRequest.cc:apply
  // @ceph-anchor src/librbd/object_map/SnapshotRollbackRequest.cc:send_read_map
  // @ceph-anchor src/librbd/object_map/SnapshotRollbackRequest.cc:send_write_map
  fun StepSnapRollback(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var sid: int;
    var snapOm: tObjMapObj;
    var rolledOm: seq[tObjMapState];
    var i: int;
    var newPid: int;
    var oldPid: int;
    var headOm: tObjMapObj;
    var oldSz: int;
    var newTr: seq[int];
    var oldTr: seq[int];
    var memOm: tMemObjMap;

    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }

    if (w.step == 0) {
      if (!AcquireOpSlot(w.imgId, OP_SNAP_ROLLBACK, wid)) {
        return;
      }
      if (cfg.fixSnapRmVsCreate) {
        if (!AcquireMetaOpSlot(w.imgId, wid)) {
          return;
        }
      }
      w = workers[wid];
      h = headers[w.imgId];
      w.snapId = 0;
      if (w.aux > 0 && w.aux in h.snaps) {
        w.snapId = w.aux;
      } else {
        foreach (sid in keys(h.snaps)) {
          if (h.snaps[sid].name == w.val) {
            w.snapId = sid;
          }
        }
      }
      if (w.snapId == 0) {
        FinishWorker(wid);
        return;
      }
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (!WriteBlockStart(w.imgId, wid, cfg.fixCorObjMapUaf)) {
        w = workers[wid];
        w.step = 2;
        workers[wid] = w;
        return;
      }
      w = workers[wid];
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      w.writesBlocked = true;
      h = headers[w.imgId];
      if (!(w.snapId in h.snaps)) {
        WriteBlockUnblock(w.imgId);
        FinishWorker(wid);
        return;
      }
      ds = h.snaps[w.snapId];
      w.sizeSnap = ds.size;
      w.savedFlags = ds.objMapInvalid;
      w.savedFastDiffInv = ds.fastDiffInvalid;
      if (h.size != ds.size) {
        // Upstream SnapshotRollbackRequest::send_resize_image() runs ResizeRequest (Trim/Grow)!
        oldSz = h.size;
        ic = clients[w.imgId];
        if (ds.size < oldSz) {
          i = ds.size;
          while (i < oldSz) {
            RadosRemove(w.imgId, i, ic.dataCtxSnapcSeq, ic.dataCtxSnapcSnaps);
            i = i + 1;
          }
        }
        h.size = ds.size;
        if (h.parent.poolId != -1 && h.parent.hasHeadOverlap && h.parent.overlap > ds.size) {
          h.parent.overlap = ds.size;
        }
        headers[w.imgId] = h;
        ic.size = ds.size;
        ic.parentMd = h.parent;
        clients[w.imgId] = ic;
        if (ic.featObjectMap) {
          ClsObjectMapResize(w.imgId, ds.size);
          if (ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps && memObjMaps[ic.objMapPtrId].alive) {
            headOm = GetDiskObjMap(w.imgId, 0);
            memOm = memObjMaps[ic.objMapPtrId];
            memOm.states = headOm.states;
            memObjMaps[ic.objMapPtrId] = memOm;
          }
        }
        oldTr = truthHead[w.imgId];
        newTr = default(seq[int]);
        i = 0;
        while (i < ds.size) {
          if (i < sizeof(oldTr)) {
            newTr += (sizeof(newTr), oldTr[i]);
          } else {
            newTr += (sizeof(newTr), 0);
          }
          i = i + 1;
        }
        truthHead[w.imgId] = newTr;
      }
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      ic = clients[w.imgId];
      if (!cfg.fixRollbackFastDiff) {
        if (ic.featObjectMap) {
          snapOm = GetDiskObjMap(w.imgId, w.snapId);
          if (snapOm.present) {
            PutDiskObjMap(w.imgId, 0, (present = true, states = snapOm.states));
          }
        }
      } else {
        // Fix (2-phase rollback): pre-mark HEAD with conservative union of existing HEAD
        // and target-snap objects (clearing EXISTS_CLEAN -> EXISTS and marking objects that
        // exist in target snap as EXISTS) BEFORE rolling back RADOS objects, so concurrent
        // DiffIterate is linearizable at every step and -EIO never clobbers HEAD to NONEXISTENT!
        if (ic.featObjectMap) {
          headOm = GetDiskObjMap(w.imgId, 0);
          snapOm = GetDiskObjMap(w.imgId, w.snapId);
          if (headOm.present) {
            rolledOm = MakeEmptyObjMap(w.sizeSnap);
            i = 0;
            while (i < w.sizeSnap) {
              if (i < sizeof(headOm.states) && headOm.states[i] != OM_NONEXISTENT) {
                rolledOm[i] = OM_EXISTS;
              }
              if (snapOm.present && i < sizeof(snapOm.states) && snapOm.states[i] != OM_NONEXISTENT) {
                rolledOm[i] = OM_EXISTS;
              }
              i = i + 1;
            }
            PutDiskObjMap(w.imgId, 0, (present = true, states = rolledOm));
            if (ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps && memObjMaps[ic.objMapPtrId].alive) {
              memOm = memObjMaps[ic.objMapPtrId];
              memOm.states = rolledOm;
              memObjMaps[ic.objMapPtrId] = memOm;
            }
          }
        }
      }
      w.step = 4;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 4) {
      ic = clients[w.imgId];
      if (w.flagA) {
        if (!cfg.fixRollbackFastDiff) {
          announce eRbdSpecFastDiff, format("rollback_fast_diff: HEAD object map overwritten before failed rollback_objects on img {0}", w.imgId);
        }
        WriteBlockUnblock(w.imgId);
        FinishWorker(wid);
        return;
      }
      i = 0;
      while (i < w.sizeSnap) {
        RadosRollback(w.imgId, i, w.snapId, ic.dataCtxSnapcSeq, ic.dataCtxSnapcSnaps);
        i = i + 1;
      }
      if (w.imgId in truthSnaps && w.snapId in truthSnaps[w.imgId]) {
        truthHead[w.imgId] = truthSnaps[w.imgId][w.snapId];
      }
      w.step = 5;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 5) {
      ic = clients[w.imgId];
      if (cfg.fixRollbackFastDiff && ic.featObjectMap) {
        snapOm = GetDiskObjMap(w.imgId, w.snapId);
        if (snapOm.present) {
          rolledOm = snapOm.states;
          if (ic.featFastDiff) {
            i = 0;
            while (i < sizeof(rolledOm)) {
              if (rolledOm[i] == OM_EXISTS_CLEAN) {
                rolledOm[i] = OM_EXISTS;
              }
              i = i + 1;
            }
          }
          PutDiskObjMap(w.imgId, 0, (present = true, states = rolledOm));
        }
        if (w.savedFlags || w.savedFastDiffInv) {
          SetSnapInvalidFlags(w.imgId, 0, w.savedFlags, w.savedFastDiffInv || w.savedFlags);
        }
      }
      if (ic.featObjectMap) {
        headOm = GetDiskObjMap(w.imgId, 0);
        if (headOm.present) {
          newPid = AllocMemObjMap(w.imgId, headOm.states);
        } else {
          newPid = AllocMemObjMap(w.imgId, MakeEmptyObjMap(ic.size));
        }
        oldPid = ic.objMapPtrId;
        ic.objMapPtrId = newPid;
        clients[w.imgId] = ic;
        if (oldPid >= 0) {
          FreeOrReleaseMemObjMap(oldPid);
        }
      }
      if (w.writesBlocked) {
        WriteBlockUnblock(w.imgId);
        w.writesBlocked = false;
        workers[wid] = w;
      }
      FinishWorker(wid);
      return;
    }
  }

  // 10. WK_SNAP_PROTECT (operation::SnapshotProtectRequest)
  // @ceph-anchor src/librbd/operation/SnapshotProtectRequest.cc:verify_and_send_protect_snap
  fun StepSnapProtect(wid: int) {
    var w: tWorkerState;
    var h: tRadosHeader;
    var sid: int;
    var ds: tDiskSnap;
    w = workers[wid];
    if (!(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    if (w.step == 0) {
      if (cfg.fixUnprotectRace) {
        if (!AcquireOpSlot(w.imgId, OP_SNAP_PROTECT, wid)) {
          return;
        }
        if (cfg.fixSnapRmVsCreate) {
          if (!AcquireMetaOpSlot(w.imgId, wid)) {
            return;
          }
        }
      }
      w = workers[wid];
      h = headers[w.imgId];
      w.snapId = 0;
      if (w.aux > 0 && w.aux in h.snaps) {
        w.snapId = w.aux;
      } else {
        foreach (sid in keys(h.snaps)) {
          if (h.snaps[sid].name == w.val) {
            w.snapId = sid;
          }
        }
      }
      if (w.snapId == 0) {
        FinishWorker(wid);
        return;
      }
      ds = h.snaps[w.snapId];
      if (ds.prot == PROT_PROTECTED) {
        FinishWorker(wid);
        return;
      }
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }
    if (w.step == 1) {
      ClsSetProtectionStatus(w.imgId, w.snapId, PROT_PROTECTED, cfg.fixUnprotectRace, PROT_UNPROTECTED);
      FinishWorker(wid);
      return;
    }
  }

  // 11. WK_SNAP_UNPROTECT (operation::SnapshotUnprotectRequest)
  // @ceph-anchor src/librbd/operation/SnapshotUnprotectRequest.cc:verify_and_send_unprotect_snap_start
  // @ceph-anchor src/librbd/operation/SnapshotUnprotectRequest.cc:send_scan_pool_children
  // @ceph-anchor src/librbd/operation/SnapshotUnprotectRequest.cc:send_unprotect_snap_finish
  // @ceph-anchor src/librbd/operation/SnapshotUnprotectRequest.cc:send_unprotect_snap_rollback
  fun StepSnapUnprotect(wid: int) {
    var w: tWorkerState;
    var h: tRadosHeader;
    var ds: tDiskSnap;
    var sid: int;
    var pkey: int;
    var pm: tPoolMeta;
    var rc: tRbdErr;
    w = workers[wid];
    if (!(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }

    if (w.step == 0) {
      if (cfg.fixUnprotectRace) {
        if (!AcquireOpSlot(w.imgId, OP_SNAP_PROTECT, wid)) {
          return;
        }
        if (cfg.fixSnapRmVsCreate) {
          if (!AcquireMetaOpSlot(w.imgId, wid)) {
            return;
          }
        }
      }
      w = workers[wid];
      h = headers[w.imgId];
      w.snapId = 0;
      if (w.aux > 0 && w.aux in h.snaps) {
        w.snapId = w.aux;
      } else {
        foreach (sid in keys(h.snaps)) {
          if (h.snaps[sid].name == w.val) {
            w.snapId = sid;
          }
        }
      }
      if (w.snapId == 0) {
        FinishWorker(wid);
        return;
      }
      ds = h.snaps[w.snapId];
      if (ds.prot == PROT_UNPROTECTED) {
        FinishWorker(wid);
        return;
      }
      rc = ClsSetProtectionStatus(w.imgId, w.snapId, PROT_UNPROTECTING, cfg.fixUnprotectRace, PROT_PROTECTED);
      if (rc != RBD_OK) {
        FinishWorker(wid);
        return;
      }
      w.savedBool = false;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      pkey = ParentChildKey(w.imgId, w.snapId);
      pm = pools[1];
      if (pkey in pm.rbdChildrenV1 && sizeof(pm.rbdChildrenV1[pkey]) > 0) {
        w.savedBool = true;
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      pkey = ParentChildKey(w.imgId, w.snapId);
      pm = pools[2];
      if (pkey in pm.rbdChildrenV1 && sizeof(pm.rbdChildrenV1[pkey]) > 0) {
        w.savedBool = true;
      }
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      if (w.savedBool) {
        ClsSetProtectionStatus(w.imgId, w.snapId, PROT_PROTECTED, true, PROT_UNPROTECTING);
      } else {
        ClsSetProtectionStatus(w.imgId, w.snapId, PROT_UNPROTECTED, cfg.fixUnprotectRace, PROT_UNPROTECTING);
      }
      FinishWorker(wid);
      return;
    }
  }

  // 12. WK_SNAP_TRASH_ADD, WK_SNAP_RENAME, WK_SET_SNAP_LIMIT
  fun StepSnapTrashAdd(wid: int) {
    var w: tWorkerState;
    var h: tRadosHeader;
    var sid: int;
    w = workers[wid];
    if (w.imgId in headers && headers[w.imgId].present) {
      h = headers[w.imgId];
      w.snapId = 0;
      if (w.aux > 0 && w.aux in h.snaps) {
        w.snapId = w.aux;
      } else {
        foreach (sid in keys(h.snaps)) {
          if (h.snaps[sid].name == w.val) {
            w.snapId = sid;
          }
        }
      }
      if (w.snapId > 0) {
        ClsSnapshotTrashAdd(w.imgId, w.snapId, w.flagA);
      }
    }
    FinishWorker(wid);
  }

  fun StepSnapRename(wid: int) {
    var w: tWorkerState;
    var h: tRadosHeader;
    var sid: int;
    w = workers[wid];
    if (w.imgId in headers && headers[w.imgId].present) {
      h = headers[w.imgId];
      w.snapId = 0;
      if (w.aux > 0 && w.aux in h.snaps) {
        w.snapId = w.aux;
      } else {
        foreach (sid in keys(h.snaps)) {
          if (h.snaps[sid].name == w.val) {
            w.snapId = sid;
          }
        }
      }
      if (w.snapId > 0) {
        ClsSnapshotRename(w.imgId, w.snapId, w.objNo, w.flagA);
      }
    }
    FinishWorker(wid);
  }

  fun StepSetSnapLimit(wid: int) {
    var w: tWorkerState;
    var h: tRadosHeader;
    w = workers[wid];
    if (w.imgId in headers && headers[w.imgId].present) {
      h = headers[w.imgId];
      h.snapLimit = w.objNo;
      headers[w.imgId] = h;
    }
    FinishWorker(wid);
  }

  // 13. WK_CLONE (image::CloneRequest: v1 & v2 clones, including 3-level chains GP -> P -> GC)
  // @ceph-anchor src/librbd/image/CloneRequest.cc:handle_validate_child
  // @ceph-anchor src/librbd/image/CloneRequest.cc:handle_create_child
  fun StepClone(wid: int) {
    var w: tWorkerState;
    var ph: tRadosHeader;
    var pds: tDiskSnap;
    var pm: tPoolMeta;
    var sid: int;
    var pSnapId: int;
    var cloneV2: bool;
    var par: tParentSpec;
    var chSet: set[int];
    var pkey: int;
    var tr: seq[int];
    var i: int;
    var pv: int;
    var h: tRadosHeader;
    var ic: tImageCtx;

    w = workers[wid];
    if (!(w.val in headers) || !headers[w.val].present) {
      FinishWorker(wid);
      return;
    }

    if (w.step == 0) {
      pm = pools[w.poolId];
      if (w.objNo in pm.v1Headers) {
        if (!cfg.fixTrashAndClone) {
          announce eRbdSpecMetadata, format("trash_and_clone: CloneRequest v1 name collision on name {0} returned 0 instead of -EEXIST", w.objNo);
        }
        FinishWorker(wid);
        return;
      }
      if (w.objNo in pm.rbdDirectory) {
        FinishWorker(wid);
        return;
      }
      if (w.imgId in headers && headers[w.imgId].present) {
        FinishWorker(wid);
        return;
      }
      ph = headers[w.val];
      pSnapId = 0;
      if (w.flagC && w.aux in ph.snaps) {
        pSnapId = w.aux;
      } else {
        foreach (sid in keys(ph.snaps)) {
          if (ph.snaps[sid].name == w.aux) {
            pSnapId = sid;
          }
        }
      }
      if (pSnapId == 0) {
        FinishWorker(wid);
        return;
      }
      pds = ph.snaps[pSnapId];
      if (pds.nsType == SNAP_NS_TRASH) {
        FinishWorker(wid);
        return;
      }
      cloneV2 = w.flagA;
      if (!cloneV2 && pds.prot != PROT_PROTECTED) {
        FinishWorker(wid);
        return;
      }
      if (pds.size <= 0) {
        FinishWorker(wid);
        return;
      }
      w.snapId = pSnapId;
      w.sizeSnap = pds.size;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (!(w.val in headers) || !headers[w.val].present || !(w.snapId in headers[w.val].snaps)) {
        FinishWorker(wid);
        return;
      }
      ph = headers[w.val];
      pds = ph.snaps[w.snapId];
      if (pds.nsType == SNAP_NS_TRASH) {
        FinishWorker(wid);
        return;
      }
      cloneV2 = w.flagA;
      if (!cloneV2 && pds.prot != PROT_PROTECTED) {
        FinishWorker(wid);
        return;
      }
      if (w.imgId in headers && headers[w.imgId].present) {
        FinishWorker(wid);
        return;
      }

      CreateBaseImage(w.imgId, w.poolId, w.objNo, pds.size, w.flagB, ph.featEncrypted, false, false);
      par = (
        poolId = ph.poolId,
        imgId = w.val,
        snapId = w.snapId,
        overlap = pds.size,
        hasHeadOverlap = true
      );
      ClsParentAttach(w.imgId, par, false);

      if (cloneV2) {
        ClsChildAttach(w.val, w.snapId, w.imgId);
        h = headers[w.imgId];
        h.featCloneChild = true;
        headers[w.imgId] = h;
        ic = clients[w.imgId];
        ic.featCloneChild = true;
        clients[w.imgId] = ic;
      } else {
        pm = pools[w.poolId];
        pkey = ParentChildKey(w.val, w.snapId);
        if (pkey in pm.rbdChildrenV1) {
          chSet = pm.rbdChildrenV1[pkey];
        }
        chSet += (w.imgId);
        pm.rbdChildrenV1[pkey] = chSet;
        pools[w.poolId] = pm;
      }

      tr = MakeZeroTruth(pds.size);
      i = 0;
      while (i < pds.size) {
        pv = LogicalRead(w.val, w.snapId, i, 0);
        if (pv >= 0) {
          tr[i] = pv;
        }
        i = i + 1;
      }
      truthHead[w.imgId] = tr;

      FinishWorker(wid);
      return;
    }
  }

  // 14. WK_FLATTEN (operation::FlattenRequest + image::DetachParentRequest)
  // @ceph-anchor src/librbd/operation/FlattenRequest.cc:flatten_objects
  // @ceph-anchor src/librbd/operation/FlattenRequest.cc:detach_child
  // @ceph-anchor src/librbd/operation/FlattenRequest.cc:detach_parent
  // @ceph-anchor src/librbd/image/DetachParentRequest.cc:detach_parent
  fun StepFlatten(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var h: tRadosHeader;
    var ph: tRadosHeader;
    var pds: tDiskSnap;
    var rd: (present: bool, payload: int);
    var pData: int;
    var sid: int;
    var memOm: tMemObjMap;
    var shouldDetachChild: bool;
    var oldestPar: tParentSpec;
    var minSid: int;
    var pm: tPoolMeta;
    var pkey: int;
    var chSet: set[int];
    var i: int;
    var k: int;
    var snapSt: tObjMapState;

    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }

    if (w.step == 0) {
      if (!AcquireOpSlot(w.imgId, OP_FLATTEN, wid)) {
        return;
      }
      if (cfg.fixFlattenVsSnap) {
        if (!AcquireMetaOpSlot(w.imgId, wid)) {
          return;
        }
      }
      w = workers[wid];
      ic = clients[w.imgId];
      if (ic.parentMd.poolId == -1 && !HasAnySnapParent(w.imgId)) {
        FinishWorker(wid);
        return;
      }
      w.savedInt = 0;
      w.savedInt2 = ic.parentMd.overlap;
      w.parentSnap = ic.parentMd;
      w.savedSeq = ic.snaps;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      ic = clients[w.imgId];
      if (w.savedInt >= w.savedInt2) {
        w.step = 2;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      i = w.savedInt;
      if (w.flagA && !ObjectMayNotExist(w.imgId, i)) {
        // Historical T44 (#68998): FlattenRequest using ObjectMap::object_may_not_exist(i) == false
        // skips copying up object i even when RADOS object i does not exist
        w.savedInt = w.savedInt + 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      rd = RadosRead(w.imgId, i, 0);
      if (!rd.present && w.parentSnap.poolId != -1 && w.parentSnap.hasHeadOverlap) {
        pData = LogicalRead(w.parentSnap.imgId, w.parentSnap.snapId, i, 0);
        if (pData > 0) {
          RadosCopyup(w.imgId, i, pData, false);
          if (ic.featObjectMap) {
            k = sizeof(w.savedSeq) - 1;
            while (k >= 0) {
              sid = w.savedSeq[k];
              snapSt = OM_EXISTS;
              if (ic.featFastDiff && k < sizeof(w.savedSeq) - 1) {
                snapSt = OM_EXISTS_CLEAN;
              }
              ClsObjectMapUpdate(w.imgId, sid, i, snapSt, false, OM_NONEXISTENT);
              k = k - 1;
            }
            if (sizeof(w.savedSeq) > 0 && ic.featFastDiff) {
              ClsObjectMapUpdate(w.imgId, 0, i, OM_EXISTS_CLEAN, false, OM_NONEXISTENT);
            } else {
              ClsObjectMapUpdate(w.imgId, 0, i, OM_EXISTS, false, OM_NONEXISTENT);
            }
            if (ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps && memObjMaps[ic.objMapPtrId].alive) {
              memOm = memObjMaps[ic.objMapPtrId];
              if (i < sizeof(memOm.states)) {
                if (sizeof(w.savedSeq) > 0 && ic.featFastDiff) {
                  memOm.states[i] = OM_EXISTS_CLEAN;
                } else {
                  memOm.states[i] = OM_EXISTS;
                }
                memObjMaps[ic.objMapPtrId] = memOm;
              }
            }
          }
        }
      }
      w.savedInt = w.savedInt + 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      ic = clients[w.imgId];
      h = headers[w.imgId];
      shouldDetachChild = (ic.featDeepFlatten || sizeof(ic.snaps) == 0);
      if (shouldDetachChild) {
        oldestPar = ic.parentMd;
        minSid = 99999999;
        foreach (sid in keys(ic.snapInfo)) {
          if (sid < minSid) {
            minSid = sid;
            oldestPar = ic.snapInfo[sid].parent;
          }
        }
        if (oldestPar.poolId != -1) {
          if (h.featCloneChild) {
            ClsChildDetach(oldestPar.imgId, oldestPar.snapId, w.imgId);
            if (oldestPar.imgId in headers && headers[oldestPar.imgId].present && oldestPar.snapId in headers[oldestPar.imgId].snaps) {
              ph = headers[oldestPar.imgId];
              pds = ph.snaps[oldestPar.snapId];
              if (pds.nsType == SNAP_NS_TRASH && pds.childCount == 0) {
                ClsSnapshotRemove(oldestPar.imgId, oldestPar.snapId, false);
                DeleteDiskObjMap(oldestPar.imgId, oldestPar.snapId);
                ClientRmSnap(oldestPar.imgId, oldestPar.snapId);
                if (oldestPar.snapId in allocatedSnaps) {
                  allocatedSnaps -= (oldestPar.snapId);
                }
              }
            }
            if (!ic.featDeepFlatten && sizeof(h.snaps) > 0) {
              announce eRbdSpecLayering, format("flatten_vs_snap: shallow Flatten detach_child raced SnapCreate leaving snap on img {0} pointing to detached parent img {1} snap {2}",
                w.imgId, oldestPar.imgId, oldestPar.snapId);
            }
          } else {
            pm = pools[h.poolId];
            pkey = ParentChildKey(oldestPar.imgId, oldestPar.snapId);
            if (pkey in pm.rbdChildrenV1) {
              chSet = pm.rbdChildrenV1[pkey];
              if (w.imgId in chSet) {
                chSet -= (w.imgId);
              }
              pm.rbdChildrenV1[pkey] = chSet;
              pools[h.poolId] = pm;
            }
          }
        }
      }
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      ic = clients[w.imgId];
      if (!cfg.fixFlattenShrink && !ic.parentOpened) {
        if (ic.parentMd.poolId != -1 || HasAnySnapParent(w.imgId)) {
          announce eRbdSpecLayering, format("flatten_shrink: detach_parent skipped (!image_ctx.parent) while parent_md still attached on img {0}", w.imgId);
        }
        FinishWorker(wid);
        return;
      }
      if (cfg.fixFlattenShrink && ic.parentMd.poolId == -1 && !HasAnySnapParent(w.imgId)) {
        FinishWorker(wid);
        return;
      }
      ClsParentDetach(w.imgId, ic.featDeepFlatten);
      if (ic.featDeepFlatten) {
        h = headers[w.imgId];
        foreach (sid in keys(h.snaps)) {
          if (w.imgId in truthSnaps && sid in truthSnaps[w.imgId]) {
            i = 0;
            while (i < h.snaps[sid].size && i < sizeof(truthSnaps[w.imgId][sid])) {
              if (LogicalRead(w.imgId, sid, i, 0) != truthSnaps[w.imgId][sid][i]) {
                announce eRbdSpecDataCorruption, format("flatten_vs_snap: DEEP_FLATTEN raced SnapCreate leaving img {0} snap {1} obj {2} corrupted (read={3} expected={4})",
                  w.imgId, sid, i, LogicalRead(w.imgId, sid, i, 0), truthSnaps[w.imgId][sid][i]);
                FinishWorker(wid);
                return;
              }
              i = i + 1;
            }
          }
        }
      }
      FinishWorker(wid);
      return;
    }
  }

  // 15. WK_RESIZE_SHRINK (operation::ResizeRequest + operation::TrimRequest)
  // @ceph-anchor src/librbd/operation/ResizeRequest.cc:send_pre_block_writes
  // @ceph-anchor src/librbd/operation/TrimRequest.cc:send_pre_trim
  // @ceph-anchor src/librbd/operation/TrimRequest.cc:send_copyup_objects
  // @ceph-anchor src/librbd/operation/TrimRequest.cc:send_remove_objects
  fun StepResizeShrink(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var h: tRadosHeader;
    var i: int;
    var k: int;
    var sid: int;
    var snapSt: tObjMapState;
    var pData: int;
    var rd: (present: bool, payload: int);
    var om: tObjMapObj;
    var memOm: tMemObjMap;
    var newTr: seq[int];
    var oldTr: seq[int];

    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      if (w.writesBlocked) {
        WriteBlockUnblock(w.imgId);
      }
      FinishWorker(wid);
      return;
    }

    if (w.step == 0) {
      if (!AcquireOpSlot(w.imgId, OP_RESIZE, wid)) {
        return;
      }
      if (cfg.fixFlattenVsSnap) {
        if (!AcquireMetaOpSlot(w.imgId, wid)) {
          return;
        }
      }
      w = workers[wid];
      // ResizeRequest::send_pre_block_writes() (ResizeRequest.cc:96-118)
      if (!w.writesBlocked) {
        if (!WriteBlockStart(w.imgId, wid, cfg.fixCorObjMapUaf || cfg.fixFlattenVsSnap)) {
          w = workers[wid];
          w.writesBlocked = true;
          workers[wid] = w;
          return;
        }
        w = workers[wid];
        w.writesBlocked = true;
      }
      ic = clients[w.imgId];
      if (w.objNo < 0 || w.objNo >= ic.size) {
        WriteBlockUnblock(w.imgId);
        w.writesBlocked = false;
        workers[wid] = w;
        FinishWorker(wid);
        return;
      }
      w.savedInt = ic.size;
      w.savedBool = (sizeof(ic.snaps) > 0);
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      ic = clients[w.imgId];
      if (w.savedBool && ic.parentMd.poolId != -1 && ic.parentMd.hasHeadOverlap) {
        i = w.objNo;
        while (i < w.savedInt && i < ic.parentMd.overlap) {
          rd = RadosRead(w.imgId, i, 0);
          if (!rd.present) {
            pData = LogicalRead(ic.parentMd.imgId, ic.parentMd.snapId, i, 0);
            if (pData > 0) {
              RadosCopyup(w.imgId, i, pData, false);
              if (ic.featObjectMap) {
                k = sizeof(ic.snaps) - 1;
                while (k >= 0) {
                  sid = ic.snaps[k];
                  snapSt = OM_EXISTS;
                  if (ic.featFastDiff && k < sizeof(ic.snaps) - 1) {
                    snapSt = OM_EXISTS_CLEAN;
                  }
                  ClsObjectMapUpdate(w.imgId, sid, i, snapSt, false, OM_NONEXISTENT);
                  k = k - 1;
                }
              }
            }
          }
          i = i + 1;
        }
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      ic = clients[w.imgId];
      h = headers[w.imgId];
      i = w.objNo;
      while (i < w.savedInt) {
        RadosRemove(w.imgId, i, ic.dataCtxSnapcSeq, ic.dataCtxSnapcSnaps);
        i = i + 1;
      }
      if (!w.savedBool && sizeof(h.snaps) > 0) {
        foreach (sid in keys(h.snaps)) {
          if (w.imgId in truthSnaps && sid in truthSnaps[w.imgId]) {
            i = w.objNo;
            while (i < h.snaps[sid].size && i < sizeof(truthSnaps[w.imgId][sid])) {
              if (LogicalRead(w.imgId, sid, i, 0) != truthSnaps[w.imgId][sid][i]) {
                announce eRbdSpecDataCorruption, format("flatten_vs_snap: TrimRequest raced SnapCreate and deleted img {0} snap {1} obj {2}",
                  w.imgId, sid, i);
                if (w.writesBlocked) {
                  WriteBlockUnblock(w.imgId);
                }
                FinishWorker(wid);
                return;
              }
              i = i + 1;
            }
          }
        }
      }
      h = headers[w.imgId];
      h.size = w.objNo;
      if (h.parent.poolId != -1 && h.parent.hasHeadOverlap && h.parent.overlap > w.objNo) {
        h.parent.overlap = w.objNo;
      }
      headers[w.imgId] = h;

      ic = clients[w.imgId];
      ic.size = w.objNo;
      ic.parentMd = h.parent;
      clients[w.imgId] = ic;

      if (ic.featObjectMap) {
        ClsObjectMapResize(w.imgId, w.objNo);
        if (ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps && memObjMaps[ic.objMapPtrId].alive) {
          om = GetDiskObjMap(w.imgId, 0);
          memOm = memObjMaps[ic.objMapPtrId];
          memOm.states = om.states;
          memObjMaps[ic.objMapPtrId] = memOm;
        }
      }

      oldTr = truthHead[w.imgId];
      i = 0;
      while (i < w.objNo) {
        if (i < sizeof(oldTr)) {
          newTr += (sizeof(newTr), oldTr[i]);
        } else {
          newTr += (sizeof(newTr), 0);
        }
        i = i + 1;
      }
      truthHead[w.imgId] = newTr;

      if (w.writesBlocked) {
        WriteBlockUnblock(w.imgId);
        w.writesBlocked = false;
        workers[wid] = w;
      }
      FinishWorker(wid);
      return;
    }
  }

  // 16. WK_RESIZE_GROW
  fun StepResizeGrow(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var h: tRadosHeader;
    var om: tObjMapObj;
    var memOm: tMemObjMap;
    var tr: seq[int];
    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      if (w.writesBlocked) {
        WriteBlockUnblock(w.imgId);
      }
      FinishWorker(wid);
      return;
    }
    if (w.step == 0) {
      if (!AcquireOpSlot(w.imgId, OP_RESIZE, wid)) {
        return;
      }
      if (cfg.fixFlattenVsSnap) {
        if (!AcquireMetaOpSlot(w.imgId, wid)) {
          return;
        }
      }
      w = workers[wid];
      if (!w.writesBlocked) {
        if (!WriteBlockStart(w.imgId, wid, cfg.fixCorObjMapUaf || cfg.fixFlattenVsSnap)) {
          w = workers[wid];
          w.writesBlocked = true;
          workers[wid] = w;
          return;
        }
        w = workers[wid];
        w.writesBlocked = true;
      }
      ic = clients[w.imgId];
      if (w.objNo <= ic.size || w.objNo > 3) {
        WriteBlockUnblock(w.imgId);
        w.writesBlocked = false;
        workers[wid] = w;
        FinishWorker(wid);
        return;
      }
      h = headers[w.imgId];
      h.size = w.objNo;
      headers[w.imgId] = h;
      ic.size = w.objNo;
      clients[w.imgId] = ic;
      if (ic.featObjectMap) {
        ClsObjectMapResize(w.imgId, w.objNo);
        if (ic.objMapPtrId >= 0 && ic.objMapPtrId in memObjMaps && memObjMaps[ic.objMapPtrId].alive) {
          om = GetDiskObjMap(w.imgId, 0);
          memOm = memObjMaps[ic.objMapPtrId];
          memOm.states = om.states;
          memObjMaps[ic.objMapPtrId] = memOm;
        }
      }
      tr = truthHead[w.imgId];
      while (sizeof(tr) < w.objNo) {
        tr += (sizeof(tr), 0);
      }
      truthHead[w.imgId] = tr;
      WriteBlockUnblock(w.imgId);
      w.writesBlocked = false;
      workers[wid] = w;
      FinishWorker(wid);
      return;
    }
  }

  // 17. WK_REOPEN
  fun StepReopen(wid: int) {
    var w: tWorkerState;
    w = workers[wid];
    if (w.imgId in headers && headers[w.imgId].present && w.imgId in clients) {
      RefreshClientFromHeader(w.imgId);
    }
    FinishWorker(wid);
  }

  // 18. WK_DIFF_ITERATE (api::DiffIterate + object_map::DiffRequest)
  // @ceph-anchor src/librbd/api/DiffIterate.cc:diff_iterate
  // @ceph-anchor src/librbd/object_map/DiffRequest.cc:load_object_map
  // @ceph-anchor src/librbd/object_map/DiffRequest.cc:handle_load_object_map
  fun ProcessDiffObjectMap(
    diffStates: seq[tDiffState],
    omStates: seq[tObjMapState],
    curSnapId: int,
    startSnapId: int,
    endSnapId: int
  ): seq[tDiffState] {
    var res: seq[tDiffState];
    var numObjs: int;
    var prevSz: int;
    var targetSz: int;
    var overlap: int;
    var i: int;
    var st: tObjMapState;
    var prev: tDiffState;
    var nxt: tDiffState;

    numObjs = sizeof(omStates);
    prevSz = sizeof(diffStates);
    // Chaos-discovered upstream bug fix (DiffRequest.cc:100-170):
    // Do NOT shrink m_object_diff_state on intermediate smaller snapshots (treat ono >= numObjs as
    // OM_NONEXISTENT so DIFF_DATA transitions to DIFF_HOLE_UPDATED); only size to numObjs at endSnapId!
    targetSz = numObjs;
    if (cfg.fixDiffVsSnapCreate && curSnapId != endSnapId && prevSz > targetSz) {
      targetSz = prevSz;
    }
    overlap = prevSz;
    if (targetSz < overlap) {
      overlap = targetSz;
    }
    i = 0;
    while (i < overlap) {
      if (i < numObjs) {
        st = omStates[i];
      } else {
        st = OM_NONEXISTENT;
      }
      prev = diffStates[i];
      nxt = prev;
      if (prev == DIFF_HOLE) {
        if (st != OM_NONEXISTENT && curSnapId == endSnapId) {
          nxt = DIFF_DATA_UPDATED;
        }
      } else if (prev == DIFF_DATA) {
        if (st == OM_NONEXISTENT) {
          nxt = DIFF_HOLE_UPDATED;
        } else if (st != OM_EXISTS_CLEAN) {
          nxt = DIFF_DATA_UPDATED;
        }
      } else if (prev == DIFF_HOLE_UPDATED) {
        if (st != OM_NONEXISTENT) {
          nxt = DIFF_DATA_UPDATED;
        }
      } else if (prev == DIFF_DATA_UPDATED) {
        if (st == OM_NONEXISTENT) {
          nxt = DIFF_HOLE_UPDATED;
        }
      }
      res += (sizeof(res), nxt);
      i = i + 1;
    }
    while (i < targetSz) {
      if (i < numObjs) {
        st = omStates[i];
      } else {
        st = OM_NONEXISTENT;
      }
      if (st == OM_NONEXISTENT) {
        nxt = DIFF_HOLE;
      } else if (curSnapId != startSnapId) {
        if (curSnapId == endSnapId) {
          nxt = DIFF_DATA_UPDATED;
        } else {
          nxt = DIFF_HOLE;
        }
      } else {
        if (st != OM_PENDING) {
          nxt = DIFF_DATA;
        } else {
          nxt = DIFF_DATA_UPDATED;
        }
      }
      res += (sizeof(res), nxt);
      i = i + 1;
    }
    return res;
  }

  fun StepDiffIterate(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var h: tRadosHeader;
    var fromSnap: int;
    var toSnap: int;
    var sid: int;
    var snapList: seq[int];
    var inserted: bool;
    var tmp: seq[int];
    var i: int;
    var curSnap: int;
    var om: tObjMapObj;
    var ds: tDiskSnap;
    var startTruth: seq[int];
    var endTruth: seq[int];
    var diffSt: tDiffState;
    var isUpdated: bool;
    var addedNew: bool;
    var newSnaps: seq[int];

    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    ic = clients[w.imgId];
    h = headers[w.imgId];

    if (w.step == 0) {
      if (!ic.featObjectMap || !ic.featFastDiff) {
        FinishWorker(wid);
        return;
      }
      fromSnap = 0;
      if (w.val > 0) {
        if (w.flagC && w.val in h.snaps) {
          fromSnap = w.val;
        } else {
          foreach (sid in keys(h.snaps)) {
            if (h.snaps[sid].name == w.val) {
              fromSnap = sid;
            }
          }
        }
        if (fromSnap == 0) {
          FinishWorker(wid);
          return;
        }
      }
      toSnap = 0;
      if (w.aux > 0) {
        if (w.flagC && w.aux in h.snaps) {
          toSnap = w.aux;
        } else {
          foreach (sid in keys(h.snaps)) {
            if (h.snaps[sid].name == w.aux) {
              toSnap = sid;
            }
          }
        }
        if (toSnap == 0) {
          FinishWorker(wid);
          return;
        }
      }
      if (toSnap > 0 && fromSnap >= toSnap) {
        FinishWorker(wid);
        return;
      }

      if (fromSnap > 0) {
        snapList += (sizeof(snapList), fromSnap);
      }
      foreach (sid in keys(ic.snapInfo)) {
        if (sid > fromSnap && (toSnap == 0 || sid < toSnap)) {
          tmp = default(seq[int]);
          inserted = false;
          i = 0;
          while (i < sizeof(snapList)) {
            if (!inserted && sid < snapList[i]) {
              tmp += (sizeof(tmp), sid);
              inserted = true;
            }
            tmp += (sizeof(tmp), snapList[i]);
            i = i + 1;
          }
          if (!inserted) {
            tmp += (sizeof(tmp), sid);
          }
          snapList = tmp;
        }
      }
      snapList += (sizeof(snapList), toSnap);

      w.snapId = fromSnap;
      w.nextSnapId = toSnap;
      w.savedSeq = snapList;
      w.savedInt = 0;
      w.savedInt2 = 0;
      w.savedDiffStates = default(seq[tDiffState]);
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (w.savedInt >= sizeof(w.savedSeq)) {
        w.step = 2;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      curSnap = w.savedSeq[w.savedInt];
      if (cfg.fixDiffVsSnapCreate && curSnap == 0 && w.snapId > 0) {
        addedNew = false;
        foreach (sid in keys(h.snaps)) {
          if (sid > w.savedInt2) {
            tmp = default(seq[int]);
            inserted = false;
            i = 0;
            while (i < sizeof(newSnaps)) {
              if (!inserted && sid < newSnaps[i]) {
                tmp += (sizeof(tmp), sid);
                inserted = true;
              }
              tmp += (sizeof(tmp), newSnaps[i]);
              i = i + 1;
            }
            if (!inserted) {
              tmp += (sizeof(tmp), sid);
            }
            newSnaps = tmp;
            addedNew = true;
          }
        }
        if (addedNew) {
          newSnaps += (sizeof(newSnaps), 0);
          w.savedSeq = newSnaps;
          w.savedInt = 0;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
      }

      if (curSnap == 0) {
        if (h.headObjMapInvalid || h.headFastDiffInvalid) {
          FinishWorker(wid);
          return;
        }
      } else {
        if (!(curSnap in h.snaps)) {
          if (curSnap != w.snapId && curSnap != w.nextSnapId) {
            w.savedInt = w.savedInt + 1;
            workers[wid] = w;
            ContinueWorker(wid);
            return;
          }
          FinishWorker(wid);
          return;
        }
        ds = h.snaps[curSnap];
        if (ds.objMapInvalid || ds.fastDiffInvalid) {
          FinishWorker(wid);
          return;
        }
      }

      om = GetDiskObjMap(w.imgId, curSnap);
      if (!om.present) {
        if (curSnap != w.snapId && curSnap != w.nextSnapId) {
          w.savedInt = w.savedInt + 1;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        FinishWorker(wid);
        return;
      }

      if (curSnap == w.nextSnapId) {
        if (curSnap == 0) {
          w.savedTruth = truthHead[w.imgId];
        } else if (w.imgId in truthSnaps && curSnap in truthSnaps[w.imgId]) {
          w.savedTruth = truthSnaps[w.imgId][curSnap];
        }
      }

      w.savedDiffStates = ProcessDiffObjectMap(w.savedDiffStates, om.states, curSnap, w.snapId, w.nextSnapId);
      if (curSnap > 0) {
        w.savedInt2 = curSnap;
      }
      w.savedInt = w.savedInt + 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      endTruth = w.savedTruth;
      if (w.snapId == 0) {
        if (h.parent.poolId == -1) {
          i = 0;
          while (i < sizeof(endTruth) && i < sizeof(w.savedDiffStates)) {
            diffSt = w.savedDiffStates[i];
            isUpdated = (diffSt == DIFF_DATA_UPDATED || diffSt == DIFF_HOLE_UPDATED);
            if (endTruth[i] > 0 && !isUpdated) {
              announce eRbdSpecFastDiff, format("fast_diff: diff_iterate(0, {0}) missed non-zero obj {1} on img {2}", w.nextSnapId, i, w.imgId);
              FinishWorker(wid);
              return;
            }
            i = i + 1;
          }
        }
      } else if (w.imgId in truthSnaps && w.snapId in truthSnaps[w.imgId]) {
        startTruth = truthSnaps[w.imgId][w.snapId];
        i = 0;
        while (i < sizeof(startTruth) && i < sizeof(endTruth) && i < sizeof(w.savedDiffStates)) {
          diffSt = w.savedDiffStates[i];
          isUpdated = (diffSt == DIFF_DATA_UPDATED || diffSt == DIFF_HOLE_UPDATED);
          if (startTruth[i] != endTruth[i] && !isUpdated) {
            announce eRbdSpecFastDiff, format("fast_diff: diff_iterate({0}, {1}) silently omitted modified obj {2} on img {3} (start={4} end={5})",
              w.snapId, w.nextSnapId, i, w.imgId, startTruth[i], endTruth[i]);
            FinishWorker(wid);
            return;
          }
          i = i + 1;
        }
      }
      FinishWorker(wid);
      return;
    }
  }

  // 19. WK_REMOVE_IMAGE (image::RemoveRequest + mirror::DisableRequest)
  // @ceph-anchor src/librbd/image/RemoveRequest.cc:handle_disable_mirror
  // @ceph-anchor src/librbd/image/RemoveRequest.cc:send_close_image
  // @ceph-anchor src/librbd/mirror/DisableRequest.cc:handle_remove_snap
  fun StepRemoveImage(wid: int) {
    var w: tWorkerState;
    var h: tRadosHeader;
    var pm: tPoolMeta;
    var ic: tImageCtx;
    var r: tRbdErr;
    var sid: int;
    var mirrorSnaps: seq[int];
    var i: int;

    w = workers[wid];
    if (!(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    h = headers[w.imgId];

    if (w.step == 0) {
      if (h.featMirroring) {
        foreach (sid in keys(h.snaps)) {
          if (h.snaps[sid].nsType == SNAP_NS_MIRROR) {
            mirrorSnaps += (sizeof(mirrorSnaps), sid);
          }
        }
        i = 0;
        while (i < sizeof(mirrorSnaps)) {
          ClsSnapshotRemove(w.imgId, mirrorSnaps[i], false);
          DeleteDiskObjMap(w.imgId, mirrorSnaps[i]);
          ClientRmSnap(w.imgId, mirrorSnaps[i]);
          if (mirrorSnaps[i] in allocatedSnaps) {
            allocatedSnaps -= (mirrorSnaps[i]);
          }
          i = i + 1;
        }
        pm = pools[h.poolId];
        pm.rbdMirroring[w.imgId] = false;
        pools[h.poolId] = pm;
        h = headers[w.imgId];
        h.featMirroring = false;
        headers[w.imgId] = h;
      }
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      r = RBD_OK;
      h = headers[w.imgId];
      if (sizeof(h.snaps) > 0) {
        w.savedRc = RBD_ENOTEMPTY;
      } else {
        w.savedRc = RBD_OK;
      }
      if (!cfg.fixRemoveMirror) {
        w.savedRc = r;
      } else {
        if (w.savedRc == RBD_OK) {
          w.savedRc = r;
        }
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      if (w.savedRc != RBD_OK) {
        FinishWorker(wid);
        return;
      }
      h = headers[w.imgId];
      if (sizeof(h.snaps) > 0) {
        removedWithSnaps = true;
      }
      h.present = false;
      headers[w.imgId] = h;
      pm = pools[h.poolId];
      if (h.name in pm.rbdDirectory && pm.rbdDirectory[h.name] == w.imgId) {
        pm.rbdDirectory -= (h.name);
      }
      if (h.name in pm.rbdIdObjs && pm.rbdIdObjs[h.name] == w.imgId) {
        pm.rbdIdObjs -= (h.name);
      }
      if (w.imgId in pm.rbdTrash) {
        pm.rbdTrash -= (w.imgId);
      }
      pools[h.poolId] = pm;
      if (w.imgId in clients) {
        ic = clients[w.imgId];
        ic.open = false;
        clients[w.imgId] = ic;
      }
      if (removedWithSnaps) {
        announce eRbdSpecLayering, format("remove_mirror: RemoveRequest::send_close_image overwrote m_ret_val=-ENOTEMPTY with 0 and deleted header img {0} while snapshots still exist", w.imgId);
      }
      FinishWorker(wid);
      return;
    }
  }

  // 20. WK_TRASH_MOVE (api::Trash::move + trash::MoveRequest)
  // @ceph-anchor src/librbd/api/Trash.cc:move
  // @ceph-anchor src/librbd/trash/MoveRequest.cc:trash_add
  fun StepTrashMove(wid: int) {
    var w: tWorkerState;
    var h: tRadosHeader;
    var pm: tPoolMeta;
    var rc: tRbdErr;
    w = workers[wid];
    if (!(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    h = headers[w.imgId];
    pm = pools[h.poolId];

    if (w.step == 0) {
      if (!(h.name in pm.rbdDirectory) || pm.rbdDirectory[h.name] != w.imgId) {
        FinishWorker(wid);
        return;
      }
      pm.rbdTrash[w.imgId] = (imgId = w.imgId, name = h.name, tState = TRASH_MOVING);
      pools[h.poolId] = pm;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (w.flagA) {
        rc = RBD_EIO;
      } else {
        if (h.name in pm.rbdIdObjs) {
          pm.rbdIdObjs -= (h.name);
        }
        if (h.name in pm.rbdDirectory) {
          pm.rbdDirectory -= (h.name);
        }
        pools[h.poolId] = pm;
        rc = RBD_OK;
      }
      w.savedRc = rc;
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      if (!cfg.fixTrashAndClone) {
        ClsTrashStateSet(h.poolId, w.imgId, TRASH_NORMAL, TRASH_MOVING);
      } else {
        if (w.savedRc != RBD_OK) {
          pm = pools[h.poolId];
          if (w.imgId in pm.rbdTrash) {
            pm.rbdTrash -= (w.imgId);
          }
          pools[h.poolId] = pm;
        } else {
          ClsTrashStateSet(h.poolId, w.imgId, TRASH_NORMAL, TRASH_MOVING);
        }
      }
      FinishWorker(wid);
      return;
    }
  }

  // 21. WK_TRASH_RESTORE (api::Trash::restore)
  // @ceph-anchor src/librbd/api/Trash.cc:restore
  fun StepTrashRestore(wid: int) {
    var w: tWorkerState;
    var h: tRadosHeader;
    var pm: tPoolMeta;
    var te: tTrashEntry;
    var rc: tRbdErr;
    w = workers[wid];
    if (!(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    h = headers[w.imgId];
    pm = pools[h.poolId];

    if (w.step == 0) {
      if (!(w.imgId in pm.rbdTrash)) {
        FinishWorker(wid);
        return;
      }
      te = pm.rbdTrash[w.imgId];
      if (te.tState != TRASH_NORMAL) {
        FinishWorker(wid);
        return;
      }
      rc = ClsTrashStateSet(h.poolId, w.imgId, TRASH_RESTORING, TRASH_NORMAL);
      if (rc != RBD_OK) {
        FinishWorker(wid);
        return;
      }
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (w.flagA || (h.name in pm.rbdDirectory)) {
        if (cfg.fixTrashAndClone) {
          ClsTrashStateSet(h.poolId, w.imgId, TRASH_NORMAL, TRASH_RESTORING);
        }
        FinishWorker(wid);
        return;
      }
      pm.rbdIdObjs[h.name] = w.imgId;
      pm.rbdDirectory[h.name] = w.imgId;
      pm.rbdTrash -= (w.imgId);
      pools[h.poolId] = pm;
      FinishWorker(wid);
      return;
    }
  }

  // 22. WK_TRASH_PURGE
  fun StepTrashPurge(wid: int) {
    var w: tWorkerState;
    var pm: tPoolMeta;
    var imgId: int;
    var te: tTrashEntry;
    var h: tRadosHeader;
    var ic: tImageCtx;
    var purgeIds: seq[int];
    var i: int;
    w = workers[wid];
    pm = pools[w.poolId];
    foreach (imgId in keys(pm.rbdTrash)) {
      te = pm.rbdTrash[imgId];
      if (te.tState == TRASH_NORMAL) {
        purgeIds += (sizeof(purgeIds), imgId);
      }
    }
    i = 0;
    while (i < sizeof(purgeIds)) {
      imgId = purgeIds[i];
      if (imgId in headers && headers[imgId].present) {
        h = headers[imgId];
        pm = pools[w.poolId];
        if (h.name in pm.rbdDirectory && pm.rbdDirectory[h.name] == imgId) {
          announce eRbdSpecMetadata, format("trash_and_clone: trash purge deleted LIVE image {0} present in both RBD_DIRECTORY and RBD_TRASH(NORMAL)", imgId);
          FinishWorker(wid);
          return;
        }
        if (sizeof(h.snaps) == 0) {
          h.present = false;
          headers[imgId] = h;
          pm.rbdTrash -= (imgId);
          pools[w.poolId] = pm;
          if (imgId in clients) {
            ic = clients[imgId];
            ic.open = false;
            clients[imgId] = ic;
          }
        }
      }
      i = i + 1;
    }
    FinishWorker(wid);
  }

  // 23. WK_DEEP_COPY (deep_copy::SnapshotCopyRequest + SetHeadRequest + ObjectCopyRequest)
  // @ceph-anchor src/librbd/deep_copy/SnapshotCopyRequest.cc:send_set_head
  // @ceph-anchor src/librbd/deep_copy/SetHeadRequest.cc:send_detach_parent
  // @ceph-anchor src/librbd/deep_copy/ObjectCopyRequest.cc:send_write_object
  // @ceph-anchor src/librbd/deep_copy/ObjectCopyRequest.cc:compute_zero_ops
  fun StepDeepCopy(wid: int) {
    var w: tWorkerState;
    var srcH: tRadosHeader;
    var srcIc: tImageCtx;
    var dstH: tRadosHeader;
    var dstIc: tImageCtx;
    var dstPar: tParentSpec;
    var sid: int;
    var ds: tDiskSnap;
    var rc: tRbdErr;
    var objNo: int;
    var srcData: int;
    var dstData: int;
    var hideParent: bool;
    var dstOverlap: int;
    var tr: seq[int];
    var flattenCopy: bool;
    var srcHasParentPtr: bool;

    w = workers[wid];
    if (!(w.imgId in headers) || !headers[w.imgId].present || !(w.imgId in clients)) {
      FinishWorker(wid);
      return;
    }
    srcH = headers[w.imgId];
    srcIc = clients[w.imgId];
    flattenCopy = w.flagB;

    if (w.step == 0) {
      if (w.objNo in headers && headers[w.objNo].present) {
        // Real rbd deep copy fails -EEXIST if dst image already exists
        FinishWorker(wid);
        return;
      }
      CreateBaseImage(w.objNo, w.poolId, w.val, srcH.size, false, false, false, false);
      dstPar = NoParent();
      if (!flattenCopy) {
        if (srcH.parent.poolId != -1) {
          dstPar = srcH.parent;
        }
        if (dstPar.overlap == 0) {
          foreach (sid in keys(srcH.snaps)) {
            if (srcH.snaps[sid].parent.poolId != -1 && srcH.snaps[sid].parent.overlap > 0) {
              dstPar = srcH.snaps[sid].parent;
            }
          }
        }
      }
      w.parentSnap = dstPar;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (!flattenCopy && w.flagA) {
        foreach (sid in keys(srcH.snaps)) {
          ds = srcH.snaps[sid];
          if (ds.parent.poolId != -1 && ds.parent.overlap == 0) {
            if (!cfg.fixDeepCopyCrypto) {
              rc = ClsParentAttach(w.objNo, ds.parent, true);
              if (rc == RBD_EINVAL) {
                announce eRbdSpecSafety, format("deep_copy_crypto: SnapshotCopyRequest::send_set_head passed parent_overlap==0 causing -EINVAL on dst img {0}", w.objNo);
                FinishWorker(wid);
                return;
              }
            }
          }
        }
      }

      if (!flattenCopy && w.parentSnap.poolId != -1 && w.parentSnap.overlap > 0 &&
          w.parentSnap.imgId in headers && headers[w.parentSnap.imgId].present &&
          w.parentSnap.snapId in headers[w.parentSnap.imgId].snaps &&
          headers[w.parentSnap.imgId].snaps[w.parentSnap.snapId].nsType != SNAP_NS_TRASH) {
        ClsParentAttach(w.objNo, w.parentSnap, true);
        ClsChildAttach(w.parentSnap.imgId, w.parentSnap.snapId, w.objNo);
        dstH = headers[w.objNo];
        dstH.featCloneChild = true;
        headers[w.objNo] = dstH;
        dstIc = clients[w.objNo];
        dstIc.featCloneChild = true;
        clients[w.objNo] = dstIc;
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      srcH = headers[w.imgId];
      srcIc = clients[w.imgId];
      dstH = headers[w.objNo];
      srcHasParentPtr = srcIc.parentOpened;
      dstOverlap = 0;
      if (dstH.parent.poolId != -1 && dstH.parent.hasHeadOverlap) {
        dstOverlap = dstH.parent.overlap;
      }

      tr = MakeZeroTruth(srcH.size);
      objNo = 0;
      while (objNo < srcH.size) {
        srcData = LogicalRead(w.imgId, 0, objNo, 0);
        if (srcData < 0) { srcData = 0; }
        tr[objNo] = srcData;

        if (!cfg.fixDeepCopyCrypto) {
          hideParent = srcHasParentPtr;
        } else {
          hideParent = (!flattenCopy && objNo < dstOverlap);
        }

        if (srcData == 0) {
          if (hideParent) {
            RadosWrite(w.objNo, objNo, -1, 0, default(seq[int]), false, false);
            ClsObjectMapUpdate(w.objNo, 0, objNo, OM_EXISTS, false, OM_NONEXISTENT);
            if (flattenCopy && !cfg.fixDeepCopyCrypto) {
              announce eRbdSpecDataCorruption, format("deep_copy_crypto: ObjectCopyRequest hide_parent used src->parent creating orphan whiteout on --flatten dst img {0} obj {1}", w.objNo, objNo);
              FinishWorker(wid);
              return;
            }
          } else {
            RadosRemove(w.objNo, objNo, 0, default(seq[int]));
            ClsObjectMapUpdate(w.objNo, 0, objNo, OM_NONEXISTENT, false, OM_NONEXISTENT);
          }
        } else {
          RadosWrite(w.objNo, objNo, srcData, 0, default(seq[int]), false, false);
          ClsObjectMapUpdate(w.objNo, 0, objNo, OM_EXISTS, false, OM_NONEXISTENT);
        }
        objNo = objNo + 1;
      }

      truthHead[w.objNo] = tr;
      RefreshClientFromHeader(w.objNo);

      objNo = 0;
      while (objNo < srcH.size) {
        dstData = LogicalRead(w.objNo, 0, objNo, 0);
        if (dstData != tr[objNo]) {
          announce eRbdSpecDataCorruption, format("deep_copy_crypto: ObjectCopyRequest hide_parent used src->parent instead of dst parent overlap (dst img {0} obj {1} read={2} expected={3})",
            w.objNo, objNo, dstData, tr[objNo]);
          FinishWorker(wid);
          return;
        }
        objNo = objNo + 1;
      }
      FinishWorker(wid);
      return;
    }
  }

  // 24. WK_FLUSH_WRAP (Exercises 32-bit FlushTracker::m_next_flush_tid wraparound — Defect 7C)
  fun StepFlushWrap(wid: int) {
    var w: tWorkerState;
    var ic: tImageCtx;
    var ft1: int;
    var ft2: int;
    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open) {
      FinishWorker(wid);
      return;
    }
    if (w.step == 0) {
      ic = clients[w.imgId];
      if (ic.flushWrapMod == 0) {
        ic.flushWrapMod = 4;
        ic.flushNextTid = 2;
        clients[w.imgId] = ic;
      }
      ft1 = FlushTrackerStartIo(w.imgId);
      w.savedInt = ft1;
      if (!FlushTrackerFlush(w.imgId, wid)) {
        ft2 = FlushTrackerStartIo(w.imgId);
        w = workers[wid];
        w.savedInt2 = ft2;
        w.step = 1;
        workers[wid] = w;
        FlushTrackerFinishIo(w.imgId, ft1);
        return;
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }
    if (w.step == 1) {
      FlushTrackerFinishIo(w.imgId, w.savedInt2);
      FinishWorker(wid);
      return;
    }
  }

  // 25. WK_VERIFY_ALL
  fun StepVerifyAll(wid: int) {
    CheckGlobalInvariants(true);
    FinishWorker(wid);
  }

  // Historical T44 (#68998, PR #23941 -> removed in PR #61129):
  // ObjectMap::object_may_not_exist() treated OBJECT_EXISTS/OBJECT_EXISTS_CLEAN as guaranteed existence.
  fun ObjectMayNotExist(imgId: int, objNo: int): bool {
    var ic: tImageCtx;
    var memOm: tMemObjMap;
    var st: tObjMapState;
    if (cfg.fixObjectMayNotExist) {
      return true;
    }
    if (!(imgId in clients)) {
      return true;
    }
    ic = clients[imgId];
    if (!ic.featObjectMap || ic.headObjMapInvalid) {
      return true;
    }
    if (ic.objMapPtrId < 0 || !(ic.objMapPtrId in memObjMaps) || !memObjMaps[ic.objMapPtrId].alive) {
      return true;
    }
    memOm = memObjMaps[ic.objMapPtrId];
    if (objNo < 0 || objNo >= sizeof(memOm.states)) {
      return true;
    }
    st = memOm.states[objNo];
    return (st != OM_EXISTS && st != OM_EXISTS_CLEAN);
  }

  // 26. WK_CHECK_OBJ_MAY_NOT_EXIST
  fun StepCheckObjMayNotExist(wid: int) {
    var w: tWorkerState;
    var mayNotExist: bool;
    var rd: (present: bool, payload: int);
    var ic: tImageCtx;
    var st: tObjMapState;
    w = workers[wid];
    if (!(w.imgId in clients) || !clients[w.imgId].open || !(w.imgId in headers) || !headers[w.imgId].present) {
      FinishWorker(wid);
      return;
    }
    mayNotExist = ObjectMayNotExist(w.imgId, w.objNo);
    rd = RadosRead(w.imgId, w.objNo, 0);
    if (!mayNotExist && !rd.present) {
      ic = clients[w.imgId];
      st = memObjMaps[ic.objMapPtrId].states[w.objNo];
      announce eRbdSpecFastDiff, format("object_may_not_exist: returned false (state={0}) while RADOS object does not exist on img {1} obj {2}",
        st, w.imgId, w.objNo);
    }
    FinishWorker(wid);
  }

  // --------------------------------------------------------------------------
  // Dispatch Action Request to Worker
  // --------------------------------------------------------------------------

  fun LaunchReq(req: tRbdReq) {
    var w: tWorkerState;
    var k: tWorkerKind;
    k = WK_VERIFY_ALL;
    if (req.kind == ACT_CREATE_IMAGE) { k = WK_CREATE_IMAGE; }
    else if (req.kind == ACT_WRITE) { k = WK_WRITE; }
    else if (req.kind == ACT_DISCARD) { k = WK_DISCARD; }
    else if (req.kind == ACT_COR_READ) { k = WK_COR_READ; }
    else if (req.kind == ACT_SNAP_CREATE) { k = WK_SNAP_CREATE; }
    else if (req.kind == ACT_SNAP_REMOVE) { k = WK_SNAP_REMOVE; }
    else if (req.kind == ACT_SNAP_ROLLBACK) { k = WK_SNAP_ROLLBACK; }
    else if (req.kind == ACT_SNAP_PROTECT) { k = WK_SNAP_PROTECT; }
    else if (req.kind == ACT_SNAP_UNPROTECT) { k = WK_SNAP_UNPROTECT; }
    else if (req.kind == ACT_SNAP_TRASH_ADD) { k = WK_SNAP_TRASH_ADD; }
    else if (req.kind == ACT_SNAP_RENAME) { k = WK_SNAP_RENAME; }
    else if (req.kind == ACT_SET_SNAP_LIMIT) { k = WK_SET_SNAP_LIMIT; }
    else if (req.kind == ACT_CLONE) { k = WK_CLONE; }
    else if (req.kind == ACT_FLATTEN) { k = WK_FLATTEN; }
    else if (req.kind == ACT_RESIZE_SHRINK) { k = WK_RESIZE_SHRINK; }
    else if (req.kind == ACT_RESIZE_GROW) { k = WK_RESIZE_GROW; }
    else if (req.kind == ACT_REOPEN) { k = WK_REOPEN; }
    else if (req.kind == ACT_DIFF_ITERATE) { k = WK_DIFF_ITERATE; }
    else if (req.kind == ACT_REMOVE_IMAGE) { k = WK_REMOVE_IMAGE; }
    else if (req.kind == ACT_TRASH_MOVE) { k = WK_TRASH_MOVE; }
    else if (req.kind == ACT_TRASH_RESTORE) { k = WK_TRASH_RESTORE; }
    else if (req.kind == ACT_TRASH_PURGE) { k = WK_TRASH_PURGE; }
    else if (req.kind == ACT_DEEP_COPY) { k = WK_DEEP_COPY; }
    else if (req.kind == ACT_FLUSH_WRAP) { k = WK_FLUSH_WRAP; }
    else if (req.kind == ACT_VERIFY_ALL) { k = WK_VERIFY_ALL; }
    else if (req.kind == ACT_CHECK_OBJ_MAY_NOT_EXIST) { k = WK_CHECK_OBJ_MAY_NOT_EXIST; }

    w = DefaultWorker(0, this, k);
    w.imgId = req.imgId;
    w.poolId = req.poolId;
    w.objNo = req.objNo;
    w.val = req.val;
    w.aux = req.aux;
    w.flagA = req.flagA;
    w.flagB = req.flagB;
    w.flagC = req.flagC;
    SpawnWorker(w);
  }

  // --------------------------------------------------------------------------
  // Machine State & Event Handlers
  // --------------------------------------------------------------------------

  start state Ready {
    entry (initCfg: tRbdCfg) {
      cfg = initCfg;
      phaseActive = false;
      checkQuiescent = false;
      activeWorkers = 0;
      runnableWorkers = 0;
      nextWid = 0;
      nextSnapIdGen = 0;
      nextMemOmPtrId = 0;
      nextCopyupId = 0;
      removedWithSnaps = false;
      InitPools();
    }

    on eRbdStartPhase do (p: (reply: machine, reqs: seq[tRbdReq], checkQuiescent: bool)) {
      var i: int;
      driverReply = p.reply;
      phaseActive = true;
      checkQuiescent = p.checkQuiescent;
      i = 0;
      while (i < sizeof(p.reqs)) {
        LaunchReq(p.reqs[i]);
        i = i + 1;
      }
      CheckPhaseEnd();
    }

    on eRbdWorkerStep do (wid: int) {
      var k: tWorkerKind;
      if (!(wid in workers)) {
        CheckPhaseEnd();
        return;
      }
      k = workers[wid].kind;
      if (k == WK_CREATE_IMAGE) { StepCreateImage(wid); }
      else if (k == WK_WRITE) { StepWrite(wid); }
      else if (k == WK_DISCARD) { StepDiscard(wid); }
      else if (k == WK_COR_READ) { StepCorRead(wid); }
      else if (k == WK_COPYUP) { StepCopyup(wid); }
      else if (k == WK_OBJMAP_UPDATE) { StepObjMapUpdate(wid); }
      else if (k == WK_SNAP_CREATE) { StepSnapCreate(wid); }
      else if (k == WK_SNAP_REMOVE) { StepSnapRemove(wid); }
      else if (k == WK_SNAP_ROLLBACK) { StepSnapRollback(wid); }
      else if (k == WK_SNAP_PROTECT) { StepSnapProtect(wid); }
      else if (k == WK_SNAP_UNPROTECT) { StepSnapUnprotect(wid); }
      else if (k == WK_SNAP_TRASH_ADD) { StepSnapTrashAdd(wid); }
      else if (k == WK_SNAP_RENAME) { StepSnapRename(wid); }
      else if (k == WK_SET_SNAP_LIMIT) { StepSetSnapLimit(wid); }
      else if (k == WK_CLONE) { StepClone(wid); }
      else if (k == WK_FLATTEN) { StepFlatten(wid); }
      else if (k == WK_RESIZE_SHRINK) { StepResizeShrink(wid); }
      else if (k == WK_RESIZE_GROW) { StepResizeGrow(wid); }
      else if (k == WK_REOPEN) { StepReopen(wid); }
      else if (k == WK_DIFF_ITERATE) { StepDiffIterate(wid); }
      else if (k == WK_REMOVE_IMAGE) { StepRemoveImage(wid); }
      else if (k == WK_TRASH_MOVE) { StepTrashMove(wid); }
      else if (k == WK_TRASH_RESTORE) { StepTrashRestore(wid); }
      else if (k == WK_TRASH_PURGE) { StepTrashPurge(wid); }
      else if (k == WK_DEEP_COPY) { StepDeepCopy(wid); }
      else if (k == WK_FLUSH_WRAP) { StepFlushWrap(wid); }
      else if (k == WK_VERIFY_ALL) { StepVerifyAll(wid); }
      else if (k == WK_CHECK_OBJ_MAY_NOT_EXIST) { StepCheckObjMayNotExist(wid); }
      CheckPhaseEnd();
    }
  }
}
