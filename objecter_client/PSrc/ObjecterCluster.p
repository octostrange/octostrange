// Faithful concurrent P 3.1.0 model of Ceph RADOS Objecter client
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// Models rwlock (shared/unique), per-session locks (osd_sessions, homeless_session, splitop_session),
// OSDMap epochs/pool states/migration watermarks/PAUSERD/PAUSEWR/FULL/epoch_barrier,
// check_latest_map_ops, check_latest_map_lingers, inflight_ops & num_in_flight accounting,
// ProtocolV2 priority-ordered out_queue & OSD Session::check_backoff/ack_backoff,
// SplitOp / ~ECSplitOp() assembly & relock, LingerOp watch/reconnect/disconnect/ping/cancel,
// CommandOp & ceph::timer unlocked callback execution window, and Asio/subsystem/write cancellations.

// Session ID constants:
// -1 = NONE (nullptr)
//  0 = homeless_session
//  1 = splitop_session
//  2 = osd.0
//  3 = osd.1
//  4 = osd.2

type tLockWaiter = (
  wid: int,
  wantUnique: bool
);

type tPoolInfo = (
  poolId: int,
  poolState: tPoolState,
  everExisted: bool,
  isErasure: bool,
  actingPrimary: int,      // -1 = homeless, 0..2 = OSD id
  actingReplica: int,      // -1 = none, 0..2 = OSD id
  migrating: bool,
  migrationTargetOsd: int,
  osdSideWatermark: int    // ground-truth migration watermark on source OSD
);

type tWireMsg = (
  msgId: int,
  kind: tMsgKind,
  priority: int,
  osd: int,
  tid: int,                // for MSG_OSD_OP
  backoffId: int,          // for MSG_BACKOFF_ACK
  afterUnblock: bool       // true if op was sent/resent after client processed UNBLOCK
);

type tOpState = (
  tid: int,
  pool: int,
  hobj: int,
  isWrite: bool,
  isRwOrdered: bool,
  isFullTry: bool,
  priority: int,
  subsystem: int,
  session: int,            // -1=NONE, 0=homeless, 1=splitop, 2..4=osd
  targetOsd: int,
  targetEpoch: int,
  targetPaused: bool,
  poolEverExisted: bool,
  hasCompletion: bool,
  inflightAccounted: bool,
  completionAccounted: bool,
  forceEagain: bool,
  forceRelock: bool,
  asioCancelable: bool,
  withTimeout: bool,
  timeoutTid: int,
  timeoutArmed: bool,
  timeoutFired: bool,
  // SplitOp parent/child linkage
  isSplitParent: bool,
  isSplitChild: bool,
  splitId: int,
  childIdx: int,
  splitOpTids: seq[int],
  // Lifecycle & verification tracking
  mapDneBound: int,
  finished: bool,
  freed: bool,
  canceledByAsio: bool,
  canceledBySubsys: bool,
  executedOnOsd: bool,
  shouldHaveBeenCanceledByWriteCancel: bool,
  resentAfterUnblock: bool,
  ontimeoutEventId: int,
  forceRedirect: bool,
  stallAfterResubmit: bool,
  forceRelockOnResubmit: bool
);

type tSplitOpState = (
  splitId: int,
  parentTid: int,
  pool: int,
  hobj: int,
  isErasure: bool,
  cachedPoolGeometry: bool,
  totalSubOps: int,
  completedSubOps: int,
  subOp0Tid: int,
  subOp1Tid: int,
  subOp0Rc: tErrCode,
  subOp1Rc: tErrCode,
  forceEagain: bool,
  parentCanceled: bool,
  assembleStarted: bool,
  postCompletePosted: bool,
  postCompleteDone: bool
);

type tLingerState = (
  lingerId: int,
  pool: int,
  session: int,            // -1 = nullptr!
  isWatch: bool,
  registered: bool,
  registerGen: int,
  lastError: tErrCode,
  canceled: bool,
  refCount: int,
  mapDneBound: int,
  failRegEnoent: bool,
  autoCancelOnErr: bool,
  osdDisconnected: bool,
  watchErrorCount: int,
  regCallbackCount: int
);

type tCommandState = (
  tid: int,
  targetOsd: int,
  session: int,            // -1 = nullptr
  sessionMutating: bool,
  timerEventId: int,
  finished: bool,
  freed: bool
);

type tTimerEvent = (
  eventId: int,
  active: bool,
  isCommand: bool,
  tid: int
);

type tOsdBackoff = (
  backoffId: int,
  osd: int,
  pool: int,
  beginHobj: int,
  endHobj: int,
  bState: tBackoffState,
  clientHasBlock: bool,
  clientSawUnblock: bool
);

enum tWorkerKind {
  WK_OP_SUBMIT,
  WK_SPLIT_CREATE,
  WK_WIRE_FLUSH,
  WK_OP_REPLY,
  WK_EC_ASSEMBLE,
  WK_SPLIT_POST_COMPLETE,
  WK_MON_OP_MAP_LATEST,
  WK_OSD_MAP_UPDATE,
  WK_SUBSYS_CANCEL,
  WK_OP_CANCEL,
  WK_OP_CANCEL_WRITES,
  WK_LINGER_WATCH,
  WK_LINGER_COMMIT,
  WK_LINGER_RECONNECT,
  WK_LINGER_DISCONNECT,
  WK_LINGER_CANCEL,
  WK_MON_LINGER_MAP_LATEST,
  WK_TICK,
  WK_LINGER_PING_REPLY,
  WK_BACKOFF_SEQ,
  WK_SUBMIT_COMMAND,
  WK_CMD_REPLY,
  WK_TIMER_FIRE,
  WK_OP_TIMEOUT_FIRE,
  WK_OP_TIMEOUT_RESUBMIT
}

type tWorkerState = (
  wid: int,
  actor: machine,
  kind: tWorkerKind,
  step: int,
  // Lock ownership tracking
  heldRw: int,             // 0=none, 1=shared, 2=unique
  heldSessLock: int,       // -1=none, 0..4=sessId
  heldSessUnique: bool,
  heldTimerLock: bool,
  // Generic parameters
  pool: int,
  hobj: int,
  priority: int,
  subsystem: int,
  tid: int,
  splitId: int,
  lingerId: int,
  osd: int,
  mapKind: tMapUpdateKind,
  errCode: tErrCode,
  intArg: int,
  intArg2: int,
  boolA: bool,
  boolB: bool,
  boolC: bool,
  // Snapshotted locals across yields / relocks
  origEpoch: int,
  origWatermarkGen: int,
  capturedPiGen: int,
  capturedIsErasure: bool,
  capturedSession: int,
  checkLatestMap: bool,
  rawIntErr: int
);

// Lightweight concurrent thread machine scheduled by PChecker PCT-3
machine ObjWorker {
  var cluster: ObjecterCluster;
  var wid: int;

  start state Running {
    entry (p: (cluster: ObjecterCluster, wid: int)) {
      cluster = p.cluster;
      wid = p.wid;
      send cluster, eWorkerStep, wid;
    }

    on eWorkerContinue do {
      send cluster, eWorkerStep, wid;
    }

    on eWorkerStop do {
      goto Done;
    }
  }

  state Done {
    ignore eWorkerContinue, eWorkerStop;
  }
}

machine ObjecterCluster {
  var cfg: tObjCfg;

  // Phase orchestration
  var driverReply: machine;
  var phaseActive: bool;
  var checkQuiescent: bool;
  var activeWorkers: int;
  var runnableWorkers: int;
  var nextWid: int;
  var workers: map[int, tWorkerState];

  // Counters / ID generators
  var lastTid: int;
  var nextSplitId: int;
  var nextLingerId: int;
  var nextMsgId: int;
  var nextTimerEventId: int;
  var nextBackoffId: int;

  // Handles to recent objects for concurrent actor coordination
  var lastAsioTid: int;
  var lastSplitParentTid: int;
  var lastLingerId: int;

  // Objecter::rwlock (shared / unique)
  var rwReaders: set[int];
  var rwWriter: int;
  var rwWaiters: seq[tLockWaiter];

  // Per-session locks (0=homeless, 1=splitop, 2..4=osd.0..2)
  var sessReaders: map[int, set[int]];
  var sessWriter: map[int, int];
  var sessWaiters: map[int, seq[tLockWaiter]];
  var sessOps: map[int, set[int]];
  var sessLingers: map[int, set[int]];
  var sessCommands: map[int, set[int]];

  // ceph::timer lock and active timer events
  var timerLockHolder: int;
  var timerLockWaiters: seq[int];
  var timerEvents: map[int, tTimerEvent];

  // OSDMap & pool migration watermarks
  var osdmapEpoch: int;
  var osdmapGen: int;
  var osdmapPauseRd: bool;
  var osdmapPauseWr: bool;
  var osdmapFull: bool;
  var epochBarrier: int;
  var osdUp: seq[bool];
  var pools: map[int, tPoolInfo];
  var poolMigrationWatermarks: map[int, int];
  var watermarkGen: int;

  // Data-race detectors for unlocked accesses
  var mapOpsReaders: int;
  var mapOpsWriters: int;
  var osdmapUnlockedReaders: int;
  var osdmapWriters: int;

  // Objecter tables & inflight accounting
  var ops: map[int, tOpState];
  var splitOps: map[int, tSplitOpState];
  var lingers: map[int, tLingerState];
  var commands: map[int, tCommandState];
  var checkLatestMapOps: map[int, bool];
  var checkLatestMapLingers: map[int, bool];
  var numInFlight: int;
  var inflightOps: int;

  // ProtocolV2 priority-ordered out_queue (per OSD 0..2) and OSD Session backoffs
  var outQueue: map[int, seq[tWireMsg]];
  var backoffs: map[int, tOsdBackoff];

  // ---------------------------------------------------------------------------
  // Utility & Lock Helpers
  // ---------------------------------------------------------------------------

  fun OsdToSess(osd: int): int {
    if (osd < 0) {
      return 0;
    }
    return osd + 2;
  }

  fun DefaultWorker(wid: int, actor: machine, kind: tWorkerKind): tWorkerState {
    return (
      wid = wid,
      actor = actor,
      kind = kind,
      step = 0,
      heldRw = 0,
      heldSessLock = -1,
      heldSessUnique = false,
      heldTimerLock = false,
      pool = 1,
      hobj = 0,
      priority = 0,
      subsystem = 0,
      tid = 0,
      splitId = 0,
      lingerId = 0,
      osd = 0,
      mapKind = MAP_BUMP_ONLY,
      errCode = ERR_OK,
      intArg = 0,
      intArg2 = 0,
      boolA = false,
      boolB = false,
      boolC = false,
      origEpoch = 0,
      origWatermarkGen = 0,
      capturedPiGen = 0,
      capturedIsErasure = false,
      capturedSession = -1,
      checkLatestMap = false,
      rawIntErr = 0
    );
  }

  fun SpawnWorker(w: tWorkerState): int {
    var wid: int;
    var act: ObjWorker;
    nextWid = nextWid + 1;
    wid = nextWid;
    w.wid = wid;
    activeWorkers = activeWorkers + 1;
    runnableWorkers = runnableWorkers + 1;
    act = new ObjWorker((cluster = this, wid = wid));
    w.actor = act;
    workers[wid] = w;
    return wid;
  }

  fun FinishWorker(wid: int) {
    var w: tWorkerState;
    if (!(wid in workers)) {
      return;
    }
    w = workers[wid];
    // Safety cleanup of any held locks on worker exit
    if (w.heldTimerLock) {
      UnlockTimer(wid);
      w = workers[wid];
    }
    if (w.heldSessLock != -1) {
      ForceUnlockSession(wid, w.heldSessLock);
      w = workers[wid];
    }
    if (w.heldRw != 0) {
      UnlockRw(wid);
      w = workers[wid];
    }
    send w.actor, eWorkerStop;
    workers -= (wid);
    runnableWorkers = runnableWorkers - 1;
    activeWorkers = activeWorkers - 1;
  }

  fun BlockWorker(wid: int) {
    runnableWorkers = runnableWorkers - 1;
  }

  fun WakeWorker(wid: int) {
    if (!(wid in workers)) {
      return;
    }
    runnableWorkers = runnableWorkers + 1;
    send workers[wid].actor, eWorkerContinue;
  }

  // --- rwlock ---

  fun TryLockRwShared(wid: int): bool {
    var w: tWorkerState;
    w = workers[wid];
    if (w.heldRw == 1 || (wid in rwReaders)) {
      w.heldRw = 1;
      workers[wid] = w;
      return true;
    }
    if (rwWriter == -1 && sizeof(rwWaiters) == 0) {
      rwReaders += (wid);
      w.heldRw = 1;
      workers[wid] = w;
      return true;
    }
    rwWaiters += (sizeof(rwWaiters), (wid = wid, wantUnique = false));
    BlockWorker(wid);
    return false;
  }

  fun TryLockRwUnique(wid: int): bool {
    var w: tWorkerState;
    w = workers[wid];
    if (w.heldRw == 2 || rwWriter == wid) {
      w.heldRw = 2;
      workers[wid] = w;
      return true;
    }
    if (rwWriter == -1 && sizeof(rwReaders) == 0 && sizeof(rwWaiters) == 0) {
      rwWriter = wid;
      w.heldRw = 2;
      workers[wid] = w;
      return true;
    }
    rwWaiters += (sizeof(rwWaiters), (wid = wid, wantUnique = true));
    BlockWorker(wid);
    return false;
  }

  fun WakeRwWaiters() {
    var head: tLockWaiter;
    var w: tWorkerState;
    while (sizeof(rwWaiters) > 0) {
      head = rwWaiters[0];
      if (!(head.wid in workers)) {
        rwWaiters -= (0);
      } else if (head.wantUnique) {
        if (rwWriter == -1 && sizeof(rwReaders) == 0) {
          rwWaiters -= (0);
          rwWriter = head.wid;
          w = workers[head.wid];
          w.heldRw = 2;
          workers[head.wid] = w;
          WakeWorker(head.wid);
        }
        return;
      } else {
        if (rwWriter == -1) {
          rwWaiters -= (0);
          rwReaders += (head.wid);
          w = workers[head.wid];
          w.heldRw = 1;
          workers[head.wid] = w;
          WakeWorker(head.wid);
        } else {
          return;
        }
      }
    }
  }

  fun DowngradeRwToShared(wid: int) {
    var w: tWorkerState;
    if (rwWriter == wid) {
      rwWriter = -1;
      rwReaders += (wid);
      w = workers[wid];
      w.heldRw = 1;
      workers[wid] = w;
      WakeRwWaiters();
    }
  }

  fun UnlockRw(wid: int) {
    var w: tWorkerState;
    w = workers[wid];
    if (rwWriter == wid) {
      rwWriter = -1;
    }
    if (wid in rwReaders) {
      rwReaders -= (wid);
    }
    w.heldRw = 0;
    workers[wid] = w;
    WakeRwWaiters();
  }

  // --- Per-session lock (s->lock) ---

  fun TryLockSessShared(wid: int, sessId: int): bool {
    var w: tWorkerState;
    var rs: set[int];
    var ws: seq[tLockWaiter];
    w = workers[wid];
    if (w.heldSessLock == sessId && !w.heldSessUnique) {
      return true;
    }
    rs = sessReaders[sessId];
    if (wid in rs) {
      w.heldSessLock = sessId;
      w.heldSessUnique = false;
      workers[wid] = w;
      return true;
    }
    ws = sessWaiters[sessId];
    if (sessWriter[sessId] == -1 && sizeof(ws) == 0) {
      rs += (wid);
      sessReaders[sessId] = rs;
      w.heldSessLock = sessId;
      w.heldSessUnique = false;
      workers[wid] = w;
      return true;
    }
    ws += (sizeof(ws), (wid = wid, wantUnique = false));
    sessWaiters[sessId] = ws;
    BlockWorker(wid);
    return false;
  }

  fun TryLockSessUnique(wid: int, sessId: int): bool {
    var w: tWorkerState;
    var rs: set[int];
    var ws: seq[tLockWaiter];
    w = workers[wid];
    if (w.heldSessLock == sessId && w.heldSessUnique) {
      return true;
    }
    if (sessWriter[sessId] == wid) {
      w.heldSessLock = sessId;
      w.heldSessUnique = true;
      workers[wid] = w;
      return true;
    }
    rs = sessReaders[sessId];
    ws = sessWaiters[sessId];
    if (sessWriter[sessId] == -1 && sizeof(rs) == 0 && sizeof(ws) == 0) {
      sessWriter[sessId] = wid;
      w.heldSessLock = sessId;
      w.heldSessUnique = true;
      workers[wid] = w;
      return true;
    }
    ws += (sizeof(ws), (wid = wid, wantUnique = true));
    sessWaiters[sessId] = ws;
    BlockWorker(wid);
    return false;
  }

  fun WakeSessWaiters(sessId: int) {
    var ws: seq[tLockWaiter];
    var rs: set[int];
    var head: tLockWaiter;
    var w: tWorkerState;
    ws = sessWaiters[sessId];
    rs = sessReaders[sessId];
    while (sizeof(ws) > 0) {
      head = ws[0];
      if (!(head.wid in workers)) {
        ws -= (0);
      } else if (head.wantUnique) {
        if (sessWriter[sessId] == -1 && sizeof(rs) == 0) {
          ws -= (0);
          sessWaiters[sessId] = ws;
          sessWriter[sessId] = head.wid;
          w = workers[head.wid];
          w.heldSessLock = sessId;
          w.heldSessUnique = true;
          workers[head.wid] = w;
          WakeWorker(head.wid);
        }
        sessWaiters[sessId] = ws;
        sessReaders[sessId] = rs;
        return;
      } else {
        if (sessWriter[sessId] == -1) {
          ws -= (0);
          rs += (head.wid);
          sessWaiters[sessId] = ws;
          sessReaders[sessId] = rs;
          w = workers[head.wid];
          w.heldSessLock = sessId;
          w.heldSessUnique = false;
          workers[head.wid] = w;
          WakeWorker(head.wid);
        } else {
          sessWaiters[sessId] = ws;
          sessReaders[sessId] = rs;
          return;
        }
      }
    }
    sessWaiters[sessId] = ws;
    sessReaders[sessId] = rs;
  }

  fun ForceUnlockSession(wid: int, sessId: int) {
    var rs: set[int];
    var w: tWorkerState;
    if (sessId < 0) {
      return;
    }
    if (sessWriter[sessId] == wid) {
      sessWriter[sessId] = -1;
    }
    rs = sessReaders[sessId];
    if (wid in rs) {
      rs -= (wid);
      sessReaders[sessId] = rs;
    }
    w = workers[wid];
    if (w.heldSessLock == sessId) {
      w.heldSessLock = -1;
      w.heldSessUnique = false;
      workers[wid] = w;
    }
    WakeSessWaiters(sessId);
  }

  fun UnlockSessionChecked(wid: int, sessId: int, caller: string) {
    var w: tWorkerState;
    w = workers[wid];
    if (w.heldSessLock != sessId) {
      announce eObjSpecAbort,
        format("{0} double-unlocked session {1} lock (EPERM)", caller, sessId);
      return;
    }
    ForceUnlockSession(wid, sessId);
  }

  // Drain any in-flight complete_op_reply / op_post_split_op_complete holding s->lock
  // after dropping rwlock; safe because caller holds unique rwlock and no session lock.
  fun DrainSessionsUnderRwUnique(wid: int): bool {
    var w: tWorkerState;
    var s: int;
    w = workers[wid];
    while (w.intArg2 < 5) {
      s = w.intArg2;
      if (!TryLockSessUnique(wid, s)) {
        return false;
      }
      ForceUnlockSession(wid, s);
      w = workers[wid];
      w.intArg2 = s + 1;
      workers[wid] = w;
    }
    return true;
  }

  // --- ceph::timer lock ---

  fun TryLockTimer(wid: int): bool {
    var w: tWorkerState;
    w = workers[wid];
    if (w.heldTimerLock || timerLockHolder == wid) {
      w.heldTimerLock = true;
      workers[wid] = w;
      return true;
    }
    if (timerLockHolder == -1 && sizeof(timerLockWaiters) == 0) {
      timerLockHolder = wid;
      w.heldTimerLock = true;
      workers[wid] = w;
      return true;
    }
    timerLockWaiters += (sizeof(timerLockWaiters), wid);
    BlockWorker(wid);
    return false;
  }

  fun UnlockTimer(wid: int) {
    var w: tWorkerState;
    var nextW: int;
    if (timerLockHolder == wid) {
      timerLockHolder = -1;
    }
    w = workers[wid];
    w.heldTimerLock = false;
    workers[wid] = w;
    while (sizeof(timerLockWaiters) > 0) {
      nextW = timerLockWaiters[0];
      timerLockWaiters -= (0);
      if (nextW in workers) {
        timerLockHolder = nextW;
        w = workers[nextW];
        w.heldTimerLock = true;
        workers[nextW] = w;
        WakeWorker(nextW);
        return;
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Core Objecter Helpers (anchored to upstream ceph/ceph main @ 270313dc217)
  // ---------------------------------------------------------------------------

  // @ceph-anchor src/osdc/Objecter.cc:osdcode
  fun OsdCode(r: int): tErrCode {
    // Objecter.cc:200-202: (r < 0) ? error_code(-r, osd_category()) : error_code()
    if (r >= 0) {
      return ERR_OK;
    }
    if (r == -125) {
      return ERR_ECANCELED;
    }
    if (r == -110) {
      return ERR_ETIMEDOUT;
    }
    if (r == -5) {
      return ERR_EIO;
    }
    if (r == -2) {
      return ERR_ENOENT;
    }
    if (r == -11) {
      return ERR_EAGAIN;
    }
    return ERR_EIO;
  }

  // @ceph-anchor src/osdc/Objecter.cc:_take_inflight_slot
  fun TakeInflightSlot(tid: int) {
    var op: tOpState;
    op = ops[tid];
    inflightOps = inflightOps + 1;
    op.inflightAccounted = true;
    if (op.hasCompletion) {
      numInFlight = numInFlight + 1;
      op.completionAccounted = true;
    }
    ops[tid] = op;
  }

  // @ceph-anchor src/osdc/Objecter.cc:_send_op_account
  fun SendOpAccount(tid: int) {
    var op: tOpState;
    op = ops[tid];
    if (!op.inflightAccounted) {
      TakeInflightSlot(tid);
    }
  }

  fun DecNumInFlightOnComplete(tid: int, context: string) {
    var op: tOpState;
    op = ops[tid];
    if (op.hasCompletion) {
      if (!cfg.fixInflightAccounting) {
        numInFlight = numInFlight - 1;
        if (numInFlight < 0) {
          announce eObjSpecAccounting,
            format("num_in_flight underflowed to {0} in {1} for tid {2}", numInFlight, context, tid);
        }
      } else {
        if (op.completionAccounted) {
          numInFlight = numInFlight - 1;
          op.completionAccounted = false;
          if (numInFlight < 0) {
            announce eObjSpecAccounting,
              format("num_in_flight underflowed to {0} in {1} for tid {2}", numInFlight, context, tid);
          }
        }
      }
      op.hasCompletion = false;
      ops[tid] = op;
    }
  }

  fun SessionOpAssign(sessId: int, tid: int) {
    var s: set[int];
    var op: tOpState;
    s = sessOps[sessId];
    s += (tid);
    sessOps[sessId] = s;
    op = ops[tid];
    op.session = sessId;
    ops[tid] = op;
  }

  fun SessionOpRemove(sessId: int, tid: int) {
    var s: set[int];
    var op: tOpState;
    if (sessId < 0) {
      return;
    }
    s = sessOps[sessId];
    if (tid in s) {
      s -= (tid);
      sessOps[sessId] = s;
    }
    if (tid in ops) {
      op = ops[tid];
      if (op.session == sessId) {
        op.session = -1;
        ops[tid] = op;
      }
    }
  }

  fun SessionLingerAssign(sessId: int, lingerId: int) {
    var s: set[int];
    var lg: tLingerState;
    s = sessLingers[sessId];
    s += (lingerId);
    sessLingers[sessId] = s;
    lg = lingers[lingerId];
    lg.session = sessId;
    lingers[lingerId] = lg;
  }

  fun SessionLingerRemove(sessId: int, lingerId: int) {
    var s: set[int];
    var lg: tLingerState;
    if (sessId < 0) {
      return;
    }
    s = sessLingers[sessId];
    if (lingerId in s) {
      s -= (lingerId);
      sessLingers[sessId] = s;
    }
    if (lingerId in lingers) {
      lg = lingers[lingerId];
      if (lg.session == sessId) {
        lg.session = -1;
        lingers[lingerId] = lg;
      }
    }
  }

  fun SessionCmdAssign(sessId: int, tid: int) {
    var s: set[int];
    var c: tCommandState;
    s = sessCommands[sessId];
    s += (tid);
    sessCommands[sessId] = s;
    c = commands[tid];
    c.session = sessId;
    commands[tid] = c;
  }

  fun SessionCmdRemove(sessId: int, tid: int) {
    var s: set[int];
    var c: tCommandState;
    if (sessId < 0) {
      return;
    }
    s = sessCommands[sessId];
    if (tid in s) {
      s -= (tid);
      sessCommands[sessId] = s;
    }
    if (tid in commands) {
      c = commands[tid];
      if (c.session == sessId) {
        c.session = -1;
        commands[tid] = c;
      }
    }
  }

  // @ceph-anchor src/osdc/Objecter.h:respects_full
  fun RespectsFull(op: tOpState): bool {
    return (op.isWrite || op.isRwOrdered) && !op.isFullTry;
  }

  // @ceph-anchor src/osdc/Objecter.cc:target_should_be_paused
  fun TargetShouldBePaused(op: tOpState): bool {
    var pauserd: bool;
    var pausewr: bool;
    pauserd = osdmapPauseRd;
    if (!cfg.fixTargetPausedRwOrdered) {
      // Historical #81205 (130596f3): t->respects_full() is placed inside pausewr
      // and gated by CEPH_OSD_FLAG_WRITE, dropping CEPH_OSD_FLAG_RWORDERED on READ ops!
      pausewr = osdmapPauseWr || (RespectsFull(op) && osdmapFull);
      return (!op.isWrite && pauserd) ||
             (op.isWrite && pausewr) ||
             (osdmapEpoch < epochBarrier);
    } else {
      // Fixed (98e925b7fd / PR #72289): evaluate (t->respects_full() && full) independently of WRITE.
      pausewr = osdmapPauseWr;
      return (!op.isWrite && pauserd) ||
             (op.isWrite && pausewr) ||
             (RespectsFull(op) && osdmapFull) ||
             (osdmapEpoch < epochBarrier);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_calc_target
  // Returns: 0 = NO_ACTION, 1 = NEED_RESEND, 2 = POOL_DNE, 3 = POOL_EIO
  fun CalcTarget(tid: int): int {
    var op: tOpState;
    var p: tPoolInfo;
    var oldOsd: int;
    var oldPaused: bool;
    var newOsd: int;
    var paused: bool;
    var wm: int;

    op = ops[tid];
    oldOsd = op.targetOsd;
    oldPaused = op.targetPaused;
    op.targetEpoch = osdmapEpoch;

    if (!(op.pool in pools)) {
      op.targetOsd = -1;
      ops[tid] = op;
      return 2; // RECALC_OP_TARGET_POOL_DNE
    }
    p = pools[op.pool];
    if (p.poolState == POOL_DNE) {
      op.targetOsd = -1;
      ops[tid] = op;
      return 2; // RECALC_OP_TARGET_POOL_DNE
    }
    if (p.poolState == POOL_EIO) {
      ops[tid] = op;
      return 3; // RECALC_OP_TARGET_POOL_EIO
    }

    op.poolEverExisted = true;

    // Determine target OSD (with migration watermark routing)
    newOsd = p.actingPrimary;
    if (p.migrating) {
      wm = 0;
      if (op.pool in poolMigrationWatermarks) {
        wm = poolMigrationWatermarks[op.pool];
      }
      if (op.hobj < wm) {
        newOsd = p.migrationTargetOsd;
      }
    }
    // Check if OSD is up
    if (newOsd >= 0 && !osdUp[newOsd]) {
      newOsd = -1;
    }

    paused = TargetShouldBePaused(op);

    op.targetOsd = newOsd;
    op.targetPaused = paused;
    ops[tid] = op;

    if (oldOsd != newOsd || (oldPaused && !paused)) {
      return 1; // RECALC_OP_TARGET_NEED_RESEND
    }
    return 0; // RECALC_OP_TARGET_NO_ACTION
  }

  // @ceph-anchor src/osdc/Objecter.cc:_op_cancel_map_check
  fun OpCancelMapCheck(tid: int) {
    if (tid in checkLatestMapOps) {
      checkLatestMapOps -= (tid);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_linger_cancel_map_check
  fun LingerCancelMapCheck(lingerId: int) {
    if (lingerId in checkLatestMapLingers) {
      checkLatestMapLingers -= (lingerId);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_maybe_arm_op_timeout
  fun ResubmitMaybeArmOpTimeout(tid: int) {
    var op: tOpState;
    var ev: tTimerEvent;
    var evId: int;
    var tw: tWorkerState;

    op = ops[tid];
    if (!op.withTimeout) {
      return;
    }
    if (!cfg.fixOpTimeoutResubmit) {
      // Historical #80754 (PR #71984):
      // if (!op->timeout_deadline || op->ontimeout != 0) return;
      if (op.ontimeoutEventId != 0) {
        return;
      }
    } else {
      // Fixed (PR #72043 / 5887d39c): cancel stale timer handle when tid changed
      // and re-arm at the preserved original deadline for the current op->tid.
      if (op.ontimeoutEventId != 0) {
        if (op.ontimeoutEventId in timerEvents) {
          ev = timerEvents[op.ontimeoutEventId];
          ev.active = false;
          timerEvents[op.ontimeoutEventId] = ev;
        }
        op.ontimeoutEventId = 0;
      }
    }

    nextTimerEventId = nextTimerEventId + 1;
    evId = nextTimerEventId;
    timerEvents[evId] = (
      eventId = evId,
      active = true,
      isCommand = false,
      tid = op.tid
    );
    op.ontimeoutEventId = evId;
    op.timeoutTid = op.tid;
    op.timeoutArmed = true;
    op.timeoutFired = false;
    ops[tid] = op;

    tw = DefaultWorker(0, this, WK_OP_TIMEOUT_RESUBMIT);
    tw.intArg = evId;
    tw.tid = op.tid;
    SpawnWorker(tw);
  }

  // @ceph-anchor src/osdc/Objecter.cc:_maybe_arm_op_timeout
  fun MaybeArmOpTimeout(tid: int) {
    var op: tOpState;
    var w: tWorkerState;
    if (cfg.enableResubmitTimeoutModel) {
      ResubmitMaybeArmOpTimeout(tid);
      return;
    }
    op = ops[tid];
    if (!op.withTimeout) {
      return;
    }
    if (op.tid == op.timeoutTid) {
      // Objecter.cc:2553: skips re-arming if op->tid == op->timeout_tid!
      if (op.timeoutFired && !op.timeoutArmed) {
        announce eObjSpecLiveness,
          format("SplitOp::create redrive skipped _maybe_arm_op_timeout for tid {0} (timeout_tid unchanged after lost deadline)", tid);
      }
      return;
    }
    op.timeoutTid = op.tid;
    op.timeoutArmed = true;
    op.timeoutFired = false;
    ops[tid] = op;

    // Spawn timeout timer worker for this tid
    w = DefaultWorker(0, this, WK_OP_TIMEOUT_FIRE);
    w.tid = op.tid;
    SpawnWorker(w);
  }

  fun ClientHasBackoff(osd: int, pool: int, hobj: int): bool {
    var ks: seq[int];
    var i: int;
    var b: tOsdBackoff;
    ks = keys(backoffs);
    i = 0;
    while (i < sizeof(ks)) {
      b = backoffs[ks[i]];
      if (b.osd == osd && b.pool == pool && b.clientHasBlock &&
          hobj >= b.beginHobj && hobj < b.endHobj) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  fun AnyUnblockedBackoffFor(osd: int, pool: int, hobj: int): bool {
    var ks: seq[int];
    var i: int;
    var b: tOsdBackoff;
    ks = keys(backoffs);
    i = 0;
    while (i < sizeof(ks)) {
      b = backoffs[ks[i]];
      if (b.osd == osd && b.pool == pool && b.clientSawUnblock &&
          hobj >= b.beginHobj && hobj < b.endHobj) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.h:out_queue
  fun EnqueueWireMsg(msg: tWireMsg) {
    var q: seq[tWireMsg];
    var fw: tWorkerState;
    nextMsgId = nextMsgId + 1;
    msg.msgId = nextMsgId;
    q = outQueue[msg.osd];
    q += (sizeof(q), msg);
    outQueue[msg.osd] = q;

    fw = DefaultWorker(0, this, WK_WIRE_FLUSH);
    fw.osd = msg.osd;
    SpawnWorker(fw);
  }

  // @ceph-anchor src/osdc/Objecter.cc:_prepare_osd_op
  // @ceph-anchor src/osdc/Objecter.cc:_send_op
  fun SendOp(tid: int, fromUnblock: bool) {
    var op: tOpState;
    var p: tPoolInfo;
    var prio: int;
    var afterUnb: bool;

    op = ops[tid];
    if (op.session < 2) {
      return;
    }
    // Check safety: must NEVER send op on a pool with FLAG_EIO!
    if (op.pool in pools) {
      p = pools[op.pool];
      if (p.poolState == POOL_EIO) {
        announce eObjSpecSafety,
          format("pool_eio_map_check: _send_op transmitted tid {0} to osd.{1} despite pool {2} FLAG_EIO",
                 tid, op.session - 2, op.pool);
      }
    }

    // Check safety: must NEVER send paused op while PAUSEWR/PAUSERD/FULL/epoch_barrier active!
    if (fromUnblock && op.targetPaused) {
      announce eObjSpecSafety,
        format("handle_osd_backoff UNBLOCK bypassed op->target.paused for tid {0} (pausewr={1}, epoch={2}, barrier={3})",
               tid, osdmapPauseWr, osdmapEpoch, epochBarrier);
    }

    if (osdmapFull && RespectsFull(op)) {
      announce eObjSpecSafety,
        format("target_should_be_paused: _send_op transmitted respects_full op tid {0} (isWrite={1}, isRwOrdered={2}) while cluster FULL",
               tid, op.isWrite, op.isRwOrdered);
    }

    // Check client-side backoff blocking
    if (ClientHasBackoff(op.session - 2, op.pool, op.hobj)) {
      return;
    }

    // Objecter.cc:3862: _prepare_osd_op clears paused flag and chooses priority
    op.targetPaused = false;
    afterUnb = fromUnblock || AnyUnblockedBackoffFor(op.session - 2, op.pool, op.hobj);
    if (afterUnb) {
      op.resentAfterUnblock = true;
    }
    ops[tid] = op;

    if (op.priority > 0) {
      prio = op.priority;
    } else {
      prio = 63; // cct->_conf->osd_client_op_priority
    }

    EnqueueWireMsg((
      msgId = 0,
      kind = MSG_OSD_OP,
      priority = prio,
      osd = op.session - 2,
      tid = tid,
      backoffId = 0,
      afterUnblock = afterUnb
    ));
  }

  // @ceph-anchor src/osdc/Objecter.cc:_finish_op
  fun CancelOpTimerIfArmed(tid: int) {
    var op: tOpState;
    var ev: tTimerEvent;
    if (!cfg.enableResubmitTimeoutModel) {
      return;
    }
    op = ops[tid];
    if (op.ontimeoutEventId != 0 && (op.ontimeoutEventId in timerEvents)) {
      ev = timerEvents[op.ontimeoutEventId];
      ev.active = false;
      timerEvents[op.ontimeoutEventId] = ev;
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_finish_op
  fun FinishOpCore(tid: int, checkMapNow: bool) {
    var op: tOpState;
    op = ops[tid];
    if (op.session != -1) {
      SessionOpRemove(op.session, tid);
      op = ops[tid];
    }
    if (checkMapNow && (tid in checkLatestMapOps)) {
      announce eObjSpecAbort,
        format("pool_eio_map_check: _finish_op ceph_assert(check_latest_map_ops.find(tid) == end()) failed for tid {0}", tid);
    }
    if (inflightOps <= 0) {
      announce eObjSpecAccounting,
        format("inflight_ops underflow in _finish_op for tid {0}", tid);
    } else {
      inflightOps = inflightOps - 1;
    }
    op.timeoutArmed = false;
    op.finished = true;
    op.freed = true;
    ops[tid] = op;
  }

  // @ceph-anchor src/osdc/Objecter.cc:_finish_unsent_op
  fun FinishUnsentOp(tid: int) {
    var op: tOpState;
    op = ops[tid];
    if (op.inflightAccounted) {
      inflightOps = inflightOps - 1;
      if (cfg.fixInflightAccounting && op.completionAccounted) {
        // FIX-2: keep num_in_flight balanced when unsent op already held an inflight slot
        numInFlight = numInFlight - 1;
        op.completionAccounted = false;
      }
    }
    op.hasCompletion = false;
    op.timeoutArmed = false;
    op.finished = true;
    op.freed = true;
    ops[tid] = op;
  }

  // @ceph-anchor src/osdc/Objecter.cc:_check_op_pool_dne
  fun CheckOpPoolDne(tid: int) {
    var op: tOpState;
    op = ops[tid];
    if (op.finished) {
      return;
    }
    if (op.poolEverExisted) {
      op.mapDneBound = osdmapEpoch;
      ops[tid] = op;
    }
    if (op.mapDneBound > 0 && osdmapEpoch >= op.mapDneBound) {
      DecNumInFlightOnComplete(tid, "_check_op_pool_dne");
      OpCancelMapCheck(tid);
      FinishOpCore(tid, true);
      if (ops[tid].isSplitChild) {
        // Objecter.cc:1757: FORCE_OSD sub-ops receive -EAGAIN on pool_dne
        OnSplitChildDone(tid, ERR_EAGAIN);
      }
    } else {
      SendOpMapCheckImmediate(tid);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_check_op_pool_eio
  fun CheckOpPoolEio(tid: int) {
    var op: tOpState;
    op = ops[tid];
    if (op.finished) {
      return;
    }
    DecNumInFlightOnComplete(tid, "_check_op_pool_eio");
    if (cfg.fixPoolEioMapCheck) {
      // FIX-8: cancel any pending map check before _finish_op!
      OpCancelMapCheck(tid);
    }
    FinishOpCore(tid, true);
    if (ops[tid].isSplitChild) {
      OnSplitChildDone(tid, ERR_EIO);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_send_op_map_check
  fun SendOpMapCheckImmediate(tid: int) {
    var mw: tWorkerState;
    if (!(tid in checkLatestMapOps)) {
      checkLatestMapOps[tid] = true;
      mw = DefaultWorker(0, this, WK_MON_OP_MAP_LATEST);
      mw.tid = tid;
      SpawnWorker(mw);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_send_linger_map_check
  fun SendLingerMapCheck(lingerId: int) {
    var mw: tWorkerState;
    var lg: tLingerState;
    if (!(lingerId in checkLatestMapLingers)) {
      checkLatestMapLingers[lingerId] = true;
      lg = lingers[lingerId];
      lg.refCount = lg.refCount + 1;
      lingers[lingerId] = lg;
      mw = DefaultWorker(0, this, WK_MON_LINGER_MAP_LATEST);
      mw.lingerId = lingerId;
      SpawnWorker(mw);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_check_linger_pool_eio
  fun CheckLingerPoolEio(lingerId: int) {
    var lg: tLingerState;
    var ec: tErrCode;
    lg = lingers[lingerId];
    if (!cfg.fixLingerEioNull) {
      // BUG-7: Objecter.cc:1921 wrongly passes osdc_errc::pool_dne instead of pool_eio!
      ec = ERR_POOL_DNE;
      announce eObjSpecCallback,
        format("linger_pool_eio: _check_linger_pool_eio returned pool_dne instead of pool_eio for linger {0}", lingerId);
    } else {
      ec = ERR_EIO;
    }
    lg.regCallbackCount = lg.regCallbackCount + 1;
    lg.lastError = ec;
    lingers[lingerId] = lg;
  }

  // @ceph-anchor src/osdc/Objecter.cc:_linger_cancel
  fun LingerCancelCore(lingerId: int) {
    var lg: tLingerState;
    if (!(lingerId in lingers)) {
      return;
    }
    lg = lingers[lingerId];
    if (!lg.canceled) {
      if (lg.session == -1) {
        if (!cfg.fixLingerEioNull) {
          // BUG-7: Objecter.cc:871-872 dereferences info->session->lock when info->session == nullptr!
          announce eObjSpecAbort,
            format("linger_pool_eio: _linger_cancel dereferenced nullptr info->session for linger {0}", lingerId);
          lg.canceled = true;
          lingers[lingerId] = lg;
          return;
        }
      } else {
        SessionLingerRemove(lg.session, lingerId);
        lg = lingers[lingerId];
      }
      if (cfg.fixLingerReconnect) {
        // FIX-11: remove pending map check so CB_Linger_Map_Latest doesn't fire on canceled linger
        LingerCancelMapCheck(lingerId);
      }
      lg.canceled = true;
      lg.refCount = lg.refCount - 1;
      lingers[lingerId] = lg;
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:_send_linger
  fun SendLinger(lingerId: int) {
    var lg: tLingerState;
    var rw: tWorkerState;
    lg = lingers[lingerId];
    if (lg.canceled) {
      return;
    }
    if (lg.registered && lg.isWatch) {
      lg.registerGen = lg.registerGen + 1;
      lingers[lingerId] = lg;
      rw = DefaultWorker(0, this, WK_LINGER_RECONNECT);
      rw.lingerId = lingerId;
      rw.intArg = lg.registerGen;
      rw.errCode = ERR_OK;
      SpawnWorker(rw);
    } else {
      rw = DefaultWorker(0, this, WK_LINGER_COMMIT);
      rw.lingerId = lingerId;
      if (lg.failRegEnoent) {
        rw.errCode = ERR_ENOENT;
      } else {
        rw.errCode = ERR_OK;
      }
      SpawnWorker(rw);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:add_op_to_splitop_session
  fun AddOpToSplitopSession(tid: int) {
    var op: tOpState;
    op = ops[tid];
    if (op.tid == 0) {
      lastTid = lastTid + 1;
      op.tid = lastTid;
      ops[tid] = op;
    }
    SessionOpAssign(1, tid); // SESS_SPLITOP = 1
    MaybeArmOpTimeout(tid);
    TakeInflightSlot(tid);
  }

  // @ceph-anchor src/osdc/Objecter.cc:op_cancel
  // Cancels a single non-split op (or child ops of a splitop parent) under rwlock unique.
  // Returns true if op was found & handled, false if -ENOENT.
  fun CancelOpInSession(sessId: int, tid: int, rawR: int, isAsio: bool, isSubsys: bool): bool {
    var s: set[int];
    var op: tOpState;
    var ec: tErrCode;
    var i: int;
    var subTid: int;
    var subOp: tOpState;
    var sp: tSplitOpState;
    var pcw: tWorkerState;

    s = sessOps[sessId];
    if (!(tid in s)) {
      return false;
    }
    op = ops[tid];
    if (op.isSplitParent) {
      // Objecter.cc:2871-2889: op has split_op_tids -> cancel child sub-ops
      sp = splitOps[op.splitId];
      sp.parentCanceled = true;
      if (cfg.fixSubsystemCancel) {
        sp.postCompleteDone = true;
      }
      splitOps[op.splitId] = sp;
      op.canceledBySubsys = isSubsys;
      ops[tid] = op;

      i = 0;
      while (i < sizeof(op.splitOpTids)) {
        subTid = op.splitOpTids[i];
        if (subTid > 0 && (subTid in ops)) {
          subOp = ops[subTid];
          if (!subOp.finished && subOp.session != -1) {
            CancelOpInSession(subOp.session, subTid, rawR, isAsio, isSubsys);
            // Child cancellation invokes SplitOp::Finisher -> completes sub-op with -ECANCELED
            OnSplitChildDone(subTid, ERR_ECANCELED);
          }
        }
        i = i + 1;
      }

      if (cfg.fixSubsystemCancel) {
        // FIX-3: detach and complete parent op cleanly under rwlock so subsystem_cancel does not
        // spin/deadlock holding unique rwlock while waiting for op_post_split_op_complete!
        DecNumInFlightOnComplete(tid, "op_cancel(splitop_session)");
        OpCancelMapCheck(tid);
        FinishOpCore(tid, true);
      } else {
        // BUG-3: leaves parent op in splitop_session->ops expecting async op_post_split_op_complete
        // (which needs rwlock shared!) to remove it later!
        sp = splitOps[op.splitId];
        if (!sp.postCompletePosted) {
          sp.postCompletePosted = true;
          splitOps[op.splitId] = sp;
          pcw = DefaultWorker(0, this, WK_SPLIT_POST_COMPLETE);
          pcw.tid = tid;
          pcw.splitId = op.splitId;
          pcw.errCode = ERR_ECANCELED;
          SpawnWorker(pcw);
        }
      }
      return true;
    }

    // Normal op cancel (Objecter.cc:2892-2898)
    ec = OsdCode(rawR);
    if (isAsio && !op.executedOnOsd && ec == ERR_OK) {
      announce eObjSpecSafety,
        format("asio_cancel_success: op_cancellation passed positive ECANCELED ({0}) causing osdcode() to return SUCCESS for tid {1}",
               rawR, tid);
    }
    DecNumInFlightOnComplete(tid, "op_cancel");
    OpCancelMapCheck(tid);
    FinishOpCore(tid, true);
    return true;
  }

  // @ceph-anchor src/osdc/SplitOp.h:~ECSplitOp
  // @ceph-anchor src/osdc/SplitOp.cc:complete
  fun OnSplitChildDone(subTid: int, rc: tErrCode) {
    var subOp: tOpState;
    var sp: tSplitOpState;
    var aw: tWorkerState;
    var pcw: tWorkerState;

    subOp = ops[subTid];
    if (!subOp.isSplitChild) {
      return;
    }
    sp = splitOps[subOp.splitId];
    if (subOp.childIdx == 0) {
      sp.subOp0Rc = rc;
    } else {
      sp.subOp1Rc = rc;
    }
    sp.completedSubOps = sp.completedSubOps + 1;
    splitOps[subOp.splitId] = sp;

    if (sp.completedSubOps < sp.totalSubOps) {
      return;
    }
    if (sp.assembleStarted || sp.postCompletePosted || sp.postCompleteDone) {
      return;
    }
    sp.assembleStarted = true;
    splitOps[subOp.splitId] = sp;

    // Last Finisher drops shared_ptr<ECSplitOp> -> ~ECSplitOp() -> SplitOp::complete()
    if (sp.subOp0Rc == ERR_EAGAIN || sp.subOp1Rc == ERR_EAGAIN) {
      // assemble_rc() returns -EAGAIN -> skip buffer assembly, post op_post_split_op_complete(-EAGAIN)
      sp.postCompletePosted = true;
      splitOps[subOp.splitId] = sp;
      pcw = DefaultWorker(0, this, WK_SPLIT_POST_COMPLETE);
      pcw.tid = sp.parentTid;
      pcw.splitId = sp.splitId;
      pcw.errCode = ERR_EAGAIN;
      SpawnWorker(pcw);
    } else if (sp.subOp0Rc != ERR_OK || sp.subOp1Rc != ERR_OK) {
      sp.postCompletePosted = true;
      splitOps[subOp.splitId] = sp;
      pcw = DefaultWorker(0, this, WK_SPLIT_POST_COMPLETE);
      pcw.tid = sp.parentTid;
      pcw.splitId = sp.splitId;
      if (sp.subOp0Rc != ERR_OK) {
        pcw.errCode = sp.subOp0Rc;
      } else {
        pcw.errCode = sp.subOp1Rc;
      }
      SpawnWorker(pcw);
    } else {
      // rc >= 0: run ECSplitOp::assemble_buffer_read OUTSIDE rwlock!
      aw = DefaultWorker(0, this, WK_EC_ASSEMBLE);
      aw.splitId = sp.splitId;
      aw.tid = sp.parentTid;
      aw.pool = sp.pool;
      SpawnWorker(aw);
    }
  }

  // @ceph-anchor src/osdc/Objecter.cc:close_session
  fun CloseOsdSession(osd: int) {
    var sessId: int;
    var ks: seq[int];
    var i: int;
    var id: int;
    var c: tCommandState;
    sessId = OsdToSess(osd);

    // Move ops to homeless_session
    ks = default(seq[int]);
    while (sizeof(sessOps[sessId]) > 0) {
      // Extract via ops scan
      ks = keys(ops);
      i = 0;
      while (i < sizeof(ks)) {
        id = ks[i];
        if (ops[id].session == sessId) {
          SessionOpRemove(sessId, id);
          SessionOpAssign(0, id);
        }
        i = i + 1;
      }
    }

    // Move lingers to homeless_session
    ks = keys(lingers);
    i = 0;
    while (i < sizeof(ks)) {
      id = ks[i];
      if (lingers[id].session == sessId) {
        SessionLingerRemove(sessId, id);
        SessionLingerAssign(0, id);
      }
      i = i + 1;
    }

    // Move commands to homeless_session (temporarily nulls c->session!)
    ks = keys(commands);
    i = 0;
    while (i < sizeof(ks)) {
      id = ks[i];
      if (commands[id].session == sessId) {
        c = commands[id];
        c.sessionMutating = true;
        commands[id] = c;
        SessionCmdRemove(sessId, id);
        SessionCmdAssign(0, id);
        c = commands[id];
        c.sessionMutating = false;
        commands[id] = c;
      }
      i = i + 1;
    }
  }

  // ---------------------------------------------------------------------------
  // Step Dispatch for All 24 Concurrent Worker Kinds
  // ---------------------------------------------------------------------------

  fun StepWorker(wid: int) {
    var w: tWorkerState;
    if (!(wid in workers)) {
      return;
    }
    w = workers[wid];

    if (w.kind == WK_OP_SUBMIT) {
      StepOpSubmit(wid);
      return;
    }
    if (w.kind == WK_SPLIT_CREATE) {
      StepSplitCreate(wid);
      return;
    }
    if (w.kind == WK_WIRE_FLUSH) {
      StepWireFlush(wid);
      return;
    }
    if (w.kind == WK_OP_REPLY) {
      StepOpReply(wid);
      return;
    }
    if (w.kind == WK_EC_ASSEMBLE) {
      StepEcAssemble(wid);
      return;
    }
    if (w.kind == WK_SPLIT_POST_COMPLETE) {
      StepSplitPostComplete(wid);
      return;
    }
    if (w.kind == WK_MON_OP_MAP_LATEST) {
      StepMonOpMapLatest(wid);
      return;
    }
    if (w.kind == WK_OSD_MAP_UPDATE) {
      StepOsdMapUpdate(wid);
      return;
    }
    if (w.kind == WK_SUBSYS_CANCEL) {
      StepSubsysCancel(wid);
      return;
    }
    if (w.kind == WK_OP_CANCEL) {
      StepOpCancel(wid);
      return;
    }
    if (w.kind == WK_OP_CANCEL_WRITES) {
      StepOpCancelWrites(wid);
      return;
    }
    if (w.kind == WK_LINGER_WATCH) {
      StepLingerWatch(wid);
      return;
    }
    if (w.kind == WK_LINGER_COMMIT) {
      StepLingerCommit(wid);
      return;
    }
    if (w.kind == WK_LINGER_RECONNECT) {
      StepLingerReconnect(wid);
      return;
    }
    if (w.kind == WK_LINGER_DISCONNECT) {
      StepLingerDisconnect(wid);
      return;
    }
    if (w.kind == WK_LINGER_CANCEL) {
      StepLingerCancel(wid);
      return;
    }
    if (w.kind == WK_MON_LINGER_MAP_LATEST) {
      StepMonLingerMapLatest(wid);
      return;
    }
    if (w.kind == WK_TICK) {
      StepTick(wid);
      return;
    }
    if (w.kind == WK_LINGER_PING_REPLY) {
      StepLingerPingReply(wid);
      return;
    }
    if (w.kind == WK_BACKOFF_SEQ) {
      StepBackoffSeq(wid);
      return;
    }
    if (w.kind == WK_SUBMIT_COMMAND) {
      StepSubmitCommand(wid);
      return;
    }
    if (w.kind == WK_CMD_REPLY) {
      StepCmdReply(wid);
      return;
    }
    if (w.kind == WK_TIMER_FIRE) {
      StepTimerFire(wid);
      return;
    }
    if (w.kind == WK_OP_TIMEOUT_FIRE) {
      StepOpTimeoutFire(wid);
      return;
    }
    if (w.kind == WK_OP_TIMEOUT_RESUBMIT) {
      StepOpTimeoutResubmit(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 1. WK_OP_SUBMIT: _op_submit_with_budget -> _op_submit
  // @ceph-anchor src/osdc/Objecter.cc:_op_submit_with_budget
  // @ceph-anchor src/osdc/Objecter.cc:_op_submit
  // ---------------------------------------------------------------------------
  fun StepOpSubmit(wid: int) {
    var w: tWorkerState;
    var tid: int;
    var r: int;
    var op: tOpState;
    var sessId: int;
    var needRelock: bool;
    var needSend: bool;
    var mw: tWorkerState;

    w = workers[wid];

    if (w.step == 0) {
      if (!TryLockRwShared(wid)) {
        return;
      }
      w = workers[wid];
      lastTid = lastTid + 1;
      tid = lastTid;
      w.tid = tid;
      ops[tid] = (
        tid = tid,
        pool = w.pool,
        hobj = w.hobj,
        isWrite = w.boolC && (w.intArg != 2),
        isRwOrdered = (w.intArg2 == 1),
        isFullTry = (w.intArg2 == 2),
        priority = w.priority,
        subsystem = w.subsystem,
        session = -1,
        targetOsd = -1,
        targetEpoch = 0,
        targetPaused = false,
        poolEverExisted = false,
        hasCompletion = true,
        inflightAccounted = false,
        completionAccounted = false,
        forceEagain = ((w.intArg != 2) && w.boolA) || ((w.intArg == 2) && !w.boolA),
        forceRelock = (w.intArg != 2) && w.boolB,
        asioCancelable = (w.intArg == 1),
        withTimeout = (w.intArg == 2),
        timeoutTid = 0,
        timeoutArmed = false,
        timeoutFired = false,
        isSplitParent = false,
        isSplitChild = false,
        splitId = 0,
        childIdx = 0,
        splitOpTids = default(seq[int]),
        mapDneBound = 0,
        finished = false,
        freed = false,
        canceledByAsio = false,
        canceledBySubsys = false,
        executedOnOsd = false,
        shouldHaveBeenCanceledByWriteCancel = false,
        resentAfterUnblock = false,
        ontimeoutEventId = 0,
        forceRedirect = (w.intArg == 2) && w.boolA,
        stallAfterResubmit = (w.intArg == 2) && w.boolB,
        forceRelockOnResubmit = (w.intArg == 2) && w.boolC
      );

      r = CalcTarget(tid);
      w.checkLatestMap = false;
      if (r == 2) {
        // POOL_DNE
        w.checkLatestMap = true;
      } else if (r == 3) {
        // POOL_EIO -> _finish_unsent_op
        FinishUnsentOp(tid);
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }

      needRelock = ((w.intArg != 2) && w.boolB) || w.checkLatestMap;
      if (needRelock) {
        // Objecter.cc:2762-2767: drop rwlock shared to upgrade to unique (relock window!)
        w.origEpoch = osdmapEpoch;
        w.origWatermarkGen = watermarkGen;
        w.step = 1;
        workers[wid] = w;
        UnlockRw(wid);
        send w.actor, eWorkerContinue;
        return;
      }

      w.step = 2;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      // Relock rwlock unique (Objecter.cc:2767)
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      // Objecter.cc:2768-2779: check if map (or migration watermark!) changed during relock
      if (w.origEpoch != osdmapEpoch || (cfg.fixMigrationRelock && w.origWatermarkGen != watermarkGen)) {
        r = CalcTarget(w.tid);
        if (r == 2) {
          w.checkLatestMap = true;
        } else if (r == 3) {
          if (cfg.fixPoolEioMapCheck) {
            // FIX-8: handle RECALC_OP_TARGET_POOL_EIO after relock!
            FinishUnsentOp(w.tid);
            UnlockRw(wid);
            FinishWorker(wid);
            return;
          }
          // BUG-8: Objecter.cc:2772 checks only == POOL_DNE, ignoring POOL_EIO!
          w.checkLatestMap = false;
        } else {
          w.checkLatestMap = false;
        }
      }
      w.step = 2;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 2) {
      op = ops[w.tid];
      sessId = OsdToSess(op.targetOsd);
      if (!TryLockSessUnique(wid, sessId)) {
        return;
      }
      w = workers[wid];
      SendOpAccount(w.tid);
      SessionOpAssign(sessId, w.tid);
      MaybeArmOpTimeout(w.tid);

      if (op.asioCancelable) {
        lastAsioTid = w.tid;
      }

      op = ops[w.tid];
      needSend = false;
      if (osdmapEpoch < epochBarrier) {
        op.targetPaused = true;
      } else if (op.isWrite && osdmapPauseWr) {
        op.targetPaused = true;
      } else if (!op.isWrite && osdmapPauseRd) {
        op.targetPaused = true;
      } else if (RespectsFull(op) && osdmapFull) {
        op.targetPaused = true;
      } else if (sessId >= 2) {
        needSend = true;
      }
      ops[w.tid] = op;
      if (needSend) {
        SendOp(w.tid, false);
      } else if (sessId == 0 && !w.checkLatestMap && (op.pool in pools) && pools[op.pool].poolState == POOL_EIO) {
        announce eObjSpecSafety,
          format("pool_eio_map_check: _op_submit relock ignored POOL_EIO leaving tid {0} orphaned in homeless_session", w.tid);
      }

      if (w.checkLatestMap) {
        // Objecter.cc:2835-2837: _send_op_map_check(op) mutates check_latest_map_ops under unique rwlock
        mapOpsWriters = mapOpsWriters + 1;
        if (mapOpsReaders > 0) {
          announce eObjSpecDataRace,
            format("finish_op check_latest_map_ops.find raced with _send_op_map_check writer for tid {0}", w.tid);
        }
        w.step = 3;
        w.intArg2 = sessId;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }

      ForceUnlockSession(wid, sessId);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }

    if (w.step == 3) {
      if (mapOpsReaders > 0) {
        announce eObjSpecDataRace,
          format("finish_op check_latest_map_ops.find raced with _send_op_map_check writer for tid {0}", w.tid);
      }
      if (!(w.tid in checkLatestMapOps)) {
        checkLatestMapOps[w.tid] = true;
        mw = DefaultWorker(0, this, WK_MON_OP_MAP_LATEST);
        mw.tid = w.tid;
        SpawnWorker(mw);
      }
      mapOpsWriters = mapOpsWriters - 1;
      ForceUnlockSession(wid, w.intArg2);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 2. WK_SPLIT_CREATE: SplitOp::create()
  // @ceph-anchor src/osdc/SplitOp.cc:create
  // ---------------------------------------------------------------------------
  fun StepSplitCreate(wid: int) {
    var w: tWorkerState;
    var p: tPoolInfo;
    var parentTid: int;
    var spId: int;
    var sp: tSplitOpState;
    var subTid: int;
    var subOp: tOpState;
    var parentOp: tOpState;
    var tids: seq[int];
    var sessId: int;
    var r: int;
    var subOsd: int;

    w = workers[wid];

    if (w.step == 0) {
      if (!TryLockRwShared(wid)) {
        return;
      }
      w = workers[wid];
      if (!(w.pool in pools) || pools[w.pool].poolState != POOL_EXIST) {
        // Pool deleted or EIO before SplitOp::create -> reject & fallback (fail EIO/DNE cleanly)
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }
      p = pools[w.pool];
      w.capturedPiGen = osdmapGen;
      w.capturedIsErasure = p.isErasure;

      // Allocate parent Op and SplitOp
      lastTid = lastTid + 1;
      parentTid = lastTid;
      nextSplitId = nextSplitId + 1;
      spId = nextSplitId;
      w.tid = parentTid;
      w.splitId = spId;

      ops[parentTid] = (
        tid = parentTid,
        pool = w.pool,
        hobj = w.hobj,
        isWrite = false,
        isRwOrdered = false,
        isFullTry = false,
        priority = w.priority,
        subsystem = w.subsystem,
        session = -1,
        targetOsd = p.actingPrimary,
        targetEpoch = osdmapEpoch,
        targetPaused = false,
        poolEverExisted = true,
        hasCompletion = true,
        inflightAccounted = false,
        completionAccounted = false,
        forceEagain = w.boolA,
        forceRelock = w.boolB,
        asioCancelable = false,
        withTimeout = w.boolC,
        timeoutTid = 0,
        timeoutArmed = false,
        timeoutFired = false,
        isSplitParent = true,
        isSplitChild = false,
        splitId = spId,
        childIdx = -1,
        splitOpTids = default(seq[int]),
        mapDneBound = 0,
        finished = false,
        freed = false,
        canceledByAsio = false,
        canceledBySubsys = false,
        executedOnOsd = false,
        shouldHaveBeenCanceledByWriteCancel = false,
        resentAfterUnblock = false,
        ontimeoutEventId = 0,
        forceRedirect = false,
        stallAfterResubmit = false,
        forceRelockOnResubmit = false
      );

      splitOps[spId] = (
        splitId = spId,
        parentTid = parentTid,
        pool = w.pool,
        hobj = w.hobj,
        isErasure = p.isErasure,
        cachedPoolGeometry = cfg.fixSplitAssembleCache,
        totalSubOps = 2,
        completedSubOps = 0,
        subOp0Tid = 0,
        subOp1Tid = 0,
        subOp0Rc = ERR_OK,
        subOp1Rc = ERR_OK,
        forceEagain = w.boolA,
        parentCanceled = false,
        assembleStarted = false,
        postCompletePosted = false,
        postCompleteDone = false
      );

      // Step 0 -> acquire splitop_session lock to add parent
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      if (!TryLockSessUnique(wid, 1)) { // SESS_SPLITOP = 1
        return;
      }
      w = workers[wid];
      // SplitOp.cc:1323: add_op_to_splitop_session(op) BEFORE sub_ops submitted!
      AddOpToSplitopSession(w.tid);
      lastSplitParentTid = w.tid;
      ForceUnlockSession(wid, 1);
      w = workers[wid];

      // Submit sub-op 0: if forceRelock, _op_submit drops rwlock shared to upgrade to unique!
      if (w.boolB) {
        w.origEpoch = osdmapEpoch;
        w.step = 2;
        workers[wid] = w;
        UnlockRw(wid);
        send w.actor, eWorkerContinue;
        return;
      }

      w.step = 3;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 2) {
      // Relock rwlock unique after sub-op 0 relock delay
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.step = 3;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 3) {
      // Check if parent was canceled while rwlock was dropped during relock!
      sp = splitOps[w.splitId];
      if (sp.parentCanceled && cfg.fixSplitCreateRelock) {
        // FIX-5: do not submit sub-ops for an already-canceled splitop parent!
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }
      if (sp.parentCanceled && !cfg.fixSplitCreateRelock) {
        announce eObjSpecLiveness,
          format("SplitOp::create published parent op {0} before sub_op tids populated (cancel missed sub-ops)", w.tid);
      }

      // Submit sub-op 0 to OSD 0
      subOsd = 0;
      if (!osdUp[subOsd]) {
        subOsd = 1;
      }
      sessId = OsdToSess(subOsd);
      if (!TryLockSessUnique(wid, sessId)) {
        return;
      }
      w = workers[wid];

      lastTid = lastTid + 1;
      subTid = lastTid;
      ops[subTid] = (
        tid = subTid,
        pool = w.pool,
        hobj = w.hobj,
        isWrite = false,
        isRwOrdered = false,
        isFullTry = false,
        priority = w.priority,
        subsystem = 0, // sub-ops do not inherit parent subsystem in SplitOp::create
        session = -1,
        targetOsd = subOsd,
        targetEpoch = osdmapEpoch,
        targetPaused = false,
        poolEverExisted = true,
        hasCompletion = true,
        inflightAccounted = false,
        completionAccounted = false,
        forceEagain = w.boolA,
        forceRelock = false,
        asioCancelable = false,
        withTimeout = false,
        timeoutTid = 0,
        timeoutArmed = false,
        timeoutFired = false,
        isSplitParent = false,
        isSplitChild = true,
        splitId = w.splitId,
        childIdx = 0,
        splitOpTids = default(seq[int]),
        mapDneBound = 0,
        finished = false,
        freed = false,
        canceledByAsio = false,
        canceledBySubsys = false,
        executedOnOsd = false,
        shouldHaveBeenCanceledByWriteCancel = false,
        resentAfterUnblock = false,
        ontimeoutEventId = 0,
        forceRedirect = false,
        stallAfterResubmit = false,
        forceRelockOnResubmit = false
      );
      SendOpAccount(subTid);
      SessionOpAssign(sessId, subTid);

      parentOp = ops[w.tid];
      tids = parentOp.splitOpTids;
      tids += (sizeof(tids), subTid);
      parentOp.splitOpTids = tids;
      ops[w.tid] = parentOp;

      sp = splitOps[w.splitId];
      sp.subOp0Tid = subTid;
      splitOps[w.splitId] = sp;
      w.intArg = subTid;
      workers[wid] = w;

      // Send sub-op 0 (unless pool already deleted/EIO)
      if (w.pool in pools && pools[w.pool].poolState == POOL_EXIST) {
        SendOp(subTid, false);
      } else {
        // Pool already EIO/DNE -> fail sub-op cleanly with -EIO
        DecNumInFlightOnComplete(subTid, "SplitOp::create(sub0_eio)");
        FinishOpCore(subTid, true);
        OnSplitChildDone(subTid, ERR_EIO);
      }

      // Release s->lock for sub-op 0 -> sub-op 0 can now complete & be freed concurrently!
      ForceUnlockSession(wid, sessId);
      DowngradeRwToShared(wid);
      w = workers[wid];
      w.step = 4;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 4) {
      // SplitOp.cc:1363: debug_op_summary("sent_op", sub_op, cct) AFTER _op_submit released s->lock!
      if (!cfg.fixSplitCreateRelock) {
        subOp = ops[w.intArg];
        if (subOp.freed) {
          announce eObjSpecDataRace,
            format("SplitOp::create dereferenced freed sub_op {0} in debug_op_summary after _op_submit unlocked session", w.intArg);
        }
        // SplitOp.cc:1351: next loop iteration dereferences raw pg_pool_t *pi->is_erasure()!
        if (w.capturedPiGen != osdmapGen) {
          announce eObjSpecDataRace,
            format("SplitOp::create dereferenced stale pg_pool_t* pi (gen {0} != current {1}) across _op_submit relock",
                   w.capturedPiGen, osdmapGen);
        }
      }

      sp = splitOps[w.splitId];
      if (sp.parentCanceled && cfg.fixSplitCreateRelock) {
        // Cancel sub-op 0 if still active and exit
        subOp = ops[w.intArg];
        if (!subOp.finished && subOp.session != -1) {
          if (!TryLockSessUnique(wid, subOp.session)) {
            return;
          }
          CancelOpInSession(subOp.session, subOp.tid, -125, false, false);
          ForceUnlockSession(wid, subOp.session);
        }
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }
      if (sp.parentCanceled && !cfg.fixSplitCreateRelock) {
        announce eObjSpecLiveness,
          format("SplitOp::create submitted sub_op 1 after parent op {0} was already canceled", w.tid);
      }

      // Submit sub-op 1 to OSD 1
      subOsd = 1;
      sessId = OsdToSess(subOsd);
      if (!TryLockSessUnique(wid, sessId)) {
        return;
      }
      w = workers[wid];

      lastTid = lastTid + 1;
      subTid = lastTid;
      ops[subTid] = (
        tid = subTid,
        pool = w.pool,
        hobj = w.hobj,
        isWrite = false,
        isRwOrdered = false,
        isFullTry = false,
        priority = w.priority,
        subsystem = 0,
        session = -1,
        targetOsd = subOsd,
        targetEpoch = osdmapEpoch,
        targetPaused = false,
        poolEverExisted = true,
        hasCompletion = true,
        inflightAccounted = false,
        completionAccounted = false,
        forceEagain = false,
        forceRelock = false,
        asioCancelable = false,
        withTimeout = false,
        timeoutTid = 0,
        timeoutArmed = false,
        timeoutFired = false,
        isSplitParent = false,
        isSplitChild = true,
        splitId = w.splitId,
        childIdx = 1,
        splitOpTids = default(seq[int]),
        mapDneBound = 0,
        finished = false,
        freed = false,
        canceledByAsio = false,
        canceledBySubsys = false,
        executedOnOsd = false,
        shouldHaveBeenCanceledByWriteCancel = false,
        resentAfterUnblock = false,
        ontimeoutEventId = 0,
        forceRedirect = false,
        stallAfterResubmit = false,
        forceRelockOnResubmit = false
      );
      SendOpAccount(subTid);
      SessionOpAssign(sessId, subTid);

      parentOp = ops[w.tid];
      tids = parentOp.splitOpTids;
      tids += (sizeof(tids), subTid);
      parentOp.splitOpTids = tids;
      ops[w.tid] = parentOp;

      sp = splitOps[w.splitId];
      sp.subOp1Tid = subTid;
      splitOps[w.splitId] = sp;

      if (w.pool in pools && pools[w.pool].poolState == POOL_EXIST) {
        SendOp(subTid, false);
      } else {
        DecNumInFlightOnComplete(subTid, "SplitOp::create(sub1_eio)");
        FinishOpCore(subTid, true);
        OnSplitChildDone(subTid, ERR_EIO);
      }

      ForceUnlockSession(wid, sessId);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 3. WK_WIRE_FLUSH: ProtocolV2::out_queue priority-ordered drain + OSD execution
  // @ceph-anchor src/msg/async/ProtocolV2.h:out_queue
  // @ceph-anchor src/osd/Session.cc:ack_backoff
  // @ceph-anchor src/osd/Session.cc:check_backoff
  // ---------------------------------------------------------------------------
  fun StepWireFlush(wid: int) {
    var w: tWorkerState;
    var q: seq[tWireMsg];
    var bestIdx: int;
    var bestPrio: int;
    var i: int;
    var msg: tWireMsg;
    var b: tOsdBackoff;
    var ks: seq[int];
    var blocked: bool;
    var deletingBlocked: bool;
    var op: tOpState;
    var otherOp: tOpState;
    var p: tPoolInfo;
    var rw: tWorkerState;

    w = workers[wid];
    q = outQueue[w.osd];
    if (sizeof(q) == 0) {
      FinishWorker(wid);
      return;
    }

    // ProtocolV2.h:103: std::map<int, std::deque<...>, std::greater<int>> out_queue
    // Pick earliest message among those with maximum priority!
    bestIdx = 0;
    bestPrio = q[0].priority;
    i = 1;
    while (i < sizeof(q)) {
      if (q[i].priority > bestPrio) {
        bestPrio = q[i].priority;
        bestIdx = i;
      }
      i = i + 1;
    }
    msg = q[bestIdx];
    q -= (bestIdx);
    outQueue[w.osd] = q;

    if (msg.kind == MSG_BACKOFF_ACK) {
      // Session.cc:54-97: Session::ack_backoff
      if (msg.backoffId in backoffs) {
        b = backoffs[msg.backoffId];
        if (b.bState == BO_NEW) {
          b.bState = BO_ACKED;
          backoffs[msg.backoffId] = b;
        } else if (b.bState == BO_DELETING) {
          // Erase backoff now that ACK_BLOCK arrived!
          backoffs -= (msg.backoffId);
        }
      }
      FinishWorker(wid);
      return;
    }

    // MSG_OSD_OP arrived at OSD w.osd
    if (!(msg.tid in ops)) {
      FinishWorker(wid);
      return;
    }
    op = ops[msg.tid];
    if (op.finished || !osdUp[w.osd]) {
      FinishWorker(wid);
      return;
    }

    // Session.cc:99-117: Session::check_backoff
    blocked = false;
    deletingBlocked = false;
    ks = keys(backoffs);
    i = 0;
    while (i < sizeof(ks)) {
      b = backoffs[ks[i]];
      if (b.osd == w.osd && b.pool == op.pool &&
          op.hobj >= b.beginHobj && op.hobj < b.endHobj) {
        blocked = true;
        if (b.bState == BO_DELETING) {
          deletingBlocked = true;
        }
      }
      i = i + 1;
    }

    if (blocked) {
      if (msg.afterUnblock && deletingBlocked) {
        // High-priority MOSDOp overtook ACK_BLOCK in ProtocolV2::out_queue!
        // OSD still had STATE_DELETING backoff and permanently dropped the op!
        announce eObjSpecLiveness,
          format("backoff ACK_BLOCK priority inversion: MOSDOp tid {0} (prio {1}) overtook ACK_BLOCK and was dropped by OSD",
                 msg.tid, msg.priority);
        // Cleanly retire op after reporting spec violation so model doesn't hang
        op.finished = true;
        ops[msg.tid] = op;
      }
      // Otherwise pre-BLOCK op dropped by active backoff: client will resend on UNBLOCK!
      FinishWorker(wid);
      return;
    }

    // Check Defect 14b safety: canceled homeless write must NEVER execute on OSD!
    if (op.isWrite && op.shouldHaveBeenCanceledByWriteCancel) {
      announce eObjSpecSafety,
        format("asio_cancel_success: op_cancel_writes skipped homeless_session and canceled write tid {0} executed on osd.{1}",
               op.tid, w.osd);
    }

    // Check RWORDERED safety: READ|RWORDERED must NEVER execute on OSD ahead of an earlier unexecuted/paused WRITE on the same object!
    if (op.isRwOrdered) {
      ks = keys(ops);
      i = 0;
      while (i < sizeof(ks)) {
        if (ks[i] < op.tid) {
          otherOp = ops[ks[i]];
          if (otherOp.isWrite && otherOp.pool == op.pool && otherOp.hobj == op.hobj &&
              !otherOp.finished && !otherOp.executedOnOsd) {
            announce eObjSpecSafety,
              format("rwordered_violation: READ|RWORDERED tid {0} executed on osd.{1} ahead of paused prior WRITE tid {2}",
                     op.tid, w.osd, otherOp.tid);
          }
        }
        i = i + 1;
      }
    }

    // OSD executes op and decides reply: migration REDIRECT, -EAGAIN, or OK!
    op.executedOnOsd = true;
    ops[msg.tid] = op;

    rw = DefaultWorker(0, this, WK_OP_REPLY);
    rw.tid = msg.tid;
    rw.osd = w.osd;

    if (op.pool in pools) {
      p = pools[op.pool];
      if (p.migrating && w.osd == p.actingPrimary && op.hobj < p.osdSideWatermark) {
        // Source OSD sends migration REDIRECT with new watermark!
        rw.boolA = true; // isRedirect
        rw.intArg = p.osdSideWatermark;
        rw.errCode = ERR_OK;
        SpawnWorker(rw);
        FinishWorker(wid);
        return;
      }
    }

    if (op.forceRedirect) {
      rw.boolB = true; // normal object redirect reply (Objecter.cc:3923)
      rw.errCode = ERR_OK;
      op.forceRedirect = false;
      ops[msg.tid] = op;
      SpawnWorker(rw);
      FinishWorker(wid);
      return;
    }

    if (op.forceEagain) {
      rw.errCode = ERR_EAGAIN;
      op.forceEagain = false; // next attempt on primary succeeds
      ops[msg.tid] = op;
    } else if (op.stallAfterResubmit) {
      // Target OSD is stalled / unresponsive on resubmitted attempt:
      // no reply will arrive, so rados_osd_op_timeout MUST cancel the op.
      FinishWorker(wid);
      return;
    } else {
      rw.errCode = ERR_OK;
    }
    SpawnWorker(rw);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 4. WK_OP_REPLY: handle_osd_op_reply -> complete_op_reply -> _finish_op
  // @ceph-anchor src/osdc/Objecter.cc:handle_osd_op_reply
  // @ceph-anchor src/osdc/Objecter.cc:complete_op_reply
  // ---------------------------------------------------------------------------
  fun StepOpReply(wid: int) {
    var w: tWorkerState;
    var op: tOpState;
    var sessId: int;
    var prevWm: int;
    var newWm: int;
    var found: bool;
    var retryTids: seq[int];
    var ks: seq[int];
    var i: int;
    var tid2: int;
    var op2: tOpState;
    var r: int;
    var newSess: int;

    w = workers[wid];
    sessId = OsdToSess(w.osd);

    // Step 0: Acquire rwlock (unique if redirect, shared otherwise) + s->lock unique
    if (w.step == 0) {
      if (w.boolA) {
        // Migration redirect requires unique rwlock (Objecter.cc:4208)
        if (!TryLockRwUnique(wid)) {
          return;
        }
      } else {
        if (!TryLockRwShared(wid)) {
          return;
        }
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      if (!TryLockSessUnique(wid, sessId)) {
        return;
      }
      w = workers[wid];

      if (!(w.tid in ops) || !(w.tid in sessOps[sessId])) {
        // Stray/already-completed reply
        ForceUnlockSession(wid, sessId);
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }

      op = ops[w.tid];

      // --- Path A: Pool migration REDIRECT (Objecter.cc:4195-4244) ---
      if (w.boolA) {
        prevWm = 0;
        if (op.pool in poolMigrationWatermarks) {
          prevWm = poolMigrationWatermarks[op.pool];
        }
        newWm = w.intArg;
        found = false;
        retryTids = default(seq[int]);

        ks = keys(ops);
        i = 0;
        while (i < sizeof(ks)) {
          tid2 = ks[i];
          op2 = ops[tid2];
          if (op2.session == sessId && op2.pool == op.pool) {
            if (!cfg.fixMigrationRelock) {
              // BUG-12: Objecter.cc:4218 checks previous_watermark <= hobj && hobj < new_watermark!
              if (prevWm <= op2.hobj && op2.hobj < newWm) {
                if (!cfg.fixInflightAccounting && op2.hasCompletion) {
                  numInFlight = numInFlight - 1;
                }
                retryTids += (sizeof(retryTids), tid2);
                if (tid2 == w.tid) {
                  found = true;
                }
                SessionOpRemove(sessId, tid2);
              }
            } else {
              // FIX-12: retry any op with hobj < new_watermark (handles stale watermark cleanly)
              if (op2.hobj < newWm) {
                retryTids += (sizeof(retryTids), tid2);
                if (tid2 == w.tid) {
                  found = true;
                }
                SessionOpRemove(sessId, tid2);
              }
            }
          }
          i = i + 1;
        }

        if (!found) {
          // Objecter.cc:4235: ceph_assert(found)!
          announce eObjSpecAbort,
            format("migration redirect ceph_assert(found) failed: tid {0} hobj={1} < previous_watermark={2} (new={3})",
                   w.tid, op.hobj, prevWm, newWm);
          ForceUnlockSession(wid, sessId);
          UnlockRw(wid);
          FinishWorker(wid);
          return;
        }

        ForceUnlockSession(wid, sessId);

        // Update pool_migration_watermarks under unique rwlock (Objecter.cc:4238-4239)
        if (newWm > prevWm) {
          poolMigrationWatermarks[op.pool] = newWm;
          watermarkGen = watermarkGen + 1;
        }

        // Resubmit retried ops to new target OSD
        i = 0;
        while (i < sizeof(retryTids)) {
          tid2 = retryTids[i];
          r = CalcTarget(tid2);
          if (r == 3 && cfg.fixPoolEioMapCheck) {
            FinishUnsentOp(tid2);
          } else {
            op2 = ops[tid2];
            newSess = OsdToSess(op2.targetOsd);
            SendOpAccount(tid2);
            SessionOpAssign(newSess, tid2);
            if (!op2.targetPaused && newSess >= 2) {
              SendOp(tid2, false);
            }
          }
          i = i + 1;
        }

        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }

      // --- Path B: redirect / -EAGAIN resubmit (Objecter.cc:3923-3970,4290-4307) ---
      if ((w.boolB || w.errCode == ERR_EAGAIN) && !op.isSplitChild) {
        if (!cfg.fixInflightAccounting) {
          // BUG-2: Objecter.cc:4292-4293 decrements num_in_flight while op->inflight_accounted stays true!
          if (op.hasCompletion) {
            numInFlight = numInFlight - 1;
          }
        }
        SessionOpRemove(sessId, w.tid);
        ForceUnlockSession(wid, sessId);
        w = workers[wid];

        // Resubmit target calculation
        op = ops[w.tid];
        op.targetOsd = -1;
        ops[w.tid] = op;
        r = CalcTarget(w.tid);
        if (r == 3) {
          FinishUnsentOp(w.tid);
          UnlockRw(wid);
          FinishWorker(wid);
          return;
        }
        if (cfg.enableResubmitTimeoutModel && w.boolB) {
          // Object redirect targets another OSD (osd.1)
          op = ops[w.tid];
          op.targetOsd = 1;
          ops[w.tid] = op;
        }
        if (cfg.enableResubmitTimeoutModel && ops[w.tid].forceRelockOnResubmit) {
          // _op_submit() drops shared rwlock while op is detached
          UnlockRw(wid);
          w = workers[wid];
          w.step = 5;
          workers[wid] = w;
          send w.actor, eWorkerContinue;
          return;
        }
        w.step = 4;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }

      // --- Path C: Normal completion -> complete_op_reply -> _finish_op ---
      if (!cfg.fixFinishMapCheckRace) {
        // BUG-1: Objecter.cc:4309 drops rwlock BEFORE complete_op_reply -> _finish_op!
        UnlockRw(wid);
        w = workers[wid];
        w.step = 2;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      } else {
        // FIX-1: perform check_latest_map_ops.find() BEFORE dropping rwlock!
        mapOpsReaders = mapOpsReaders + 1;
        if (mapOpsWriters > 0) {
          announce eObjSpecDataRace,
            format("finish_op check_latest_map_ops.find raced with rwlock writer for tid {0}", w.tid);
        }
        w.step = 2;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }
    }

    if (w.step == 2) {
      if (!cfg.fixFinishMapCheckRace) {
        // Now running _finish_op() WITHOUT rwlock! Enter 2-step read of check_latest_map_ops!
        mapOpsReaders = mapOpsReaders + 1;
        if (mapOpsWriters > 0) {
          announce eObjSpecDataRace,
            format("finish_op check_latest_map_ops.find raced with rwlock writer for tid {0}", w.tid);
        }
        w.step = 3;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      } else {
        // Still holding rwlock shared: finish check_latest_map_ops read safely
        if (mapOpsWriters > 0) {
          announce eObjSpecDataRace,
            format("finish_op check_latest_map_ops.find raced with rwlock writer for tid {0}", w.tid);
        }
        if (w.tid in checkLatestMapOps) {
          announce eObjSpecAbort,
            format("pool_eio_map_check: _finish_op ceph_assert(check_latest_map_ops.find(tid) == end()) failed for tid {0}", w.tid);
        }
        mapOpsReaders = mapOpsReaders - 1;
        UnlockRw(wid);
        w = workers[wid];
        w.step = 3;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }
    }

    if (w.step == 3) {
      if (!cfg.fixFinishMapCheckRace) {
        if (mapOpsWriters > 0) {
          announce eObjSpecDataRace,
            format("finish_op check_latest_map_ops.find raced with rwlock writer for tid {0}", w.tid);
        }
        if (w.tid in checkLatestMapOps) {
          announce eObjSpecAbort,
            format("pool_eio_map_check: _finish_op ceph_assert(check_latest_map_ops.find(tid) == end()) failed for tid {0}", w.tid);
        }
        mapOpsReaders = mapOpsReaders - 1;
      }

      // complete_op_reply: decrement num_in_flight, _finish_op, unlock s->lock, invoke callback!
      DecNumInFlightOnComplete(w.tid, "complete_op_reply");
      CancelOpTimerIfArmed(w.tid);
      FinishOpCore(w.tid, false);
      ForceUnlockSession(wid, sessId);

      // If this was a SplitOp sub-read, invoke SplitOp::Finisher outside rwlock & s->lock!
      op = ops[w.tid];
      if (op.isSplitChild) {
        OnSplitChildDone(w.tid, w.errCode);
      }

      FinishWorker(wid);
      return;
    }

    if (w.step == 5) {
      // Re-acquire rwlock unique after _op_submit() relock
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.step = 4;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 4) {
      // Complete redirect / -EAGAIN resubmission under new target session lock
      op = ops[w.tid];
      newSess = OsdToSess(op.targetOsd);
      if (!TryLockSessUnique(wid, newSess)) {
        return;
      }
      w = workers[wid];
      if (cfg.enableResubmitTimeoutModel) {
        // Objecter.cc:3932,3959 reset op->tid = 0; Objecter.cc:2688-2689 assign new op->tid = ++last_tid!
        lastTid = lastTid + 1;
        tid2 = lastTid;
        op2 = op;
        op2.tid = tid2;
        op2.session = -1;
        ops[tid2] = op2;
        // Retire old tid key (already removed from sessOps; timer holding old tid will miss!)
        op.finished = true;
        op.hasCompletion = false;
        op.inflightAccounted = false;
        op.completionAccounted = false;
        ops[w.tid] = op;

        SendOpAccount(tid2);
        SessionOpAssign(newSess, tid2);
        // Objecter.cc:2699: _maybe_arm_op_timeout(op) under session lock!
        ResubmitMaybeArmOpTimeout(tid2);
        op2 = ops[tid2];
        if (!op2.targetPaused && newSess >= 2) {
          SendOp(tid2, false);
        }
        ForceUnlockSession(wid, newSess);
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }
      SendOpAccount(w.tid);
      SessionOpAssign(newSess, w.tid);
      op = ops[w.tid];
      if (!op.targetPaused && newSess >= 2) {
        SendOp(w.tid, false);
      }
      ForceUnlockSession(wid, newSess);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 5. WK_EC_ASSEMBLE: ~ECSplitOp() -> SplitOp::complete() -> assemble_buffer_read()
  // @ceph-anchor src/osdc/SplitOp.cc:assemble_buffer_read
  // @ceph-anchor src/osdc/SplitOp.cc:assemble_buffer_sparse_read
  // ---------------------------------------------------------------------------
  fun StepEcAssemble(wid: int) {
    var w: tWorkerState;
    var sp: tSplitOpState;
    var pcw: tWorkerState;

    w = workers[wid];
    sp = splitOps[w.splitId];

    if (w.step == 0) {
      if (!sp.cachedPoolGeometry) {
        // BUG-4: SplitOp.cc:136 dereferences objecter.osdmap->get_pg_pool() WITHOUT rwlock!
        osdmapUnlockedReaders = osdmapUnlockedReaders + 1;
        if (osdmapWriters > 0) {
          announce eObjSpecDataRace,
            format("ECSplitOp::assemble_buffer_read read osdmap without rwlock racing handle_osd_map (split {0})", w.splitId);
        }
        w.step = 1;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      } else {
        // FIX-4: uses stripe/pool geometry cached during SplitOp::create() under rwlock!
        w.step = 2;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }
    }

    if (w.step == 1) {
      if (osdmapWriters > 0) {
        announce eObjSpecDataRace,
          format("ECSplitOp::assemble_buffer_read read osdmap without rwlock racing handle_osd_map (split {0})", w.splitId);
      }
      if (!(w.pool in pools) || pools[w.pool].poolState == POOL_DNE) {
        // SplitOp.cc:137: ceph_assert(pi)!
        announce eObjSpecAbort,
          format("ECSplitOp::assemble_buffer_read ceph_assert(pi) crashed after pool {0} deletion", w.pool);
      }
      osdmapUnlockedReaders = osdmapUnlockedReaders - 1;
      w.step = 2;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 2) {
      sp = splitOps[w.splitId];
      if (!sp.postCompletePosted && !sp.postCompleteDone) {
        sp.postCompletePosted = true;
        splitOps[w.splitId] = sp;
        pcw = DefaultWorker(0, this, WK_SPLIT_POST_COMPLETE);
        pcw.tid = w.tid;
        pcw.splitId = w.splitId;
        pcw.errCode = ERR_OK;
        SpawnWorker(pcw);
      }
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 6. WK_SPLIT_POST_COMPLETE: Objecter::op_post_split_op_complete()
  // @ceph-anchor src/osdc/Objecter.cc:op_post_split_op_complete
  // ---------------------------------------------------------------------------
  fun StepSplitPostComplete(wid: int) {
    var w: tWorkerState;
    var op: tOpState;
    var sp: tSplitOpState;
    var r: int;
    var newSess: int;

    w = workers[wid];

    if (w.step == 0) {
      // Objecter.cc:2499: shunique_lock sul(rwlock, acquire_shared)
      if (!TryLockRwShared(wid)) {
        return;
      }
      w = workers[wid];
      sp = splitOps[w.splitId];
      if (sp.postCompleteDone || !(w.tid in ops) || ops[w.tid].finished) {
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      if (!TryLockSessUnique(wid, 1)) { // SESS_SPLITOP = 1
        return;
      }
      w = workers[wid];
      sp = splitOps[w.splitId];
      if (sp.postCompleteDone || !(w.tid in sessOps[1])) {
        ForceUnlockSession(wid, 1);
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }

      if (w.errCode != ERR_EAGAIN) {
        // Complete parent op!
        if (!cfg.fixFinishMapCheckRace) {
          // BUG-1: Objecter.cc:2512 drops rwlock before complete_op_reply -> _finish_op!
          UnlockRw(wid);
          w = workers[wid];
          w.step = 2;
          workers[wid] = w;
          send w.actor, eWorkerContinue;
          return;
        } else {
          mapOpsReaders = mapOpsReaders + 1;
          if (mapOpsWriters > 0) {
            announce eObjSpecDataRace,
              format("finish_op check_latest_map_ops.find raced with rwlock writer in op_post_split_op_complete tid {0}", w.tid);
          }
          w.step = 2;
          workers[wid] = w;
          send w.actor, eWorkerContinue;
          return;
        }
      } else {
        // -EAGAIN redrive (Objecter.cc:2517-2521): remove from splitop_session, unlock sl, yield!
        SessionOpRemove(1, w.tid);
        ForceUnlockSession(wid, 1);
        op = ops[w.tid];
        op.isSplitParent = false;
        op.splitOpTids = default(seq[int]);
        if (cfg.fixSplitCreateRelock) {
          // FIX-5: reset op->tid / timeout_tid so _maybe_arm_op_timeout re-arms deadline!
          op.timeoutTid = 0;
        }
        ops[w.tid] = op;

        // Yield across detached window (timeout timer can fire while op is not in any session!)
        w.step = 3;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }
    }

    if (w.step == 2) {
      if (!cfg.fixFinishMapCheckRace) {
        mapOpsReaders = mapOpsReaders + 1;
        if (mapOpsWriters > 0) {
          announce eObjSpecDataRace,
            format("finish_op check_latest_map_ops.find raced with rwlock writer in op_post_split_op_complete tid {0}", w.tid);
        }
        mapOpsReaders = mapOpsReaders - 1;
      } else {
        if (mapOpsWriters > 0) {
          announce eObjSpecDataRace,
            format("finish_op check_latest_map_ops.find raced with rwlock writer in op_post_split_op_complete tid {0}", w.tid);
        }
        mapOpsReaders = mapOpsReaders - 1;
        UnlockRw(wid);
      }
      sp = splitOps[w.splitId];
      sp.postCompleteDone = true;
      splitOps[w.splitId] = sp;
      DecNumInFlightOnComplete(w.tid, "op_post_split_op_complete");
      FinishOpCore(w.tid, false);
      ForceUnlockSession(wid, 1);
      FinishWorker(wid);
      return;
    }

    if (w.step == 3) {
      // Redrive via _op_submit(op, sul, &tid) (Objecter.cc:2521)
      r = CalcTarget(w.tid);
      if (r == 3) {
        // POOL_EIO during SplitOp -EAGAIN redrive -> _finish_unsent_op (Objecter.cc:2747-2753)!
        // BUG-2: _finish_unsent_op decrements inflight_ops but NOT num_in_flight!
        FinishUnsentOp(w.tid);
        sp = splitOps[w.splitId];
        sp.postCompleteDone = true;
        splitOps[w.splitId] = sp;
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }
      if (r == 2) {
        // POOL_DNE -> fail cleanly via homeless/dne
        op = ops[w.tid];
        op.targetOsd = -1;
        ops[w.tid] = op;
      }
      op = ops[w.tid];
      newSess = OsdToSess(op.targetOsd);
      if (!TryLockSessUnique(wid, newSess)) {
        return;
      }
      w = workers[wid];
      SendOpAccount(w.tid);
      SessionOpAssign(newSess, w.tid);
      MaybeArmOpTimeout(w.tid);
      op = ops[w.tid];
      if (!op.targetPaused && newSess >= 2) {
        SendOp(w.tid, false);
      } else if (newSess == 0) {
        SendOpMapCheckImmediate(w.tid);
      }
      sp = splitOps[w.splitId];
      sp.postCompleteDone = true;
      splitOps[w.splitId] = sp;
      ForceUnlockSession(wid, newSess);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 7. WK_MON_OP_MAP_LATEST: Objecter::CB_Op_Map_Latest
  // @ceph-anchor src/osdc/Objecter.cc:CB_Op_Map_Latest
  // ---------------------------------------------------------------------------
  fun StepMonOpMapLatest(wid: int) {
    var w: tWorkerState;
    var op: tOpState;
    var sessId: int;

    w = workers[wid];

    if (w.step == 0) {
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      if (!(w.tid in checkLatestMapOps)) {
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }
      // 2-step mutation of check_latest_map_ops under rwlock unique!
      mapOpsWriters = mapOpsWriters + 1;
      if (mapOpsReaders > 0) {
        announce eObjSpecDataRace,
          format("finish_op check_latest_map_ops.find raced with CB_Op_Map_Latest writer for tid {0}", w.tid);
      }
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      if (mapOpsReaders > 0) {
        announce eObjSpecDataRace,
          format("finish_op check_latest_map_ops.find raced with CB_Op_Map_Latest writer for tid {0}", w.tid);
      }
      if (w.tid in checkLatestMapOps) {
        checkLatestMapOps -= (w.tid);
      }
      mapOpsWriters = mapOpsWriters - 1;

      if (w.tid in ops && !ops[w.tid].finished) {
        op = ops[w.tid];
        if (op.mapDneBound == 0) {
          op.mapDneBound = osdmapEpoch;
          ops[w.tid] = op;
        }
        sessId = op.session;
        if (sessId != -1) {
          if (!TryLockSessUnique(wid, sessId)) {
            w.step = 2;
            w.intArg2 = sessId;
            workers[wid] = w;
            return;
          }
          CheckOpPoolDne(w.tid);
          ForceUnlockSession(wid, sessId);
        } else {
          CheckOpPoolDne(w.tid);
        }
      }
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }

    if (w.step == 2) {
      if (!TryLockSessUnique(wid, w.intArg2)) {
        return;
      }
      if (w.tid in ops && !ops[w.tid].finished) {
        CheckOpPoolDne(w.tid);
      }
      ForceUnlockSession(wid, w.intArg2);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 8. WK_OSD_MAP_UPDATE: Objecter::handle_osd_map() + _scan_requests()
  // @ceph-anchor src/osdc/Objecter.cc:handle_osd_map
  // @ceph-anchor src/osdc/Objecter.cc:_scan_requests
  // ---------------------------------------------------------------------------
  fun ScanRequestsForEpoch(
    needResend: set[int],
    needResendLinger: seq[int],
    clusterFull: bool
  ): (needResend: set[int], needResendLinger: seq[int]) {
    var ks: seq[int];
    var i: int;
    var id: int;
    var r: int;
    var op: tOpState;
    var lg: tLingerState;
    var p: tPoolInfo;
    var unregisterLingers: seq[int];
    var newSess: int;

    unregisterLingers = default(seq[int]);

    // Scan lingers across homeless and osd_sessions (Objecter.cc:1220-1255)
    ks = keys(lingers);
    i = 0;
    while (i < sizeof(ks)) {
      id = ks[i];
      lg = lingers[id];
      if (!lg.canceled && lg.session != -1) {
        if (!(lg.pool in pools) || pools[lg.pool].poolState == POOL_DNE) {
          lg.mapDneBound = osdmapEpoch;
          lingers[id] = lg;
          lg.refCount = lg.refCount + 1;
          lingers[id] = lg;
          unregisterLingers += (sizeof(unregisterLingers), id);
        } else if (pools[lg.pool].poolState == POOL_EIO) {
          CheckLingerPoolEio(id);
          lg = lingers[id];
          lg.refCount = lg.refCount + 1;
          lingers[id] = lg;
          unregisterLingers += (sizeof(unregisterLingers), id);
        } else {
          p = pools[lg.pool];
          newSess = OsdToSess(p.actingPrimary);
          if (newSess != lg.session) {
            SessionLingerRemove(lg.session, id);
            SessionLingerAssign(newSess, id);
            if (cfg.fixMultiEpochLinger) {
              // FIX-6: hold ref in need_resend_linger!
              lg = lingers[id];
              lg.refCount = lg.refCount + 1;
              lingers[id] = lg;
            }
            needResendLinger += (sizeof(needResendLinger), id);
            LingerCancelMapCheck(id);
          }
        }
      }
      i = i + 1;
    }

    // Scan ops across homeless and osd_sessions (Objecter.cc:1258-1286)
    ks = keys(ops);
    i = 0;
    while (i < sizeof(ks)) {
      id = ks[i];
      op = ops[id];
      if (!op.finished && op.session != -1 && op.session != 1) {
        r = CalcTarget(id);
        op = ops[id];
        if (r == 1 || (r == 0 && clusterFull && RespectsFull(op))) {
          // NEED_RESEND (or force_resend_writes && op->target.respects_full(), Objecter.cc:1097)
          SessionOpRemove(op.session, id);
          needResend += (id);
          OpCancelMapCheck(id);
        } else if (r == 2) {
          // POOL_DNE
          CheckOpPoolDne(id);
        } else if (r == 3) {
          // POOL_EIO
          CheckOpPoolEio(id);
        }
      }
      i = i + 1;
    }

    // Unregister canceled lingers (Objecter.cc:1320-1325)
    i = 0;
    while (i < sizeof(unregisterLingers)) {
      id = unregisterLingers[i];
      LingerCancelCore(id);
      lg = lingers[id];
      lg.refCount = lg.refCount - 1;
      lingers[id] = lg;
      i = i + 1;
    }

    return (needResend = needResend, needResendLinger = needResendLinger);
  }

  fun StepOsdMapUpdate(wid: int) {
    var w: tWorkerState;
    var p: tPoolInfo;
    var needResend: set[int];
    var needResendLinger: seq[int];
    var scanRes: (needResend: set[int], needResendLinger: seq[int]);
    var ks: seq[int];
    var i: int;
    var id: int;
    var op: tOpState;
    var lg: tLingerState;
    var r: int;
    var newSess: int;
    var clusterFull: bool;

    w = workers[wid];

    if (w.step == 0) {
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      // Enter 2-step osdmap mutation window to detect unlocked readers (~ECSplitOp)!
      osdmapWriters = osdmapWriters + 1;
      if (osdmapUnlockedReaders > 0) {
        announce eObjSpecDataRace,
          format("ECSplitOp::assemble_buffer_read read osdmap without rwlock racing handle_osd_map (epoch {0})", osdmapEpoch);
      }
      w.intArg2 = 0;
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      if (!DrainSessionsUnderRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      if (osdmapUnlockedReaders > 0) {
        announce eObjSpecDataRace,
          format("ECSplitOp::assemble_buffer_read read osdmap without rwlock racing handle_osd_map (epoch {0})", osdmapEpoch);
      }

      needResend = default(set[int]);
      needResendLinger = default(seq[int]);
      clusterFull = osdmapFull;

      if (w.mapKind == MAP_BUMP_ONLY) {
        osdmapEpoch = osdmapEpoch + 1;
        osdmapGen = osdmapGen + 1;
        if (w.boolA && (w.pool in pools)) {
          // Optional primary switch OSD 0 -> OSD 1 to trigger linger reconnect
          p = pools[w.pool];
          if (p.actingPrimary == 0) {
            p.actingPrimary = 1;
          } else {
            p.actingPrimary = 0;
          }
          pools[w.pool] = p;
        }
        clusterFull = clusterFull || osdmapFull;
        scanRes = ScanRequestsForEpoch(needResend, needResendLinger, clusterFull);
        needResend = scanRes.needResend;
        needResendLinger = scanRes.needResendLinger;
      } else if (w.mapKind == MAP_DELETE_POOL) {
        osdmapEpoch = osdmapEpoch + 1;
        osdmapGen = osdmapGen + 1;
        if (w.pool in pools) {
          p = pools[w.pool];
          p.poolState = POOL_DNE;
          pools[w.pool] = p;
        }
        clusterFull = clusterFull || osdmapFull;
        scanRes = ScanRequestsForEpoch(needResend, needResendLinger, clusterFull);
        needResend = scanRes.needResend;
        needResendLinger = scanRes.needResendLinger;
      } else if (w.mapKind == MAP_SET_POOL_EIO) {
        osdmapEpoch = osdmapEpoch + 1;
        osdmapGen = osdmapGen + 1;
        if (w.pool in pools) {
          p = pools[w.pool];
          p.poolState = POOL_EIO;
          pools[w.pool] = p;
        }
        if (w.boolC && (1 in pools)) {
          // Also mark Pool 1 EIO (for Defect 8 combined test)
          p = pools[1];
          p.poolState = POOL_EIO;
          pools[1] = p;
        }
        clusterFull = clusterFull || osdmapFull;
        scanRes = ScanRequestsForEpoch(needResend, needResendLinger, clusterFull);
        needResend = scanRes.needResend;
        needResendLinger = scanRes.needResendLinger;
      } else if (w.mapKind == MAP_MULTI_RESEND_EIO || w.mapKind == MAP_MULTI_RESEND_DNE) {
        // Multi-epoch handle_osd_map loop (Objecter.cc:1367-1436):
        // Epoch 1: acting primary OSD 0 -> OSD 1 -> appends op/linger to need_resend / need_resend_linger!
        osdmapEpoch = osdmapEpoch + 1;
        osdmapGen = osdmapGen + 1;
        if (w.pool in pools) {
          p = pools[w.pool];
          p.actingPrimary = 1;
          pools[w.pool] = p;
        }
        clusterFull = clusterFull || osdmapFull;
        scanRes = ScanRequestsForEpoch(needResend, needResendLinger, clusterFull);
        needResend = scanRes.needResend;
        needResendLinger = scanRes.needResendLinger;

        // Epoch 2 (same handle_osd_map call!): pool transitions to POOL_EIO or POOL_DNE!
        osdmapEpoch = osdmapEpoch + 1;
        osdmapGen = osdmapGen + 1;
        if (w.pool in pools) {
          p = pools[w.pool];
          if (w.mapKind == MAP_MULTI_RESEND_EIO) {
            p.poolState = POOL_EIO;
          } else {
            p.poolState = POOL_DNE;
          }
          pools[w.pool] = p;
        }
        clusterFull = clusterFull || osdmapFull;
        scanRes = ScanRequestsForEpoch(needResend, needResendLinger, clusterFull);
        needResend = scanRes.needResend;
        needResendLinger = scanRes.needResendLinger;
      } else if (w.mapKind == MAP_CLEAR_PAUSEWR) {
        osdmapEpoch = osdmapEpoch + 2;
        osdmapGen = osdmapGen + 1;
        osdmapPauseWr = false;
        osdmapPauseRd = false;
        osdmapFull = false;
        clusterFull = clusterFull || osdmapFull;
        scanRes = ScanRequestsForEpoch(needResend, needResendLinger, clusterFull);
        needResend = scanRes.needResend;
        needResendLinger = scanRes.needResendLinger;
      } else if (w.mapKind == MAP_RECOVER_HOMELESS) {
        osdmapEpoch = osdmapEpoch + 1;
        osdmapGen = osdmapGen + 1;
        if (w.pool in pools) {
          p = pools[w.pool];
          p.actingPrimary = 0;
          pools[w.pool] = p;
        }
        clusterFull = clusterFull || osdmapFull;
        scanRes = ScanRequestsForEpoch(needResend, needResendLinger, clusterFull);
        needResend = scanRes.needResend;
        needResendLinger = scanRes.needResendLinger;
      } else if (w.mapKind == MAP_CLOSE_OSD0) {
        osdmapEpoch = osdmapEpoch + 1;
        osdmapGen = osdmapGen + 1;
        osdUp[0] = false;
        clusterFull = clusterFull || osdmapFull;
        scanRes = ScanRequestsForEpoch(needResend, needResendLinger, clusterFull);
        needResend = scanRes.needResend;
        needResendLinger = scanRes.needResendLinger;
        CloseOsdSession(0);
      }

      osdmapWriters = osdmapWriters - 1;

      // Post-loop need_resend re-validation (Objecter.cc:1473-1487)
      ks = keys(ops);
      i = 0;
      while (i < sizeof(ks)) {
        id = ks[i];
        if (id in needResend) {
          op = ops[id];
          if (op.targetEpoch < osdmapEpoch) {
            r = CalcTarget(id);
            if (r == 2) {
              needResend -= (id);
              CheckOpPoolDne(id);
            } else if (r == 3 && cfg.fixPoolEioMapCheck) {
              // FIX-8: handle RECALC_OP_TARGET_POOL_EIO in need_resend post-loop!
              needResend -= (id);
              CheckOpPoolEio(id);
            }
          }
        }
        i = i + 1;
      }

      // Resend ops in need_resend (Objecter.cc:1500-1527)
      ks = keys(ops);
      i = 0;
      while (i < sizeof(ks)) {
        id = ks[i];
        if (id in needResend) {
          op = ops[id];
          if (!op.finished) {
            newSess = OsdToSess(op.targetOsd);
            SessionOpAssign(newSess, id);
            if (newSess >= 2 && !op.targetPaused) {
              SendOp(id, false);
            }
          }
        }
        i = i + 1;
      }

      // Post-loop need_resend_linger (Objecter.cc:1528-1536)
      i = 0;
      while (i < sizeof(needResendLinger)) {
        id = needResendLinger[i];
        lg = lingers[id];
        if (!cfg.fixMultiEpochLinger) {
          // BUG-6: raw LingerOp* without ref; epoch 2 canceled it (session == nullptr / refCount == 0)!
          if (lg.refCount <= 0 || lg.session == -1) {
            announce eObjSpecAbort,
              format("handle_osd_map multi-epoch need_resend_linger hit ceph_assert(op->session) / UAF for linger {0} (session={1}, ref={2})",
                     id, lg.session, lg.refCount);
          } else if (lg.session >= 2) {
            SendLinger(id);
          }
        } else {
          // FIX-6: held ref; skip if canceled or session == nullptr!
          if (!lg.canceled && lg.session >= 2) {
            SendLinger(id);
          }
          lg = lingers[id];
          lg.refCount = lg.refCount - 1;
          lingers[id] = lg;
        }
        i = i + 1;
      }

      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 9. WK_SUBSYS_CANCEL: Objecter::subsystem_cancel()
  // @ceph-anchor src/osdc/Objecter.cc:subsystem_cancel
  // ---------------------------------------------------------------------------
  fun FindNextSubsysOp(sessId: int, subsys: int): int {
    var ks: seq[int];
    var i: int;
    var tid: int;
    var s: set[int];
    s = sessOps[sessId];
    ks = keys(ops);
    i = 0;
    while (i < sizeof(ks)) {
      tid = ks[i];
      if ((tid in s) && ops[tid].subsystem == subsys) {
        return tid;
      }
      i = i + 1;
    }
    return 0;
  }

  fun StepSubsysCancel(wid: int) {
    var w: tWorkerState;
    var tid: int;
    var sessId: int;

    w = workers[wid];

    if (w.step == 0) {
      // Objecter.cc:2905: unique_lock wl(rwlock)
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.intArg2 = 0;
      w.step = 10;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 10) {
      if (!DrainSessionsUnderRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.intArg = 2; // start scanning osd_sessions (2..4)
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    // Step 1: Scan osd_sessions (2..4) (has sl.lock() in upstream line 2938)
    if (w.step == 1) {
      if (w.intArg <= 4) {
        sessId = w.intArg;
        if (!TryLockSessShared(wid, sessId)) {
          return;
        }
        w = workers[wid];
        tid = FindNextSubsysOp(sessId, w.subsystem);
        if (tid > 0) {
          UnlockSessionChecked(wid, sessId, "subsystem_cancel(osd_session)");
          CancelOpInSession(sessId, tid, -125, false, true);
          // Re-lock on next step (line 2938)
          send w.actor, eWorkerContinue;
          return;
        }
        UnlockSessionChecked(wid, sessId, "subsystem_cancel(osd_session)");
        w = workers[wid];
        w.intArg = w.intArg + 1;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }
      // Move to homeless_session (0)
      w.step = 2;
      w.boolA = false; // tracks whether we already unlocked sl without relocking
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    // Step 2: Scan homeless_session (Objecter.cc:2942-2954)
    if (w.step == 2) {
      if (!w.boolA) {
        if (!TryLockSessShared(wid, 0)) {
          return;
        }
        w = workers[wid];
      }
      tid = FindNextSubsysOp(0, w.subsystem);
      if (tid > 0) {
        UnlockSessionChecked(wid, 0, "subsystem_cancel(homeless_session)");
        CancelOpInSession(0, tid, -125, false, true);
        w = workers[wid];
        if (!cfg.fixSubsystemCancel) {
          // BUG-3: Objecter.cc:2945-2952 omits sl.lock()!
          w.boolA = true;
        } else {
          w.boolA = false;
        }
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }
      // Objecter.cc:2953: sl.unlock() -> EPERM if loop body ran without re-locking!
      UnlockSessionChecked(wid, 0, "subsystem_cancel(homeless_session)");
      w = workers[wid];
      w.step = 3;
      w.boolA = false;
      w.intArg2 = 0; // last cancelled splitop tid for deadlock detection
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    // Step 3: Scan splitop_session (Objecter.cc:2955-2967)
    if (w.step == 3) {
      if (!w.boolA) {
        if (!TryLockSessShared(wid, 1)) {
          return;
        }
        w = workers[wid];
      }
      tid = FindNextSubsysOp(1, w.subsystem);
      if (tid > 0) {
        if (w.intArg2 == tid) {
          // Parent op STILL in splitop_session->ops while we hold unique rwlock!
          // op_post_split_op_complete is permanently blocked waiting for rwlock!
          announce eObjSpecLiveness,
            format("subsystem_cancel deadlocked on splitop_session tid {0} while holding unique rwlock", tid);
          UnlockRw(wid);
          FinishWorker(wid);
          return;
        }
        UnlockSessionChecked(wid, 1, "subsystem_cancel(splitop_session)");
        CancelOpInSession(1, tid, -125, false, true);
        w = workers[wid];
        w.intArg2 = tid;
        if (!cfg.fixSubsystemCancel) {
          // BUG-3: Objecter.cc:2958-2965 omits sl.lock() AND leaves parent in splitop_session!
          w.boolA = true;
        } else {
          w.boolA = false;
        }
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }
      UnlockSessionChecked(wid, 1, "subsystem_cancel(splitop_session)");
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 10. WK_OP_CANCEL: op_cancel / Asio op_cancellation
  // @ceph-anchor src/osdc/Objecter.cc:op_cancellation
  // ---------------------------------------------------------------------------
  fun StepOpCancel(wid: int) {
    var w: tWorkerState;
    var targetTid: int;
    var rawR: int;
    var sessId: int;

    w = workers[wid];
    if (w.step == 0) {
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.intArg2 = 0;
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (!DrainSessionsUnderRwUnique(wid)) {
      return;
    }
    w = workers[wid];

    if (w.boolA) {
      // Asio op_cancellation targeting lastAsioTid
      targetTid = lastAsioTid;
      if (!cfg.fixAsioAndHomelessCancel) {
        // BUG-14a: Objecter.cc:2716 passes positive asio::error::operation_aborted (+125)!
        rawR = 125;
      } else {
        // FIX-14a: pass negative -ECANCELED (-125)
        rawR = -125;
      }
    } else if (w.boolB) {
      // Cancel splitop parent tid
      targetTid = lastSplitParentTid;
      rawR = -125;
    } else {
      targetTid = w.tid;
      rawR = w.rawIntErr;
    }

    if (targetTid > 0 && (targetTid in ops) && !ops[targetTid].finished) {
      sessId = ops[targetTid].session;
      if (sessId != -1) {
        CancelOpInSession(sessId, targetTid, rawR, w.boolA, false);
      }
    }

    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 11. WK_OP_CANCEL_WRITES: Objecter::op_cancel_writes()
  // @ceph-anchor src/osdc/Objecter.cc:op_cancel_writes
  // ---------------------------------------------------------------------------
  fun StepOpCancelWrites(wid: int) {
    var w: tWorkerState;
    var ks: seq[int];
    var i: int;
    var tid: int;
    var op: tOpState;

    w = workers[wid];
    if (w.step == 0) {
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.intArg2 = 0;
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (!DrainSessionsUnderRwUnique(wid)) {
      return;
    }
    w = workers[wid];

    ks = keys(ops);
    i = 0;
    while (i < sizeof(ks)) {
      tid = ks[i];
      op = ops[tid];
      if (!op.finished && op.isWrite && (w.pool == -1 || op.pool == w.pool)) {
        if (op.session >= 2) {
          // In osd_sessions: always canceled
          CancelOpInSession(op.session, tid, -125, false, false);
        } else if (op.session == 0) {
          // In homeless_session!
          if (cfg.fixAsioAndHomelessCancel) {
            // FIX-14b: scan homeless_session and cancel matching writes!
            CancelOpInSession(0, tid, -125, false, false);
          } else {
            // BUG-14b: Objecter.cc:3063-3085 skips homeless_session!
            // Record that this write existed in Objecter when op_cancel_writes ran!
            op.shouldHaveBeenCanceledByWriteCancel = true;
            ops[tid] = op;
          }
        }
      }
      i = i + 1;
    }

    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 12. WK_LINGER_WATCH: linger_register -> linger_watch -> _linger_submit
  // @ceph-anchor src/osdc/Objecter.cc:linger_register
  // @ceph-anchor src/osdc/Objecter.cc:linger_watch
  // @ceph-anchor src/osdc/Objecter.cc:linger_notify
  // @ceph-anchor src/osdc/Objecter.cc:_linger_submit
  // ---------------------------------------------------------------------------
  fun StepLingerWatch(wid: int) {
    var w: tWorkerState;
    var lid: int;
    var lg: tLingerState;
    var p: tPoolInfo;
    var sessId: int;
    var cw: tWorkerState;

    w = workers[wid];

    if (w.step == 0) {
      // linger_register (Objecter.cc:904-930): creates LingerOp with session = nullptr (-1)!
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      nextLingerId = nextLingerId + 1;
      lid = nextLingerId;
      w.lingerId = lid;
      lastLingerId = lid;
      lingers[lid] = (
        lingerId = lid,
        pool = w.pool,
        session = -1,
        isWatch = true,
        registered = false,
        registerGen = 0,
        lastError = ERR_OK,
        canceled = false,
        refCount = 2, // 1 caller + 1 Objecter
        mapDneBound = 0,
        failRegEnoent = w.boolA,
        autoCancelOnErr = w.boolB,
        osdDisconnected = false,
        watchErrorCount = 0,
        regCallbackCount = 0
      );
      w.step = 1;
      workers[wid] = w;
      UnlockRw(wid);
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      // linger_watch -> _linger_submit (Objecter.cc:981-1006)
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      lid = w.lingerId;

      if (!(lid in lingers) || lingers[lid].canceled) {
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }

      if (!(w.pool in pools) || pools[w.pool].poolState == POOL_DNE) {
        // Pool DNE -> assign to homeless_session & send map check
        SessionLingerAssign(0, lid);
        SendLingerMapCheck(lid);
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }

      p = pools[w.pool];
      if (p.poolState == POOL_EIO) {
        // Objecter.cc:992-994: RECALC_OP_TARGET_POOL_EIO
        CheckLingerPoolEio(lid);
        if (cfg.fixLingerEioNull) {
          // FIX-7: unregister/mark canceled cleanly on POOL_EIO!
          LingerCancelCore(lid);
        }
        UnlockRw(wid);
        // If caller cleans up registered LingerOp upon error callback, call linger_cancel!
        if (w.boolB) {
          cw = DefaultWorker(0, this, WK_LINGER_CANCEL);
          cw.lingerId = lid;
          SpawnWorker(cw);
        }
        FinishWorker(wid);
        return;
      }

      // Normal pool: assign session and send initial watch registration
      sessId = OsdToSess(p.actingPrimary);
      SessionLingerAssign(sessId, lid);
      SendLinger(lid);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 13. WK_LINGER_COMMIT: Objecter::_linger_commit()
  // @ceph-anchor src/osdc/Objecter.cc:_linger_commit
  // ---------------------------------------------------------------------------
  fun StepLingerCommit(wid: int) {
    var w: tWorkerState;
    var lg: tLingerState;

    w = workers[wid];
    if (!TryLockRwShared(wid)) {
      return;
    }
    w = workers[wid];
    if (w.lingerId in lingers) {
      lg = lingers[w.lingerId];
      if (!lg.canceled) {
        lg.regCallbackCount = lg.regCallbackCount + 1;
        if (!cfg.fixLingerReconnect) {
          // BUG-11b: Objecter.cc:711 sets registered = true even when ec != 0!
          lg.registered = true;
        } else {
          // FIX-11b: only mark registered when registration succeeded!
          if (w.errCode == ERR_OK) {
            lg.registered = true;
          } else {
            lg.lastError = w.errCode;
          }
        }
        lingers[w.lingerId] = lg;
      }
    }
    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 14. WK_LINGER_RECONNECT: Objecter::_linger_reconnect()
  // @ceph-anchor src/osdc/Objecter.cc:_linger_reconnect
  // ---------------------------------------------------------------------------
  fun StepLingerReconnect(wid: int) {
    var w: tWorkerState;
    var lg: tLingerState;

    w = workers[wid];
    if (!TryLockRwShared(wid)) {
      return;
    }
    w = workers[wid];
    if (w.lingerId in lingers) {
      lg = lingers[w.lingerId];
      if (!lg.canceled) {
        if (!cfg.fixLingerReconnect) {
          // BUG-11a: Objecter.cc:761-776 ignores register_gen and unconditionally overwrites last_error = ec!
          if (w.errCode != ERR_OK && lg.lastError == ERR_OK) {
            lg.watchErrorCount = lg.watchErrorCount + 1;
          }
          lg.lastError = w.errCode;
        } else {
          // FIX-11a: check register_gen and never clear an existing non-zero last_error!
          if (w.intArg == lg.registerGen && lg.lastError == ERR_OK) {
            if (w.errCode != ERR_OK) {
              lg.lastError = w.errCode;
              lg.watchErrorCount = lg.watchErrorCount + 1;
            }
          }
        }
        lingers[w.lingerId] = lg;
      }
    }
    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 15. WK_LINGER_DISCONNECT: Objecter::handle_watch_notify(DISCONNECT)
  // @ceph-anchor src/osdc/Objecter.cc:handle_watch_notify
  // ---------------------------------------------------------------------------
  fun StepLingerDisconnect(wid: int) {
    var w: tWorkerState;
    var lid: int;
    var lg: tLingerState;

    w = workers[wid];
    if (!TryLockRwShared(wid)) {
      return;
    }
    w = workers[wid];
    lid = w.lingerId;
    if (lid == 0) {
      lid = lastLingerId;
    }
    if (lid > 0 && (lid in lingers)) {
      lg = lingers[lid];
      if (!lg.canceled) {
        lg.osdDisconnected = true;
        if (lg.lastError == ERR_OK) {
          lg.lastError = ERR_ENOTCONN;
          lg.watchErrorCount = lg.watchErrorCount + 1;
          if (cfg.fixLingerReconnect) {
            // Invalidate any stale in-flight reconnect from earlier gen
            lg.registerGen = lg.registerGen + 1;
          }
        }
        lingers[lid] = lg;
      }
    }
    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 16. WK_LINGER_CANCEL: Objecter::linger_cancel()
  // ---------------------------------------------------------------------------
  fun StepLingerCancel(wid: int) {
    var w: tWorkerState;
    var lid: int;

    w = workers[wid];
    if (!TryLockRwUnique(wid)) {
      return;
    }
    w = workers[wid];
    lid = w.lingerId;
    if (lid == 0) {
      lid = lastLingerId;
    }
    if (lid > 0 && (lid in lingers)) {
      LingerCancelCore(lid);
    }
    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 17. WK_MON_LINGER_MAP_LATEST: Objecter::CB_Linger_Map_Latest
  // @ceph-anchor src/osdc/Objecter.cc:CB_Linger_Map_Latest
  // @ceph-anchor src/osdc/Objecter.cc:_check_linger_pool_dne
  // ---------------------------------------------------------------------------
  fun StepMonLingerMapLatest(wid: int) {
    var w: tWorkerState;
    var lg: tLingerState;

    w = workers[wid];
    if (!TryLockRwUnique(wid)) {
      return;
    }
    w = workers[wid];
    if (!(w.lingerId in checkLatestMapLingers)) {
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
    checkLatestMapLingers -= (w.lingerId);
    lg = lingers[w.lingerId];
    if (lg.canceled) {
      // BUG-11c: _linger_cancel omitted _linger_cancel_map_check, so CB_Linger_Map_Latest
      // fired after cancellation!
      announce eObjSpecCallback,
        format("linger_reconnect: _linger_cancel omitted _linger_cancel_map_check (CB_Linger_Map_Latest fired on canceled linger {0})",
               w.lingerId);
    } else {
      lg.mapDneBound = osdmapEpoch;
      lg.regCallbackCount = lg.regCallbackCount + 1;
      lingers[w.lingerId] = lg;
      LingerCancelCore(w.lingerId);
    }
    lg = lingers[w.lingerId];
    lg.refCount = lg.refCount - 1;
    lingers[w.lingerId] = lg;

    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 18. WK_TICK: Objecter::tick() -> _send_linger_ping()
  // @ceph-anchor src/osdc/Objecter.cc:tick
  // @ceph-anchor src/osdc/Objecter.cc:_send_linger_ping
  // ---------------------------------------------------------------------------
  fun StepTick(wid: int) {
    var w: tWorkerState;
    var ks: seq[int];
    var i: int;
    var lid: int;
    var lg: tLingerState;
    var pw: tWorkerState;

    w = workers[wid];
    if (!TryLockRwShared(wid)) {
      return;
    }
    w = workers[wid];

    ks = keys(lingers);
    i = 0;
    while (i < sizeof(ks)) {
      lid = ks[i];
      lg = lingers[lid];
      // Objecter.cc:2388: if (op->is_watch && op->registered && !op->last_error) _send_linger_ping(op);
      if (!lg.canceled && lg.session >= 2 && lg.isWatch && lg.registered && lg.lastError == ERR_OK) {
        if (lg.failRegEnoent) {
          announce eObjSpecCallback,
            format("linger_reconnect: failed _linger_commit still set registered=true causing tick() ping on linger {0}", lid);
        }
        pw = DefaultWorker(0, this, WK_LINGER_PING_REPLY);
        pw.lingerId = lid;
        pw.intArg = lg.registerGen;
        if (lg.osdDisconnected) {
          pw.errCode = ERR_ENOTCONN;
        } else {
          pw.errCode = ERR_OK;
        }
        SpawnWorker(pw);
      }
      i = i + 1;
    }

    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 19. WK_LINGER_PING_REPLY: Objecter::_linger_ping()
  // @ceph-anchor src/osdc/Objecter.cc:_linger_ping
  // ---------------------------------------------------------------------------
  fun StepLingerPingReply(wid: int) {
    var w: tWorkerState;
    var lg: tLingerState;

    w = workers[wid];
    if (!TryLockRwShared(wid)) {
      return;
    }
    w = workers[wid];
    if (w.lingerId in lingers) {
      lg = lingers[w.lingerId];
      if (!lg.canceled && lg.registerGen == w.intArg) {
        if (w.errCode != ERR_OK && lg.lastError == ERR_OK) {
          lg.lastError = w.errCode;
          lg.watchErrorCount = lg.watchErrorCount + 1;
          lingers[w.lingerId] = lg;
          if (lg.watchErrorCount > 1) {
            announce eObjSpecCallback,
              format("linger_reconnect: stale _linger_reconnect cleared last_error causing duplicate watch_error ({0}) on linger {1}",
                     lg.watchErrorCount, w.lingerId);
          }
        }
      }
    }
    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 20. WK_BACKOFF_SEQ: OSD backoff BLOCK -> ACK_BLOCK -> STATE_DELETING -> UNBLOCK
  // @ceph-anchor src/osdc/Objecter.cc:handle_osd_backoff
  // ---------------------------------------------------------------------------
  fun StepBackoffSeq(wid: int) {
    var w: tWorkerState;
    var bid: int;
    var b: tOsdBackoff;
    var sessId: int;
    var ackPrio: int;
    var ks: seq[int];
    var i: int;
    var tid: int;
    var op: tOpState;

    w = workers[wid];
    sessId = OsdToSess(w.osd);

    // Step 0: OSD installs STATE_NEW backoff and sends BLOCK to client
    if (w.step == 0) {
      nextBackoffId = nextBackoffId + 1;
      bid = nextBackoffId;
      w.intArg = bid;
      backoffs[bid] = (
        backoffId = bid,
        osd = w.osd,
        pool = w.pool,
        beginHobj = 0,
        endHobj = 100,
        bState = BO_NEW,
        clientHasBlock = false,
        clientSawUnblock = false
      );
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    // Step 1: Client handle_osd_backoff(BLOCK) (Objecter.cc:4422-4441)
    if (w.step == 1) {
      if (!TryLockRwShared(wid)) {
        return;
      }
      w = workers[wid];
      w.step = 2;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 2) {
      if (!TryLockSessUnique(wid, sessId)) {
        return;
      }
      w = workers[wid];
      bid = w.intArg;
      if (bid in backoffs) {
        b = backoffs[bid];
        b.clientHasBlock = true;
        backoffs[bid] = b;

        if (!cfg.fixBackoffAckPriority) {
          // BUG-10: Objecter.cc:4438 sends ACK_BLOCK at osd_client_op_priority (63)
          ackPrio = 63;
        } else {
          // FIX-10: send ACK_BLOCK at CEPH_MSG_PRIO_HIGHEST (255)
          ackPrio = 255;
        }

        EnqueueWireMsg((
          msgId = 0,
          kind = MSG_BACKOFF_ACK,
          priority = ackPrio,
          osd = w.osd,
          tid = 0,
          backoffId = bid,
          afterUnblock = false
        ));
      }
      ForceUnlockSession(wid, sessId);
      UnlockRw(wid);

      // OSD transitions backoff to STATE_DELETING and sends UNBLOCK!
      if (bid in backoffs) {
        b = backoffs[bid];
        b.bState = BO_DELETING;
        backoffs[bid] = b;
      }
      w = workers[wid];
      w.step = 3;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    // Step 3: Client handle_osd_backoff(UNBLOCK) (Objecter.cc:4443-4485)
    if (w.step == 3) {
      if (!TryLockRwShared(wid)) {
        return;
      }
      w = workers[wid];
      w.step = 4;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 4) {
      if (!TryLockSessUnique(wid, sessId)) {
        return;
      }
      w = workers[wid];
      bid = w.intArg;
      if (bid in backoffs) {
        b = backoffs[bid];
        b.clientHasBlock = false;
        b.clientSawUnblock = true;
        backoffs[bid] = b;
      }

      // Check s->ops for matching ops to resend (Objecter.cc:4468-4478)
      ks = keys(ops);
      i = 0;
      while (i < sizeof(ks)) {
        tid = ks[i];
        op = ops[tid];
        if (!op.finished && op.session == sessId && op.pool == w.pool &&
            op.hobj >= 0 && op.hobj < 100) {
          if (!cfg.fixBackoffCheckPaused) {
            // BUG-9: calls _send_op(op) WITHOUT checking !op->target.paused!
            SendOp(tid, true);
          } else {
            // FIX-9: skip paused ops!
            if (!op.targetPaused) {
              SendOp(tid, true);
            }
          }
        }
        i = i + 1;
      }

      ForceUnlockSession(wid, sessId);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 21. WK_SUBMIT_COMMAND: Objecter::submit_command()
  // @ceph-anchor src/osdc/Objecter.cc:submit_command
  // ---------------------------------------------------------------------------
  fun StepSubmitCommand(wid: int) {
    var w: tWorkerState;
    var tid: int;
    var evId: int;
    var sessId: int;
    var tw: tWorkerState;
    var rw: tWorkerState;

    w = workers[wid];
    if (w.step == 0) {
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      if (!TryLockTimer(wid)) {
        return;
      }
      w = workers[wid];
      lastTid = lastTid + 1;
      tid = lastTid;
      nextTimerEventId = nextTimerEventId + 1;
      evId = nextTimerEventId;
      sessId = OsdToSess(w.osd);

      commands[tid] = (
        tid = tid,
        targetOsd = w.osd,
        session = -1,
        sessionMutating = false,
        timerEventId = evId,
        finished = false,
        freed = false
      );
      SessionCmdAssign(sessId, tid);

      timerEvents[evId] = (
        eventId = evId,
        active = true,
        isCommand = true,
        tid = tid
      );
      UnlockTimer(wid);

      // Spawn timer thread firing event AND concurrent OSD command reply!
      tw = DefaultWorker(0, this, WK_TIMER_FIRE);
      tw.intArg = evId;
      tw.tid = tid;
      SpawnWorker(tw);

      rw = DefaultWorker(0, this, WK_CMD_REPLY);
      rw.tid = tid;
      SpawnWorker(rw);

      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 22. WK_CMD_REPLY: handle_command_reply -> _finish_command
  // @ceph-anchor src/osdc/Objecter.cc:_finish_command
  // ---------------------------------------------------------------------------
  fun StepCmdReply(wid: int) {
    var w: tWorkerState;
    var c: tCommandState;
    var ev: tTimerEvent;

    w = workers[wid];
    if (w.step == 0) {
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      if (!(w.tid in commands) || commands[w.tid].finished) {
        UnlockRw(wid);
        FinishWorker(wid);
        return;
      }
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      if (!TryLockTimer(wid)) {
        return;
      }
      w = workers[wid];
      c = commands[w.tid];
      if (!c.finished) {
        // Attempt timer.cancel_event(c->ontimeout) under timerLock
        if (c.timerEventId in timerEvents) {
          ev = timerEvents[c.timerEventId];
          ev.active = false;
          timerEvents[c.timerEventId] = ev;
        }
        SessionCmdRemove(c.session, w.tid);
        c = commands[w.tid];
        c.finished = true;
        c.freed = true;
        commands[w.tid] = c;
      }
      UnlockTimer(wid);
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 23. WK_TIMER_FIRE: ceph::timer::timer_thread + CommandOp timeout lambda
  // @ceph-anchor src/common/ceph_timer.h:timer_thread
  // @ceph-anchor src/osdc/Objecter.cc:command_op_cancel
  // ---------------------------------------------------------------------------
  fun StepTimerFire(wid: int) {
    var w: tWorkerState;
    var ev: tTimerEvent;
    var c: tCommandState;

    w = workers[wid];

    if (w.step == 0) {
      // ceph_timer.h:103,126-133: lock timer.lock, pop event, UNLOCK timer.lock before p->f()!
      if (!TryLockTimer(wid)) {
        return;
      }
      w = workers[wid];
      ev = timerEvents[w.intArg];
      if (!ev.active) {
        // Event was canceled before timer_thread popped it
        UnlockTimer(wid);
        FinishWorker(wid);
        return;
      }
      ev.active = false;
      timerEvents[w.intArg] = ev;
      UnlockTimer(wid);

      // Yield in the unlocked window between l.unlock() (line 133) and p->f() (line 134)!
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      if (!cfg.fixTimerRawPtr) {
        // BUG-13: Objecter.cc:5833-5835 lambda captures raw CommandOp* c and evaluates c->session
        // BEFORE command_op_cancel acquires rwlock!
        c = commands[w.tid];
        if (c.freed) {
          announce eObjSpecDataRace,
            format("timer_raw_ptr_uaf: CommandOp timeout lambda dereferenced freed CommandOp* tid {0}", w.tid);
          FinishWorker(wid);
          return;
        }
        if (c.sessionMutating) {
          announce eObjSpecDataRace,
            format("timer_raw_ptr_uaf: CommandOp timeout lambda read c->session concurrently with close_session for tid {0}", w.tid);
          FinishWorker(wid);
          return;
        }
        if (c.session == -1) {
          announce eObjSpecAbort,
            format("timer_raw_ptr_uaf: command_op_cancel dereferenced NULL c->session for tid {0}", w.tid);
          FinishWorker(wid);
          return;
        }
        w.capturedSession = c.session;
        w.step = 2;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      } else {
        // FIX-13: lambda captures ONLY tid by value and acquires rwlock FIRST before lookup!
        w.step = 2;
        workers[wid] = w;
        send w.actor, eWorkerContinue;
        return;
      }
    }

    if (w.step == 2) {
      // command_op_cancel acquires rwlock unique (Objecter.cc:5949)
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      c = commands[w.tid];
      if (!cfg.fixTimerRawPtr) {
        // Check if capturedSession was closed/moved while acquiring rwlock!
        if (w.capturedSession >= 2 && !osdUp[w.capturedSession - 2]) {
          announce eObjSpecDataRace,
            format("timer_raw_ptr_uaf: command_op_cancel dereferenced closed OSDSession {0} for tid {1}",
                   w.capturedSession, w.tid);
        } else if (!c.finished && c.session == w.capturedSession) {
          SessionCmdRemove(c.session, w.tid);
          c = commands[w.tid];
          c.finished = true;
          c.freed = true;
          commands[w.tid] = c;
        }
      } else {
        // FIX-13: safely look up tid across live sessions + homeless_session under rwlock!
        if (!c.finished && c.session != -1) {
          SessionCmdRemove(c.session, w.tid);
          c = commands[w.tid];
          c.finished = true;
          c.freed = true;
          commands[w.tid] = c;
        }
      }
      UnlockRw(wid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // 24. WK_OP_TIMEOUT_FIRE: _maybe_arm_op_timeout timer callback (Defect 5 redrive)
  // ---------------------------------------------------------------------------
  fun StepOpTimeoutFire(wid: int) {
    var w: tWorkerState;
    var op: tOpState;

    w = workers[wid];
    if (w.step == 0) {
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.intArg2 = 0;
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (!DrainSessionsUnderRwUnique(wid)) {
      return;
    }
    w = workers[wid];
    if (w.tid in ops) {
      op = ops[w.tid];
      if (!op.finished && op.timeoutArmed && op.timeoutTid == w.tid) {
        op.timeoutFired = true;
        op.timeoutArmed = false;
        ops[w.tid] = op;
        if (op.session != -1) {
          // Found in session -> cancel cleanly
          CancelOpInSession(op.session, w.tid, -110, false, false);
        }
        // Else: op was detached mid-redrive! Timer event is now consumed (-ENOENT)!
        // When op_post_split_op_complete resumes _op_submit -> _maybe_arm_op_timeout,
        // Defect 5 sees op->tid == op->timeout_tid and skips re-arming!
      }
    }
    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // 25. WK_OP_TIMEOUT_RESUBMIT: ceph::timer firing op_cancel(captured_tid, -ETIMEDOUT)
  // @ceph-anchor src/osdc/Objecter.cc:_maybe_arm_op_timeout
  // @ceph-anchor src/osdc/Objecter.cc:op_cancel
  // @ceph-anchor src/osdc/Objecter.cc:_op_cancel
  // ---------------------------------------------------------------------------
  fun StepOpTimeoutResubmit(wid: int) {
    var w: tWorkerState;
    var ev: tTimerEvent;
    var foundSess: int;
    var sIdx: int;
    var op: tOpState;
    var sp: tSplitOpState;
    var i: int;
    var subTid: int;
    var subOp: tOpState;

    w = workers[wid];

    if (w.step == 0) {
      // ceph::timer pops event under timer.lock, then releases timer.lock before running callback
      if (!TryLockTimer(wid)) {
        return;
      }
      w = workers[wid];
      ev = timerEvents[w.intArg];
      if (!ev.active) {
        UnlockTimer(wid);
        FinishWorker(wid);
        return;
      }
      ev.active = false;
      timerEvents[w.intArg] = ev;
      UnlockTimer(wid);

      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (w.step == 1) {
      // Objecter.cc:2856: op_cancel(tid, -ETIMEDOUT) acquires unique_lock wl(rwlock)
      if (!TryLockRwUnique(wid)) {
        return;
      }
      w = workers[wid];
      w.intArg2 = 0;
      w.step = 2;
      workers[wid] = w;
      send w.actor, eWorkerContinue;
      return;
    }

    if (!DrainSessionsUnderRwUnique(wid)) {
      return;
    }
    w = workers[wid];

    // Objecter.cc:2881-2934: _op_cancel scans osd_sessions (2..4), homeless (0), splitop (1)
    foundSess = -1;
    sIdx = 0;
    while (sIdx < 5) {
      if (w.tid in sessOps[sIdx]) {
        foundSess = sIdx;
      }
      sIdx = sIdx + 1;
    }

    if (foundSess != -1) {
      op = ops[w.tid];
      if (foundSess == 1 && op.isSplitParent && sizeof(op.splitOpTids) > 0) {
        i = 0;
        while (i < sizeof(op.splitOpTids)) {
          subTid = op.splitOpTids[i];
          if (subTid > 0 && (subTid in ops)) {
            subOp = ops[subTid];
            if (!subOp.finished && subOp.session != -1) {
              DecNumInFlightOnComplete(subTid, "op_cancel(split_child,-ETIMEDOUT)");
              OpCancelMapCheck(subTid);
              FinishOpCore(subTid, true);
              OnSplitChildDone(subTid, ERR_ETIMEDOUT);
            }
          }
          i = i + 1;
        }
      } else {
        if (foundSess == 1 && op.isSplitParent) {
          sp = splitOps[op.splitId];
          sp.parentCanceled = true;
          sp.postCompleteDone = true;
          splitOps[op.splitId] = sp;
        }
        DecNumInFlightOnComplete(w.tid, "op_cancel(-ETIMEDOUT)");
        OpCancelMapCheck(w.tid);
        FinishOpCore(w.tid, true);
      }
    }
    // Else: tid not found in any session -> silent no-op (Objecter.cc:2934)!

    UnlockRw(wid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // Quiescence & Deadlock Checker
  // ---------------------------------------------------------------------------
  fun CheckQuiescenceOrDeadlock() {
    var ks: seq[int];
    var i: int;
    var w: tWorkerState;
    var tid: int;
    var op: tOpState;

    if (!phaseActive) {
      return;
    }

    if (activeWorkers == 0) {
      if (checkQuiescent) {
        if (cfg.enableResubmitTimeoutModel) {
          ks = keys(ops);
          i = 0;
          while (i < sizeof(ks)) {
            tid = ks[i];
            op = ops[tid];
            if (op.withTimeout && !op.finished && op.session != -1) {
              announce eObjSpecLiveness,
                format("op_timeout_lost: timed op tid {0} remained permanently stuck in session {1} after timeout fired (ontimeoutEventId={2})",
                       tid, op.session, op.ontimeoutEventId);
            }
            i = i + 1;
          }
        }
        if (numInFlight != 0 || inflightOps != 0) {
          announce eObjSpecAccounting,
            format("num_in_flight / inflight_ops leak at quiescence: num_in_flight={0}, inflight_ops={1}",
                   numInFlight, inflightOps);
        }
      }
      phaseActive = false;
      send driverReply, eObjPhaseDone;
      return;
    }

    if (runnableWorkers == 0 && activeWorkers > 0) {
      announce eObjSpecLiveness,
        format("Objecter lock deadlock detected: {0} workers blocked with 0 runnable (rwWriter={1})",
               activeWorkers, rwWriter);
      // Stop blocked workers to terminate cleanly after reporting spec violation
      ks = keys(workers);
      i = 0;
      while (i < sizeof(ks)) {
        w = workers[ks[i]];
        send w.actor, eWorkerStop;
        i = i + 1;
      }
      workers = default(map[int, tWorkerState]);
      activeWorkers = 0;
      phaseActive = false;
      send driverReply, eObjPhaseDone;
    }
  }

  // ---------------------------------------------------------------------------
  // Machine State & Initialization
  // ---------------------------------------------------------------------------
  start state Run {
    entry (c: tObjCfg) {
      var i: int;
      cfg = c;
      phaseActive = false;
      checkQuiescent = false;
      activeWorkers = 0;
      runnableWorkers = 0;
      nextWid = 0;

      lastTid = 0;
      nextSplitId = 0;
      nextLingerId = 0;
      nextMsgId = 0;
      nextTimerEventId = 0;
      nextBackoffId = 0;

      lastAsioTid = 0;
      lastSplitParentTid = 0;
      lastLingerId = 0;

      rwWriter = -1;
      timerLockHolder = -1;

      i = 0;
      while (i < 5) {
        sessReaders[i] = default(set[int]);
        sessWriter[i] = -1;
        sessWaiters[i] = default(seq[tLockWaiter]);
        sessOps[i] = default(set[int]);
        sessLingers[i] = default(set[int]);
        sessCommands[i] = default(set[int]);
        i = i + 1;
      }

      i = 0;
      while (i < 3) {
        osdUp += (i, true);
        outQueue[i] = default(seq[tWireMsg]);
        i = i + 1;
      }

      osdmapEpoch = 1;
      osdmapGen = 1;
      osdmapPauseRd = false;
      osdmapPauseWr = cfg.initPauseWr;
      osdmapFull = cfg.initOsdmapFull;
      epochBarrier = cfg.initEpochBarrier;
      watermarkGen = 0;

      mapOpsReaders = 0;
      mapOpsWriters = 0;
      osdmapUnlockedReaders = 0;
      osdmapWriters = 0;
      numInFlight = 0;
      inflightOps = 0;

      // Pool 1: normal replicated pool (or EIO / migrating per cfg)
      pools[1] = (
        poolId = 1,
        poolState = POOL_EXIST,
        everExisted = true,
        isErasure = false,
        actingPrimary = 0,
        actingReplica = 1,
        migrating = cfg.initPool1Migrating,
        migrationTargetOsd = 1,
        osdSideWatermark = 10
      );
      if (cfg.initPool1Eio) {
        pools[1] = (
          poolId = 1,
          poolState = POOL_EIO,
          everExisted = true,
          isErasure = false,
          actingPrimary = 0,
          actingReplica = 1,
          migrating = false,
          migrationTargetOsd = 1,
          osdSideWatermark = 0
        );
      }

      // Pool 2: EC pool supporting SplitOp direct reads
      pools[2] = (
        poolId = 2,
        poolState = POOL_EXIST,
        everExisted = true,
        isErasure = true,
        actingPrimary = 0,
        actingReplica = 1,
        migrating = false,
        migrationTargetOsd = 1,
        osdSideWatermark = 0
      );

      // Pool 3: initially POOL_DNE (can come online with FLAG_EIO)
      pools[3] = (
        poolId = 3,
        poolState = POOL_DNE,
        everExisted = false,
        isErasure = false,
        actingPrimary = 0,
        actingReplica = 1,
        migrating = false,
        migrationTargetOsd = 1,
        osdSideWatermark = 0
      );

      // Pool 4: initially homeless (actingPrimary = -1)
      pools[4] = (
        poolId = 4,
        poolState = POOL_EXIST,
        everExisted = true,
        isErasure = false,
        actingPrimary = -1,
        actingReplica = -1,
        migrating = false,
        migrationTargetOsd = 1,
        osdSideWatermark = 0
      );

      // Pool 99: permanently POOL_DNE
      pools[99] = (
        poolId = 99,
        poolState = POOL_DNE,
        everExisted = false,
        isErasure = false,
        actingPrimary = -1,
        actingReplica = -1,
        migrating = false,
        migrationTargetOsd = -1,
        osdSideWatermark = 0
      );
    }

    on eObjStartPhase do (ev: (reply: machine, reqs: seq[tObjReq], checkQuiescent: bool)) {
      var i: int;
      var req: tObjReq;
      var w: tWorkerState;

      driverReply = ev.reply;
      checkQuiescent = ev.checkQuiescent;
      phaseActive = true;

      i = 0;
      while (i < sizeof(ev.reqs)) {
        req = ev.reqs[i];
        if (req.kind == ACT_OP_READ) {
          w = DefaultWorker(0, this, WK_OP_SUBMIT);
          w.pool = req.pool;
          w.hobj = req.hobj;
          w.priority = req.priority;
          w.subsystem = req.subsystem;
          w.boolA = req.flagA; // forceEagain
          w.boolB = req.flagB; // forceRelock
          w.boolC = false;     // isWrite = false
          if (req.flagC) {
            w.intArg = 1;      // asioCancelable
          }
          SpawnWorker(w);
        } else if (req.kind == ACT_OP_WRITE) {
          w = DefaultWorker(0, this, WK_OP_SUBMIT);
          w.pool = req.pool;
          w.hobj = req.hobj;
          w.priority = req.priority;
          w.subsystem = req.subsystem;
          w.boolA = false;
          w.boolB = req.flagB; // forceRelock
          w.boolC = true;      // isWrite = true
          if (req.flagC) {
            w.intArg = 1;      // asioCancelable
          }
          SpawnWorker(w);
        } else if (req.kind == ACT_SPLIT_READ) {
          w = DefaultWorker(0, this, WK_SPLIT_CREATE);
          w.pool = req.pool;
          w.hobj = req.hobj;
          w.priority = req.priority;
          w.subsystem = req.subsystem;
          w.boolA = req.flagA; // forceEagain
          w.boolB = req.flagB; // forceRelock
          w.boolC = req.flagC; // withTimeout
          SpawnWorker(w);
        } else if (req.kind == ACT_OSD_MAP_UPDATE) {
          w = DefaultWorker(0, this, WK_OSD_MAP_UPDATE);
          w.pool = req.pool;
          w.mapKind = req.mapKind;
          w.boolA = req.flagA;
          w.boolC = req.flagC;
          SpawnWorker(w);
        } else if (req.kind == ACT_SUBSYS_CANCEL) {
          w = DefaultWorker(0, this, WK_SUBSYS_CANCEL);
          w.subsystem = req.subsystem;
          SpawnWorker(w);
        } else if (req.kind == ACT_ASIO_CANCEL) {
          w = DefaultWorker(0, this, WK_OP_CANCEL);
          w.boolA = true;
          SpawnWorker(w);
        } else if (req.kind == ACT_OP_CANCEL_SPLIT) {
          w = DefaultWorker(0, this, WK_OP_CANCEL);
          w.boolB = true;
          SpawnWorker(w);
        } else if (req.kind == ACT_OP_CANCEL_WRITES) {
          w = DefaultWorker(0, this, WK_OP_CANCEL_WRITES);
          w.pool = req.pool;
          SpawnWorker(w);
        } else if (req.kind == ACT_LINGER_WATCH) {
          w = DefaultWorker(0, this, WK_LINGER_WATCH);
          w.pool = req.pool;
          w.boolA = req.flagA; // failRegEnoent
          w.boolB = req.flagB; // autoCancelOnErr
          SpawnWorker(w);
        } else if (req.kind == ACT_LINGER_DISCONNECT) {
          w = DefaultWorker(0, this, WK_LINGER_DISCONNECT);
          w.lingerId = req.hobj;
          SpawnWorker(w);
        } else if (req.kind == ACT_LINGER_CANCEL) {
          w = DefaultWorker(0, this, WK_LINGER_CANCEL);
          w.lingerId = req.hobj;
          SpawnWorker(w);
        } else if (req.kind == ACT_TICK) {
          w = DefaultWorker(0, this, WK_TICK);
          SpawnWorker(w);
        } else if (req.kind == ACT_BACKOFF_SEQ) {
          w = DefaultWorker(0, this, WK_BACKOFF_SEQ);
          w.pool = req.pool;
          w.osd = req.hobj; // reuse hobj field for target OSD id (0)
          SpawnWorker(w);
        } else if (req.kind == ACT_MIGRATION_REDIRECT) {
          w = DefaultWorker(0, this, WK_OP_SUBMIT);
          w.pool = req.pool;
          w.hobj = req.hobj;
          w.boolA = false;
          w.boolB = false;
          w.boolC = false;
          SpawnWorker(w);
        } else if (req.kind == ACT_SUBMIT_COMMAND) {
          w = DefaultWorker(0, this, WK_SUBMIT_COMMAND);
          w.osd = req.hobj;
          SpawnWorker(w);
        } else if (req.kind == ACT_OP_RESUBMIT_TIMED) {
          w = DefaultWorker(0, this, WK_OP_SUBMIT);
          w.pool = req.pool;
          w.hobj = req.hobj;
          w.priority = req.priority;
          w.subsystem = req.subsystem;
          w.intArg = 2;        // timed op resubmit scenario
          w.boolA = req.flagA; // true = redirect, false = -EAGAIN
          w.boolB = req.flagB; // true = stall second attempt
          w.boolC = req.flagC; // true = relock on resubmit
          SpawnWorker(w);
        } else if (req.kind == ACT_OP_READ_RWORDERED) {
          w = DefaultWorker(0, this, WK_OP_SUBMIT);
          w.pool = req.pool;
          w.hobj = req.hobj;
          w.priority = req.priority;
          w.subsystem = req.subsystem;
          w.boolA = false;
          w.boolB = req.flagB;
          w.boolC = false; // CEPH_OSD_FLAG_READ (no WRITE)
          w.intArg2 = 1;   // CEPH_OSD_FLAG_RWORDERED
          SpawnWorker(w);
        } else if (req.kind == ACT_OP_WRITE_FULL_TRY) {
          w = DefaultWorker(0, this, WK_OP_SUBMIT);
          w.pool = req.pool;
          w.hobj = req.hobj;
          w.priority = req.priority;
          w.subsystem = req.subsystem;
          w.boolA = false;
          w.boolB = req.flagB;
          w.boolC = true;  // CEPH_OSD_FLAG_WRITE
          w.intArg2 = 2;   // CEPH_OSD_FLAG_FULL_TRY
          SpawnWorker(w);
        }
        i = i + 1;
      }

      CheckQuiescenceOrDeadlock();
    }

    on eWorkerStep do (wid: int) {
      StepWorker(wid);
      CheckQuiescenceOrDeadlock();
    }
  }
}
