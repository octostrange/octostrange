// Faithful concurrent P 3.1.0 model of Ceph librbd ExclusiveLock, Watcher, ImageState, and Operations
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// Models multi-client, multi-strand concurrency with:
//   - Explicit writer-preference shared_mutexes (owner_lock, image_lock, m_watch_lock)
//     and mutexes (ManagedLock::m_lock, m_owner_client_id_lock, ImageState::m_lock)
//   - Explicit ManagedLock::m_actions_contexts & ImageState::m_actions_contexts queues
//   - RADOS OSD cls_lock + watcher table + blocklist + LingerOp address/cookie reuse
//     + objecter->finish_strand async callback lag
//   - Explicit heap object-lifetime tracking (ImageDispatch, ImageWatcher/WatchCtx/Notifier,
//     Journal, ObjectMap, DisableFeaturesRequest, ImageCtx)

type tLockWaiter = (
  wid: int,
  wantUnique: bool
);

type tMlActionEntry = (
  action: tMlAction,
  waiters: seq[int],
  dispatchCbGens: seq[int]
);

type tImgActionEntry = (
  action: tImgAction,
  snapId: int,
  refreshSeq: int,
  onReadyWid: int,
  waiters: seq[int]
);

type tClientState = (
  cid: int,
  // Real per-client mutexes & rwlocks
  ownerReaders: set[int],
  ownerWriter: int,
  ownerWaiters: seq[tLockWaiter],

  imageReaders: set[int],
  imageWriter: int,
  imageWaiters: seq[tLockWaiter],

  mlHolder: int,
  mlWaiters: seq[int],

  ociHolder: int,
  ociWaiters: seq[int],

  watchReaders: set[int],
  watchWriter: int,
  watchWaiters: seq[tLockWaiter],

  stateHolder: int,
  stateWaiters: seq[int],

  // ManagedLock / ExclusiveLock state
  hasExclusiveLock: bool,
  mlState: tMlState,
  mlPostNextState: tMlState,
  mlCookie: int,
  mlNewCookie: int,
  mlBlocklistOnBreak: bool,
  mlPolicyAuto: bool,
  mlActions: seq[tMlActionEntry],
  mlPeerRetVal: tRbdErr,
  mlAsyncOps: int,
  mlReleasingPreFailed: bool,
  mlRevertingPostAcquire: bool,

  // exclusive_lock::ImageDispatch lifetime & state
  dispatchAllocated: bool,
  dispatchFreed: bool,
  dispatchGen: int,
  dispatchRequireLock: bool,
  dispatchOnDispatches: seq[int],
  dispatchInflightCalls: int,
  dispatchAsyncOps: int,
  dispatchShutDownWaiters: seq[int],

  // Watcher / ImageWatcher / Notifier lifetime & state
  watcherAllocated: bool,
  watcherFreed: bool,
  watcherGen: int,
  watchState: tWatchState,
  watchHandle: int,
  watchEverRegistered: bool,
  watchError: bool,
  watchBlocklisted: bool,
  watchPermanentErr: tRbdErr,
  watchUnregisterWid: int,
  watchBlocked: bool,
  watchAsyncOps: int,
  watchAsyncOpWaiters: seq[int],
  ownerClientId: int,
  pendingAioNotifies: int,
  notifierFlushWids: seq[int],
  finishStrandPending: int,
  finishStrandFlushWids: seq[int],

  // ImageWatcher forwarded RPC tables
  asyncRequests: map[int, int],       // reqId -> callerWid (requester side)
  asyncPending: set[int],             // m_async_pending (owner side)
  asyncCompleteSending: set[int],     // in-flight AsyncCompletePayload deliveries (owner side)
  asyncComplete: map[int, tRbdErr],   // m_async_complete (owner side)
  asyncCompleteTtl: map[int, int],    // expiration TTL (owner side)

  // ImageState & local ImageCtx state
  imgState: tImgState,
  imgActions: seq[tImgActionEntry],
  imgShuttingDownLock: bool,
  refreshSeq: int,
  lastRefresh: int,
  snapId: int,
  featExcl: bool,
  featObjMap: bool,
  featJournal: bool,
  writesBlocked: bool,
  imageCtxFreed: bool,

  // Heap pointers for Journal & ObjectMap owned by ImageCtx
  journalPtr: int,
  objectMapPtr: int,
  reopenedByRefresh: bool,

  // ImageCtx::async_requests list (AsyncRequest::start_request / cancel_async_requests)
  asyncRequestsCount: int,
  asyncRequestsWaiters: seq[int],

  // One-shot fault injection triggers (set by test actions / chaos)
  failPostAcquireJournal: bool,
  failPreReleasePlugin: bool,
  failPreReleasePluginErr: tRbdErr,
  failPreReleaseCacheInv: bool
);

enum tWorkerKind {
  WK_API_ACQUIRE,
  WK_API_RELEASE,
  WK_API_SHUTDOWN,
  WK_ML_PRE_ACQUIRE,
  WK_ML_REACQUIRE_START,
  WK_ML_REACQUIRE_RPC,
  WK_ML_RELEASE,
  WK_NOTIFY_REQUEST_LOCK,
  WK_NOTIFY_ACQUIRED,
  WK_NOTIFY_RELEASED,
  WK_HANDLE_REQUEST_LOCK,
  WK_IO_WRITE,
  WK_DISPATCH_ACQUIRE_CB,
  WK_WATCH_ERROR,
  WK_REWATCH,
  WK_UNREGISTER_WATCH,
  WK_FWD_RPC,
  WK_RPC_EXEC,
  WK_IMG_REFRESH,
  WK_IMG_SET_SNAP,
  WK_IMG_CLOSE,
  WK_DISABLE_FEATURES,
  WK_DISABLE_FEATURES_RETRY,
  WK_EXT_BREAK_LOCK,
  WK_OWNER_START_OP,
  WK_OWNER_UNIQUE_WRITER,
  WK_COALESCE_SEQ,
  WK_API_REFRESH,
  WK_API_SET_SNAP,
  WK_API_CLOSE
}

type tWorkerState = (
  wid: int,
  actor: machine,
  kind: tWorkerKind,
  cid: int,
  step: int,
  // Held lock ownership tracking (for exact cleanup & runtime deadlock diagnosis)
  heldLockCid: int,
  heldOwner: int,          // 0=none, 1=shared, 2=unique
  heldImage: int,          // 0=none, 1=shared, 2=unique
  heldMl: bool,
  heldOci: bool,
  heldWatch: int,          // 0=none, 1=shared, 2=unique
  heldState: bool,
  waitKind: tLockWaitKind,
  waitCid: int,
  // General worker arguments & saved locals across async yields
  callerWid: int,
  peerCid: int,
  reqId: int,
  errCode: tRbdErr,
  intArg: int,
  intArg2: int,
  intArg3: int,
  boolA: bool,
  boolB: bool,
  boolC: bool,
  boolD: bool,
  boolE: bool
);

// Lightweight concurrent thread/strand machine driven by PChecker scheduler
machine RbdWorker {
  var cluster: RbdLockCluster;
  var wid: int;

  start state Running {
    entry (p: (cluster: RbdLockCluster, wid: int)) {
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

machine RbdLockCluster {
  var cfg: tRbdCfg;

  // Phase orchestration
  var driverReply: machine;
  var phaseActive: bool;
  var checkQuiescent: bool;
  var activeWorkers: int;
  var runnableWorkers: int;
  var nextWid: int;
  var workers: map[int, tWorkerState];

  // RADOS OSD shared header object state
  var headerExists: bool;
  var osdFeatExcl: bool;
  var osdFeatObjMap: bool;
  var osdFeatJournal: bool;
  var osdOldOsdRejectJournaling: bool;
  var osdLockHeld: bool;
  var osdLockClient: int;
  var osdLockCookie: int;
  var osdWatchers: map[int, int];       // watch handle -> cid
  var osdBlocklisted: map[int, bool];   // cid -> blocklisted
  var osdLingerFreed: map[int, seq[int]]; // freed LingerOp addresses per cid
  var osdNextCookie: map[int, int];     // next fresh LingerOp handle per cid
  var osdForceCookieReuse: bool;

  // Per-client state (cid = 0, 1)
  var clients: map[int, tClientState];

  // Global monotonic counters & heap object-lifetime tracker (Journal, ObjectMap, DisableFeaturesRequest)
  var nextReqId: int;
  var nextHeapId: int;
  var nextDispatchGen: int;
  var nextWatcherGen: int;
  var heapRefCount: map[int, int];
  var heapFreed: map[int, bool];
  var heapKind: map[int, string];

  // ---------------------------------------------------------------------------
  // Client Initialization & Worker Lifecycle Helpers
  // ---------------------------------------------------------------------------

  fun MakeClient(cid: int, blocklistOnBreak: bool, policyAuto: bool): tClientState {
    var emptySet: set[int];
    var emptyWaiters: seq[tLockWaiter];
    var emptyIntSeq: seq[int];
    var emptyMlActions: seq[tMlActionEntry];
    var emptyImgActions: seq[tImgActionEntry];
    var emptyReqMap: map[int, int];
    var emptyErrMap: map[int, tRbdErr];
    var emptyTtlMap: map[int, int];
    var h: int;
    var dgen: int;
    var wgen: int;

    osdNextCookie[cid] = osdNextCookie[cid] + 1;
    h = osdNextCookie[cid];
    osdWatchers[h] = cid;

    nextDispatchGen = nextDispatchGen + 1;
    dgen = nextDispatchGen;
    nextWatcherGen = nextWatcherGen + 1;
    wgen = nextWatcherGen;

    return (
      cid = cid,
      ownerReaders = emptySet,
      ownerWriter = -1,
      ownerWaiters = emptyWaiters,
      imageReaders = emptySet,
      imageWriter = -1,
      imageWaiters = emptyWaiters,
      mlHolder = -1,
      mlWaiters = emptyIntSeq,
      ociHolder = -1,
      ociWaiters = emptyIntSeq,
      watchReaders = emptySet,
      watchWriter = -1,
      watchWaiters = emptyWaiters,
      stateHolder = -1,
      stateWaiters = emptyIntSeq,

      hasExclusiveLock = osdFeatExcl,
      mlState = ML_UNLOCKED,
      mlPostNextState = ML_UNLOCKED,
      mlCookie = 0,
      mlNewCookie = 0,
      mlBlocklistOnBreak = blocklistOnBreak,
      mlPolicyAuto = policyAuto,
      mlActions = emptyMlActions,
      mlPeerRetVal = ERR_OK,
      mlAsyncOps = 0,
      mlReleasingPreFailed = false,
      mlRevertingPostAcquire = false,

      dispatchAllocated = osdFeatExcl,
      dispatchFreed = false,
      dispatchGen = dgen,
      dispatchRequireLock = osdFeatExcl,
      dispatchOnDispatches = emptyIntSeq,
      dispatchInflightCalls = 0,
      dispatchAsyncOps = 0,
      dispatchShutDownWaiters = emptyIntSeq,

      watcherAllocated = true,
      watcherFreed = false,
      watcherGen = wgen,
      watchState = WS_IDLE,
      watchHandle = h,
      watchEverRegistered = true,
      watchError = false,
      watchBlocklisted = false,
      watchPermanentErr = ERR_OK,
      watchUnregisterWid = -1,
      watchBlocked = false,
      watchAsyncOps = 0,
      watchAsyncOpWaiters = emptyIntSeq,
      ownerClientId = -1,
      pendingAioNotifies = 0,
      notifierFlushWids = emptyIntSeq,
      finishStrandPending = 0,
      finishStrandFlushWids = emptyIntSeq,

      asyncRequests = emptyReqMap,
      asyncPending = emptySet,
      asyncCompleteSending = emptySet,
      asyncComplete = emptyErrMap,
      asyncCompleteTtl = emptyTtlMap,

      imgState = IS_OPEN,
      imgActions = emptyImgActions,
      imgShuttingDownLock = false,
      refreshSeq = 0,
      lastRefresh = 0,
      snapId = 0,
      featExcl = osdFeatExcl,
      featObjMap = osdFeatObjMap,
      featJournal = osdFeatJournal,
      writesBlocked = false,
      imageCtxFreed = false,

      journalPtr = 0,
      objectMapPtr = 0,
      reopenedByRefresh = false,

      asyncRequestsCount = 0,
      asyncRequestsWaiters = emptyIntSeq,

      failPostAcquireJournal = false,
      failPreReleasePlugin = false,
      failPreReleasePluginErr = ERR_EIO,
      failPreReleaseCacheInv = false
    );
  }

  fun DefaultWorker(kind: tWorkerKind, cid: int): tWorkerState {
    return (
      wid = 0,
      actor = this,
      kind = kind,
      cid = cid,
      step = 0,
      heldLockCid = -1,
      heldOwner = 0,
      heldImage = 0,
      heldMl = false,
      heldOci = false,
      heldWatch = 0,
      heldState = false,
      waitKind = LW_NONE,
      waitCid = -1,
      callerWid = -1,
      peerCid = -1,
      reqId = 0,
      errCode = ERR_OK,
      intArg = 0,
      intArg2 = 0,
      intArg3 = 0,
      boolA = false,
      boolB = false,
      boolC = false,
      boolD = false,
      boolE = false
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
      send workers[wid].actor, eWorkerContinue;
    }
  }

  fun BlockWorker(wid: int, wk: tLockWaitKind, wcid: int) {
    var w: tWorkerState;
    if (!(wid in workers)) {
      return;
    }
    w = workers[wid];
    w.waitKind = wk;
    w.waitCid = wcid;
    workers[wid] = w;
    runnableWorkers = runnableWorkers - 1;
  }

  fun WakeWorker(wid: int) {
    var w: tWorkerState;
    if (!(wid in workers)) {
      return;
    }
    w = workers[wid];
    if (w.waitKind == LW_NONE) {
      return;
    }
    w.waitKind = LW_NONE;
    w.waitCid = -1;
    workers[wid] = w;
    runnableWorkers = runnableWorkers + 1;
    send w.actor, eWorkerContinue;
  }

  fun WakeWorkerWithErr(wid: int, err: tRbdErr) {
    var w: tWorkerState;
    if (!(wid in workers)) {
      return;
    }
    w = workers[wid];
    w.errCode = err;
    if (w.waitKind == LW_NONE) {
      workers[wid] = w;
      return;
    }
    w.waitKind = LW_NONE;
    w.waitCid = -1;
    workers[wid] = w;
    runnableWorkers = runnableWorkers + 1;
    send w.actor, eWorkerContinue;
  }

  fun FinishWorker(wid: int) {
    var w: tWorkerState;
    var lcid: int;
    if (!(wid in workers)) {
      return;
    }
    w = workers[wid];
    lcid = w.heldLockCid;
    if (lcid != -1 && (lcid in clients)) {
      if (w.heldState) { UnlockState(wid, lcid); w = workers[wid]; }
      if (w.heldWatch != 0) { UnlockWatch(wid, lcid); w = workers[wid]; }
      if (w.heldOci) { UnlockOci(wid, lcid); w = workers[wid]; }
      if (w.heldMl) { UnlockMl(wid, lcid); w = workers[wid]; }
      if (w.heldImage != 0) { UnlockImage(wid, lcid); w = workers[wid]; }
      if (w.heldOwner != 0) { UnlockOwner(wid, lcid); w = workers[wid]; }
    }
    send w.actor, eWorkerStop;
    workers -= (wid);
    runnableWorkers = runnableWorkers - 1;
    activeWorkers = activeWorkers - 1;
  }

  // ---------------------------------------------------------------------------
  // Heap Object-Lifetime Tracker (Journal, ObjectMap, DisableFeaturesRequest)
  // ---------------------------------------------------------------------------

  fun HeapAlloc(kind: string): int {
    var id: int;
    nextHeapId = nextHeapId + 1;
    id = nextHeapId;
    heapRefCount[id] = 1;
    heapFreed[id] = false;
    heapKind[id] = kind;
    return id;
  }

  fun HeapPut(id: int, site: string) {
    var rc: int;
    if (id == 0) {
      return;
    }
    if (!(id in heapFreed) || heapFreed[id]) {
      announce eRbdSpecUaf, format("{0}: double-free / UAF on {1}#{2}", site, heapKind[id], id);
      return;
    }
    rc = heapRefCount[id] - 1;
    heapRefCount[id] = rc;
    if (rc <= 0) {
      heapFreed[id] = true;
    }
  }

  // ---------------------------------------------------------------------------
  // Explicit Mutex & Writer-Preference Shared-Mutex Engines
  // ---------------------------------------------------------------------------

  fun HasUniqueWaiter(q: seq[tLockWaiter]): bool {
    var i: int;
    i = 0;
    while (i < sizeof(q)) {
      if (q[i].wantUnique) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  // --- ImageCtx::owner_lock (writer-preference shared_mutex) ---

  fun TryLockOwnerShared(wid: int, cid: int): bool {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (w.heldLockCid == cid && w.heldMl) {
      // Ceph lockdep: ManagedLock::m_lock -> ImageCtx::owner_lock violates canonical owner_lock -> m_lock order!
      announce eRbdSpecDeadlock,
        "owner_lock_deadlock: AB-BA lock-order inversion ManagedLock::m_lock -> ImageCtx::owner_lock (lockdep)";
    }
    if (w.heldLockCid == cid && w.heldOwner == 1) {
      return true;
    }
    if (c.ownerWriter == -1 && !HasUniqueWaiter(c.ownerWaiters)) {
      c.ownerReaders += (wid);
      clients[cid] = c;
      w.heldLockCid = cid;
      w.heldOwner = 1;
      workers[wid] = w;
      return true;
    }
    c.ownerWaiters += (sizeof(c.ownerWaiters), (wid = wid, wantUnique = false));
    clients[cid] = c;
    BlockWorker(wid, LW_OWNER_S, cid);
    return false;
  }

  fun TryLockOwnerUnique(wid: int, cid: int): bool {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (w.heldLockCid == cid && w.heldOwner == 2) {
      return true;
    }
    if (c.ownerWriter == -1 && sizeof(c.ownerReaders) == 0) {
      c.ownerWriter = wid;
      clients[cid] = c;
      w.heldLockCid = cid;
      w.heldOwner = 2;
      workers[wid] = w;
      return true;
    }
    c.ownerWaiters += (sizeof(c.ownerWaiters), (wid = wid, wantUnique = true));
    clients[cid] = c;
    BlockWorker(wid, LW_OWNER_U, cid);
    return false;
  }

  fun UnlockOwner(wid: int, cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    var front: tLockWaiter;
    var nw: tWorkerState;
    var keepWaking: bool;
    c = clients[cid];
    w = workers[wid];
    if (wid in c.ownerReaders) {
      c.ownerReaders -= (wid);
    }
    if (c.ownerWriter == wid) {
      c.ownerWriter = -1;
    }
    w.heldOwner = 0;
    workers[wid] = w;

    keepWaking = true;
    while (keepWaking && sizeof(c.ownerWaiters) > 0) {
      front = c.ownerWaiters[0];
      if (front.wantUnique) {
        if (c.ownerWriter == -1 && sizeof(c.ownerReaders) == 0) {
          c.ownerWaiters -= (0);
          c.ownerWriter = front.wid;
          clients[cid] = c;
          if (front.wid in workers) {
            nw = workers[front.wid];
            nw.heldLockCid = cid;
            nw.heldOwner = 2;
            workers[front.wid] = nw;
            WakeWorker(front.wid);
          }
          c = clients[cid];
        }
        keepWaking = false;
      } else {
        if (c.ownerWriter == -1) {
          c.ownerWaiters -= (0);
          c.ownerReaders += (front.wid);
          clients[cid] = c;
          if (front.wid in workers) {
            nw = workers[front.wid];
            nw.heldLockCid = cid;
            nw.heldOwner = 1;
            workers[front.wid] = nw;
            WakeWorker(front.wid);
          }
          c = clients[cid];
        } else {
          keepWaking = false;
        }
      }
    }
    clients[cid] = c;
  }

  // --- ImageCtx::image_lock (writer-preference shared_mutex) ---

  fun TryLockImageShared(wid: int, cid: int): bool {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (w.heldLockCid == cid && w.heldImage == 1) {
      return true;
    }
    if (c.imageWriter == -1 && !HasUniqueWaiter(c.imageWaiters)) {
      c.imageReaders += (wid);
      clients[cid] = c;
      w.heldLockCid = cid;
      w.heldImage = 1;
      workers[wid] = w;
      return true;
    }
    c.imageWaiters += (sizeof(c.imageWaiters), (wid = wid, wantUnique = false));
    clients[cid] = c;
    BlockWorker(wid, LW_IMAGE_S, cid);
    return false;
  }

  fun TryLockImageUnique(wid: int, cid: int): bool {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (w.heldLockCid == cid && w.heldImage == 2) {
      return true;
    }
    if (c.imageWriter == -1 && sizeof(c.imageReaders) == 0) {
      c.imageWriter = wid;
      clients[cid] = c;
      w.heldLockCid = cid;
      w.heldImage = 2;
      workers[wid] = w;
      return true;
    }
    c.imageWaiters += (sizeof(c.imageWaiters), (wid = wid, wantUnique = true));
    clients[cid] = c;
    BlockWorker(wid, LW_IMAGE_U, cid);
    return false;
  }

  fun UnlockImage(wid: int, cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    var front: tLockWaiter;
    var nw: tWorkerState;
    var keepWaking: bool;
    c = clients[cid];
    w = workers[wid];
    if (wid in c.imageReaders) {
      c.imageReaders -= (wid);
    }
    if (c.imageWriter == wid) {
      c.imageWriter = -1;
    }
    w.heldImage = 0;
    workers[wid] = w;

    keepWaking = true;
    while (keepWaking && sizeof(c.imageWaiters) > 0) {
      front = c.imageWaiters[0];
      if (front.wantUnique) {
        if (c.imageWriter == -1 && sizeof(c.imageReaders) == 0) {
          c.imageWaiters -= (0);
          c.imageWriter = front.wid;
          clients[cid] = c;
          if (front.wid in workers) {
            nw = workers[front.wid];
            nw.heldLockCid = cid;
            nw.heldImage = 2;
            workers[front.wid] = nw;
            WakeWorker(front.wid);
          }
          c = clients[cid];
        }
        keepWaking = false;
      } else {
        if (c.imageWriter == -1) {
          c.imageWaiters -= (0);
          c.imageReaders += (front.wid);
          clients[cid] = c;
          if (front.wid in workers) {
            nw = workers[front.wid];
            nw.heldLockCid = cid;
            nw.heldImage = 1;
            workers[front.wid] = nw;
            WakeWorker(front.wid);
          }
          c = clients[cid];
        } else {
          keepWaking = false;
        }
      }
    }
    clients[cid] = c;
  }

  // --- ManagedLock::m_lock (mutex) ---

  fun TryLockMl(wid: int, cid: int): bool {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (c.mlHolder == wid) {
      return true;
    }
    if (c.mlHolder == -1) {
      c.mlHolder = wid;
      clients[cid] = c;
      w.heldLockCid = cid;
      w.heldMl = true;
      workers[wid] = w;
      return true;
    }
    c.mlWaiters += (sizeof(c.mlWaiters), wid);
    clients[cid] = c;
    BlockWorker(wid, LW_ML, cid);
    return false;
  }

  fun UnlockMl(wid: int, cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    var nextW: int;
    var nw: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (c.mlHolder == wid) {
      c.mlHolder = -1;
    }
    w.heldMl = false;
    workers[wid] = w;

    if (c.mlHolder == -1 && sizeof(c.mlWaiters) > 0) {
      nextW = c.mlWaiters[0];
      c.mlWaiters -= (0);
      c.mlHolder = nextW;
      clients[cid] = c;
      if (nextW in workers) {
        nw = workers[nextW];
        nw.heldLockCid = cid;
        nw.heldMl = true;
        workers[nextW] = nw;
        WakeWorker(nextW);
      }
      return;
    }
    clients[cid] = c;
  }

  // --- ImageWatcher::m_owner_client_id_lock (mutex) ---

  fun TryLockOci(wid: int, cid: int): bool {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (c.ociHolder == wid) {
      return true;
    }
    if (c.ociHolder == -1) {
      c.ociHolder = wid;
      clients[cid] = c;
      w.heldLockCid = cid;
      w.heldOci = true;
      workers[wid] = w;
      return true;
    }
    c.ociWaiters += (sizeof(c.ociWaiters), wid);
    clients[cid] = c;
    BlockWorker(wid, LW_OCI, cid);
    return false;
  }

  fun UnlockOci(wid: int, cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    var nextW: int;
    var nw: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (c.ociHolder == wid) {
      c.ociHolder = -1;
    }
    w.heldOci = false;
    workers[wid] = w;

    if (c.ociHolder == -1 && sizeof(c.ociWaiters) > 0) {
      nextW = c.ociWaiters[0];
      c.ociWaiters -= (0);
      c.ociHolder = nextW;
      clients[cid] = c;
      if (nextW in workers) {
        nw = workers[nextW];
        nw.heldLockCid = cid;
        nw.heldOci = true;
        workers[nextW] = nw;
        WakeWorker(nextW);
      }
      return;
    }
    clients[cid] = c;
  }

  // --- Watcher::m_watch_lock (shared_mutex) ---

  fun TryLockWatchUnique(wid: int, cid: int): bool {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (w.heldLockCid == cid && w.heldWatch == 2) {
      return true;
    }
    if (c.watchWriter == -1 && sizeof(c.watchReaders) == 0) {
      c.watchWriter = wid;
      clients[cid] = c;
      w.heldLockCid = cid;
      w.heldWatch = 2;
      workers[wid] = w;
      return true;
    }
    c.watchWaiters += (sizeof(c.watchWaiters), (wid = wid, wantUnique = true));
    clients[cid] = c;
    BlockWorker(wid, LW_WATCH_U, cid);
    return false;
  }

  fun UnlockWatch(wid: int, cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    var front: tLockWaiter;
    var nw: tWorkerState;
    var keepWaking: bool;
    c = clients[cid];
    w = workers[wid];
    if (wid in c.watchReaders) {
      c.watchReaders -= (wid);
    }
    if (c.watchWriter == wid) {
      c.watchWriter = -1;
    }
    w.heldWatch = 0;
    workers[wid] = w;

    keepWaking = true;
    while (keepWaking && sizeof(c.watchWaiters) > 0) {
      front = c.watchWaiters[0];
      if (front.wantUnique) {
        if (c.watchWriter == -1 && sizeof(c.watchReaders) == 0) {
          c.watchWaiters -= (0);
          c.watchWriter = front.wid;
          clients[cid] = c;
          if (front.wid in workers) {
            nw = workers[front.wid];
            nw.heldLockCid = cid;
            nw.heldWatch = 2;
            workers[front.wid] = nw;
            WakeWorker(front.wid);
          }
          c = clients[cid];
        }
        keepWaking = false;
      } else {
        if (c.watchWriter == -1) {
          c.watchWaiters -= (0);
          c.watchReaders += (front.wid);
          clients[cid] = c;
          if (front.wid in workers) {
            nw = workers[front.wid];
            nw.heldLockCid = cid;
            nw.heldWatch = 1;
            workers[front.wid] = nw;
            WakeWorker(front.wid);
          }
          c = clients[cid];
        } else {
          keepWaking = false;
        }
      }
    }
    clients[cid] = c;
  }

  // --- ImageState::m_lock (mutex) ---

  fun TryLockState(wid: int, cid: int): bool {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (c.stateHolder == wid) {
      return true;
    }
    if (c.stateHolder == -1) {
      c.stateHolder = wid;
      clients[cid] = c;
      w.heldLockCid = cid;
      w.heldState = true;
      workers[wid] = w;
      return true;
    }
    c.stateWaiters += (sizeof(c.stateWaiters), wid);
    clients[cid] = c;
    BlockWorker(wid, LW_STATE, cid);
    return false;
  }

  fun UnlockState(wid: int, cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    var nextW: int;
    var nw: tWorkerState;
    c = clients[cid];
    w = workers[wid];
    if (c.stateHolder == wid) {
      c.stateHolder = -1;
    }
    w.heldState = false;
    workers[wid] = w;

    if (c.stateHolder == -1 && sizeof(c.stateWaiters) > 0) {
      nextW = c.stateWaiters[0];
      c.stateWaiters -= (0);
      c.stateHolder = nextW;
      clients[cid] = c;
      if (nextW in workers) {
        nw = workers[nextW];
        nw.heldLockCid = cid;
        nw.heldState = true;
        workers[nextW] = nw;
        WakeWorker(nextW);
      }
      return;
    }
    clients[cid] = c;
  }

  // ---------------------------------------------------------------------------
  // Fencing / Split-Brain Invariant Check
  // ---------------------------------------------------------------------------

  fun CheckSplitBrain(triggerCid: int, site: string) {
    var c0: tClientState;
    var c1: tClientState;
    var tc: tClientState;
    var o0: bool;
    var o1: bool;

    tc = clients[triggerCid];
    if (site == "cookie_reuse_noop" && !osdBlocklisted[triggerCid]) {
      if (!osdLockHeld || osdLockClient != triggerCid) {
        announce eRbdSpecSplitBrain, format(
          "cookie_reuse: client {0} skipped OSD lock verification on reused LingerOp cookie (OSD locker={1})",
          triggerCid, osdLockClient
        );
        return;
      }
    }

    if (cfg.numClients < 2) {
      return;
    }

    c0 = clients[0];
    c1 = clients[1];
    o0 = !c0.imageCtxFreed && c0.hasExclusiveLock && !osdBlocklisted[0] && MlIsLockOwner(c0);
    o1 = !c1.imageCtxFreed && c1.hasExclusiveLock && !osdBlocklisted[1] && MlIsLockOwner(c1);

    if (o0 && o1) {
      if (c0.mlRevertingPostAcquire || c1.mlRevertingPostAcquire) {
        announce eRbdSpecSplitBrain,
          "post_acquire_revert: revert_to_unlock_state kept STATE_POST_ACQUIRING during OSD unlock causing split-brain";
      } else if (site == "cookie_reuse_noop") {
        announce eRbdSpecSplitBrain,
          "cookie_reuse: LingerOp cookie reuse skipped OSD lock verification causing silent split-brain";
      } else {
        announce eRbdSpecSplitBrain, format(
          "split_brain: both un-blocklisted clients hold is_lock_owner()==true at {0}",
          site
        );
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Notifier & FinishStrand Helpers
  // ---------------------------------------------------------------------------

  fun WakeNotifierFlushers(cid: int) {
    var c: tClientState;
    var ws: seq[int];
    var i: int;
    c = clients[cid];
    if (c.pendingAioNotifies > 0 || sizeof(c.notifierFlushWids) == 0) {
      return;
    }
    ws = c.notifierFlushWids;
    c.notifierFlushWids = default(seq[int]);
    clients[cid] = c;
    i = 0;
    while (i < sizeof(ws)) {
      WakeWorker(ws[i]);
      i = i + 1;
    }
  }

  fun WakeFinishStrandFlushers(cid: int) {
    var c: tClientState;
    var ws: seq[int];
    var i: int;
    c = clients[cid];
    if (c.finishStrandPending > 0 || sizeof(c.finishStrandFlushWids) == 0) {
      return;
    }
    ws = c.finishStrandFlushWids;
    c.finishStrandFlushWids = default(seq[int]);
    clients[cid] = c;
    i = 0;
    while (i < sizeof(ws)) {
      WakeWorker(ws[i]);
      i = i + 1;
    }
  }

  fun WakeWatchAsyncOpWaiters(cid: int) {
    var c: tClientState;
    var ws: seq[int];
    var i: int;
    c = clients[cid];
    if (c.watchAsyncOps > 0 || sizeof(c.watchAsyncOpWaiters) == 0) {
      return;
    }
    ws = c.watchAsyncOpWaiters;
    c.watchAsyncOpWaiters = default(seq[int]);
    clients[cid] = c;
    i = 0;
    while (i < sizeof(ws)) {
      WakeWorker(ws[i]);
      i = i + 1;
    }
  }

  fun WakeDispatchShutDownWaiters(cid: int) {
    var c: tClientState;
    var ws: seq[int];
    var i: int;
    c = clients[cid];
    if (c.dispatchInflightCalls > 0 || (cfg.fixDispatchUaf && c.dispatchAsyncOps > 0) ||
        sizeof(c.dispatchShutDownWaiters) == 0) {
      return;
    }
    ws = c.dispatchShutDownWaiters;
    c.dispatchShutDownWaiters = default(seq[int]);
    clients[cid] = c;
    i = 0;
    while (i < sizeof(ws)) {
      WakeWorker(ws[i]);
      i = i + 1;
    }
  }

  // @ceph-anchor src/librbd/ImageCtx.cc:cancel_async_requests
  fun WakeAsyncReqWaiters(cid: int) {
    var c: tClientState;
    var ws: seq[int];
    var i: int;
    c = clients[cid];
    if (c.asyncRequestsCount > 0 || sizeof(c.asyncRequestsWaiters) == 0) {
      return;
    }
    ws = c.asyncRequestsWaiters;
    c.asyncRequestsWaiters = default(seq[int]);
    clients[cid] = c;
    i = 0;
    while (i < sizeof(ws)) {
      WakeWorker(ws[i]);
      i = i + 1;
    }
  }

  // ---------------------------------------------------------------------------
  // ManagedLock State Machine Helpers
  // ---------------------------------------------------------------------------

  // @ceph-anchor src/librbd/ManagedLock.cc:is_lock_owner
  fun MlIsLockOwner(c: tClientState): bool {
    return (c.mlState == ML_LOCKED ||
            c.mlState == ML_REACQUIRING ||
            c.mlState == ML_PRE_SHUTTING_DOWN ||
            c.mlState == ML_POST_ACQUIRING ||
            c.mlState == ML_PRE_RELEASING);
  }

  // @ceph-anchor src/librbd/ExclusiveLock.cc:start_op
  fun MlAcceptOps(c: tClientState): bool {
    return (!MlIsStateShutdown(c) &&
            (c.mlState == ML_LOCKED || c.mlState == ML_POST_ACQUIRING));
  }

  fun MlIsTransition(c: tClientState): bool {
    return (c.mlState != ML_UNLOCKED &&
            c.mlState != ML_LOCKED &&
            c.mlState != ML_SHUTDOWN &&
            c.mlState != ML_UNINITIALIZED);
  }

  fun MlIsStateShutdown(c: tClientState): bool {
    var n: int;
    if (c.mlState == ML_PRE_SHUTTING_DOWN ||
        c.mlState == ML_SHUTTING_DOWN ||
        c.mlState == ML_SHUTDOWN) {
      return true;
    }
    n = sizeof(c.mlActions);
    if (n > 0 && c.mlActions[n - 1].action == MLA_SHUT_DOWN) {
      return true;
    }
    return false;
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:append_context
  fun MlAppendContext(cid: int, act: tMlAction, waiterWid: int) {
    MlAppendContextFull(cid, act, waiterWid, 0);
  }

  fun MlAppendContextFull(cid: int, act: tMlAction, waiterWid: int, dispGen: int) {
    var c: tClientState;
    var n: int;
    var i: int;
    var matchedIdx: int;
    var actEntry: tMlActionEntry;
    var ws: seq[int];
    var dgs: seq[int];

    c = clients[cid];
    n = sizeof(c.mlActions);

    if (cfg.fixWaitRegAndCoalesce) {
      // Fixed: only coalesce onto back() when same action, and never coalesce a new
      // ACTION_REACQUIRE_LOCK onto an already-running front STATE_REACQUIRING action.
      if (n > 0 && c.mlActions[n - 1].action == act) {
        if (!(act == MLA_REACQUIRE_LOCK && n == 1 && c.mlState == ML_REACQUIRING && cfg.fixRewatchDrop)) {
          actEntry = c.mlActions[n - 1];
          if (waiterWid != -1) {
            actEntry.waiters += (sizeof(actEntry.waiters), waiterWid);
          }
          if (dispGen != 0) {
            actEntry.dispatchCbGens += (sizeof(actEntry.dispatchCbGens), dispGen);
          }
          c.mlActions[n - 1] = actEntry;
          clients[cid] = c;
          return;
        }
      }
      if (waiterWid != -1) {
        ws += (0, waiterWid);
      }
      if (dispGen != 0) {
        dgs += (0, dispGen);
      }
      c.mlActions += (n, (action = act, waiters = ws, dispatchCbGens = dgs));
      clients[cid] = c;
      return;
    }

    // Upstream ManagedLock.cc:378-391: scans from front, coalescing out-of-order across intervening actions!
    matchedIdx = -1;
    i = 0;
    while (i < n && matchedIdx == -1) {
      if (c.mlActions[i].action == act) {
        matchedIdx = i;
      }
      i = i + 1;
    }

    if (matchedIdx != -1) {
      // If fixRewatchDrop is enabled, don't coalesce new REACQUIRE onto active front REACQUIRE
      if (act == MLA_REACQUIRE_LOCK && matchedIdx == 0 && c.mlState == ML_REACQUIRING && cfg.fixRewatchDrop) {
        matchedIdx = -1;
      }
    }

    if (matchedIdx != -1) {
      if (matchedIdx < n - 1 && (act == MLA_ACQUIRE_LOCK || act == MLA_RELEASE_LOCK)) {
        announce eRbdSpecContract,
          "wait_reg_hang: ManagedLock::append_context out-of-order coalesced action across intervening opposite action";
      }
      actEntry = c.mlActions[matchedIdx];
      if (waiterWid != -1) {
        actEntry.waiters += (sizeof(actEntry.waiters), waiterWid);
      }
      if (dispGen != 0) {
        actEntry.dispatchCbGens += (sizeof(actEntry.dispatchCbGens), dispGen);
      }
      c.mlActions[matchedIdx] = actEntry;
      clients[cid] = c;
      return;
    }

    if (waiterWid != -1) {
      ws += (0, waiterWid);
    }
    if (dispGen != 0) {
      dgs += (0, dispGen);
    }
    c.mlActions += (n, (action = act, waiters = ws, dispatchCbGens = dgs));
    clients[cid] = c;
  }

  fun MlExecuteAction(cid: int, act: tMlAction, waiterWid: int) {
    var c: tClientState;
    MlAppendContextFull(cid, act, waiterWid, 0);
    c = clients[cid];
    if (!MlIsTransition(c)) {
      MlExecuteNextAction(cid);
    }
  }

  fun MlExecuteActionWithDispatchCb(cid: int, act: tMlAction, dispGen: int) {
    var c: tClientState;
    MlAppendContextFull(cid, act, -1, dispGen);
    c = clients[cid];
    if (!MlIsTransition(c)) {
      MlExecuteNextAction(cid);
    }
  }

  fun MlExecuteNextAction(cid: int) {
    var c: tClientState;
    var act: tMlAction;
    c = clients[cid];
    if (sizeof(c.mlActions) == 0) {
      return;
    }
    act = c.mlActions[0].action;
    if (act == MLA_ACQUIRE_LOCK || act == MLA_TRY_LOCK) {
      MlSendAcquireLock(cid);
    } else if (act == MLA_REACQUIRE_LOCK) {
      MlSendReacquireLock(cid);
    } else if (act == MLA_RELEASE_LOCK) {
      MlSendReleaseLock(cid);
    } else if (act == MLA_SHUT_DOWN) {
      MlSendShutdown(cid);
    }
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:complete_active_action
  fun MlCompleteActiveAction(cid: int, nextState: tMlState, err: tRbdErr) {
    var c: tClientState;
    var actEntry: tMlActionEntry;
    var i: int;
    var cb: tWorkerState;
    c = clients[cid];
    if (sizeof(c.mlActions) == 0) {
      return;
    }
    actEntry = c.mlActions[0];
    c.mlActions -= (0);
    c.mlState = nextState;
    clients[cid] = c;

    i = 0;
    while (i < sizeof(actEntry.waiters)) {
      WakeWorkerWithErr(actEntry.waiters[i], err);
      i = i + 1;
    }

    // Post async ImageDispatch::handle_acquire_lock callbacks onto op_work_queue (Defect 5!)
    i = 0;
    while (i < sizeof(actEntry.dispatchCbGens)) {
      cb = DefaultWorker(WK_DISPATCH_ACQUIRE_CB, cid);
      cb.intArg = actEntry.dispatchCbGens[i];
      cb.errCode = err;
      SpawnWorker(cb);
      i = i + 1;
    }

    c = clients[cid];
    if (!MlIsTransition(c) && sizeof(c.mlActions) > 0) {
      MlExecuteNextAction(cid);
    }
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:send_acquire_lock
  fun MlSendAcquireLock(cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    if (c.mlState == ML_LOCKED) {
      MlCompleteActiveAction(cid, ML_LOCKED, ERR_OK);
      return;
    }
    if (c.watchHandle == 0) {
      if (c.watchBlocklisted) {
        MlCompleteActiveAction(cid, ML_UNLOCKED, ERR_EBLOCKLISTED);
        return;
      }
      if (cfg.fixWaitRegAndCoalesce && c.watchPermanentErr != ERR_OK) {
        MlCompleteActiveAction(cid, ML_UNLOCKED, c.watchPermanentErr);
        return;
      }
      c.mlState = ML_WAITING_FOR_REGISTER;
      clients[cid] = c;
      if (MlIsStateShutdown(c)) {
        MlCompleteActiveAction(cid, ML_UNLOCKED, ERR_ERESTART);
      }
      return;
    }

    c.mlState = ML_ACQUIRING;
    c.mlCookie = c.watchHandle;
    clients[cid] = c;

    w = DefaultWorker(WK_ML_PRE_ACQUIRE, cid);
    SpawnWorker(w);
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:release_acquire_lock
  fun MlReleaseAcquireLock(cid: int) {
    var c: tClientState;
    var front: tMlActionEntry;
    var savedWaiters: seq[int];
    var i: int;
    c = clients[cid];
    if (MlIsStateShutdown(c)) {
      return;
    }
    MlExecuteAction(cid, MLA_RELEASE_LOCK, -1);
    c = clients[cid];
    if (sizeof(c.mlActions) == 0) {
      return;
    }
    front = c.mlActions[0];
    savedWaiters = front.waiters;
    front.waiters = default(seq[int]);
    c.mlActions[0] = front;
    clients[cid] = c;

    if (sizeof(savedWaiters) == 0) {
      MlExecuteAction(cid, MLA_ACQUIRE_LOCK, -1);
    } else {
      i = 0;
      while (i < sizeof(savedWaiters)) {
        MlExecuteAction(cid, MLA_ACQUIRE_LOCK, savedWaiters[i]);
        i = i + 1;
      }
    }
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:send_reacquire_lock
  fun MlSendReacquireLock(cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    if (c.mlState != ML_LOCKED) {
      MlCompleteActiveAction(cid, c.mlState, ERR_OK);
      return;
    }
    c.mlState = ML_REACQUIRING;
    if (c.watchHandle == 0) {
      clients[cid] = c;
      MlReleaseAcquireLock(cid);
      MlCompleteActiveAction(cid, ML_LOCKED, ERR_OK);
      return;
    }
    c.mlNewCookie = c.watchHandle;
    clients[cid] = c;

    if (c.mlCookie == c.mlNewCookie && c.mlBlocklistOnBreak &&
        (!cfg.fixCookieReuse || !cfg.fixOwnerIdDeadlock)) {
      // Upstream ManagedLock.cc:603-610 no-op reacquire path (also models AB-BA m_lock -> m_owner_client_id_lock)
      w = DefaultWorker(WK_ML_REACQUIRE_START, cid);
      w.intArg = c.mlCookie;
      w.intArg2 = c.mlNewCookie;
      SpawnWorker(w);
      return;
    }

    // Normal ReacquireRequest -> OSD cls_lock::set_cookie
    w = DefaultWorker(WK_ML_REACQUIRE_RPC, cid);
    w.intArg = c.mlCookie;
    w.intArg2 = c.mlNewCookie;
    SpawnWorker(w);
  }

  fun MlSendReleaseLock(cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    if (c.mlState == ML_UNLOCKED) {
      MlCompleteActiveAction(cid, ML_UNLOCKED, ERR_OK);
      return;
    }
    c.mlState = ML_PRE_RELEASING;
    c.mlReleasingPreFailed = false;
    clients[cid] = c;

    w = DefaultWorker(WK_ML_RELEASE, cid);
    w.boolA = false; // shuttingDown = false
    SpawnWorker(w);
  }

  fun MlSendShutdown(cid: int) {
    var c: tClientState;
    var w: tWorkerState;
    c = clients[cid];
    if (c.mlState == ML_UNLOCKED) {
      c.mlState = ML_SHUTTING_DOWN;
      clients[cid] = c;
      w = DefaultWorker(WK_ML_RELEASE, cid);
      w.boolA = true; // shuttingDown = true
      w.boolB = true; // fromUnlocked = true (shutdown_handler path)
      SpawnWorker(w);
      return;
    }
    c.mlState = ML_PRE_SHUTTING_DOWN;
    c.mlReleasingPreFailed = false;
    clients[cid] = c;

    w = DefaultWorker(WK_ML_RELEASE, cid);
    w.boolA = true;  // shuttingDown = true
    w.boolB = false; // fromUnlocked = false (send_shutdown_release path)
    SpawnWorker(w);
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:shut_down
  // @ceph-anchor src/librbd/ExclusiveLock.cc:shut_down
  // @ceph-anchor src/librbd/ExclusiveLock.cc:handle_peer_notification
  fun MlShutDownUnderLock(cid: int, waiterWid: int) {
    var c: tClientState;
    c = clients[cid];
    if (c.mlState == ML_SHUTDOWN) {
      if (waiterWid != -1) {
        WakeWorkerWithErr(waiterWid, ERR_OK);
      }
      return;
    }

    if (cfg.fixWaitRegAndCoalesce) {
      // Fixed: append ACTION_SHUT_DOWN FIRST so is_state_shutdown() == true before aborting WAITING_FOR_REGISTER
      MlAppendContext(cid, MLA_SHUT_DOWN, waiterWid);
      c = clients[cid];
      if (c.mlState == ML_WAITING_FOR_REGISTER) {
        MlCompleteActiveAction(cid, ML_UNLOCKED, ERR_ERESTART);
      } else if (cfg.fixStateQueueDeadlock && c.mlState == ML_WAITING_FOR_LOCK) {
        MlCompleteActiveAction(cid, ML_UNLOCKED, ERR_ERESTART);
      } else if (!MlIsTransition(c)) {
        MlExecuteNextAction(cid);
      }
    } else {
      // Upstream ManagedLock.cc:136-145: aborts WAITING_FOR_REGISTER BEFORE appending ACTION_SHUT_DOWN!
      if (c.mlState == ML_WAITING_FOR_REGISTER) {
        MlCompleteActiveAction(cid, ML_UNLOCKED, ERR_ERESTART);
      }
      MlExecuteAction(cid, MLA_SHUT_DOWN, waiterWid);
    }

    // ExclusiveLock.cc:182 -> handle_peer_notification(0)
    c = clients[cid];
    if (c.mlState == ML_WAITING_FOR_LOCK) {
      if (cfg.fixStateQueueDeadlock) {
        MlCompleteActiveAction(cid, ML_UNLOCKED, ERR_ERESTART);
      } else {
        // Upstream bug: re-enters send_acquire_lock() -> PreAcquireRequest::send_prepare_lock()!
        c.mlPeerRetVal = ERR_OK;
        clients[cid] = c;
        MlExecuteNextAction(cid);
      }
    }
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:reacquire_lock
  fun MlReacquireUnderLock(cid: int) {
    var c: tClientState;
    c = clients[cid];
    if (c.mlState == ML_WAITING_FOR_REGISTER || c.mlState == ML_WAITING_FOR_LOCK) {
      MlExecuteNextAction(cid);
      return;
    }
    if (!MlIsStateShutdown(c)) {
      if (c.mlState == ML_LOCKED || c.mlState == ML_ACQUIRING || c.mlState == ML_POST_ACQUIRING) {
        MlExecuteAction(cid, MLA_REACQUIRE_LOCK, -1);
        return;
      }
      // Upstream ManagedLock.cc:219-221 drops reacquire_lock during STATE_REACQUIRING & STATE_PRE_RELEASING!
      if (cfg.fixRewatchDrop &&
          (c.mlState == ML_REACQUIRING || c.mlState == ML_PRE_RELEASING || c.mlState == ML_RELEASING)) {
        MlExecuteAction(cid, MLA_REACQUIRE_LOCK, -1);
        return;
      }
    }
  }

  // ---------------------------------------------------------------------------
  // ImageState Action Queue Helpers
  // ---------------------------------------------------------------------------

  fun ImgStateIsTransition(c: tClientState): bool {
    return (c.imgState != IS_OPEN && c.imgState != IS_CLOSED);
  }

  // @ceph-anchor src/librbd/ImageState.cc:is_closed
  fun ImgStateIsClosed(c: tClientState): bool {
    var n: int;
    if (c.imgState == IS_CLOSED) {
      return true;
    }
    n = sizeof(c.imgActions);
    if (n > 0 && c.imgActions[n - 1].action == IA_CLOSE) {
      return true;
    }
    return false;
  }

  fun ImgStateHasPendingRefresh(c: tClientState): bool {
    var i: int;
    i = 0;
    while (i < sizeof(c.imgActions)) {
      if (c.imgActions[i].action == IA_REFRESH) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  fun ImgStateAppend(cid: int, imgEntry: tImgActionEntry) {
    var c: tClientState;
    var i: int;
    var matched: int;
    var existing: tImgActionEntry;
    var j: int;

    c = clients[cid];
    matched = -1;
    if (imgEntry.action == IA_REFRESH) {
      i = 0;
      while (i < sizeof(c.imgActions) && matched == -1) {
        if (c.imgActions[i].action == IA_REFRESH &&
            c.imgActions[i].refreshSeq == imgEntry.refreshSeq) {
          matched = i;
        }
        i = i + 1;
      }
    } else if (imgEntry.action == IA_SET_SNAP) {
      i = 0;
      while (i < sizeof(c.imgActions) && matched == -1) {
        if (c.imgActions[i].action == IA_SET_SNAP &&
            c.imgActions[i].snapId == imgEntry.snapId) {
          matched = i;
        }
        i = i + 1;
      }
    }

    if (matched != -1) {
      existing = c.imgActions[matched];
      j = 0;
      while (j < sizeof(imgEntry.waiters)) {
        existing.waiters += (sizeof(existing.waiters), imgEntry.waiters[j]);
        j = j + 1;
      }
      c.imgActions[matched] = existing;
      clients[cid] = c;
      return;
    }

    c.imgActions += (sizeof(c.imgActions), imgEntry);
    clients[cid] = c;
  }

  // Returns true iff deferSetSnapSync was requested AND next action was IA_SET_SNAP (snapId != 0)
  fun ImgStateExecuteNext(cid: int, deferSetSnapSync: bool): bool {
    var c: tClientState;
    var front: tImgActionEntry;
    var w: tWorkerState;

    c = clients[cid];
    if (sizeof(c.imgActions) == 0) {
      return false;
    }
    front = c.imgActions[0];
    if (front.action == IA_REFRESH) {
      c.imgState = IS_REFRESHING;
      clients[cid] = c;
      w = DefaultWorker(WK_IMG_REFRESH, cid);
      w.intArg3 = front.refreshSeq;
      SpawnWorker(w);
      return false;
    } else if (front.action == IA_SET_SNAP) {
      c.imgState = IS_SETTING_SNAP;
      clients[cid] = c;
      if (deferSetSnapSync && front.snapId != 0) {
        // Caller will synchronously execute SetSnapRequest::send_block_writes() (Defect 4!)
        return true;
      }
      w = DefaultWorker(WK_IMG_SET_SNAP, cid);
      w.intArg = front.snapId;
      SpawnWorker(w);
      return false;
    } else if (front.action == IA_LOCK) {
      c.imgState = IS_PREPARING_LOCK;
      clients[cid] = c;
      if (front.onReadyWid != -1) {
        WakeWorkerWithErr(front.onReadyWid, ERR_OK);
      } else {
        ImgStateCompleteAction(cid, IS_OPEN, ERR_OK, false);
      }
      return false;
    } else if (front.action == IA_CLOSE) {
      c.imgState = IS_CLOSING;
      clients[cid] = c;
      w = DefaultWorker(WK_IMG_CLOSE, cid);
      SpawnWorker(w);
      return false;
    }
    return false;
  }

  fun ImgStateCompleteAction(cid: int, nextState: tImgState, err: tRbdErr, deferSetSnapSync: bool): bool {
    var c: tClientState;
    var front: tImgActionEntry;
    var i: int;

    c = clients[cid];
    if (sizeof(c.imgActions) == 0) {
      c.imgState = nextState;
      clients[cid] = c;
      return false;
    }
    front = c.imgActions[0];
    c.imgActions -= (0);
    c.imgState = nextState;
    clients[cid] = c;

    i = 0;
    while (i < sizeof(front.waiters)) {
      WakeWorkerWithErr(front.waiters[i], err);
      i = i + 1;
    }

    c = clients[cid];
    if (nextState != IS_CLOSED && !ImgStateIsTransition(c) && sizeof(c.imgActions) > 0) {
      return ImgStateExecuteNext(cid, deferSetSnapSync);
    }
    return false;
  }

  // @ceph-anchor src/librbd/ImageState.cc:prepare_lock
  // Enqueues IA_LOCK and blocks onReadyWid until ImageState enters IS_PREPARING_LOCK (or fails immediately if closed/shutting down)
  fun ImgStatePrepareLock(cid: int, onReadyWid: int): bool {
    var c: tClientState;
    var emptyWs: seq[int];
    var isFeatReq: bool;
    c = clients[cid];
    // Upstream ImageState.cc:632-635: immediately returns -ESHUTDOWN when is_closed() is true
    // (including when ACTION_TYPE_CLOSE is queued behind an actively running ACTION_TYPE_REFRESH!).
    if (ImgStateIsClosed(c)) {
      return false;
    }
    isFeatReq = (onReadyWid in workers) && (workers[onReadyWid].kind == WK_DISABLE_FEATURES);
    if (isFeatReq) {
      if (cfg.fixFeatPrepDeadlock && (c.imgShuttingDownLock || MlIsStateShutdown(c))) {
        return false;
      }
    } else {
      if (cfg.fixStateQueueDeadlock && (c.imgShuttingDownLock || MlIsStateShutdown(c))) {
        return false;
      }
    }
    ImgStateAppend(cid, (
      action = IA_LOCK,
      snapId = 0,
      refreshSeq = 0,
      onReadyWid = onReadyWid,
      waiters = emptyWs
    ));
    c = clients[cid];
    BlockWorker(onReadyWid, LW_IMG_ACTION, cid);
    if (!ImgStateIsTransition(c)) {
      ImgStateExecuteNext(cid, false);
    }
    return true;
  }

  // @ceph-anchor src/librbd/ImageState.cc:handle_prepare_lock_complete
  fun ImgStateHandlePrepareLockComplete(cid: int, deferSetSnapSync: bool): bool {
    var c: tClientState;
    c = clients[cid];
    if (c.imgState != IS_PREPARING_LOCK) {
      return false;
    }
    return ImgStateCompleteAction(cid, IS_OPEN, ERR_OK, deferSetSnapSync);
  }

  // Under fixStateQueueDeadlock / fixFeatPrepDeadlock: when ImageState begins exclusive_lock->shut_down()
  // or cancel_async_requests(), abort queued IA_LOCK actions so PreAcquire/PreRelease/DisableFeatures
  // never circularly deadlock ImageState!
  fun ImgStateAbortPendingLocks(cid: int) {
    var c: tClientState;
    var kept: seq[tImgActionEntry];
    var abortedWids: seq[int];
    var i: int;
    var rwid: int;
    var isFeat: bool;
    var shouldAbort: bool;
    c = clients[cid];
    i = 0;
    while (i < sizeof(c.imgActions)) {
      shouldAbort = false;
      if (i > 0 && c.imgActions[i].action == IA_LOCK) {
        rwid = c.imgActions[i].onReadyWid;
        isFeat = (rwid in workers) && (workers[rwid].kind == WK_DISABLE_FEATURES);
        if (isFeat && cfg.fixFeatPrepDeadlock) {
          shouldAbort = true;
        } else if (!isFeat && cfg.fixStateQueueDeadlock) {
          shouldAbort = true;
        }
      }
      if (shouldAbort) {
        if (c.imgActions[i].onReadyWid != -1) {
          abortedWids += (sizeof(abortedWids), c.imgActions[i].onReadyWid);
        }
      } else {
        kept += (sizeof(kept), c.imgActions[i]);
      }
      i = i + 1;
    }
    c.imgActions = kept;
    clients[cid] = c;

    i = 0;
    while (i < sizeof(abortedWids)) {
      WakeWorkerWithErr(abortedWids[i], ERR_ERESTART);
      i = i + 1;
    }
  }

  fun ImgStateEnqueueRefresh(cid: int, waiterWid: int): bool {
    var c: tClientState;
    var ws: seq[int];
    c = clients[cid];
    if (ImgStateIsClosed(c)) {
      return false;
    }
    if (waiterWid != -1) {
      ws += (0, waiterWid);
      BlockWorker(waiterWid, LW_IMG_ACTION, cid);
    }
    ImgStateAppend(cid, (
      action = IA_REFRESH,
      snapId = 0,
      refreshSeq = c.refreshSeq,
      onReadyWid = -1,
      waiters = ws
    ));
    c = clients[cid];
    if (!ImgStateIsTransition(c)) {
      ImgStateExecuteNext(cid, false);
    }
    return true;
  }

  fun ImgStateEnqueueSetSnap(cid: int, snapId: int, waiterWid: int): bool {
    var c: tClientState;
    var ws: seq[int];
    c = clients[cid];
    if (ImgStateIsClosed(c)) {
      return false;
    }
    if (waiterWid != -1) {
      ws += (0, waiterWid);
      BlockWorker(waiterWid, LW_IMG_ACTION, cid);
    }
    ImgStateAppend(cid, (
      action = IA_SET_SNAP,
      snapId = snapId,
      refreshSeq = 0,
      onReadyWid = -1,
      waiters = ws
    ));
    c = clients[cid];
    if (!ImgStateIsTransition(c)) {
      ImgStateExecuteNext(cid, false);
    }
    return true;
  }

  fun ImgStateEnqueueClose(cid: int, waiterWid: int): bool {
    var c: tClientState;
    var ws: seq[int];
    c = clients[cid];
    if (ImgStateIsClosed(c)) {
      return false;
    }
    if (waiterWid != -1) {
      ws += (0, waiterWid);
      BlockWorker(waiterWid, LW_IMG_ACTION, cid);
    }
    ImgStateAppend(cid, (
      action = IA_CLOSE,
      snapId = 0,
      refreshSeq = c.refreshSeq,
      onReadyWid = -1,
      waiters = ws
    ));
    c = clients[cid];
    if (!ImgStateIsTransition(c)) {
      ImgStateExecuteNext(cid, false);
    }
    return true;
  }

  // ---------------------------------------------------------------------------
  // ManagedLock / ExclusiveLock / ImageDispatch Worker Step Functions
  // ---------------------------------------------------------------------------

  // @ceph-anchor src/librbd/exclusive_lock/PreAcquireRequest.cc:send_prepare_lock
  // @ceph-anchor src/librbd/exclusive_lock/PreAcquireRequest.cc:handle_prepare_lock
  // @ceph-anchor src/librbd/managed_lock/AcquireRequest.cc:send_lock
  // @ceph-anchor src/librbd/managed_lock/BreakRequest.cc:handle_get_watchers
  // @ceph-anchor src/librbd/ExclusiveLock.cc:post_acquire_lock_handler
  // @ceph-anchor src/librbd/exclusive_lock/PostAcquireRequest.cc:send_open_journal
  // @ceph-anchor src/librbd/exclusive_lock/PostAcquireRequest.cc:apply
  // @ceph-anchor src/librbd/exclusive_lock/PostAcquireRequest.cc:revert
  // @ceph-anchor src/librbd/exclusive_lock/PostAcquireRequest.cc:~PostAcquireRequest
  // @ceph-anchor src/librbd/ManagedLock.cc:handle_post_acquire_lock
  // @ceph-anchor src/librbd/ManagedLock.cc:revert_to_unlock_state
  fun StepMlPreAcquire(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var lockerCid: int;
    var lockerCookie: int;
    var lc: tClientState;
    var alive: bool;
    var peerRet: tRbdErr;
    var syncSetSnap: bool;
    var nw: tWorkerState;
    var objId: int;
    var jrnId: int;
    var targetSnap: int;
    var blocked: bool;
    var wasClosed: bool;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      // ExclusiveLock::pre_acquire_lock_handler()
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      peerRet = c.mlPeerRetVal;
      c.mlPeerRetVal = ERR_OK;
      clients[cid] = c;
      UnlockMl(wid, cid);

      if (peerRet == ERR_EROFS) {
        w = workers[wid];
        w.errCode = ERR_EROFS;
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      c = clients[cid];
      if (cfg.fixStateQueueDeadlock && MlIsStateShutdown(c)) {
        w = workers[wid];
        w.errCode = ERR_ERESTART;
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // PreAcquireRequest::send_prepare_lock() + handle_prepare_lock()
      wasClosed = ImgStateIsClosed(c);
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      blocked = ImgStatePrepareLock(cid, wid);
      if (!blocked) {
        if (wasClosed) {
          // ImageState::prepare_lock() returned -ESHUTDOWN (ACTION_TYPE_CLOSE queued behind active Refresh/SetSnap or CLOSING)!
          // Upstream PreAcquireRequest.cc:59-64 ignores -ESHUTDOWN and proceeds into AcquireRequest -> PostAcquireRequest
          // concurrently with the active RefreshRequest!
          if (cfg.fixPreAcquireClose) {
            w = workers[wid];
            w.errCode = ERR_ERESTART;
            w.step = 4;
            workers[wid] = w;
          }
        } else if (cfg.fixStateQueueDeadlock) {
          w = workers[wid];
          w.errCode = ERR_ERESTART;
          w.step = 4;
          workers[wid] = w;
        }
        ContinueWorker(wid);
      }
      return;
    }

    if (w.step == 1) {
      // Returned from ImageState::prepare_lock -> AcquireRequest::send_lock()
      if (w.errCode == ERR_ERESTART) {
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      c = clients[cid];
      if (osdBlocklisted[cid]) {
        w.errCode = ERR_EBLOCKLISTED;
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      if (!osdLockHeld) {
        osdLockHeld = true;
        osdLockClient = cid;
        osdLockCookie = c.mlCookie;
        w.errCode = ERR_OK;
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      if (osdLockClient == cid && osdLockCookie == c.mlCookie) {
        w.errCode = ERR_OK;
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Locked by peer (or stale self cookie) -> BreakRequest::send_get_watchers()
      w.intArg = osdLockClient;
      w.intArg2 = osdLockCookie;
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // BreakRequest::handle_get_watchers() + send_blocklist() + send_break_lock()
      c = clients[cid];
      lockerCid = w.intArg;
      lockerCookie = w.intArg2;

      if (osdBlocklisted[cid]) {
        w.errCode = ERR_EBLOCKLISTED;
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      alive = (lockerCookie in osdWatchers) && (osdWatchers[lockerCookie] == lockerCid);
      if (alive) {
        // Lock owner is still alive
        w.errCode = ERR_EAGAIN;
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Verify locker hasn't already changed (BreakRequest::handle_get_locker)
      if (!osdLockHeld) {
        w.step = 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      if (osdLockClient != lockerCid || osdLockCookie != lockerCookie) {
        w.errCode = ERR_EAGAIN;
        w.step = 4;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Defect 6 check: healthy quiescent STATE_LOCKED owner with stale OSD cookie due to dropped reacquire_lock!
      if (lockerCid in clients) {
        lc = clients[lockerCid];
        if (!lc.imageCtxFreed && lc.hasExclusiveLock && lc.mlState == ML_LOCKED &&
            lc.watchState == WS_IDLE && lc.watchHandle != 0 &&
            sizeof(lc.mlActions) == 0 && !osdBlocklisted[lockerCid] &&
            osdLockCookie != lc.watchHandle) {
          announce eRbdSpecSplitBrain,
            "rewatch_drop: BreakRequest saw stale OSD lock cookie on healthy quiescent owner (false blocklist / split-brain)";
        }
      }

      if (c.mlBlocklistOnBreak) {
        if (lockerCid == cid) {
          // BreakRequest.cc:148 attempting to self-blocklist
          w.errCode = ERR_EINVAL;
          w.step = 4;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        osdBlocklisted[lockerCid] = true;
        // Remove blocklisted client's watches from OSD
        if (lockerCid in clients) {
          lc = clients[lockerCid];
          if (lc.watchHandle in osdWatchers) {
            osdWatchers -= (lc.watchHandle);
          }
        }
      }

      // Break OSD lock and retry send_lock() once
      osdLockHeld = false;
      osdLockClient = -1;
      osdLockCookie = 0;

      if (w.boolC) {
        w.errCode = ERR_EAGAIN;
        w.step = 4;
      } else {
        w.boolC = true;
        w.step = 1;
      }
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 4) {
      // ExclusiveLock::post_acquire_lock_handler(r)
      if (w.errCode == ERR_EROFS) {
        c = clients[cid];
        c.mlPostNextState = ML_UNLOCKED;
        clients[cid] = c;
        w.step = 12;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      if (w.errCode != ERR_OK) {
        c = clients[cid];
        c.mlPostNextState = ML_UNLOCKED;
        clients[cid] = c;

        if (!cfg.fixOwnerLockDeadlock) {
          // Upstream ExclusiveLock.cc:264-268: holds ManagedLock::m_lock across handle_prepare_lock_complete()!
          if (!TryLockMl(wid, cid)) { return; }
          syncSetSnap = ImgStateHandlePrepareLockComplete(cid, true);
          w = workers[wid];
          if (syncSetSnap) {
            w.step = 50; // Will synchronously run SetSnapRequest::send_block_writes() -> lock(owner_lock)!
          } else {
            w.step = 51;
          }
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }

        // Fixed: complete prepare_lock BEFORE taking ManagedLock::m_lock
        ImgStateHandlePrepareLockComplete(cid, false);
        w = workers[wid];
        w.step = 51;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Acquired OSD lock! Proceed to PostAcquireRequest
      c = clients[cid];
      c.mlPostNextState = ML_LOCKED;
      clients[cid] = c;
      w.intArg = 0;  // m_object_map
      w.intArg2 = 0; // m_journal
      w.step = 5;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 50) {
      // Upstream SetSnapRequest::send_block_writes() synchronously called under ManagedLock::m_lock!
      // @ceph-anchor src/librbd/image/SetSnapRequest.cc:send_block_writes
      if (!TryLockOwnerShared(wid, cid)) { return; }
      c = clients[cid];
      c.writesBlocked = true;
      targetSnap = 1;
      if (sizeof(c.imgActions) > 0) {
        targetSnap = c.imgActions[0].snapId;
      }
      clients[cid] = c;
      UnlockOwner(wid, cid);

      // Launch remainder of SetSnapRequest starting at send_shut_down_exclusive_lock (step 1)
      nw = DefaultWorker(WK_IMG_SET_SNAP, cid);
      nw.intArg = targetSnap;
      nw.step = 1;
      SpawnWorker(nw);

      w = workers[wid];
      w.step = 51;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 51) {
      // ExclusiveLock::post_acquire_lock_handler(r < 0) tail (ExclusiveLock.cc:271-290)
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (sizeof(c.mlActions) > 0 && c.mlActions[0].action == MLA_ACQUIRE_LOCK &&
          (w.errCode == ERR_EBUSY || w.errCode == ERR_EAGAIN) &&
          !(cfg.fixStateQueueDeadlock && MlIsStateShutdown(c))) {
        c.mlState = ML_WAITING_FOR_LOCK;
        clients[cid] = c;
        UnlockMl(wid, cid);

        nw = DefaultWorker(WK_NOTIFY_REQUEST_LOCK, cid);
        SpawnWorker(nw);
        FinishWorker(wid);
        return;
      }

      UnlockMl(wid, cid);
      w = workers[wid];
      if (w.errCode == ERR_EAGAIN) {
        w.errCode = ERR_OK;
      }
      w.step = 12;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 5) {
      // PostAcquireRequest::send_open_object_map()
      c = clients[cid];
      if (c.featObjMap) {
        objId = HeapAlloc("ObjectMap");
        w.intArg = objId;
      }
      w.step = 6;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 6) {
      // PostAcquireRequest::send_open_journal() step 1 (PostAcquireRequest.cc:108):
      // m_on_acquire->complete(0) sets STATE_POST_ACQUIRING (is_lock_owner() == true!) BEFORE apply()!
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      c.mlState = ML_POST_ACQUIRING;
      clients[cid] = c;
      UnlockMl(wid, cid);

      CheckSplitBrain(cid, "post_acquire");

      // Yield between m_on_acquire (STATE_POST_ACQUIRING) and apply() (image_lock unique)
      w = workers[wid];
      w.step = 61;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 61) {
      // PostAcquireRequest::send_open_journal() step 2 + apply() (PostAcquireRequest.cc:111-136, 331-343)
      if (!TryLockImageUnique(wid, cid)) { return; }
      c = clients[cid];
      jrnId = 0;
      if (c.featJournal) {
        jrnId = HeapAlloc("Journal");
      }
      w = workers[wid];
      w.intArg2 = jrnId;
      workers[wid] = w;

      // PostAcquireRequest.cc:334-338: ceph_assert(m_image_ctx.object_map == nullptr && m_image_ctx.journal == nullptr)
      if (c.objectMapPtr != 0 || c.journalPtr != 0) {
        if (c.reopenedByRefresh) {
          if (!cfg.fixPreReleaseEarlyUnlock) {
            announce eRbdSpecAbort,
              "pre_release_early_unlock: PostAcquireRequest::apply ceph_assert(object_map==nullptr && journal==nullptr) SIGABRT (reopened by RefreshRequest after ~PreReleaseRequest)";
          } else {
            announce eRbdSpecAbort,
              "pre_acquire_close_race: PostAcquireRequest::apply ceph_assert(object_map==nullptr && journal==nullptr) SIGABRT (reopened by concurrent RefreshRequest)";
          }
        } else {
          announce eRbdSpecAbort,
            "pre_release_crash: PostAcquireRequest::apply ceph_assert(object_map==nullptr && journal==nullptr) SIGABRT";
        }
      }

      c.objectMapPtr = w.intArg;
      c.journalPtr = jrnId;
      clients[cid] = c;
      UnlockImage(wid, cid);

      if (!cfg.fixPostAcquireRevert) {
        // Upstream PostAcquireRequest.cc:133, 342: unlocks ImageState BEFORE m_journal->open() finishes!
        ImgStateHandlePrepareLockComplete(cid, false);
      }

      // Yield while m_journal->open() is in flight (async RADOS journal open allows concurrent RefreshRequest!)
      w = workers[wid];
      w.step = 65;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 65) {
      w.step = 7;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 7) {
      // PostAcquireRequest::handle_open_journal() -> send_allocate_journal_tag() touches m_journal!
      w = workers[wid];
      if (w.intArg2 != 0 && (w.intArg2 in heapFreed) && heapFreed[w.intArg2]) {
        if (!cfg.fixPostAcquireRevert) {
          announce eRbdSpecUaf,
            "post_acquire_revert: PostAcquireRequest::handle_open_journal UAF on Journal freed by concurrent RefreshRequest";
        } else {
          announce eRbdSpecUaf,
            "pre_acquire_close_race: PostAcquireRequest::handle_open_journal UAF on Journal freed by concurrent RefreshRequest";
        }
      }
      c = clients[cid];
      if (c.failPostAcquireJournal) {
        c.failPostAcquireJournal = false;
        clients[cid] = c;
        w.errCode = ERR_EIO;
        w.step = 8; // revert()
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Journal open succeeded!
      if (cfg.fixPostAcquireRevert) {
        ImgStateHandlePrepareLockComplete(cid, false);
      }
      c = clients[cid];
      c.dispatchRequireLock = false;
      clients[cid] = c;

      nw = DefaultWorker(WK_NOTIFY_ACQUIRED, cid);
      SpawnWorker(nw);

      w = workers[wid];
      w.errCode = ERR_OK;
      w.step = 12;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 8) {
      // PostAcquireRequest::revert() (PostAcquireRequest.cc:346-359)
      if (!TryLockImageUnique(wid, cid)) { return; }
      c = clients[cid];
      w = workers[wid];

      if (!cfg.fixPostAcquireRevert) {
        // Upstream: unconditionally clears image_ctx pointers and puts local m_object_map/m_journal
        // (double-free if concurrent RefreshRequest already took and put them!)
        c.objectMapPtr = 0;
        c.journalPtr = 0;
        clients[cid] = c;
        UnlockImage(wid, cid);

        HeapPut(w.intArg, "post_acquire_revert");
        HeapPut(w.intArg2, "post_acquire_revert");
      } else {
        // Fixed: only release pointers still owned by image_ctx under image_lock, then release ImageState
        objId = 0;
        jrnId = 0;
        if (w.intArg != 0 && c.objectMapPtr == w.intArg) {
          c.objectMapPtr = 0;
          objId = w.intArg;
        }
        if (w.intArg2 != 0 && c.journalPtr == w.intArg2) {
          c.journalPtr = 0;
          jrnId = w.intArg2;
        }
        clients[cid] = c;
        UnlockImage(wid, cid);

        HeapPut(objId, "post_acquire_revert_fix");
        HeapPut(jrnId, "post_acquire_revert_fix");
        if (!cfg.fixPreReleaseEarlyUnlock) {
          // Upstream ~PostAcquireRequest() (PostAcquireRequest.cc:47,52-55,361-365):
          // calls handle_prepare_lock_complete() synchronously BEFORE async m_on_finish
          // (ManagedLock::handle_post_acquire_lock) transitions ML_POST_ACQUIRING -> ML_RELEASING!
          ImgStateHandlePrepareLockComplete(cid, false);
        }
      }

      w = workers[wid];
      w.step = 10;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 10) {
      // ManagedLock::handle_post_acquire_lock(r < 0 && m_post_next_state == STATE_LOCKED)
      // -> revert_to_unlock_state() (ManagedLock.cc:553-575)
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (cfg.fixPostAcquireRevert) {
        // Fixed: transition out of STATE_POST_ACQUIRING (is_lock_owner() becomes false) BEFORE OSD unlock!
        c.mlState = ML_RELEASING;
        c.mlRevertingPostAcquire = false;
      } else {
        // Upstream bug: stays in ML_POST_ACQUIRING (is_lock_owner()==true!) while unlocking OSD!
        c.mlRevertingPostAcquire = true;
      }
      w = workers[wid];
      w.intArg3 = c.mlCookie;
      clients[cid] = c;
      workers[wid] = w;
      UnlockMl(wid, cid);

      // Fixed Defect 14 (symmetric ~PostAcquireRequest() early unlock): complete ImageState::prepare_lock
      // ONLY AFTER ManagedLock has transitioned out of ML_POST_ACQUIRING (is_lock_owner() == false)!
      if (cfg.fixPostAcquireRevert && cfg.fixPreReleaseEarlyUnlock) {
        ImgStateHandlePrepareLockComplete(cid, false);
      }

      // OSD cls_lock::unlock executes immediately; async ReleaseRequest callback runs in step 11
      if (!osdBlocklisted[cid] && osdLockHeld && osdLockClient == cid && osdLockCookie == w.intArg3) {
        osdLockHeld = false;
        osdLockClient = -1;
        osdLockCookie = 0;
      }

      w = workers[wid];
      w.step = 11;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 11) {
      // Async ReleaseRequest completion callback in revert_to_unlock_state()
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      c.mlCookie = 0;
      c.mlRevertingPostAcquire = false;
      clients[cid] = c;
      MlCompleteActiveAction(cid, ML_UNLOCKED, w.errCode);
      UnlockMl(wid, cid);
      FinishWorker(wid);
      return;
    }

    if (w.step == 12) {
      // ManagedLock::handle_post_acquire_lock(r)
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (w.errCode != ERR_OK) {
        c.mlCookie = 0;
        clients[cid] = c;
        MlCompleteActiveAction(cid, ML_UNLOCKED, w.errCode);
      } else {
        MlCompleteActiveAction(cid, c.mlPostNextState, ERR_OK);
      }
      UnlockMl(wid, cid);
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:handle_no_op_reacquire_lock
  // @ceph-anchor src/librbd/ExclusiveLock.cc:post_reacquire_lock_handler
  // @ceph-anchor src/librbd/ImageWatcher.cc:notify_acquired_lock
  fun StepMlReacquireStart(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var nw: tWorkerState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!cfg.fixOwnerIdDeadlock) {
        // Upstream ManagedLock.cc:603-609: holds ManagedLock::m_lock across post_reacquire_lock_handler()!
        if (!TryLockMl(wid, cid)) { return; }
        w = workers[wid];
        w.step = 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      // fixOwnerIdDeadlock == true, fixCookieReuse == false: async post_reacquire without holding m_lock
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // Still holding m_lock! Calls notify_acquired_lock() -> lock(m_owner_client_id_lock) (AB-BA Defect 3!)
      if (!TryLockOci(wid, cid)) { return; }
      c = clients[cid];
      c.ownerClientId = cid;
      clients[cid] = c;
      UnlockOci(wid, cid);

      if (cfg.fixCookieReuse) {
        // If cookie reuse is fixed, still verify OSD ownership asynchronously after releasing m_lock
        UnlockMl(wid, cid);
        nw = DefaultWorker(WK_ML_REACQUIRE_RPC, cid);
        nw.intArg = w.intArg;
        nw.intArg2 = w.intArg2;
        SpawnWorker(nw);
        FinishWorker(wid);
        return;
      }

      // Skips OSD lock check -> handle_no_op_reacquire_lock()
      MlCompleteActiveAction(cid, ML_LOCKED, ERR_OK);
      UnlockMl(wid, cid);
      CheckSplitBrain(cid, "cookie_reuse_noop");
      FinishWorker(wid);
      return;
    }

    if (w.step == 2) {
      // Async notify_acquired_lock() (no m_lock held), then skips OSD check (Defect 7A!)
      if (!TryLockOci(wid, cid)) { return; }
      c = clients[cid];
      c.ownerClientId = cid;
      clients[cid] = c;
      UnlockOci(wid, cid);

      w = workers[wid];
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      if (!TryLockMl(wid, cid)) { return; }
      MlCompleteActiveAction(cid, ML_LOCKED, ERR_OK);
      UnlockMl(wid, cid);
      CheckSplitBrain(cid, "cookie_reuse_noop");
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/managed_lock/ReacquireRequest.cc:set_cookie
  // @ceph-anchor src/librbd/ManagedLock.cc:handle_reacquire_lock
  // @ceph-anchor src/cls/lock/cls_lock.cc:set_cookie
  fun StepMlReacquireRpc(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var oldCookie: int;
    var newCookie: int;
    var r: tRbdErr;

    w = workers[wid];
    cid = w.cid;
    oldCookie = w.intArg;
    newCookie = w.intArg2;

    if (w.step == 0) {
      // OSD cls_lock::set_cookie(oldCookie, newCookie)
      if (osdBlocklisted[cid]) {
        r = ERR_EBLOCKLISTED;
      } else if (!osdLockHeld || osdLockClient != cid || osdLockCookie != oldCookie) {
        r = ERR_EBUSY;
      } else if (oldCookie == newCookie) {
        if (!cfg.fixCookieReuse) {
          // Upstream cls_lock.cc:602-606: checks linfo.lockers.count(id) != 0 BEFORE erasing iter -> -EBUSY!
          r = ERR_EBUSY;
          announce eRbdSpecAbort,
            "cookie_reuse: cls_lock::set_cookie(C, C) returned spurious -EBUSY on reused LingerOp cookie";
        } else {
          // Fixed: caller already holds lock with oldCookie == newCookie -> verified!
          r = ERR_OK;
        }
      } else {
        osdLockCookie = newCookie;
        r = ERR_OK;
      }

      w.errCode = r;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // ExclusiveLock::post_reacquire_lock_handler(r)
      if (w.errCode == ERR_OK) {
        if (!TryLockOci(wid, cid)) { return; }
        c = clients[cid];
        c.ownerClientId = cid;
        clients[cid] = c;
        UnlockOci(wid, cid);
      }
      w = workers[wid];
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // ManagedLock::handle_reacquire_lock(r)
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (w.errCode != ERR_OK) {
        MlReleaseAcquireLock(cid);
      } else {
        c.mlCookie = newCookie;
        clients[cid] = c;
      }
      MlCompleteActiveAction(cid, ML_LOCKED, ERR_OK);
      UnlockMl(wid, cid);
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:send_cancel_op_requests
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:send_set_require_lock
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:handle_set_require_lock
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:send_prepare_lock
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:handle_prepare_lock
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:handle_process_plugin_release_lock
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:handle_invalidate_cache
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:send_close_journal
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:send_close_object_map
  // @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:~PreReleaseRequest
  // @ceph-anchor src/librbd/exclusive_lock/ImageDispatch.cc:set_require_lock
  // @ceph-anchor src/librbd/io/RefreshImageDispatch.cc:flush
  // @ceph-anchor src/librbd/ManagedLock.cc:handle_release_lock
  // @ceph-anchor src/librbd/ManagedLock.cc:handle_shutdown_pre_release
  // @ceph-anchor src/librbd/ExclusiveLock.cc:shutdown_handler
  // @ceph-anchor src/librbd/ExclusiveLock.cc:post_release_lock_handler
  // @ceph-anchor src/librbd/io/Dispatcher.h:shut_down_dispatch
  fun StepMlRelease(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var shuttingDown: bool;
    var fromUnlocked: bool;
    var blocked: bool;
    var wasClosed: bool;
    var jrnId: int;
    var objId: int;
    var cookie: int;
    var nw: tWorkerState;
    var dispWaiters: seq[int];
    var i: int;

    w = workers[wid];
    cid = w.cid;
    shuttingDown = w.boolA;
    fromUnlocked = w.boolB;

    if (w.step == 0) {
      if (shuttingDown && fromUnlocked) {
        // ExclusiveLock::shutdown_handler() -> straight to step 6
        w.step = 6;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // PreReleaseRequest::send_cancel_op_requests() -> ImageCtx::cancel_async_requests()
      // (PreReleaseRequest.cc:67-75, ImageCtx.cc:783-799)
      c = clients[cid];
      if (c.asyncRequestsCount > 0) {
        if (cfg.fixFeatPrepDeadlock) {
          // Fixed: cancel queued ImageState::IA_LOCK from DisableFeatures/EnableFeatures on cancel_async_requests()
          ImgStateAbortPendingLocks(cid);
        }
        c = clients[cid];
        if (c.asyncRequestsCount > 0) {
          c.asyncRequestsWaiters += (sizeof(c.asyncRequestsWaiters), wid);
          clients[cid] = c;
          BlockWorker(wid, LW_ASYNC_REQS, cid);
          return;
        }
      }

      // PreReleaseRequest::send_set_require_lock() + handle_set_require_lock()
      c = clients[cid];
      if (c.featExcl) {
        c.dispatchRequireLock = true;
        clients[cid] = c;

        // Upstream ImageDispatch.cc:71-73 + RefreshImageDispatch.cc:134-142:
        // When !shuttingDown, sends FLUSH_SOURCE_EXCLUSIVE_LOCK (not SKIP_REFRESH)!
        if (!shuttingDown && !cfg.fixStateQueueDeadlock &&
            (c.refreshSeq != c.lastRefresh || ImgStateHasPendingRefresh(c))) {
          w.step = 1;
          workers[wid] = w;
          blocked = ImgStateEnqueueRefresh(cid, wid);
          if (!blocked) {
            // ImageState::refresh() returned -ESHUTDOWN; handle_set_require_lock() ignores it!
            ContinueWorker(wid);
          }
          return;
        }
      }

      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // PreReleaseRequest::send_wait_for_ops() -> wait for ExclusiveLock::m_async_op_tracker
      c = clients[cid];
      if (c.mlAsyncOps > 0) {
        ContinueWorker(wid);
        return;
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // PreReleaseRequest::send_prepare_lock() + handle_prepare_lock(int r) (PreReleaseRequest.cc:147-168)
      if (!shuttingDown) {
        c = clients[cid];
        wasClosed = ImgStateIsClosed(c);
        w.step = 25;
        w.boolC = false; // tracks whether ImageState actually entered IS_PREPARING_LOCK
        workers[wid] = w;
        blocked = ImgStatePrepareLock(cid, wid);
        if (!blocked) {
          if (wasClosed) {
            // #81663 Assertion 1: ImageState::prepare_lock() returned -ESHUTDOWN while RefreshRequest is active
            // ahead of queued CloseRequest! Upstream PreReleaseRequest.cc:163-168 IGNORES r == -ESHUTDOWN!
            if (cfg.fixRefreshReopen) {
              // Fixed: abort non-shutdown PreReleaseRequest with -ERESTART (NOT -ESHUTDOWN == -EBLOCKLISTED!)
              // so ManagedLock stays STATE_LOCKED with journal/object_map intact until CloseRequest::shut_down()!
              c = clients[cid];
              c.dispatchRequireLock = false;
              c.mlReleasingPreFailed = true;
              clients[cid] = c;
              w = workers[wid];
              w.errCode = ERR_ERESTART;
              w.step = 5;
              workers[wid] = w;
              ContinueWorker(wid);
              return;
            }
          } else if (cfg.fixRefreshReopen && cfg.fixStateQueueDeadlock) {
            // Shutting down exclusive lock: abort non-shutdown release cleanly with -ERESTART so ACTION_SHUT_DOWN runs
            c = clients[cid];
            c.dispatchRequireLock = false;
            c.mlReleasingPreFailed = true;
            clients[cid] = c;
            w = workers[wid];
            w.errCode = ERR_ERESTART;
            w.step = 5;
            workers[wid] = w;
            ContinueWorker(wid);
            return;
          }
          w = workers[wid];
          w.step = 3;
          workers[wid] = w;
          ContinueWorker(wid);
        }
        return;
      }
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 25) {
      // Returned from queued ImageState::prepare_lock()
      if (w.errCode != ERR_OK) {
        w.boolC = false;
        if (cfg.fixRefreshReopen) {
          c = clients[cid];
          c.dispatchRequireLock = false;
          c.mlReleasingPreFailed = true;
          clients[cid] = c;
          w.errCode = ERR_ERESTART;
          w.step = 5;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        w.errCode = ERR_OK;
      } else {
        w.boolC = true;
      }
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      // PreReleaseRequest::handle_process_plugin_release_lock() & handle_invalidate_cache()
      c = clients[cid];
      w.errCode = ERR_OK;
      if (c.failPreReleasePlugin) {
        c.failPreReleasePlugin = false;
        w.errCode = c.failPreReleasePluginErr;
        clients[cid] = c;
      } else if (c.failPreReleaseCacheInv) {
        c.failPreReleaseCacheInv = false;
        w.errCode = ERR_EIO;
        clients[cid] = c;
      }

      if (w.errCode != ERR_OK) {
        if (!cfg.fixPreReleaseCrash) {
          // Upstream PreReleaseRequest.cc:187-194, 215-222: skips close_journal & close_object_map!
          c = clients[cid];
          c.dispatchRequireLock = false;
          c.mlReleasingPreFailed = true;
          clients[cid] = c;
          w.step = 5;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }

        // Fixed: if shuttingDown OR error will cause STATE_UNLOCKED (-EBLOCKLISTED/-ENOENT),
        // MUST still close journal and object_map!
        if (shuttingDown || w.errCode == ERR_EBLOCKLISTED || w.errCode == ERR_ENOENT) {
          w.step = 4;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        // Non-shutdown recoverable error (-EIO): stays STATE_LOCKED with journal/object_map intact
        c = clients[cid];
        c.dispatchRequireLock = false;
        c.mlReleasingPreFailed = true;
        clients[cid] = c;
        w.step = 5;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      w.step = 4;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 4) {
      // PreReleaseRequest::send_close_journal() (PreReleaseRequest.cc:278-296)
      // Swaps m_image_ctx.journal = nullptr while ManagedLock::m_state is STILL ML_PRE_RELEASING (is_lock_owner()==true)!
      if (!TryLockImageUnique(wid, cid)) { return; }
      c = clients[cid];
      jrnId = c.journalPtr;
      c.journalPtr = 0;
      clients[cid] = c;
      UnlockImage(wid, cid);

      w = workers[wid];
      w.intArg2 = jrnId;
      w.step = 41;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 41) {
      // PreReleaseRequest::handle_close_journal() + send_close_object_map() (PreReleaseRequest.cc:299-333)
      // Swaps m_image_ctx.object_map = nullptr while ManagedLock::m_state is STILL ML_PRE_RELEASING (is_lock_owner()==true)!
      HeapPut(w.intArg2, "pre_release_close_journal");
      w = workers[wid];
      w.intArg2 = 0;
      workers[wid] = w;

      if (!TryLockImageUnique(wid, cid)) { return; }
      c = clients[cid];
      objId = c.objectMapPtr;
      c.objectMapPtr = 0;
      c.reopenedByRefresh = false;
      clients[cid] = c;
      UnlockImage(wid, cid);

      w = workers[wid];
      w.intArg = objId;
      w.step = 42;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 42) {
      // PreReleaseRequest::handle_close_object_map() + ~PreReleaseRequest() + async m_on_finish
      // (PreReleaseRequest.cc:51, 55-59, 336-360)
      HeapPut(w.intArg, "pre_release_close_object_map");
      w = workers[wid];
      w.intArg = 0;
      workers[wid] = w;

      // Upstream Defect 14 (PreReleaseRequest.cc:51,55-59,357-360):
      // ~PreReleaseRequest() calls handle_prepare_lock_complete() SYNCHRONOUSLY on `delete this`,
      // BEFORE async m_on_finish (ManagedLock::handle_pre_release_lock) runs on op_work_queue to
      // transition STATE_PRE_RELEASING -> STATE_RELEASING (so is_lock_owner() is still true)!
      if (!cfg.fixPreReleaseEarlyUnlock && !shuttingDown && (w.boolC || !cfg.fixRefreshReopen)) {
        w.boolC = false;
        workers[wid] = w;
        ImgStateHandlePrepareLockComplete(cid, false);
      }

      w = workers[wid];
      w.step = 5;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 5) {
      // handle_pre_release_lock / handle_shutdown_pre_release + ReleaseRequest
      c = clients[cid];
      if (!cfg.fixPreReleaseEarlyUnlock && !shuttingDown && c.mlReleasingPreFailed &&
          (w.boolC || !cfg.fixRefreshReopen)) {
        w.boolC = false;
        workers[wid] = w;
        ImgStateHandlePrepareLockComplete(cid, false);
      }

      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      cookie = c.mlCookie;
      if (!shuttingDown) {
        c.mlState = ML_RELEASING;
      } else {
        c.mlState = ML_SHUTTING_DOWN;
      }
      clients[cid] = c;
      UnlockMl(wid, cid);

      // Fixed Defect 14: complete ImageState::prepare_lock ONLY AFTER ManagedLock has left
      // STATE_PRE_RELEASING (so is_lock_owner() == false) and AFTER unlocking m_lock!
      w = workers[wid];
      if (cfg.fixPreReleaseEarlyUnlock && !shuttingDown && w.boolC) {
        w.boolC = false;
        workers[wid] = w;
        ImgStateHandlePrepareLockComplete(cid, false);
      }

      // Upstream ManagedLock.cc:707 vs 801: non-shutdown skips ReleaseRequest on error (even -EBLOCKLISTED/-ENOENT,
      // which orphans the OSD lock behind a live watch -> peer livelock!); fixed path unlocks whenever transitioning to UNLOCKED!
      if (shuttingDown || w.errCode == ERR_OK ||
          (cfg.fixPreReleaseCrash && (w.errCode == ERR_EBLOCKLISTED || w.errCode == ERR_ENOENT))) {
        if (!osdBlocklisted[cid] && osdLockHeld && osdLockClient == cid && osdLockCookie == cookie) {
          osdLockHeld = false;
          osdLockClient = -1;
          osdLockCookie = 0;
        }
      }

      w = workers[wid];
      w.step = 6;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 6) {
      if (!shuttingDown) {
        // ManagedLock::handle_release_lock() & post_release_lock_handler(false)
        if (!TryLockMl(wid, cid)) { return; }
        c = clients[cid];
        if (w.errCode == ERR_OK || w.errCode == ERR_EBLOCKLISTED || w.errCode == ERR_ENOENT) {
          c.mlCookie = 0;
          c.mlPostNextState = ML_UNLOCKED;
        } else {
          c.mlPostNextState = ML_LOCKED;
        }
        clients[cid] = c;
        UnlockMl(wid, cid);

        if (w.errCode == ERR_OK) {
          nw = DefaultWorker(WK_NOTIFY_RELEASED, cid);
          SpawnWorker(nw);
        }

        w = workers[wid];
        w.step = 8;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Shutdown path: ExclusiveLock::shutdown_handler / post_release_lock_handler(true)
      if (!TryLockOwnerUnique(wid, cid)) { return; }
      c = clients[cid];
      c.hasExclusiveLock = false;
      clients[cid] = c;
      UnlockOwner(wid, cid);

      w = workers[wid];
      w.step = 7;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 7) {
      // io::Dispatcher::shut_down_dispatch() (Dispatcher.h:222-241)
      c = clients[cid];
      if (c.dispatchInflightCalls > 0 || (cfg.fixDispatchUaf && c.dispatchAsyncOps > 0)) {
        c.dispatchShutDownWaiters += (sizeof(c.dispatchShutDownWaiters), wid);
        clients[cid] = c;
        BlockWorker(wid, LW_DISPATCH_OPS, cid);
        return;
      }

      // ImageDispatch::shut_down() releases waiting IOs, then Dispatcher deletes dispatch!
      dispWaiters = c.dispatchOnDispatches;
      c.dispatchOnDispatches = default(seq[int]);
      c.dispatchAllocated = false;
      c.dispatchFreed = true;
      clients[cid] = c;

      i = 0;
      while (i < sizeof(dispWaiters)) {
        WakeWorkerWithErr(dispWaiters[i], ERR_OK);
        i = i + 1;
      }

      if (!fromUnlocked) {
        nw = DefaultWorker(WK_NOTIFY_RELEASED, cid);
        SpawnWorker(nw);
      }

      w = workers[wid];
      w.step = 8;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 8) {
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (shuttingDown) {
        c.mlCookie = 0;
        clients[cid] = c;
        MlCompleteActiveAction(cid, ML_SHUTDOWN, w.errCode);
      } else {
        MlCompleteActiveAction(cid, c.mlPostNextState, w.errCode);
      }
      UnlockMl(wid, cid);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // Lock Peer Notification & RequestLockPayload Handlers
  // ---------------------------------------------------------------------------

  // @ceph-anchor src/librbd/ImageWatcher.cc:handle_payload
  // @ceph-anchor src/librbd/exclusive_lock/AutomaticPolicy.cc:lock_requested
  fun StepNotifyRequestLock(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var peer: int;
    var pc: tClientState;
    var c: tClientState;
    var nw: tWorkerState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (cfg.numClients < 2) {
        // Single-client: no lock owner responds -> -ETIMEDOUT -> wake handle_peer_notification(0)
        w.errCode = ERR_ETIMEDOUT;
        w.step = 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      peer = 1 - cid;
      pc = clients[peer];
      if (pc.imageCtxFreed || pc.watcherFreed || pc.watchBlocked || !pc.hasExclusiveLock) {
        w.errCode = ERR_ETIMEDOUT;
        w.step = 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Send RequestLockPayload to peer and wait for ResponseMessage
      w.step = 1;
      workers[wid] = w;
      BlockWorker(wid, LW_CHILD, peer);

      nw = DefaultWorker(WK_HANDLE_REQUEST_LOCK, peer);
      nw.callerWid = wid;
      nw.peerCid = cid;
      SpawnWorker(nw);
      return;
    }

    if (w.step == 1) {
      // ImageWatcher::handle_request_lock(r) (ImageWatcher.cc:624-655)
      c = clients[cid];
      if (c.imageCtxFreed || !c.hasExclusiveLock) {
        FinishWorker(wid);
        return;
      }

      if (w.errCode == ERR_ETIMEDOUT || w.errCode == ERR_EROFS) {
        if (!TryLockMl(wid, cid)) { return; }
        c = clients[cid];
        if (c.mlState == ML_WAITING_FOR_LOCK) {
          if (w.errCode == ERR_EROFS) {
            c.mlPeerRetVal = ERR_EROFS;
          } else {
            c.mlPeerRetVal = ERR_OK;
          }
          clients[cid] = c;
          MlExecuteNextAction(cid);
        }
        UnlockMl(wid, cid);
        FinishWorker(wid);
        return;
      }

      // Peer acked 0 (promised to release); wait for ReleasedLockPayload or retry timer if still waiting
      if (w.intArg < 2) {
        c = clients[cid];
        if (c.mlState == ML_WAITING_FOR_LOCK) {
          w.intArg = w.intArg + 1;
          w.step = 0;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
      }
      FinishWorker(wid);
      return;
    }
  }

  fun StepHandleRequestLock(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var ownerValid: bool;
    var accept: bool;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      // ImageWatcher::handle_payload(RequestLockPayload) (ImageWatcher.cc:1049-1078)
      if (!TryLockOwnerShared(wid, cid)) { return; }
      c = clients[cid];
      if (!c.hasExclusiveLock || !MlIsLockOwner(c)) {
        UnlockOwner(wid, cid);
        if (w.callerWid != -1) {
          WakeWorkerWithErr(w.callerWid, ERR_ETIMEDOUT);
        }
        FinishWorker(wid);
        return;
      }
      accept = (!MlIsStateShutdown(c) && c.mlState == ML_LOCKED);
      if (!accept) {
        UnlockOwner(wid, cid);
        if (w.callerWid != -1) {
          WakeWorkerWithErr(w.callerWid, ERR_ETIMEDOUT);
        }
        FinishWorker(wid);
        return;
      }

      // Lock m_owner_client_id_lock (ImageWatcher.cc:1065)
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (!TryLockOci(wid, cid)) { return; }
      c = clients[cid];
      ownerValid = (c.ownerClientId != -1);

      if (!ownerValid) {
        UnlockOci(wid, cid);
        UnlockOwner(wid, cid);
        if (w.callerWid != -1) {
          WakeWorkerWithErr(w.callerWid, ERR_ETIMEDOUT);
        }
        FinishWorker(wid);
        return;
      }

      if (!c.mlPolicyAuto) {
        // StandardPolicy::lock_requested() returns -EROFS
        UnlockOci(wid, cid);
        UnlockOwner(wid, cid);
        if (w.callerWid != -1) {
          WakeWorkerWithErr(w.callerWid, ERR_EROFS);
        }
        FinishWorker(wid);
        return;
      }

      if (cfg.fixOwnerIdDeadlock) {
        // Fixed: release m_owner_client_id_lock BEFORE calling AutomaticPolicy::lock_requested() -> release_lock()
        UnlockOci(wid, cid);
      }

      // Yield BEFORE locking ManagedLock::m_lock so PChecker can interleave AB-BA deadlock!
      w = workers[wid];
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // AutomaticPolicy::lock_requested() -> exclusive_lock->release_lock(nullptr) -> lock(m_lock)!
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (!MlIsStateShutdown(c) && (c.mlState != ML_UNLOCKED || sizeof(c.mlActions) > 0)) {
        MlExecuteAction(cid, MLA_RELEASE_LOCK, -1);
      }
      UnlockMl(wid, cid);
      w = workers[wid];
      if (w.heldOci) {
        UnlockOci(wid, cid);
      }
      UnlockOwner(wid, cid);

      if (w.callerWid != -1) {
        WakeWorkerWithErr(w.callerWid, ERR_OK);
      }
      FinishWorker(wid);
      return;
    }
  }

  fun StepNotifyAcquired(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var peer: int;
    var pc: tClientState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockOci(wid, cid)) { return; }
      c = clients[cid];
      c.ownerClientId = cid;
      clients[cid] = c;
      UnlockOci(wid, cid);

      if (cfg.numClients >= 2) {
        peer = 1 - cid;
        pc = clients[peer];
        if (!pc.imageCtxFreed && !pc.watcherFreed) {
          w = workers[wid];
          w.peerCid = peer;
          w.step = 1;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
      }
      FinishWorker(wid);
      return;
    }

    if (w.step == 1) {
      peer = w.peerCid;
      if (!TryLockOci(wid, peer)) { return; }
      pc = clients[peer];
      pc.ownerClientId = cid;
      clients[peer] = pc;
      UnlockOci(wid, peer);
      FinishWorker(wid);
      return;
    }
  }

  fun StepNotifyReleased(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var peer: int;
    var pc: tClientState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockOci(wid, cid)) { return; }
      c = clients[cid];
      c.ownerClientId = -1;
      clients[cid] = c;
      UnlockOci(wid, cid);

      if (cfg.numClients >= 2) {
        peer = 1 - cid;
        pc = clients[peer];
        if (!pc.imageCtxFreed && !pc.watcherFreed && pc.hasExclusiveLock) {
          w = workers[wid];
          w.peerCid = peer;
          w.step = 1;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
      }
      FinishWorker(wid);
      return;
    }

    if (w.step == 1) {
      // Peer ImageWatcher::handle_payload(ReleasedLockPayload) -> wake WAITING_FOR_LOCK!
      peer = w.peerCid;
      if (!TryLockMl(wid, peer)) { return; }
      pc = clients[peer];
      if (pc.hasExclusiveLock && pc.mlState == ML_WAITING_FOR_LOCK) {
        pc.mlPeerRetVal = ERR_OK;
        clients[peer] = pc;
        MlExecuteNextAction(peer);
      }
      UnlockMl(wid, peer);
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // exclusive_lock::ImageDispatch IO Write & Acquire Callback (Defect 5)
  // ---------------------------------------------------------------------------

  fun SeqContains(s: seq[int], v: int): bool {
    var i: int;
    i = 0;
    while (i < sizeof(s)) {
      if (s[i] == v) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  // @ceph-anchor src/librbd/exclusive_lock/ImageDispatch.cc:needs_exclusive_lock
  fun StepIoWrite(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var cb: tWorkerState;
    var needAcquire: bool;
    var dgen: int;
    var stillQueued: bool;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockOwnerShared(wid, cid)) { return; }
      c = clients[cid];
      if (c.imageCtxFreed || !c.hasExclusiveLock || !c.dispatchAllocated || !c.dispatchRequireLock) {
        UnlockOwner(wid, cid);
        FinishWorker(wid);
        return;
      }

      // Dispatcher::dispatch_meta.async_op_tracker.start_op() (only covers synchronous needs_exclusive_lock!)
      c.dispatchInflightCalls = c.dispatchInflightCalls + 1;
      needAcquire = (sizeof(c.dispatchOnDispatches) == 0);
      c.dispatchOnDispatches += (sizeof(c.dispatchOnDispatches), wid);
      dgen = c.dispatchGen;
      if (needAcquire && cfg.fixDispatchUaf) {
        c.dispatchAsyncOps = c.dispatchAsyncOps + 1;
      }
      clients[cid] = c;

      if (needAcquire) {
        w = workers[wid];
        w.intArg = dgen;
        w.step = 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Another IO already triggered acquire_lock; exit needs_exclusive_lock and wait for wakeup
      c = clients[cid];
      c.dispatchInflightCalls = c.dispatchInflightCalls - 1;
      stillQueued = SeqContains(c.dispatchOnDispatches, wid);
      clients[cid] = c;
      WakeDispatchShutDownWaiters(cid);
      UnlockOwner(wid, cid);

      if (!stillQueued) {
        FinishWorker(wid);
        return;
      }

      w = workers[wid];
      w.step = 2;
      workers[wid] = w;
      BlockWorker(wid, LW_CHILD, cid);
      return;
    }

    if (w.step == 1) {
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      dgen = w.intArg;
      if (MlIsStateShutdown(c)) {
        cb = DefaultWorker(WK_DISPATCH_ACQUIRE_CB, cid);
        cb.intArg = dgen;
        cb.errCode = ERR_ERESTART;
        SpawnWorker(cb);
      } else if (c.mlState == ML_LOCKED && sizeof(c.mlActions) == 0) {
        cb = DefaultWorker(WK_DISPATCH_ACQUIRE_CB, cid);
        cb.intArg = dgen;
        cb.errCode = ERR_OK;
        SpawnWorker(cb);
      } else {
        MlExecuteActionWithDispatchCb(cid, MLA_ACQUIRE_LOCK, dgen);
      }
      UnlockMl(wid, cid);

      // Exit needs_exclusive_lock -> Dispatcher finishes dispatch_meta.async_op_tracker!
      c = clients[cid];
      c.dispatchInflightCalls = c.dispatchInflightCalls - 1;
      stillQueued = SeqContains(c.dispatchOnDispatches, wid);
      clients[cid] = c;
      WakeDispatchShutDownWaiters(cid);
      UnlockOwner(wid, cid);

      if (!stillQueued) {
        FinishWorker(wid);
        return;
      }

      w = workers[wid];
      w.step = 2;
      workers[wid] = w;
      BlockWorker(wid, LW_CHILD, cid);
      return;
    }

    if (w.step == 2) {
      // Woken by handle_acquire_lock or ImageDispatch::shut_down -> IO completes
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/exclusive_lock/ImageDispatch.cc:handle_acquire_lock
  fun StepDispatchAcquireCb(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var dispWaiters: seq[int];
    var i: int;

    w = workers[wid];
    cid = w.cid;
    c = clients[cid];

    // Upstream UAF check: Dispatcher::shut_down_dispatch already deleted exclusive_lock::ImageDispatch!
    if (c.dispatchFreed || c.dispatchGen != w.intArg) {
      announce eRbdSpecUaf,
        "dispatch_uaf: exclusive_lock::ImageDispatch::handle_acquire_lock UAF after shut_down_dispatch deleted dispatch";
      FinishWorker(wid);
      return;
    }

    // Upstream ImageDispatch.cc:293: ceph_assert(!m_on_dispatches.empty())
    if (sizeof(c.dispatchOnDispatches) == 0 && !cfg.fixDispatchUaf) {
      announce eRbdSpecAbort,
        "dispatch_uaf: ceph_assert(!m_on_dispatches.empty()) failed in ImageDispatch::handle_acquire_lock";
    }

    dispWaiters = c.dispatchOnDispatches;
    c.dispatchOnDispatches = default(seq[int]);
    if (cfg.fixDispatchUaf && c.dispatchAsyncOps > 0) {
      c.dispatchAsyncOps = c.dispatchAsyncOps - 1;
    }
    clients[cid] = c;

    i = 0;
    while (i < sizeof(dispWaiters)) {
      WakeWorkerWithErr(dispWaiters[i], w.errCode);
      i = i + 1;
    }

    WakeDispatchShutDownWaiters(cid);
    FinishWorker(wid);
  }

  // ---------------------------------------------------------------------------
  // Helper Workers for Lock-Order Stress & Coalescing Verification
  // ---------------------------------------------------------------------------

  // Standard Ceph lock order: owner_lock (shared) -> ManagedLock::m_lock (ExclusiveLock::start_op)
  fun StepOwnerStartOp(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockOwnerShared(wid, cid)) { return; }
      // Yield while holding owner_lock (shared) before acquiring ManagedLock::m_lock
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      c = clients[cid];
      if (c.hasExclusiveLock) {
        if (!TryLockMl(wid, cid)) { return; }
        UnlockMl(wid, cid);
      }
      UnlockOwner(wid, cid);
      FinishWorker(wid);
      return;
    }
  }

  // Writer requesting owner_lock (unique) (e.g., set_exclusive_lock_policy / RefreshRequest::apply)
  fun StepOwnerUniqueWriter(wid: int) {
    var w: tWorkerState;
    var cid: int;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockOwnerUnique(wid, cid)) { return; }
      UnlockOwner(wid, cid);
      FinishWorker(wid);
      return;
    }
  }

  // Enqueues [ACQUIRE, RELEASE] then ACQUIRE while first ACQUIRE is active (Defect 12B)
  fun StepCoalesceSeq(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (!c.hasExclusiveLock || MlIsStateShutdown(c)) {
        UnlockMl(wid, cid);
        FinishWorker(wid);
        return;
      }
      MlExecuteAction(cid, MLA_ACQUIRE_LOCK, -1);
      MlExecuteAction(cid, MLA_RELEASE_LOCK, -1);
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      BlockWorker(wid, LW_ML_ACTION, cid);
      MlExecuteAction(cid, MLA_ACQUIRE_LOCK, wid);
      UnlockMl(wid, cid);
      return;
    }

    if (w.step == 1) {
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // Watcher / ImageWatcher / RewatchRequest / UnregisterWatch Workers (Defects 6, 7, 8, 12)
  // ---------------------------------------------------------------------------

  // @ceph-anchor src/librbd/Watcher.cc:handle_error
  fun StepWatchError(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var errHandle: int;
    var nw: tWorkerState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      c = clients[cid];
      // Defect 8A: objecter->finish_strand callback fires after CloseRequest deleted ImageWatcher!
      if (c.watcherFreed) {
        c.finishStrandPending = c.finishStrandPending - 1;
        clients[cid] = c;
        WakeFinishStrandFlushers(cid);
        announce eRbdSpecUaf,
          "unwatch_uaf: Watcher::unregister_watch skipped aio_watch_flush causing finish_strand UAF";
        FinishWorker(wid);
        return;
      }

      // If handle argument is 0, bind to current active watch handle at error time
      errHandle = w.intArg;
      if (errHandle == 0) {
        errHandle = c.watchHandle;
        w.intArg = errHandle;
        workers[wid] = w;
      }

      if (errHandle == 0) {
        // No watch registered
        c.finishStrandPending = c.finishStrandPending - 1;
        clients[cid] = c;
        WakeFinishStrandFlushers(cid);
        FinishWorker(wid);
        return;
      }

      // Remove dead watch from OSD watcher table if still matching
      if ((errHandle in osdWatchers) && osdWatchers[errHandle] == cid && !w.boolB) {
        osdWatchers -= (errHandle);
      }

      // ImageWatcher::handle_error() clears m_owner_client_id (unless fixed & stale handle)
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      c = clients[cid];
      if (c.watcherFreed) {
        c.finishStrandPending = c.finishStrandPending - 1;
        clients[cid] = c;
        WakeFinishStrandFlushers(cid);
        announce eRbdSpecUaf,
          "unwatch_uaf: Watcher::unregister_watch skipped aio_watch_flush causing finish_strand UAF";
        FinishWorker(wid);
        return;
      }

      if (!TryLockWatchUnique(wid, cid)) { return; }
      c = clients[cid];
      errHandle = w.intArg;

      // Defect 8B: Watcher::handle_error(handle, err) missing handle == m_watch_handle check!
      if (c.watchHandle != 0 && errHandle != c.watchHandle) {
        if (!cfg.fixUnwatchUaf) {
          c.watchError = true;
          if (w.errCode == ERR_EBLOCKLISTED) {
            c.watchBlocklisted = true;
          }
          clients[cid] = c;
          UnlockWatch(wid, cid);

          c = clients[cid];
          c.finishStrandPending = c.finishStrandPending - 1;
          clients[cid] = c;
          WakeFinishStrandFlushers(cid);
          announce eRbdSpecContract,
            "unwatch_uaf: stale Watcher::handle_error ignored handle mismatch and corrupted active watch";
          FinishWorker(wid);
          return;
        }
        // Fixed: ignore stale watch error for old handle
        UnlockWatch(wid, cid);
        c = clients[cid];
        c.finishStrandPending = c.finishStrandPending - 1;
        clients[cid] = c;
        WakeFinishStrandFlushers(cid);
        FinishWorker(wid);
        return;
      }

      // Valid watch error on current handle (or while registering/rewatching)
      c.watchError = true;
      if (c.watchState == WS_IDLE && c.watchHandle != 0) {
        c.watchState = WS_REWATCHING;
        if (w.errCode == ERR_EBLOCKLISTED) {
          c.watchBlocklisted = true;
        }
        clients[cid] = c;
        UnlockWatch(wid, cid);

        c = clients[cid];
        c.finishStrandPending = c.finishStrandPending - 1;
        clients[cid] = c;
        WakeFinishStrandFlushers(cid);

        // Clear m_owner_client_id (ImageWatcher.cc:1510-1512) BEFORE launching RewatchRequest
        w = workers[wid];
        w.step = 2;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      clients[cid] = c;
      UnlockWatch(wid, cid);
      c = clients[cid];
      c.finishStrandPending = c.finishStrandPending - 1;
      clients[cid] = c;
      WakeFinishStrandFlushers(cid);
      FinishWorker(wid);
      return;
    }

    if (w.step == 2) {
      c = clients[cid];
      if (c.watcherFreed) {
        FinishWorker(wid);
        return;
      }
      if (!TryLockOci(wid, cid)) { return; }
      c = clients[cid];
      if (!c.watcherFreed) {
        c.ownerClientId = -1;
        clients[cid] = c;
      }
      UnlockOci(wid, cid);

      // Now launch RewatchRequest (after clearing ownerClientId, matching ImageWatcher.cc:1510-1514)
      w = workers[wid];
      nw = DefaultWorker(WK_REWATCH, cid);
      nw.boolA = w.boolA; // spawnLaggingFinishStrand after unwatch
      nw.boolB = w.boolC; // spawnStaleHandleErr after rewatch
      SpawnWorker(nw);
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/watcher/RewatchRequest.cc:unwatch
  // @ceph-anchor src/librbd/watcher/RewatchRequest.cc:rewatch
  // @ceph-anchor src/librbd/Watcher.cc:handle_rewatch
  // @ceph-anchor src/librbd/ImageWatcher.cc:handle_rewatch_complete
  fun StepRewatch(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var oldH: int;
    var newH: int;
    var uw: int;
    var r: tRbdErr;
    var freedSeq: seq[int];
    var lag: tWorkerState;
    var reuseIt: bool;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      // Watcher::rewatch() + RewatchRequest::unwatch()
      if (!TryLockWatchUnique(wid, cid)) { return; }
      c = clients[cid];
      if (c.watchUnregisterWid != -1) {
        c.watchState = WS_IDLE;
        uw = c.watchUnregisterWid;
        c.watchUnregisterWid = -1;
        clients[cid] = c;
        UnlockWatch(wid, cid);
        WakeWorker(uw);
        FinishWorker(wid);
        return;
      }

      c.watchError = false;
      oldH = c.watchHandle;
      c.watchHandle = 0;
      clients[cid] = c;
      UnlockWatch(wid, cid);

      if (oldH != 0) {
        if (oldH in osdWatchers) {
          osdWatchers -= (oldH);
        }
        // Return old LingerOp address to per-client freed pool for realistic cookie reuse!
        freedSeq = osdLingerFreed[cid];
        freedSeq += (sizeof(freedSeq), oldH);
        osdLingerFreed[cid] = freedSeq;

        // Optionally spawn a lagging objecter->finish_strand callback referencing oldH (Defect 8A/8B)
        if (w.boolA) {
          c = clients[cid];
          c.finishStrandPending = c.finishStrandPending + 1;
          clients[cid] = c;
          lag = DefaultWorker(WK_WATCH_ERROR, cid);
          lag.intArg = oldH;
          lag.errCode = ERR_ENOTCONN;
          lag.boolB = true; // stale handle callback
          SpawnWorker(lag);
        }
      }

      w = workers[wid];
      w.intArg = oldH;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // RewatchRequest::rewatch() -> aio_watch() on OSD
      if (osdBlocklisted[cid]) {
        r = ERR_EBLOCKLISTED;
        newH = 0;
      } else if (!headerExists) {
        r = ERR_ENOENT;
        newH = 0;
      } else {
        freedSeq = osdLingerFreed[cid];
        reuseIt = false;
        if (sizeof(freedSeq) > 0) {
          if (osdForceCookieReuse) {
            reuseIt = true;
          } else if (cfg.chaosMode && $) {
            reuseIt = true;
          }
        }
        if (reuseIt) {
          // Objecter.cc:897 LingerOp heap pointer reuse!
          newH = freedSeq[sizeof(freedSeq) - 1];
          freedSeq -= (sizeof(freedSeq) - 1);
          osdLingerFreed[cid] = freedSeq;
        } else {
          osdNextCookie[cid] = osdNextCookie[cid] + 1;
          newH = osdNextCookie[cid];
        }
        osdWatchers[newH] = cid;
        r = ERR_OK;
      }

      if (!TryLockWatchUnique(wid, cid)) { return; }
      c = clients[cid];
      c.watchHandle = newH;
      clients[cid] = c;
      UnlockWatch(wid, cid);

      w = workers[wid];
      w.errCode = r;
      w.intArg2 = newH;
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // Watcher::handle_rewatch(r) (Watcher.cc:278-317)
      if (!TryLockWatchUnique(wid, cid)) { return; }
      c = clients[cid];
      c.watchBlocklisted = false;
      if (c.watchUnregisterWid != -1) {
        c.watchState = WS_IDLE;
        uw = c.watchUnregisterWid;
        c.watchUnregisterWid = -1;
        clients[cid] = c;
        UnlockWatch(wid, cid);
        WakeWorker(uw);
        FinishWorker(wid);
        return;
      }

      if (w.errCode == ERR_EBLOCKLISTED) {
        c.watchBlocklisted = true;
        clients[cid] = c;
        UnlockWatch(wid, cid);
      } else if (w.errCode == ERR_ENOENT) {
        if (cfg.fixWaitRegAndCoalesce) {
          c.watchPermanentErr = ERR_ENOENT;
        }
        clients[cid] = c;
        UnlockWatch(wid, cid);
      } else if (w.errCode != ERR_OK || c.watchError) {
        clients[cid] = c;
        UnlockWatch(wid, cid);
        // Retry rewatch loop (bounded in case of repeated errors)
        w = workers[wid];
        if (w.intArg3 < 3) {
          w.intArg3 = w.intArg3 + 1;
          w.boolA = false;
          w.step = 0;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
      } else {
        clients[cid] = c;
        UnlockWatch(wid, cid);
      }

      w = workers[wid];
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      // Watcher::handle_rewatch_callback(r) -> ImageWatcher::handle_rewatch_complete(r)
      if (!TryLockOwnerShared(wid, cid)) { return; }
      c = clients[cid];
      if (c.hasExclusiveLock) {
        if (!TryLockMl(wid, cid)) { return; }
        MlReacquireUnderLock(cid);
        UnlockMl(wid, cid);
      }
      UnlockOwner(wid, cid);

      // HeaderUpdatePayload -> refreshSeq++
      c = clients[cid];
      c.refreshSeq = c.refreshSeq + 1;
      clients[cid] = c;

      // Optionally fire a delayed stale handle_error(oldH, -EBLOCKLISTED) right after rewatch (Defect 8B)
      w = workers[wid];
      if (w.boolB && w.intArg != 0 && w.errCode == ERR_OK) {
        w.boolB = false;
        workers[wid] = w;
        c = clients[cid];
        c.finishStrandPending = c.finishStrandPending + 1;
        clients[cid] = c;
        lag = DefaultWorker(WK_WATCH_ERROR, cid);
        lag.intArg = w.intArg;
        lag.errCode = ERR_EBLOCKLISTED;
        lag.boolB = true;
        SpawnWorker(lag);
      }

      w = workers[wid];
      w.step = 4;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 4) {
      // Final watch state transition in Watcher::handle_rewatch_callback() (Watcher.cc:326-345)
      if (!TryLockWatchUnique(wid, cid)) { return; }
      c = clients[cid];
      if (c.watchUnregisterWid != -1) {
        c.watchState = WS_IDLE;
        uw = c.watchUnregisterWid;
        c.watchUnregisterWid = -1;
        clients[cid] = c;
        UnlockWatch(wid, cid);
        WakeWorker(uw);
        FinishWorker(wid);
        return;
      }

      if (w.errCode == ERR_EBLOCKLISTED || w.errCode == ERR_ENOENT) {
        c.watchState = WS_IDLE;
        clients[cid] = c;
        UnlockWatch(wid, cid);
        FinishWorker(wid);
        return;
      }

      if (w.errCode != ERR_OK || c.watchError) {
        clients[cid] = c;
        UnlockWatch(wid, cid);
        w = workers[wid];
        if (w.intArg3 < 3) {
          w.intArg3 = w.intArg3 + 1;
          w.boolA = false;
          w.step = 0;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        if (!TryLockWatchUnique(wid, cid)) { return; }
        c = clients[cid];
        c.watchState = WS_IDLE;
        clients[cid] = c;
        UnlockWatch(wid, cid);
        FinishWorker(wid);
        return;
      }

      c.watchState = WS_IDLE;
      clients[cid] = c;
      UnlockWatch(wid, cid);
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/Watcher.cc:unregister_watch
  fun StepUnregisterWatch(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var oldH: int;
    var reqKeys: seq[int];
    var i: int;
    var rwid: int;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      // ImageWatcher::unregister_watch -> cancel_async_requests()
      c = clients[cid];
      reqKeys = keys(c.asyncRequests);
      i = 0;
      while (i < sizeof(reqKeys)) {
        rwid = c.asyncRequests[reqKeys[i]];
        c.asyncRequests -= (reqKeys[i]);
        clients[cid] = c;
        WakeWorkerWithErr(rwid, ERR_ERESTART);
        c = clients[cid];
        i = i + 1;
      }

      if (!TryLockWatchUnique(wid, cid)) { return; }
      c = clients[cid];
      if (c.watchState != WS_IDLE) {
        // Delay unregister until rewatch completes
        c.watchUnregisterWid = wid;
        clients[cid] = c;
        UnlockWatch(wid, cid);
        BlockWorker(wid, LW_CHILD, cid);
        return;
      }

      if (c.watchHandle != 0) {
        oldH = c.watchHandle;
        c.watchHandle = 0;
        c.watchBlocklisted = false;
        clients[cid] = c;
        UnlockWatch(wid, cid);

        if (oldH in osdWatchers) {
          osdWatchers -= (oldH);
        }
        // C_UnwatchAndFlush -> calls rados.aio_watch_flush() in step 1!
        w = workers[wid];
        w.step = 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // m_watch_handle == 0 (e.g. after RewatchRequest::unwatch or failed rewatch!)
      UnlockWatch(wid, cid);
      if (cfg.fixUnwatchUaf && c.watchEverRegistered) {
        // Fixed: still call rados.aio_watch_flush() to drain objecter->finish_strand!
        w = workers[wid];
        w.step = 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Upstream Watcher.cc:174-187: SKIPS aio_watch_flush() when m_watch_handle == 0!
      w = workers[wid];
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // rados.aio_watch_flush() drains objecter->finish_strand callbacks!
      c = clients[cid];
      if (c.finishStrandPending > 0) {
        c.finishStrandFlushWids += (sizeof(c.finishStrandFlushWids), wid);
        clients[cid] = c;
        BlockWorker(wid, LW_CHILD, cid);
        return;
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // ImageWatcher::unregister_watch -> m_async_op_tracker.wait_for_ops()
      c = clients[cid];
      if (c.watchAsyncOps > 0) {
        c.watchAsyncOpWaiters += (sizeof(c.watchAsyncOpWaiters), wid);
        clients[cid] = c;
        BlockWorker(wid, LW_CHILD, cid);
        return;
      }
      if (w.callerWid != -1) {
        WakeWorkerWithErr(w.callerWid, ERR_OK);
      }
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // Forwarded Operations RPC & C_NotifyUpdate Pipeline (Defects 1A, 1B, 11)
  // ---------------------------------------------------------------------------

  // @ceph-anchor src/librbd/Operations.cc:handle_remote_request
  // @ceph-anchor src/librbd/ImageWatcher.cc:prepare_async_request
  // @ceph-anchor src/librbd/ImageWatcher.cc:handle_operation_request
  fun StepFwdRpc(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var peer: int;
    var c: tClientState;
    var pc: tClientState;
    var reqId: int;
    var resp: tRbdErr;
    var nw: tWorkerState;
    var cachedR: tRbdErr;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      // Reserve fixed request_id once (Operations.cc:758)
      if (w.reqId == 0) {
        nextReqId = nextReqId + 1;
        w.reqId = nextReqId;
        workers[wid] = w;
      }
      reqId = w.reqId;

      c = clients[cid];
      if (c.imageCtxFreed || c.watcherFreed || c.imgState == IS_CLOSING || c.imgState == IS_CLOSED) {
        FinishWorker(wid);
        return;
      }
      if (!c.hasExclusiveLock || MlIsLockOwner(c)) {
        // Local execution on lock owner
        FinishWorker(wid);
        return;
      }
      if (cfg.numClients < 2) {
        FinishWorker(wid);
        return;
      }

      peer = 1 - cid;
      pc = clients[peer];
      if (pc.imageCtxFreed || pc.watcherFreed || pc.watchBlocked) {
        FinishWorker(wid);
        return;
      }

      // Register m_async_requests[reqId] on requester (ImageWatcher.cc:787)
      c.asyncRequests[reqId] = wid;
      clients[cid] = c;

      w.peerCid = peer;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // Peer ImageWatcher::handle_operation_request() (ImageWatcher.cc:921-969)
      peer = w.peerCid;
      reqId = w.reqId;
      pc = clients[peer];
      if (pc.imageCtxFreed || pc.watcherFreed || pc.watchBlocked) {
        w.errCode = ERR_ETIMEDOUT;
        w.step = 2;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      if (!TryLockOwnerShared(wid, peer)) { return; }
      pc = clients[peer];
      if (!pc.hasExclusiveLock || pc.mlState != ML_LOCKED || MlIsStateShutdown(pc)) {
        UnlockOwner(wid, peer);
        w = workers[wid];
        w.errCode = ERR_ETIMEDOUT;
        w.step = 2;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // prepare_async_request() (ImageWatcher.cc:795-819)
      if (!(reqId in pc.asyncPending) && !(reqId in pc.asyncComplete)) {
        pc.asyncPending += (reqId);
        pc.asyncCompleteSending += (reqId);
        if (cfg.fixCloseNotifyUaf) {
          pc.watchAsyncOps = pc.watchAsyncOps + 1;
        }
        clients[peer] = pc;
        UnlockOwner(wid, peer);

        // Spawn remote op execution on owner (Operations::start_op -> C_NotifyUpdate -> notify_async_complete)
        nw = DefaultWorker(WK_RPC_EXEC, peer);
        nw.peerCid = cid;
        nw.reqId = reqId;
        nw.boolA = w.boolA; // dropComplete (one-shot for Defect 1A)
        nw.boolB = w.boolB; // forceLockLostInStartOp (one-shot for Defect 1B)
        nw.boolC = w.boolC; // exercise C_NotifyUpdate path (Defect 11)
        SpawnWorker(nw);

        w = workers[wid];
        w.boolA = false;
        w.boolB = false;
        w.errCode = ERR_OK;
        w.step = 2;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Duplicate request_id retry!
      if (reqId in pc.asyncComplete) {
        cachedR = pc.asyncComplete[reqId];
        // Reset complete request expiration TTL (ImageWatcher.cc:813)
        pc.asyncCompleteTtl[reqId] = 600;
        clients[peer] = pc;

        if (cfg.fixRpcCompleteCache && cachedR == ERR_OK) {
          // Fixed: re-send AsyncCompletePayload(reqId, 0) so retrying requester finishes!
          pc = clients[peer];
          pc.asyncCompleteSending += (reqId);
          if (cfg.fixCloseNotifyUaf) {
            pc.watchAsyncOps = pc.watchAsyncOps + 1;
          }
          clients[peer] = pc;
          UnlockOwner(wid, peer);

          nw = DefaultWorker(WK_RPC_EXEC, peer);
          nw.peerCid = cid;
          nw.reqId = reqId;
          nw.errCode = ERR_OK;
          nw.step = 2; // straight to notify_async_complete
          SpawnWorker(nw);
        } else {
          UnlockOwner(wid, peer);
        }

        w = workers[wid];
        if (cachedR == ERR_ERESTART) {
          w.intArg = w.intArg + 1; // count duplicate cached -ERESTART hits
        }
        w.errCode = cachedR;
        w.step = 2;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Still in m_async_pending -> ack 0 and wait for AsyncCompletePayload
      UnlockOwner(wid, peer);
      w = workers[wid];
      w.errCode = ERR_OK;
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // Requester on_notify(resp) & wait for AsyncCompletePayload / timeout
      reqId = w.reqId;
      peer = w.peerCid;
      resp = w.errCode;

      if (resp != ERR_OK) {
        // Notification returned error (e.g. cached -ERESTART or -ETIMEDOUT)
        c = clients[cid];
        if (reqId in c.asyncRequests) {
          c.asyncRequests -= (reqId);
          clients[cid] = c;
        }
        if (resp == ERR_ERESTART || resp == ERR_ETIMEDOUT) {
          if (w.intArg >= 3) {
            announce eRbdSpecLiveness,
              "rpc_complete_hang: cached -ERESTART in m_async_complete caused tight infinite livelock";
            FinishWorker(wid);
            return;
          }
          w.intArg2 = w.intArg2 + 1;
          if (w.intArg2 >= 6) {
            FinishWorker(wid);
            return;
          }
          // C_InvokeAsyncRequest::handle_remote_request retries with SAME request_id (Operations.cc:333-341)
          w.step = 0;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        FinishWorker(wid);
        return;
      }

      // resp == ERR_OK: wait for AsyncCompletePayload to remove reqId from asyncRequests, or timeout
      c = clients[cid];
      if (!(reqId in c.asyncRequests)) {
        // Already completed via AsyncCompletePayload!
        if (w.errCode == ERR_ERESTART) {
          w.intArg2 = w.intArg2 + 1;
          if (w.intArg2 >= 6) {
            FinishWorker(wid);
            return;
          }
          w.step = 0;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        FinishWorker(wid);
        return;
      }

      // Check whether peer already completed and omitted AsyncCompletePayload (no delivery in flight!)
      pc = clients[peer];
      if ((reqId in pc.asyncComplete) && !(reqId in pc.asyncPending) && !(reqId in pc.asyncCompleteSending)) {
        // Async request timed out (-ETIMEDOUT -> Operations.cc:341 retries with SAME request_id!)
        c = clients[cid];
        if (reqId in c.asyncRequests) {
          c.asyncRequests -= (reqId);
          clients[cid] = c;
        }
        w.intArg3 = w.intArg3 + 1; // count duplicate hits where peer omitted AsyncCompletePayload!
        if (w.intArg3 >= 3 && (reqId in pc.asyncComplete) && pc.asyncComplete[reqId] == ERR_OK) {
          announce eRbdSpecLiveness,
            "rpc_complete_hang: ImageWatcher m_async_complete r==0 omitted AsyncCompletePayload and reset TTL";
          FinishWorker(wid);
          return;
        }
        w.intArg2 = w.intArg2 + 1;
        if (w.intArg2 >= 6) {
          FinishWorker(wid);
          return;
        }
        w.step = 0;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }

      // Wait while owner is still executing (bounded ticks so peer close cannot hang us)
      if (pc.imageCtxFreed || pc.watcherFreed || pc.imgState == IS_CLOSED) {
        c = clients[cid];
        if (reqId in c.asyncRequests) {
          c.asyncRequests -= (reqId);
          clients[cid] = c;
        }
        FinishWorker(wid);
        return;
      }

      w.step = 3;
      workers[wid] = w;
      BlockWorker(wid, LW_CHILD, peer);
      return;
    }

    if (w.step == 3) {
      // Woken by AsyncCompletePayload delivery or cancel_async_requests(-ERESTART)!
      reqId = w.reqId;
      c = clients[cid];
      if (reqId in c.asyncRequests) {
        c.asyncRequests -= (reqId);
        clients[cid] = c;
      }
      if (w.errCode == ERR_ERESTART || w.errCode == ERR_ETIMEDOUT) {
        w.intArg2 = w.intArg2 + 1;
        if (w.intArg2 >= 6) {
          FinishWorker(wid);
          return;
        }
        w.step = 0;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/Operations.cc:start_op
  // @ceph-anchor src/librbd/ImageWatcher.cc:notify_async_complete
  // @ceph-anchor src/librbd/ImageWatcher.cc:mark_async_request_complete
  fun StepRpcExec(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var srcCid: int;
    var sc: tClientState;
    var reqId: int;
    var rwid: int;

    w = workers[wid];
    cid = w.cid;
    srcCid = w.peerCid;
    reqId = w.reqId;

    if (w.step == 0) {
      // Operations::start_op() async callback (Operations.cc:421-440)
      c = clients[cid];
      if (c.imageCtxFreed || c.watcherFreed) {
        if (reqId in c.asyncPending) { c.asyncPending -= (reqId); }
        if (reqId in c.asyncCompleteSending) { c.asyncCompleteSending -= (reqId); }
        if (cfg.fixCloseNotifyUaf && c.watchAsyncOps > 0) {
          c.watchAsyncOps = c.watchAsyncOps - 1;
        }
        clients[cid] = c;
        WakeWatchAsyncOpWaiters(cid);
        if (srcCid in clients) {
          sc = clients[srcCid];
          if (reqId in sc.asyncRequests) {
            rwid = sc.asyncRequests[reqId];
            sc.asyncRequests -= (reqId);
            clients[srcCid] = sc;
            WakeWorkerWithErr(rwid, ERR_ETIMEDOUT);
          }
        }
        FinishWorker(wid);
        return;
      }
      if (!TryLockOwnerShared(wid, cid)) { return; }
      c = clients[cid];
      if (!c.hasExclusiveLock || !MlAcceptOps(c) || w.boolB) {
        // Lock owner lost before start_op ran -> r = -ERESTART (Operations.cc:432)
        UnlockOwner(wid, cid);
        w = workers[wid];
        w.boolB = false;
        w.errCode = ERR_ERESTART;
        w.step = 2; // straight to RemoteContext::finish(-ERESTART) -> notify_async_complete
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      c.mlAsyncOps = c.mlAsyncOps + 1;
      clients[cid] = c;
      UnlockOwner(wid, cid);

      // Op completes on OSD, decrements mlAsyncOps, invokes C_NotifyUpdate::complete(0)
      c = clients[cid];
      c.mlAsyncOps = c.mlAsyncOps - 1;
      clients[cid] = c;

      w = workers[wid];
      w.errCode = ERR_OK;
      if (w.boolC) {
        w.step = 1; // Exercise C_NotifyUpdate::complete -> notify_header_update -> notify_async_complete
      } else {
        w.step = 2; // Direct RemoteContext::finish -> notify_async_complete
      }
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // C_NotifyUpdate::complete(0) -> image_ctx.notify_update(this) -> Notifier::notify()
      c = clients[cid];
      if (c.watcherFreed) {
        announce eRbdSpecUaf,
          "close_notify_uaf: C_NotifyUpdate accessed freed image_watcher";
        FinishWorker(wid);
        return;
      }
      c.pendingAioNotifies = c.pendingAioNotifies + 1;
      clients[cid] = c;

      w.step = 15; // Async aio_notify completion -> Notifier::handle_notify()
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 15) {
      // Notifier::handle_notify() for C_NotifyUpdate: decrements pendingAioNotifies, wakes CloseRequest flushers,
      // and posts C_NotifyUpdate::finish -> RemoteContext::finish -> notify_async_complete onto op_work_queue!
      c = clients[cid];
      if (c.watcherFreed) {
        announce eRbdSpecUaf,
          "close_notify_uaf: C_NotifyUpdate handle_notify UAF on freed image_watcher";
        FinishWorker(wid);
        return;
      }
      c.pendingAioNotifies = c.pendingAioNotifies - 1;
      clients[cid] = c;
      WakeNotifierFlushers(cid);

      // Yield to op_work_queue: CloseRequest::handle_flush_image_watcher can now race Step 2!
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // RemoteContext::finish(r) -> ImageWatcher::notify_async_complete(reqId, r) (ImageWatcher.cc:153-161)
      c = clients[cid];
      if (c.watcherFreed) {
        announce eRbdSpecUaf,
          "close_notify_uaf: C_NotifyUpdate posted notify_async_complete after CloseRequest deleted image_watcher";
        FinishWorker(wid);
        return;
      }

      if (cfg.fixCloseNotifyUaf && (c.imgState == IS_CLOSING || c.imgState == IS_CLOSED)) {
        if (reqId in c.asyncPending) {
          c.asyncPending -= (reqId);
        }
        if (reqId in c.asyncCompleteSending) {
          c.asyncCompleteSending -= (reqId);
        }
        if (c.watchAsyncOps > 0) {
          c.watchAsyncOps = c.watchAsyncOps - 1;
        }
        clients[cid] = c;
        WakeWatchAsyncOpWaiters(cid);
        // Also wake requester so it doesn't stay blocked
        if (srcCid in clients) {
          sc = clients[srcCid];
          if (reqId in sc.asyncRequests) {
            rwid = sc.asyncRequests[reqId];
            sc.asyncRequests -= (reqId);
            clients[srcCid] = sc;
            WakeWorkerWithErr(rwid, ERR_ETIMEDOUT);
          }
        }
        FinishWorker(wid);
        return;
      }

      c.pendingAioNotifies = c.pendingAioNotifies + 1;
      clients[cid] = c;

      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      // ImageWatcher::handle_async_complete(reqId, r) (ImageWatcher.cc:164-182)
      c = clients[cid];
      if (c.watcherFreed) {
        announce eRbdSpecUaf,
          "close_notify_uaf: handle_async_complete UAF after CloseRequest deleted image_watcher";
        FinishWorker(wid);
        return;
      }

      c.pendingAioNotifies = c.pendingAioNotifies - 1;
      if (reqId in c.asyncPending) {
        c.asyncPending -= (reqId);
      }
      if (reqId in c.asyncCompleteSending) {
        c.asyncCompleteSending -= (reqId);
      }

      // mark_async_request_complete(reqId, r) (ImageWatcher.cc:678-706)
      if (!(w.errCode == ERR_ERESTART && cfg.fixRpcCompleteCache)) {
        c.asyncComplete[reqId] = w.errCode;
        c.asyncCompleteTtl[reqId] = 600;
      }

      if (cfg.fixCloseNotifyUaf && c.watchAsyncOps > 0) {
        c.watchAsyncOps = c.watchAsyncOps - 1;
      }
      clients[cid] = c;
      WakeNotifierFlushers(cid);
      WakeWatchAsyncOpWaiters(cid);

      // Deliver AsyncCompletePayload to requester unless dropped on wire (Defect 1A)
      if (srcCid in clients) {
        sc = clients[srcCid];
        if (reqId in sc.asyncRequests) {
          rwid = sc.asyncRequests[reqId];
          if (w.boolA) {
            // Wire drop of AsyncCompletePayload -> requester times out (-ETIMEDOUT) and retries!
            sc.asyncRequests -= (reqId);
            clients[srcCid] = sc;
            WakeWorkerWithErr(rwid, ERR_ETIMEDOUT);
          } else {
            sc.asyncRequests -= (reqId);
            clients[srcCid] = sc;
            WakeWorkerWithErr(rwid, w.errCode);
          }
        }
      }

      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // ImageState Request Workers: Refresh, SetSnap, Close, DisableFeatures
  // ---------------------------------------------------------------------------

  // @ceph-anchor src/librbd/image/RefreshRequest.cc:send_v2_init_exclusive_lock
  // @ceph-anchor src/librbd/image/RefreshRequest.cc:send_v2_open_object_map
  // @ceph-anchor src/librbd/image/RefreshRequest.cc:send_v2_open_journal
  // @ceph-anchor src/librbd/image/RefreshRequest.cc:send_v2_block_writes
  // @ceph-anchor src/librbd/image/RefreshRequest.cc:apply
  // @ceph-anchor src/librbd/image/RefreshRequest.cc:send_v2_shut_down_exclusive_lock
  // @ceph-anchor src/librbd/image/RefreshRequest.cc:handle_v2_close_journal
  fun StepImgRefresh(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var needShutDown: bool;
    var jrnId: int;
    var objId: int;
    var tmpId: int;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      // RefreshRequest::send_v2_get_mutable_metadata() (RefreshRequest.cc:354-466)
      w.boolA = osdFeatExcl;
      w.boolB = osdFeatObjMap;
      w.boolC = osdFeatJournal;
      w.boolD = false; // m_blocked_writes
      w.boolE = false; // m_exclusive_lock newly initialized
      w.intArg = 0;    // m_object_map
      w.intArg2 = 0;   // m_journal
      w.step = 10;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 10) {
      // RefreshRequest::send_v2_init_exclusive_lock() (RefreshRequest.cc:890-928)
      c = clients[cid];
      if (w.boolA && c.snapId == 0 && !c.hasExclusiveLock) {
        w.boolE = true;
        // RefreshRequest.cc:926: skips open_object_map/open_journal, jumps to send_v2_apply()
        w.step = 1;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      w.step = 11;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 11) {
      // RefreshRequest::send_v2_open_object_map() (RefreshRequest.cc:1037-1097)
      // Checks m_image_ctx.object_map == nullptr && exclusive_lock->is_lock_owner() WITHOUT image_lock!
      // #81663 Assertion 1 & PreAcquire(-ESHUTDOWN): reopens object_map while PreRelease is in ML_PRE_RELEASING
      // or PostAcquire is in ML_POST_ACQUIRING!
      c = clients[cid];
      if (w.boolB && c.objectMapPtr == 0 && c.snapId == 0 &&
          c.hasExclusiveLock && MlIsLockOwner(c)) {
        objId = HeapAlloc("ObjectMap");
        w.intArg = objId;
      }
      w.step = 12;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 12) {
      // RefreshRequest::send_v2_open_journal() (RefreshRequest.cc:931-992)
      // Sibling of #81663: checks m_image_ctx.journal == nullptr && exclusive_lock->is_lock_owner()!
      c = clients[cid];
      if (w.boolC && c.journalPtr == 0 && c.snapId == 0 &&
          c.hasExclusiveLock && MlIsLockOwner(c)) {
        jrnId = HeapAlloc("Journal");
        w.intArg2 = jrnId;
      }
      w.step = 13;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 13) {
      // RefreshRequest::send_v2_block_writes() (RefreshRequest.cc:995-1034)
      if (!TryLockImageShared(wid, cid)) { return; }
      c = clients[cid];
      if (w.boolA && !w.boolC && c.journalPtr != 0) {
        w = workers[wid];
        w.boolD = true; // m_blocked_writes = true
        workers[wid] = w;
        c.writesBlocked = true;
        clients[cid] = c;
      }
      UnlockImage(wid, cid);

      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // RefreshRequest::apply() under owner_lock (unique) + image_lock (unique) (RefreshRequest.cc:1321-1473)
      if (!TryLockOwnerUnique(wid, cid)) { return; }
      if (!TryLockImageUnique(wid, cid)) { return; }
      c = clients[cid];
      w = workers[wid];
      c.featExcl = w.boolA;
      c.featObjMap = w.boolB;
      c.featJournal = w.boolC;

      needShutDown = false;
      jrnId = w.intArg2;
      objId = w.intArg;

      if (c.hasExclusiveLock && !c.featExcl) {
        // Exclusive lock feature dynamically disabled -> send_v2_shut_down_exclusive_lock
        needShutDown = true;
      } else {
        if (w.boolE && !c.hasExclusiveLock) {
          // RefreshRequest.cc:1454-1457: dynamically enable exclusive lock (starts ML_UNLOCKED)
          c.hasExclusiveLock = true;
          c.mlState = ML_UNLOCKED;
          c.mlPostNextState = ML_UNLOCKED;
          c.mlCookie = 0;
          c.mlNewCookie = 0;
          c.mlActions = default(seq[tMlActionEntry]);
          c.mlPeerRetVal = ERR_OK;
          c.mlReleasingPreFailed = false;
          c.mlRevertingPostAcquire = false;
          nextDispatchGen = nextDispatchGen + 1;
          c.dispatchAllocated = true;
          c.dispatchFreed = false;
          c.dispatchGen = nextDispatchGen;
          c.dispatchRequireLock = true;
          c.dispatchOnDispatches = default(seq[int]);
        }

        // RefreshRequest.cc:1458-1466: std::swap(m_journal, m_image_ctx.journal)
        if (!c.featJournal) {
          tmpId = jrnId;
          jrnId = c.journalPtr;
          c.journalPtr = tmpId;
        } else if (jrnId != 0) {
          if (!MlIsLockOwner(c) || c.mlState == ML_PRE_RELEASING ||
              c.mlState == ML_POST_ACQUIRING || c.journalPtr != 0) {
            c.reopenedByRefresh = true;
          }
          tmpId = jrnId;
          jrnId = c.journalPtr;
          c.journalPtr = tmpId;
        }

        // RefreshRequest.cc:1467-1471: std::swap(m_object_map, m_image_ctx.object_map)
        if (!c.featObjMap || objId != 0) {
          if (objId != 0 &&
              (!MlIsLockOwner(c) || c.mlState == ML_PRE_RELEASING ||
               c.mlState == ML_POST_ACQUIRING || c.objectMapPtr != 0)) {
            c.reopenedByRefresh = true;
          }
          tmpId = objId;
          objId = c.objectMapPtr;
          c.objectMapPtr = tmpId;
        }
      }

      clients[cid] = c;
      UnlockImage(wid, cid);
      UnlockOwner(wid, cid);

      w = workers[wid];
      w.intArg = objId;
      w.intArg2 = jrnId;
      if (needShutDown) {
        w.step = 2;
      } else {
        w.step = 3;
      }
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // RefreshRequest::send_v2_shut_down_exclusive_lock() (RefreshRequest.cc:1150-1165)
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (cfg.fixStateQueueDeadlock) {
        c.imgShuttingDownLock = true;
        clients[cid] = c;
        ImgStateAbortPendingLocks(cid);
      }
      w = workers[wid];
      w.step = 25;
      workers[wid] = w;
      BlockWorker(wid, LW_ML_ACTION, cid);
      MlShutDownUnderLock(cid, wid);
      UnlockMl(wid, cid);
      return;
    }

    if (w.step == 25) {
      c = clients[cid];
      c.imgShuttingDownLock = false;
      clients[cid] = c;
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      // RefreshRequest::send_v2_close_journal() -> handle_v2_close_journal() &
      // send_v2_close_object_map() & ~RefreshRequest() (RefreshRequest.cc:51-58, 1191-1262)
      if (w.intArg2 != 0) {
        HeapPut(w.intArg2, "post_acquire_revert: refresh_close_journal");
        w.intArg2 = 0;
        if (!w.boolD) {
          // RefreshRequest.cc:1222: ceph_assert(m_blocked_writes)!
          if (!cfg.fixPreAcquireClose) {
            announce eRbdSpecAbort,
              "pre_acquire_close_race: RefreshRequest::handle_v2_close_journal ceph_assert(m_blocked_writes) SIGABRT";
          } else {
            announce eRbdSpecAbort,
              "refresh_reopen_close_abort: RefreshRequest::handle_v2_close_journal ceph_assert(m_blocked_writes) SIGABRT";
          }
        }
        w.boolD = false;
        c = clients[cid];
        c.writesBlocked = false;
        clients[cid] = c;
      }
      if (w.intArg != 0) {
        HeapPut(w.intArg, "post_acquire_revert: refresh_close_object_map");
        w.intArg = 0;
      }
      // ~RefreshRequest() (RefreshRequest.cc:57): ceph_assert(!m_blocked_writes)!
      if (w.boolD) {
        if (!cfg.fixPostAcquireRevert) {
          announce eRbdSpecAbort,
            "post_acquire_revert: ~RefreshRequest ceph_assert(!m_blocked_writes) SIGABRT (journal cleared concurrently)";
        } else if (!cfg.fixPreAcquireClose) {
          announce eRbdSpecAbort,
            "pre_acquire_close_race: ~RefreshRequest ceph_assert(!m_blocked_writes) SIGABRT (journal cleared concurrently)";
        } else {
          announce eRbdSpecAbort,
            "refresh_reopen_close_abort: ~RefreshRequest ceph_assert(!m_blocked_writes) SIGABRT (journal closed concurrently)";
        }
      }

      c = clients[cid];
      c.lastRefresh = w.intArg3;
      clients[cid] = c;
      ImgStateCompleteAction(cid, IS_OPEN, ERR_OK, false);
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/image/SetSnapRequest.cc:send_shut_down_exclusive_lock
  fun StepImgSetSnap(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      // SetSnapRequest::send_block_writes() (SetSnapRequest.cc:102-114)
      if (w.intArg != 0) {
        if (!TryLockOwnerShared(wid, cid)) { return; }
        c = clients[cid];
        c.writesBlocked = true;
        clients[cid] = c;
        UnlockOwner(wid, cid);
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // SetSnapRequest::send_shut_down_exclusive_lock() (SetSnapRequest.cc:145-163)
      c = clients[cid];
      if (w.intArg != 0 && c.hasExclusiveLock) {
        if (!TryLockMl(wid, cid)) { return; }
        c = clients[cid];
        if (cfg.fixStateQueueDeadlock || cfg.fixFeatPrepDeadlock) {
          c.imgShuttingDownLock = true;
          clients[cid] = c;
          ImgStateAbortPendingLocks(cid);
        }
        w = workers[wid];
        w.step = 2;
        workers[wid] = w;
        BlockWorker(wid, LW_ML_ACTION, cid);
        MlShutDownUnderLock(cid, wid);
        UnlockMl(wid, cid);
        return;
      }
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      c = clients[cid];
      c.imgShuttingDownLock = false;
      c.snapId = w.intArg;
      c.writesBlocked = false;
      // SetSnapRequest::send_init_exclusive_lock() / apply() when switching back to CEPH_NOSNAP
      if (w.intArg == 0 && c.featExcl && !c.hasExclusiveLock) {
        c.hasExclusiveLock = true;
        c.mlState = ML_UNLOCKED;
        c.mlPostNextState = ML_UNLOCKED;
        c.mlCookie = 0;
        c.mlNewCookie = 0;
        c.mlActions = default(seq[tMlActionEntry]);
        c.mlPeerRetVal = ERR_OK;
        c.mlReleasingPreFailed = false;
        c.mlRevertingPostAcquire = false;
        nextDispatchGen = nextDispatchGen + 1;
        c.dispatchAllocated = true;
        c.dispatchFreed = false;
        c.dispatchGen = nextDispatchGen;
        c.dispatchRequireLock = true;
        c.dispatchOnDispatches = default(seq[int]);
      }
      clients[cid] = c;
      ImgStateCompleteAction(cid, IS_OPEN, ERR_OK, false);
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/image/CloseRequest.cc:handle_shut_down_exclusive_lock
  // @ceph-anchor src/librbd/image/CloseRequest.cc:send_unregister_image_watcher
  // @ceph-anchor src/librbd/image/CloseRequest.cc:send_flush_op_work_queue
  // @ceph-anchor src/librbd/image/CloseRequest.cc:send_flush_image_watcher
  // @ceph-anchor src/librbd/watcher/Notifier.cc:~Notifier
  fun StepImgClose(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var nw: tWorkerState;
    var snapObjId: int;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      // CloseRequest::send_block_image_watcher()
      c = clients[cid];
      c.watchBlocked = true;
      clients[cid] = c;
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // CloseRequest::send_shut_down_exclusive_lock() (CloseRequest.cc:127-152)
      if (!TryLockOwnerUnique(wid, cid)) { return; }
      if (!TryLockImageUnique(wid, cid)) { return; }
      c = clients[cid];
      w = workers[wid];
      w.boolA = c.hasExclusiveLock;
      snapObjId = 0;
      if (!c.hasExclusiveLock && c.objectMapPtr != 0) {
        // CloseRequest.cc:134-137: snapshot object map cleanup when exclusive_lock == nullptr
        snapObjId = c.objectMapPtr;
        c.objectMapPtr = 0;
        clients[cid] = c;
      }
      workers[wid] = w;
      UnlockImage(wid, cid);
      UnlockOwner(wid, cid);
      HeapPut(snapObjId, "close_snapshot_object_map");

      if (w.boolA) {
        if (!TryLockMl(wid, cid)) { return; }
        c = clients[cid];
        if (cfg.fixStateQueueDeadlock || cfg.fixFeatPrepDeadlock) {
          c.imgShuttingDownLock = true;
          clients[cid] = c;
          ImgStateAbortPendingLocks(cid);
        }
        w = workers[wid];
        w.step = 2;
        workers[wid] = w;
        BlockWorker(wid, LW_ML_ACTION, cid);
        MlShutDownUnderLock(cid, wid);
        UnlockMl(wid, cid);
        return;
      }

      w = workers[wid];
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      // CloseRequest::handle_shut_down_exclusive_lock() (CloseRequest.cc:155-179)
      c = clients[cid];
      c.imgShuttingDownLock = false;
      clients[cid] = c;

      if (!TryLockOwnerShared(wid, cid)) { return; }
      if (!TryLockImageShared(wid, cid)) { return; }
      c = clients[cid];
      // CloseRequest.cc:165-166: ceph_assert(m_image_ctx->journal == nullptr && m_image_ctx->object_map == nullptr)!
      if (c.journalPtr != 0 || c.objectMapPtr != 0) {
        if (c.reopenedByRefresh) {
          if (!cfg.fixPreReleaseEarlyUnlock) {
            announce eRbdSpecAbort,
              "pre_release_early_unlock: CloseRequest.cc:165-166 ceph_assert(journal==nullptr && object_map==nullptr) SIGABRT";
          } else if (!cfg.fixPreAcquireClose) {
            announce eRbdSpecAbort,
              "pre_acquire_close_race: CloseRequest.cc:165-166 ceph_assert(journal==nullptr && object_map==nullptr) SIGABRT";
          } else {
            announce eRbdSpecAbort,
              "refresh_reopen_close_abort: CloseRequest.cc:165-166 ceph_assert(journal==nullptr && object_map==nullptr) SIGABRT";
          }
        } else {
          announce eRbdSpecAbort,
            "pre_release_crash: CloseRequest ceph_assert(journal==nullptr && object_map==nullptr) SIGABRT";
        }
      }
      UnlockImage(wid, cid);
      UnlockOwner(wid, cid);

      w = workers[wid];
      w.step = 3;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 3) {
      // CloseRequest::send_unregister_image_watcher() (CloseRequest.cc:182-207)
      c = clients[cid];
      if (cfg.fixCloseNotifyUaf && c.watchAsyncOps > 0) {
        // Fixed: flush pending op_work_queue / remote-op notify chains BEFORE unregistering watcher!
        c.watchAsyncOpWaiters += (sizeof(c.watchAsyncOpWaiters), wid);
        clients[cid] = c;
        BlockWorker(wid, LW_CHILD, cid);
        return;
      }

      w.step = 4;
      workers[wid] = w;
      BlockWorker(wid, LW_CHILD, cid);

      nw = DefaultWorker(WK_UNREGISTER_WATCH, cid);
      nw.callerWid = wid;
      SpawnWorker(nw);
      return;
    }

    if (w.step == 4) {
      // CloseRequest::send_flush_op_work_queue() (single barrier yield, CloseRequest.cc:276-289)
      w.step = 5;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 5) {
      // CloseRequest::send_flush_image_watcher() -> Notifier::flush() (CloseRequest.cc:325-345)
      c = clients[cid];
      if (c.pendingAioNotifies > 0) {
        c.notifierFlushWids += (sizeof(c.notifierFlushWids), wid);
        clients[cid] = c;
        BlockWorker(wid, LW_NOTIFIER_FLUSH, cid);
        return;
      }
      w.step = 6;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 6) {
      // CloseRequest::finish() -> ImageCtx::shutdown() -> delete image_watcher -> ~Notifier()!
      c = clients[cid];
      // Defect 11: Notifier.cc:49 ceph_assert(m_pending_aio_notifies == 0)!
      if (c.pendingAioNotifies > 0) {
        announce eRbdSpecAbort,
          "close_notify_uaf: ~Notifier ceph_assert(m_pending_aio_notifies == 0) SIGABRT";
      }
      c.watcherAllocated = false;
      c.watcherFreed = true;
      c.imageCtxFreed = true;
      clients[cid] = c;

      ImgStateCompleteAction(cid, IS_CLOSED, ERR_OK, false);
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/operation/DisableFeaturesRequest.cc:send_prepare_lock
  // @ceph-anchor src/librbd/operation/DisableFeaturesRequest.cc:send_acquire_exclusive_lock
  // @ceph-anchor src/librbd/operation/DisableFeaturesRequest.cc:handle_set_features
  // @ceph-anchor src/librbd/operation/DisableFeaturesRequest.cc:send_release_exclusive_lock
  fun StepDisableFeatures(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var reqObjId: int;
    var retryW: tWorkerState;
    var i: int;
    var c: tClientState;
    var blocked: bool;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      c = clients[cid];
      if (c.imageCtxFreed || ImgStateIsClosed(c)) {
        FinishWorker(wid);
        return;
      }
      reqObjId = HeapAlloc("DisableFeaturesRequest");
      // AsyncRequest::start_request() registers in m_image_ctx.async_requests (AsyncRequest.cc:48)
      c.asyncRequestsCount = c.asyncRequestsCount + 1;
      clients[cid] = c;

      w.intArg = reqObjId;
      w.intArg2 = 1;   // registered in async_requests
      w.boolC = true;  // m_features_mask includes RBD_FEATURE_JOURNALING
      w.boolD = false; // m_acquired_lock
      w.boolE = false; // hasPreparedLock
      w.step = 10;
      workers[wid] = w;

      // DisableFeaturesRequest::send_prepare_lock() (DisableFeaturesRequest.cc:66-75)
      blocked = ImgStatePrepareLock(cid, wid);
      if (!blocked) {
        w = workers[wid];
        w.errCode = ERR_ESHUTDOWN;
        w.step = 99;
        workers[wid] = w;
        ContinueWorker(wid);
      }
      return;
    }

    if (w.step == 10) {
      // DisableFeaturesRequest::handle_prepare_lock() (DisableFeaturesRequest.cc:78-90)
      if (w.errCode != ERR_OK) {
        w.step = 99;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      w.boolE = true; // ImageState is now IS_PREPARING_LOCK!
      w.step = 11;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 11) {
      // DisableFeaturesRequest::send_acquire_exclusive_lock() (DisableFeaturesRequest.cc:132-155)
      if (!TryLockOwnerShared(wid, cid)) { return; }
      c = clients[cid];
      if (c.hasExclusiveLock && !MlIsLockOwner(c) && !MlIsStateShutdown(c)) {
        if (cfg.fixFeatPrepDeadlock) {
          // Fixed: release IS_PREPARING_LOCK AND leave async_requests BEFORE calling acquire_lock()
          // so PreAcquireRequest::prepare_lock() and any preceding PreReleaseRequest::send_cancel_op_requests()
          // cannot deadlock against DisableFeaturesRequest!
          w = workers[wid];
          w.boolD = true;
          w.boolE = false;
          w.step = 115;
          if (w.intArg2 == 1) {
            w.intArg2 = 0;
            if (c.asyncRequestsCount > 0) { c.asyncRequestsCount = c.asyncRequestsCount - 1; }
            clients[cid] = c;
          }
          workers[wid] = w;
          UnlockOwner(wid, cid);
          WakeAsyncReqWaiters(cid);
          ImgStateHandlePrepareLockComplete(cid, false);
          ContinueWorker(wid);
          return;
        }
        // Upstream DisableFeaturesRequest.cc:141-150: calls acquire_lock() WHILE holding IS_PREPARING_LOCK
        // and WHILE registered in m_image_ctx.async_requests!
        if (!TryLockMl(wid, cid)) { return; }
        c = clients[cid];
        if (!c.hasExclusiveLock || MlIsLockOwner(c) || MlIsStateShutdown(c)) {
          UnlockMl(wid, cid);
          UnlockOwner(wid, cid);
          w = workers[wid];
          w.step = 1;
          workers[wid] = w;
          ContinueWorker(wid);
          return;
        }
        w = workers[wid];
        w.boolD = true;
        w.step = 12;
        workers[wid] = w;
        BlockWorker(wid, LW_ML_ACTION, cid);
        MlExecuteAction(cid, MLA_ACQUIRE_LOCK, wid);
        UnlockMl(wid, cid);
        UnlockOwner(wid, cid);
        return;
      }
      UnlockOwner(wid, cid);
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 115) {
      // Fixed acquire_lock() after releasing IS_PREPARING_LOCK and async_requests
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (c.imageCtxFreed || !c.hasExclusiveLock || MlIsStateShutdown(c)) {
        UnlockMl(wid, cid);
        w = workers[wid];
        w.boolD = false;
        w.step = 99;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      if (c.mlState == ML_LOCKED && sizeof(c.mlActions) == 0) {
        UnlockMl(wid, cid);
        w = workers[wid];
        w.boolD = false;
        w.errCode = ERR_OK;
        w.step = 12;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      w = workers[wid];
      w.step = 12;
      workers[wid] = w;
      BlockWorker(wid, LW_ML_ACTION, cid);
      MlExecuteAction(cid, MLA_ACQUIRE_LOCK, wid);
      UnlockMl(wid, cid);
      return;
    }

    if (w.step == 12) {
      // handle_acquire_exclusive_lock()
      if (w.errCode != ERR_OK) {
        w.boolD = false;
        w.step = 99;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      if (cfg.fixFeatPrepDeadlock && !w.boolE) {
        w.step = 13;
        workers[wid] = w;
        blocked = ImgStatePrepareLock(cid, wid);
        if (!blocked) {
          w = workers[wid];
          w.step = 98;
          workers[wid] = w;
          ContinueWorker(wid);
        }
        return;
      }
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 13) {
      if (w.errCode != ERR_OK) {
        w.step = 98;
        workers[wid] = w;
        ContinueWorker(wid);
        return;
      }
      w.boolE = true;
      if (w.intArg2 == 0) {
        w.intArg2 = 1;
        c = clients[cid];
        c.asyncRequestsCount = c.asyncRequestsCount + 1;
        clients[cid] = c;
      }
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      // DisableFeaturesRequest::handle_set_features() (DisableFeaturesRequest.cc:521-543)
      reqObjId = w.intArg;
      if (osdOldOsdRejectJournaling && w.boolC) {
        // Older OSD returned -EINVAL because mask includes RBD_FEATURE_JOURNALING -> retry with reduced mask
        retryW = DefaultWorker(WK_DISABLE_FEATURES_RETRY, cid);
        retryW.intArg = reqObjId;
        retryW.intArg2 = w.intArg2;
        retryW.boolA = w.boolA; // disableExcl
        retryW.boolB = w.boolB; // disableObjMap
        retryW.boolD = w.boolD; // m_acquired_lock
        retryW.boolE = w.boolE; // hasPreparedLock
        if (!cfg.fixWaitRegAndCoalesce) {
          retryW.intArg2 = 0; // parent already tears down async_requests/prepare_lock on fallthrough
          retryW.boolD = false;
          retryW.boolE = false;
        }
        SpawnWorker(retryW);

        if (!cfg.fixWaitRegAndCoalesce) {
          // Upstream DisableFeaturesRequest.cc:532-539: MISSING `return nullptr;`!
          // Falls through into `if (*result < 0) return handle_finish(*result);` -> deletes `this`!
          if (w.boolE) {
            ImgStateHandlePrepareLockComplete(cid, false);
          }
          if (w.intArg2 == 1) {
            c = clients[cid];
            if (c.asyncRequestsCount > 0) { c.asyncRequestsCount = c.asyncRequestsCount - 1; }
            clients[cid] = c;
            WakeAsyncReqWaiters(cid);
          }
          HeapPut(reqObjId, "disable_features_missing_return");
        }
        FinishWorker(wid);
        return;
      }

      // Normal OSD success: disable requested features and send HeaderUpdatePayload
      if (w.boolA) {
        osdFeatExcl = false;
        osdFeatObjMap = false;
        osdFeatJournal = false;
      }
      if (w.boolB) { osdFeatObjMap = false; osdFeatJournal = false; }
      i = 0;
      while (i < cfg.numClients) {
        if (i in clients) {
          c = clients[i];
          c.refreshSeq = c.refreshSeq + 1;
          clients[i] = c;
        }
        i = i + 1;
      }
      w.step = 98;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 98) {
      // DisableFeaturesRequest::send_release_exclusive_lock() (DisableFeaturesRequest.cc:611-631)
      if (w.boolD) {
        w.boolD = false;
        if (cfg.fixFeatPrepDeadlock) {
          // Fixed: leave async_requests AND release IS_PREPARING_LOCK BEFORE calling release_lock(),
          // avoiding self-deadlock on cancel_async_requests() and prepare_lock()!
          if (w.boolE) {
            w.boolE = false;
            workers[wid] = w;
            ImgStateHandlePrepareLockComplete(cid, false);
          }
          if (w.intArg2 == 1) {
            w = workers[wid];
            w.intArg2 = 0;
            workers[wid] = w;
            c = clients[cid];
            if (c.asyncRequestsCount > 0) { c.asyncRequestsCount = c.asyncRequestsCount - 1; }
            clients[cid] = c;
            WakeAsyncReqWaiters(cid);
          }
        }
        if (!TryLockMl(wid, cid)) { return; }
        c = clients[cid];
        if (!c.imageCtxFreed && c.hasExclusiveLock && !MlIsStateShutdown(c) &&
            !(c.mlState == ML_UNLOCKED && sizeof(c.mlActions) == 0)) {
          w = workers[wid];
          w.step = 99;
          workers[wid] = w;
          BlockWorker(wid, LW_ML_ACTION, cid);
          MlExecuteAction(cid, MLA_RELEASE_LOCK, wid);
          UnlockMl(wid, cid);
          return;
        }
        UnlockMl(wid, cid);
      }
      w = workers[wid];
      w.step = 99;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 99) {
      // DisableFeaturesRequest::handle_finish() + AsyncRequest::finish_request()
      if (w.boolE) {
        w.boolE = false;
        workers[wid] = w;
        ImgStateHandlePrepareLockComplete(cid, false);
      }
      w = workers[wid];
      if (w.intArg2 == 1) {
        w.intArg2 = 0;
        workers[wid] = w;
        c = clients[cid];
        if (c.asyncRequestsCount > 0) { c.asyncRequestsCount = c.asyncRequestsCount - 1; }
        clients[cid] = c;
        WakeAsyncReqWaiters(cid);
      }
      HeapPut(w.intArg, "disable_features_finish");
      FinishWorker(wid);
      return;
    }
  }

  fun StepDisableFeaturesRetry(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var reqObjId: int;
    var i: int;
    var c: tClientState;

    w = workers[wid];
    cid = w.cid;
    reqObjId = w.intArg;

    if (w.step == 0) {
      // Async RADOS completion invokes DisableFeaturesRequest::handle_set_features(this)!
      if (!(reqObjId in heapFreed) || heapFreed[reqObjId]) {
        announce eRbdSpecUaf,
          "wait_reg_hang: DisableFeaturesRequest::handle_set_features missing return nullptr caused UAF";
        FinishWorker(wid);
        return;
      }

      if (w.boolA) {
        osdFeatExcl = false;
        osdFeatObjMap = false;
        osdFeatJournal = false;
      }
      if (w.boolB) { osdFeatObjMap = false; osdFeatJournal = false; }
      i = 0;
      while (i < cfg.numClients) {
        if (i in clients) {
          c = clients[i];
          c.refreshSeq = c.refreshSeq + 1;
          clients[i] = c;
        }
        i = i + 1;
      }
      w.step = 1;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 1) {
      if (w.boolD) {
        w.boolD = false;
        if (cfg.fixFeatPrepDeadlock) {
          if (w.boolE) {
            w.boolE = false;
            workers[wid] = w;
            ImgStateHandlePrepareLockComplete(cid, false);
          }
          if (w.intArg2 == 1) {
            w = workers[wid];
            w.intArg2 = 0;
            workers[wid] = w;
            c = clients[cid];
            if (c.asyncRequestsCount > 0) { c.asyncRequestsCount = c.asyncRequestsCount - 1; }
            clients[cid] = c;
            WakeAsyncReqWaiters(cid);
          }
        }
        if (!TryLockMl(wid, cid)) { return; }
        c = clients[cid];
        if (!c.imageCtxFreed && c.hasExclusiveLock && !MlIsStateShutdown(c) &&
            !(c.mlState == ML_UNLOCKED && sizeof(c.mlActions) == 0)) {
          w = workers[wid];
          w.step = 2;
          workers[wid] = w;
          BlockWorker(wid, LW_ML_ACTION, cid);
          MlExecuteAction(cid, MLA_RELEASE_LOCK, wid);
          UnlockMl(wid, cid);
          return;
        }
        UnlockMl(wid, cid);
      }
      w = workers[wid];
      w.step = 2;
      workers[wid] = w;
      ContinueWorker(wid);
      return;
    }

    if (w.step == 2) {
      if (w.boolE) {
        w.boolE = false;
        workers[wid] = w;
        ImgStateHandlePrepareLockComplete(cid, false);
      }
      w = workers[wid];
      if (w.intArg2 == 1) {
        w.intArg2 = 0;
        workers[wid] = w;
        c = clients[cid];
        if (c.asyncRequestsCount > 0) { c.asyncRequestsCount = c.asyncRequestsCount - 1; }
        clients[cid] = c;
        WakeAsyncReqWaiters(cid);
      }
      HeapPut(reqObjId, "disable_features_retry_finish");
      FinishWorker(wid);
      return;
    }
  }

  // External / peer BreakRequest (tests Defect 6 stale cookie & Defect 7A break during rewatch)
  fun StepExtBreakLock(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var lockerCid: int;
    var lockerCookie: int;
    var lc: tClientState;
    var alive: bool;
    var forceBreak: bool;
    var withoutBlocklist: bool;

    w = workers[wid];
    cid = w.cid;
    forceBreak = w.boolA;
    withoutBlocklist = w.boolB;

    if (w.step == 0) {
      if (!osdLockHeld) {
        FinishWorker(wid);
        return;
      }
      lockerCid = osdLockClient;
      lockerCookie = osdLockCookie;
      alive = (lockerCookie in osdWatchers) && (osdWatchers[lockerCookie] == lockerCid);

      if (!forceBreak && alive) {
        // Healthy locker is still watching with matching cookie -> -EAGAIN
        FinishWorker(wid);
        return;
      }

      // Defect 6 check: healthy quiescent owner with stale OSD lock cookie!
      if (!alive && (lockerCid in clients)) {
        lc = clients[lockerCid];
        if (!lc.imageCtxFreed && lc.hasExclusiveLock && lc.mlState == ML_LOCKED &&
            lc.watchState == WS_IDLE && lc.watchHandle != 0 &&
            sizeof(lc.mlActions) == 0 && !osdBlocklisted[lockerCid] &&
            osdLockCookie != lc.watchHandle) {
          announce eRbdSpecSplitBrain,
            "rewatch_drop: peer BreakRequest falsely broke healthy owner with stale OSD lock cookie";
        }
      }

      if (!withoutBlocklist && lockerCid == cid) {
        // BreakRequest.cc:148-152: attempting to self-blocklist -> returns -EINVAL without breaking lock!
        FinishWorker(wid);
        return;
      }

      if (!withoutBlocklist && (cid in clients) && MlIsLockOwner(clients[cid])) {
        // ManagedLock.cc:267-268: break_lock returns -EBUSY when caller is lock owner
        FinishWorker(wid);
        return;
      }

      if (!withoutBlocklist && lockerCid != cid) {
        osdBlocklisted[lockerCid] = true;
        if (lockerCid in clients) {
          lc = clients[lockerCid];
          if (lc.watchHandle in osdWatchers) {
            osdWatchers -= (lc.watchHandle);
          }
        }
      }

      osdLockHeld = false;
      osdLockClient = -1;
      osdLockCookie = 0;

      // Optionally also acquire the OSD lock on cid if flagC set (for Defect 7A split-brain proof)
      if (w.boolC && (cid in clients)) {
        lc = clients[cid];
        if (!lc.imageCtxFreed && lc.hasExclusiveLock && lc.watchHandle != 0 && !osdBlocklisted[cid]) {
          osdLockHeld = true;
          osdLockClient = cid;
          osdLockCookie = lc.watchHandle;
          lc.mlCookie = lc.watchHandle;
          lc.mlState = ML_LOCKED;
          clients[cid] = lc;
        }
      }

      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // Top-Level Client API Wrapper Workers (Acquire, Release, Shutdown, Refresh, SetSnap, Close)
  // ---------------------------------------------------------------------------

  // @ceph-anchor src/librbd/ManagedLock.cc:acquire_lock
  // @ceph-anchor src/librbd/ManagedLock.cc:try_acquire_lock
  fun StepApiAcquire(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var act: tMlAction;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (c.imageCtxFreed || !c.hasExclusiveLock || MlIsStateShutdown(c)) {
        UnlockMl(wid, cid);
        FinishWorker(wid);
        return;
      }
      if (w.boolB) {
        c.failPostAcquireJournal = true;
        clients[cid] = c;
      }
      if (c.mlState == ML_LOCKED && sizeof(c.mlActions) == 0) {
        UnlockMl(wid, cid);
        FinishWorker(wid);
        return;
      }
      if (w.boolA) {
        act = MLA_TRY_LOCK;
      } else {
        act = MLA_ACQUIRE_LOCK;
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      BlockWorker(wid, LW_ML_ACTION, cid);
      MlExecuteAction(cid, act, wid);
      UnlockMl(wid, cid);
      return;
    }

    if (w.step == 1) {
      FinishWorker(wid);
      return;
    }
  }

  // @ceph-anchor src/librbd/ManagedLock.cc:release_lock
  fun StepApiRelease(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (c.imageCtxFreed || !c.hasExclusiveLock || MlIsStateShutdown(c)) {
        UnlockMl(wid, cid);
        FinishWorker(wid);
        return;
      }
      if (w.boolA) {
        c.failPreReleasePlugin = true;
        if (w.boolC) {
          c.failPreReleasePluginErr = ERR_EBLOCKLISTED;
        } else {
          c.failPreReleasePluginErr = ERR_EIO;
        }
        clients[cid] = c;
      }
      if (w.boolB) {
        c.failPreReleaseCacheInv = true;
        clients[cid] = c;
      }
      if (c.mlState == ML_UNLOCKED && sizeof(c.mlActions) == 0) {
        UnlockMl(wid, cid);
        FinishWorker(wid);
        return;
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      BlockWorker(wid, LW_ML_ACTION, cid);
      MlExecuteAction(cid, MLA_RELEASE_LOCK, wid);
      UnlockMl(wid, cid);
      return;
    }

    if (w.step == 1) {
      FinishWorker(wid);
      return;
    }
  }

  fun StepApiShutdown(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      if (!TryLockMl(wid, cid)) { return; }
      c = clients[cid];
      if (c.imageCtxFreed || !c.hasExclusiveLock || MlIsStateShutdown(c)) {
        UnlockMl(wid, cid);
        FinishWorker(wid);
        return;
      }
      if (w.boolA) {
        c.failPreReleasePlugin = true;
        c.failPreReleasePluginErr = ERR_EIO;
        clients[cid] = c;
      }
      if (w.boolB) {
        c.failPreReleaseCacheInv = true;
        clients[cid] = c;
      }
      w = workers[wid];
      w.step = 1;
      workers[wid] = w;
      BlockWorker(wid, LW_ML_ACTION, cid);
      MlShutDownUnderLock(cid, wid);
      UnlockMl(wid, cid);
      return;
    }

    if (w.step == 1) {
      FinishWorker(wid);
      return;
    }
  }

  fun StepApiRefresh(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var blocked: bool;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      c = clients[cid];
      if (c.imageCtxFreed || ImgStateIsClosed(c)) {
        FinishWorker(wid);
        return;
      }
      w.step = 1;
      workers[wid] = w;
      blocked = ImgStateEnqueueRefresh(cid, wid);
      if (!blocked) {
        FinishWorker(wid);
      }
      return;
    }

    if (w.step == 1) {
      FinishWorker(wid);
      return;
    }
  }

  fun StepApiSetSnap(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var blocked: bool;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      c = clients[cid];
      if (c.imageCtxFreed || ImgStateIsClosed(c)) {
        FinishWorker(wid);
        return;
      }
      w.step = 1;
      workers[wid] = w;
      blocked = ImgStateEnqueueSetSnap(cid, w.intArg, wid);
      if (!blocked) {
        FinishWorker(wid);
      }
      return;
    }

    if (w.step == 1) {
      FinishWorker(wid);
      return;
    }
  }

  fun StepApiClose(wid: int) {
    var w: tWorkerState;
    var cid: int;
    var c: tClientState;
    var blocked: bool;

    w = workers[wid];
    cid = w.cid;

    if (w.step == 0) {
      c = clients[cid];
      if (c.imageCtxFreed || ImgStateIsClosed(c)) {
        FinishWorker(wid);
        return;
      }
      if (w.boolA) {
        c.failPreReleasePlugin = true;
        c.failPreReleasePluginErr = ERR_EIO;
        clients[cid] = c;
      }
      if (w.boolB) {
        c.failPreReleaseCacheInv = true;
        clients[cid] = c;
      }
      w.step = 1;
      workers[wid] = w;
      blocked = ImgStateEnqueueClose(cid, wid);
      if (!blocked) {
        FinishWorker(wid);
      }
      return;
    }

    if (w.step == 1) {
      FinishWorker(wid);
      return;
    }
  }

  // ---------------------------------------------------------------------------
  // Worker Step Router & Deadlock / Quiescence Invariant Verifier
  // ---------------------------------------------------------------------------

  fun StepWorker(wid: int) {
    var k: tWorkerKind;
    if (!(wid in workers)) {
      return;
    }
    k = workers[wid].kind;
    if (k == WK_API_ACQUIRE) { StepApiAcquire(wid); }
    else if (k == WK_API_RELEASE) { StepApiRelease(wid); }
    else if (k == WK_API_SHUTDOWN) { StepApiShutdown(wid); }
    else if (k == WK_ML_PRE_ACQUIRE) { StepMlPreAcquire(wid); }
    else if (k == WK_ML_REACQUIRE_START) { StepMlReacquireStart(wid); }
    else if (k == WK_ML_REACQUIRE_RPC) { StepMlReacquireRpc(wid); }
    else if (k == WK_ML_RELEASE) { StepMlRelease(wid); }
    else if (k == WK_NOTIFY_REQUEST_LOCK) { StepNotifyRequestLock(wid); }
    else if (k == WK_NOTIFY_ACQUIRED) { StepNotifyAcquired(wid); }
    else if (k == WK_NOTIFY_RELEASED) { StepNotifyReleased(wid); }
    else if (k == WK_HANDLE_REQUEST_LOCK) { StepHandleRequestLock(wid); }
    else if (k == WK_IO_WRITE) { StepIoWrite(wid); }
    else if (k == WK_DISPATCH_ACQUIRE_CB) { StepDispatchAcquireCb(wid); }
    else if (k == WK_WATCH_ERROR) { StepWatchError(wid); }
    else if (k == WK_REWATCH) { StepRewatch(wid); }
    else if (k == WK_UNREGISTER_WATCH) { StepUnregisterWatch(wid); }
    else if (k == WK_FWD_RPC) { StepFwdRpc(wid); }
    else if (k == WK_RPC_EXEC) { StepRpcExec(wid); }
    else if (k == WK_IMG_REFRESH) { StepImgRefresh(wid); }
    else if (k == WK_IMG_SET_SNAP) { StepImgSetSnap(wid); }
    else if (k == WK_IMG_CLOSE) { StepImgClose(wid); }
    else if (k == WK_DISABLE_FEATURES) { StepDisableFeatures(wid); }
    else if (k == WK_DISABLE_FEATURES_RETRY) { StepDisableFeaturesRetry(wid); }
    else if (k == WK_EXT_BREAK_LOCK) { StepExtBreakLock(wid); }
    else if (k == WK_OWNER_START_OP) { StepOwnerStartOp(wid); }
    else if (k == WK_OWNER_UNIQUE_WRITER) { StepOwnerUniqueWriter(wid); }
    else if (k == WK_COALESCE_SEQ) { StepCoalesceSeq(wid); }
    else if (k == WK_API_REFRESH) { StepApiRefresh(wid); }
    else if (k == WK_API_SET_SNAP) { StepApiSetSnap(wid); }
    else if (k == WK_API_CLOSE) { StepApiClose(wid); }
  }

  fun VerifyQuiescentInvariants() {
    var i: int;
    var c: tClientState;
    var o0: bool;
    var o1: bool;

    i = 0;
    while (i < cfg.numClients) {
      if (i in clients) {
        c = clients[i];
        // 1. Stale OSD lock cookie on quiescent healthy owner (Defect 6 & 7A)
        if (!c.imageCtxFreed && c.hasExclusiveLock && c.mlState == ML_LOCKED &&
            c.watchState == WS_IDLE && c.watchHandle != 0 &&
            sizeof(c.mlActions) == 0 && !osdBlocklisted[i]) {
          if (!osdLockHeld || osdLockClient != i) {
            announce eRbdSpecSplitBrain,
              "cookie_reuse: quiescent STATE_LOCKED client does not own OSD lock";
          } else if (c.mlCookie != c.watchHandle || osdLockCookie != c.watchHandle) {
            announce eRbdSpecSplitBrain,
              "rewatch_drop: quiescent STATE_LOCKED owner has stale OSD lock cookie != watch_handle";
          }
        }
        // 2. Leaked Journal / ObjectMap when unlocked or closed (Defect 10, #81663 Assertion 1 & Defect 14)
        if (c.mlState == ML_UNLOCKED || c.mlState == ML_SHUTDOWN || c.imgState == IS_CLOSED) {
          if (c.journalPtr != 0 || c.objectMapPtr != 0) {
            if (c.reopenedByRefresh) {
              if (!cfg.fixPreReleaseEarlyUnlock) {
                announce eRbdSpecAbort,
                  "pre_release_early_unlock: leaked journal/object_map reopened by RefreshRequest after ~PreReleaseRequest";
              } else if (!cfg.fixPreAcquireClose) {
                announce eRbdSpecAbort,
                  "pre_acquire_close_race: leaked journal/object_map reopened by RefreshRequest while lock unlocked/shutdown";
              } else {
                announce eRbdSpecAbort,
                  "refresh_reopen_close_abort: leaked journal/object_map reopened by RefreshRequest while lock unlocked/shutdown";
              }
            } else {
              announce eRbdSpecAbort,
                "pre_release_crash: leaked journal/object_map while lock unlocked/shutdown";
            }
          }
        }
        // 3. Pending AIO notifies after ImageWatcher destroyed (Defect 11)
        if (c.watcherFreed && c.pendingAioNotifies > 0) {
          announce eRbdSpecAbort,
            "close_notify_uaf: pendingAioNotifies > 0 after ImageWatcher destroyed";
        }
      }
      i = i + 1;
    }

    // 4. Dual lock ownership across un-blocklisted clients
    if (cfg.numClients >= 2) {
      o0 = !clients[0].imageCtxFreed && clients[0].hasExclusiveLock &&
           !osdBlocklisted[0] && MlIsLockOwner(clients[0]);
      o1 = !clients[1].imageCtxFreed && clients[1].hasExclusiveLock &&
           !osdBlocklisted[1] && MlIsLockOwner(clients[1]);
      if (o0 && o1) {
        announce eRbdSpecSplitBrain,
          "split_brain: both un-blocklisted clients quiescent in lock-owner state";
      }
    }
  }

  fun CheckQuiescenceOrDeadlock() {
    var wks: seq[int];
    var i: int;
    var w: tWorkerState;
    var c: tClientState;
    var hasMlToOci: bool;
    var hasOciToMl: bool;
    var hasMlToOwner: bool;
    var hasOwnerToMl: bool;
    var hasWaitReg: bool;
    var hasWaitLock: bool;
    var hasImgWaitMl: bool;
    var hasMlWaitImg: bool;
    var hasFeatWaitImg: bool;
    var hasFeatWaitMl: bool;
    var hasMlWaitAsyncReqs: bool;

    if (!phaseActive) {
      return;
    }
    if (runnableWorkers > 0) {
      return;
    }

    if (activeWorkers == 0) {
      if (checkQuiescent) {
        VerifyQuiescentInvariants();
      }
      phaseActive = false;
      send driverReply, eRbdPhaseDone;
      return;
    }

    // activeWorkers > 0 && runnableWorkers == 0 -> TRUE RUNTIME DEADLOCK OR PERMANENT HANG!
    hasMlToOci = false;
    hasOciToMl = false;
    hasMlToOwner = false;
    hasOwnerToMl = false;
    hasWaitReg = false;
    hasWaitLock = false;
    hasImgWaitMl = false;
    hasMlWaitImg = false;
    hasFeatWaitImg = false;
    hasFeatWaitMl = false;
    hasMlWaitAsyncReqs = false;

    wks = keys(workers);
    i = 0;
    while (i < sizeof(wks)) {
      w = workers[wks[i]];
      if (w.heldMl && w.waitKind == LW_OCI) { hasMlToOci = true; }
      if (w.heldOci && w.waitKind == LW_ML) { hasOciToMl = true; }
      if (w.heldMl && (w.waitKind == LW_OWNER_S || w.waitKind == LW_OWNER_U)) { hasMlToOwner = true; }
      if (w.heldOwner != 0 && w.waitKind == LW_ML) { hasOwnerToMl = true; }
      if (w.waitKind == LW_ML_ACTION && (w.kind == WK_IMG_REFRESH || w.kind == WK_IMG_SET_SNAP || w.kind == WK_IMG_CLOSE)) {
        hasImgWaitMl = true;
      }
      if (w.waitKind == LW_IMG_ACTION && (w.kind == WK_ML_PRE_ACQUIRE || w.kind == WK_ML_RELEASE)) {
        hasMlWaitImg = true;
      }
      if (w.waitKind == LW_IMG_ACTION && w.kind == WK_DISABLE_FEATURES) {
        hasFeatWaitImg = true;
      }
      if (w.waitKind == LW_ML_ACTION && (w.kind == WK_DISABLE_FEATURES || w.kind == WK_DISABLE_FEATURES_RETRY)) {
        hasFeatWaitMl = true;
      }
      if (w.waitKind == LW_ASYNC_REQS && w.kind == WK_ML_RELEASE) {
        hasMlWaitAsyncReqs = true;
      }
      i = i + 1;
    }

    i = 0;
    while (i < cfg.numClients) {
      if (i in clients) {
        c = clients[i];
        if (c.mlState == ML_WAITING_FOR_REGISTER) { hasWaitReg = true; }
        if (c.mlState == ML_WAITING_FOR_LOCK) { hasWaitLock = true; }
      }
      i = i + 1;
    }

    if (hasMlToOci && hasOciToMl) {
      announce eRbdSpecDeadlock,
        "owner_id_deadlock: AB-BA mutex deadlock ManagedLock::m_lock <-> ImageWatcher::m_owner_client_id_lock";
    } else if (hasMlToOwner && hasOwnerToMl) {
      announce eRbdSpecDeadlock,
        "owner_lock_deadlock: AB-BA mutex deadlock ManagedLock::m_lock <-> ImageCtx::owner_lock";
    } else if (hasWaitReg) {
      announce eRbdSpecLiveness,
        "wait_reg_hang: permanent hang in STATE_WAITING_FOR_REGISTER on shut_down / -ENOENT";
    } else if ((hasFeatWaitImg && hasMlWaitAsyncReqs) || (hasFeatWaitMl && (hasMlWaitImg || hasMlWaitAsyncReqs))) {
      announce eRbdSpecDeadlock, format(
        "feat_prep_deadlock: DisableFeaturesRequest/EnableFeaturesRequest circular or self deadlock with ImageState::prepare_lock / cancel_async_requests [w0={0}:{1}:s{2}:wk{3}]",
        workers[wks[0]].kind, workers[wks[0]].cid, workers[wks[0]].step, workers[wks[0]].waitKind
      );
    } else if ((hasImgWaitMl && hasMlWaitImg) || (hasWaitLock && hasImgWaitMl) || hasWaitLock) {
      announce eRbdSpecDeadlock, format(
        "state_queue_deadlock: circular deadlock between ImageState and ManagedLock (or shut_down in STATE_WAITING_FOR_LOCK) [w0={0}:{1}:s{2}:wk{3}]",
        workers[wks[0]].kind, workers[wks[0]].cid, workers[wks[0]].step, workers[wks[0]].waitKind
      );
    } else {
      announce eRbdSpecDeadlock, format(
        "unexpected_deadlock: {0} blocked workers [w0={1}:c{2}:s{3}:wk{4}, c0ml={5}, c0img={6}, c0ow={7}]",
        activeWorkers, workers[wks[0]].kind, workers[wks[0]].cid, workers[wks[0]].step,
        workers[wks[0]].waitKind, clients[0].mlState, clients[0].imgState, clients[0].ownerWriter
      );
    }
  }

  // ---------------------------------------------------------------------------
  // Main Cluster State
  // ---------------------------------------------------------------------------

  start state Ready {
    entry (inCfg: tRbdCfg) {
      var emptySeq: seq[int];

      cfg = inCfg;
      phaseActive = false;
      checkQuiescent = false;
      activeWorkers = 0;
      runnableWorkers = 0;
      nextWid = 0;
      nextReqId = 0;
      nextHeapId = 0;
      nextDispatchGen = 0;
      nextWatcherGen = 0;

      headerExists = true;
      osdFeatExcl = cfg.initFeatExcl;
      osdFeatObjMap = cfg.initFeatObjMap;
      osdFeatJournal = cfg.initFeatJournal;
      osdOldOsdRejectJournaling = cfg.initOldOsdRejectJournaling;
      osdLockHeld = false;
      osdLockClient = -1;
      osdLockCookie = 0;
      osdForceCookieReuse = cfg.initForceCookieReuse;

      osdBlocklisted[0] = false;
      osdLingerFreed[0] = emptySeq;
      osdNextCookie[0] = 100;
      clients[0] = MakeClient(0, cfg.c0BlocklistOnBreak, cfg.c0PolicyAuto);

      if (cfg.numClients >= 2) {
        osdBlocklisted[1] = false;
        osdLingerFreed[1] = emptySeq;
        osdNextCookie[1] = 200;
        clients[1] = MakeClient(1, cfg.c1BlocklistOnBreak, cfg.c1PolicyAuto);
      }
    }

    on eRbdStartPhase do (p: (reply: machine, reqs: seq[tRbdReq], checkQuiescent: bool)) {
      var i: int;
      var req: tRbdReq;
      var w: tWorkerState;
      var c: tClientState;
      var cid: int;
      var h: int;
      var emptySeq: seq[int];

      driverReply = p.reply;
      phaseActive = true;
      checkQuiescent = p.checkQuiescent;

      i = 0;
      while (i < sizeof(p.reqs)) {
        req = p.reqs[i];
        cid = req.cid;

        if (req.kind == ACT_ACQUIRE_LOCK) {
          w = DefaultWorker(WK_API_ACQUIRE, cid);
          w.boolA = false;     // ACTION_ACQUIRE_LOCK
          w.boolB = req.flagA; // failPostAcquireJournal
          SpawnWorker(w);
        } else if (req.kind == ACT_TRY_LOCK) {
          w = DefaultWorker(WK_API_ACQUIRE, cid);
          w.boolA = true;      // ACTION_TRY_LOCK
          w.boolB = req.flagA; // failPostAcquireJournal
          SpawnWorker(w);
        } else if (req.kind == ACT_RELEASE_LOCK) {
          w = DefaultWorker(WK_API_RELEASE, cid);
          w.boolA = req.flagA; // failPreReleasePlugin
          w.boolB = req.flagB; // failPreReleaseCacheInv
          w.boolC = req.flagC; // plugin error = -EBLOCKLISTED (else -EIO)
          SpawnWorker(w);
        } else if (req.kind == ACT_SHUTDOWN_LOCK) {
          w = DefaultWorker(WK_API_SHUTDOWN, cid);
          w.boolA = req.flagA; // failPreReleasePlugin
          w.boolB = req.flagB; // failPreReleaseCacheInv
          SpawnWorker(w);
        } else if (req.kind == ACT_IO_WRITE) {
          w = DefaultWorker(WK_IO_WRITE, cid);
          SpawnWorker(w);
        } else if (req.kind == ACT_FWD_RPC) {
          w = DefaultWorker(WK_FWD_RPC, cid);
          w.boolA = req.flagA; // dropComplete (Defect 1A)
          w.boolB = req.flagB; // forceLockLostInStartOp -> -ERESTART (Defect 1B)
          w.boolC = req.flagC; // exercise C_NotifyUpdate -> notify_async_complete (Defect 11)
          SpawnWorker(w);
        } else if (req.kind == ACT_WATCH_ERROR) {
          c = clients[cid];
          if (!c.watcherFreed) {
            c.finishStrandPending = c.finishStrandPending + 1;
            clients[cid] = c;
            w = DefaultWorker(WK_WATCH_ERROR, cid);
            w.intArg = 0;        // bind to active handle on execution
            w.errCode = ERR_ENOTCONN;
            if (req.flagB) { w.errCode = ERR_EBLOCKLISTED; }
            w.boolA = req.flagA; // spawnLaggingFinishStrand after unwatch (Defect 8A)
            w.boolB = false;
            w.boolC = req.flagC; // spawnStaleHandleErr after rewatch (Defect 8B)
            SpawnWorker(w);
          }
        } else if (req.kind == ACT_STALE_WATCH_ERROR) {
          c = clients[cid];
          if (!c.watcherFreed) {
            c.finishStrandPending = c.finishStrandPending + 1;
            clients[cid] = c;
            w = DefaultWorker(WK_WATCH_ERROR, cid);
            // Distinct stale watch handle (not matching current active handle)
            w.intArg = 999;
            w.errCode = ERR_EBLOCKLISTED;
            w.boolB = true;
            SpawnWorker(w);
          }
        } else if (req.kind == ACT_REQUEST_LOCK_NOTIFY) {
          w = DefaultWorker(WK_HANDLE_REQUEST_LOCK, cid);
          w.callerWid = -1;
          w.peerCid = 1 - cid;
          SpawnWorker(w);
          if (req.flagA) {
            // Async loopback delivery of owner's AcquiredLockPayload (ImageWatcher.cc:558, 986-998)
            w = DefaultWorker(WK_NOTIFY_ACQUIRED, cid);
            SpawnWorker(w);
          }
        } else if (req.kind == ACT_REFRESH) {
          w = DefaultWorker(WK_API_REFRESH, cid);
          SpawnWorker(w);
        } else if (req.kind == ACT_SET_SNAP) {
          w = DefaultWorker(WK_API_SET_SNAP, cid);
          w.intArg = req.argInt;
          SpawnWorker(w);
        } else if (req.kind == ACT_CLOSE) {
          w = DefaultWorker(WK_API_CLOSE, cid);
          w.boolA = req.flagA; // failPreReleasePlugin
          w.boolB = req.flagB; // failPreReleaseCacheInv
          SpawnWorker(w);
        } else if (req.kind == ACT_REOPEN) {
          if (cid in clients) {
            c = clients[cid];
            if (c.imageCtxFreed) {
              osdBlocklisted[cid] = false;
              osdLingerFreed[cid] = emptySeq;
              if (cid == 0) {
                clients[0] = MakeClient(0, cfg.c0BlocklistOnBreak, cfg.c0PolicyAuto);
              } else {
                clients[1] = MakeClient(1, cfg.c1BlocklistOnBreak, cfg.c1PolicyAuto);
              }
            }
          }
        } else if (req.kind == ACT_DISABLE_FEATURES) {
          w = DefaultWorker(WK_DISABLE_FEATURES, cid);
          w.boolA = req.flagA; // disable EXCLUSIVE_LOCK
          w.boolB = req.flagB; // disable OBJECT_MAP + JOURNALING
          SpawnWorker(w);
        } else if (req.kind == ACT_OSD_DISABLE_FEAT) {
          if (req.flagA) {
            osdFeatExcl = false;
            osdFeatObjMap = false;
            osdFeatJournal = false;
          }
          if (req.flagB) { osdFeatObjMap = false; osdFeatJournal = false; }
          if (cid in clients) {
            c = clients[cid];
            c.refreshSeq = c.refreshSeq + 1;
            clients[cid] = c;
          }
        } else if (req.kind == ACT_OSD_ENABLE_FEAT) {
          if (req.flagA) { osdFeatExcl = true; }
          if (req.flagB) { osdFeatExcl = true; osdFeatObjMap = true; }
          if (req.flagC) { osdFeatExcl = true; osdFeatJournal = true; }
          if (cid in clients) {
            c = clients[cid];
            c.refreshSeq = c.refreshSeq + 1;
            clients[cid] = c;
          }
        } else if (req.kind == ACT_OSD_REMOVE_HEADER) {
          headerExists = false;
          // Also drop active watch for cid so watchHandle becomes 0 if requested
          if (req.flagA && (cid in clients)) {
            c = clients[cid];
            h = c.watchHandle;
            if (h in osdWatchers) { osdWatchers -= (h); }
            c.watchHandle = 0;
            clients[cid] = c;
          }
        } else if (req.kind == ACT_EXT_BREAK_LOCK) {
          w = DefaultWorker(WK_EXT_BREAK_LOCK, cid);
          w.boolA = req.flagA; // forceBreak
          w.boolB = req.flagB; // withoutBlocklist
          w.boolC = req.flagC; // alsoAcquireOnCid
          SpawnWorker(w);
        } else if (req.kind == ACT_OWNER_START_OP) {
          w = DefaultWorker(WK_OWNER_START_OP, cid);
          SpawnWorker(w);
        } else if (req.kind == ACT_OWNER_UNIQUE_WRITER) {
          w = DefaultWorker(WK_OWNER_UNIQUE_WRITER, cid);
          SpawnWorker(w);
        } else if (req.kind == ACT_SET_HEADER_DIRTY) {
          if (cid in clients) {
            c = clients[cid];
            c.refreshSeq = c.refreshSeq + 1;
            clients[cid] = c;
          }
        } else if (req.kind == ACT_COALESCE_SEQ) {
          w = DefaultWorker(WK_COALESCE_SEQ, cid);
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
