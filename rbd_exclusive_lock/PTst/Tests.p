// Test drivers, 12 paired Main vs Fix scenarios, combined stress, and unscripted P chaos drivers
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

type tRbdPhase = (
  reqs: seq[tRbdReq],
  checkQuiescent: bool
);

machine RbdDriver {
  var cluster: RbdLockCluster;
  var phases: seq[tRbdPhase];
  var curPhase: int;

  fun LaunchPhase() {
    var ph: tRbdPhase;
    if (curPhase >= sizeof(phases)) {
      return;
    }
    ph = phases[curPhase];
    send cluster, eRbdStartPhase, (
      reply = this,
      reqs = ph.reqs,
      checkQuiescent = ph.checkQuiescent
    );
  }

  start state Run {
    entry (p: (cfg: tRbdCfg, script: seq[tRbdPhase])) {
      cluster = new RbdLockCluster(p.cfg);
      phases = p.script;
      curPhase = 0;
      LaunchPhase();
    }

    on eRbdPhaseDone do {
      curPhase = curPhase + 1;
      LaunchPhase();
    }
  }
}

fun RbdCfgAllFixed(): tRbdCfg {
  return (
    fixRpcCompleteCache = true,
    fixStateQueueDeadlock = true,
    fixOwnerIdDeadlock = true,
    fixOwnerLockDeadlock = true,
    fixDispatchUaf = true,
    fixRewatchDrop = true,
    fixCookieReuse = true,
    fixUnwatchUaf = true,
    fixPostAcquireRevert = true,
    fixPreReleaseCrash = true,
    fixCloseNotifyUaf = true,
    fixWaitRegAndCoalesce = true,
    fixRefreshReopen = true,
    fixPreReleaseEarlyUnlock = true,
    fixPreAcquireClose = true,
    fixFeatPrepDeadlock = true,
    numClients = 2,
    initFeatExcl = true,
    initFeatObjMap = true,
    initFeatJournal = true,
    c0BlocklistOnBreak = true,
    c1BlocklistOnBreak = true,
    c0PolicyAuto = true,
    c1PolicyAuto = true,
    initForceCookieReuse = false,
    initOldOsdRejectJournaling = false,
    chaosMode = false
  );
}

fun Req(
  kind: tRbdActionKind,
  cid: int,
  argInt: int,
  fA: bool,
  fB: bool,
  fC: bool
): tRbdReq {
  return (
    kind = kind,
    cid = cid,
    argInt = argInt,
    flagA = fA,
    flagB = fB,
    flagC = fC
  );
}

fun P1(a: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  return (reqs = s, checkQuiescent = chk);
}

fun P2(a: tRbdReq, b: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  s += (1, b);
  return (reqs = s, checkQuiescent = chk);
}

fun P3(a: tRbdReq, b: tRbdReq, c: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  return (reqs = s, checkQuiescent = chk);
}

fun P4(a: tRbdReq, b: tRbdReq, c: tRbdReq, d: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  return (reqs = s, checkQuiescent = chk);
}

fun P5(a: tRbdReq, b: tRbdReq, c: tRbdReq, d: tRbdReq, e: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  s += (4, e);
  return (reqs = s, checkQuiescent = chk);
}

// ============================================================================
// 1. Defect 1: Operations fixed request_id retry hitting ImageWatcher::m_async_complete
//    (r==0 omits AsyncCompletePayload & resets TTL; cached -ERESTART tight livelock)
// ============================================================================
fun ScriptRpcCompleteHang(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Client 1 sends forwarded RPCs hitting dropped AsyncComplete (1A) and cached -ERESTART (1B)
  sc += (sizeof(sc), P2(
    Req(ACT_FWD_RPC, 1, 0, true, false, false),
    Req(ACT_FWD_RPC, 1, 0, false, true, false),
    true
  ));
  return sc;
}

machine TestRbdLockRpcCompleteHangMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixRpcCompleteCache = false;
      new RbdDriver((cfg = c, script = ScriptRpcCompleteHang()));
    }
  }
}

machine TestRbdLockRpcCompleteHangFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptRpcCompleteHang()));
    }
  }
}

// ============================================================================
// 2. Defect 2: Circular deadlock between ImageState and ManagedLock
//    (RefreshRequest/SetSnapRequest <-> PreRelease/PreAcquire + FLUSH_SOURCE_EXCLUSIVE_LOCK)
//    plus broken ExclusiveLock::shut_down() in STATE_WAITING_FOR_LOCK
// ============================================================================
fun ScriptStateQueueDeadlock(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Client 1 requests lock (enters STATE_WAITING_FOR_LOCK) while SetSnap shuts down exclusive lock (2B)
  sc += (sizeof(sc), P2(
    Req(ACT_ACQUIRE_LOCK, 1, 0, false, false, false),
    Req(ACT_SET_SNAP, 1, 1, false, false, false),
    false
  ));
  // Phase 3: Client 0 header dirty + EXCLUSIVE_LOCK disabled; concurrent RefreshRequest vs release_lock (2A)
  sc += (sizeof(sc), P4(
    Req(ACT_SET_HEADER_DIRTY, 0, 0, false, false, false),
    Req(ACT_OSD_DISABLE_FEAT, 0, 0, true, false, false),
    Req(ACT_REFRESH, 0, 0, false, false, false),
    Req(ACT_RELEASE_LOCK, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockStateQueueDeadlockMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixStateQueueDeadlock = false;
      c.c0PolicyAuto = true;
      new RbdDriver((cfg = c, script = ScriptStateQueueDeadlock()));
    }
  }
}

machine TestRbdLockStateQueueDeadlockFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.c0PolicyAuto = true;
      new RbdDriver((cfg = c, script = ScriptStateQueueDeadlock()));
    }
  }
}

// ============================================================================
// 3. Defect 3: AB-BA mutex deadlock ManagedLock::m_lock <-> ImageWatcher::m_owner_client_id_lock
// ============================================================================
fun ScriptOwnerIdDeadlock(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock (ownerClientId = 0)
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Concurrent rewatch (reused cookie -> sync no-op reacquire m_lock -> m_owner_client_id_lock)
  //          and RequestLockPayload + loopback AcquiredLockPayload (m_owner_client_id_lock -> release_lock -> m_lock)
  sc += (sizeof(sc), P2(
    Req(ACT_WATCH_ERROR, 0, 0, false, false, false),
    Req(ACT_REQUEST_LOCK_NOTIFY, 0, 0, true, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockOwnerIdDeadlockMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixOwnerIdDeadlock = false;
      c.initForceCookieReuse = true;
      c.c0BlocklistOnBreak = true;
      c.c0PolicyAuto = true;
      new RbdDriver((cfg = c, script = ScriptOwnerIdDeadlock()));
    }
  }
}

machine TestRbdLockOwnerIdDeadlockFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.initForceCookieReuse = true;
      c.c0BlocklistOnBreak = true;
      c.c0PolicyAuto = true;
      new RbdDriver((cfg = c, script = ScriptOwnerIdDeadlock()));
    }
  }
}

// ============================================================================
// 4. Defect 4: AB-BA mutex deadlock ManagedLock::m_lock <-> ImageCtx::owner_lock
//    (post_acquire_lock_handler(r<0) holds m_lock -> handle_prepare_lock_complete ->
//     SetSnapRequest::send_block_writes locks owner_lock)
// ============================================================================
fun ScriptOwnerLockDeadlock(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 1 acquires lock (so Client 0 try_acquire fails with -EAGAIN)
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 1, 0, false, false, false),
    true
  ));
  // Phase 2: Client 0 concurrently runs try_acquire + SetSnap(1) + owner_lock(shared)->m_lock + owner_lock(unique)
  sc += (sizeof(sc), P4(
    Req(ACT_TRY_LOCK, 0, 0, false, false, false),
    Req(ACT_SET_SNAP, 0, 1, false, false, false),
    Req(ACT_OWNER_START_OP, 0, 0, false, false, false),
    Req(ACT_OWNER_UNIQUE_WRITER, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockOwnerLockDeadlockMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixOwnerLockDeadlock = false;
      c.c1PolicyAuto = false;
      new RbdDriver((cfg = c, script = ScriptOwnerLockDeadlock()));
    }
  }
}

machine TestRbdLockOwnerLockDeadlockFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.c1PolicyAuto = false;
      new RbdDriver((cfg = c, script = ScriptOwnerLockDeadlock()));
    }
  }
}

// ============================================================================
// 5. Defect 5: Heap UAF of exclusive_lock::ImageDispatch on ExclusiveLock::shut_down()
// ============================================================================
fun ScriptDispatchUaf(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Concurrent IO write hitting ImageDispatch::needs_exclusive_lock & ExclusiveLock::shut_down()
  sc += (sizeof(sc), P2(
    Req(ACT_IO_WRITE, 0, 0, false, false, false),
    Req(ACT_SHUTDOWN_LOCK, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockDispatchUafMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixDispatchUaf = false;
      c.numClients = 1;
      new RbdDriver((cfg = c, script = ScriptDispatchUaf()));
    }
  }
}

machine TestRbdLockDispatchUafFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      new RbdDriver((cfg = c, script = ScriptDispatchUaf()));
    }
  }
}

// ============================================================================
// 6. Defect 6: Dropped reacquire_lock during STATE_REACQUIRING / STATE_PRE_RELEASING
//    leaves stale OSD lock cookie -> peer BreakRequest falsely blocklists healthy owner
// ============================================================================
fun ScriptRewatchDrop(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock (cookie H1)
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Overlapping watch errors -> second rewatch arrives during STATE_REACQUIRING
  sc += (sizeof(sc), P2(
    Req(ACT_WATCH_ERROR, 0, 0, false, false, false),
    Req(ACT_WATCH_ERROR, 0, 0, false, false, false),
    false
  ));
  // Phase 3: Peer BreakRequest checks list_watchers against OSD lock cookie + quiescent check
  sc += (sizeof(sc), P1(
    Req(ACT_EXT_BREAK_LOCK, 1, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockRewatchDropMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixRewatchDrop = false;
      c.initForceCookieReuse = false;
      new RbdDriver((cfg = c, script = ScriptRewatchDrop()));
    }
  }
}

machine TestRbdLockRewatchDropFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.initForceCookieReuse = false;
      new RbdDriver((cfg = c, script = ScriptRewatchDrop()));
    }
  }
}

// ============================================================================
// 7. Defect 7: LingerOp cookie reuse (m_cookie == m_new_cookie) skips OSD lock
//    verification (split-brain when blocklist=true) OR fails cls_lock::set_cookie(C,C)->-EBUSY
// ============================================================================
fun ScriptCookieReuse(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 (blocklist_on_break=true) acquires lock
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Watch error on Client 0 (unwatch C -> rewatch reusing C) racing peer external break (7A)
  sc += (sizeof(sc), P2(
    Req(ACT_WATCH_ERROR, 0, 0, false, false, false),
    Req(ACT_EXT_BREAK_LOCK, 1, 0, false, true, true),
    true
  ));
  // Phase 3: Client 1 (blocklist_on_break=false) ensures lock held and rewatches reusing C (7B)
  sc += (sizeof(sc), P1(
    Req(ACT_RELEASE_LOCK, 0, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 1, 0, false, false, false),
    true
  ));
  sc += (sizeof(sc), P1(
    Req(ACT_WATCH_ERROR, 1, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockCookieReuseMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixCookieReuse = false;
      c.initForceCookieReuse = true;
      c.c0BlocklistOnBreak = true;
      c.c1BlocklistOnBreak = false;
      new RbdDriver((cfg = c, script = ScriptCookieReuse()));
    }
  }
}

machine TestRbdLockCookieReuseFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.initForceCookieReuse = true;
      c.c0BlocklistOnBreak = true;
      c.c1BlocklistOnBreak = false;
      new RbdDriver((cfg = c, script = ScriptCookieReuse()));
    }
  }
}

// ============================================================================
// 8. Defect 8: Watcher::unregister_watch skips aio_watch_flush when m_watch_handle==0
//    (finish_strand UAF) + stale Watcher::handle_error missing handle check
// ============================================================================
fun ScriptUnwatchUaf(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Stale handle_error after rewatch (8B)
  sc += (sizeof(sc), P1(
    Req(ACT_WATCH_ERROR, 0, 0, false, false, true),
    true
  ));
  // Phase 2: Watch error with lagging finish_strand callback + header removal (-ENOENT leaves handle==0) + Close (8A)
  sc += (sizeof(sc), P3(
    Req(ACT_WATCH_ERROR, 0, 0, true, false, false),
    Req(ACT_OSD_REMOVE_HEADER, 0, 0, false, false, false),
    Req(ACT_CLOSE, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockUnwatchUafMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixUnwatchUaf = false;
      c.numClients = 1;
      new RbdDriver((cfg = c, script = ScriptUnwatchUaf()));
    }
  }
}

machine TestRbdLockUnwatchUafFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      new RbdDriver((cfg = c, script = ScriptUnwatchUaf()));
    }
  }
}

// ============================================================================
// 9. Defect 9: PostAcquireRequest::apply() unlocks ImageState before open completes
//    (RefreshRequest frees Journal/ObjectMap -> revert() double-frees) +
//    revert_to_unlock_state() keeps STATE_POST_ACQUIRING during OSD unlock (split-brain)
// ============================================================================
fun ScriptPostAcquireRevert(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires with failing journal open, racing Refresh (9A) and peer Client 1 acquire (9B)
  sc += (sizeof(sc), P4(
    Req(ACT_ACQUIRE_LOCK, 0, 0, true, false, false),
    Req(ACT_OSD_DISABLE_FEAT, 0, 0, false, true, false),
    Req(ACT_REFRESH, 0, 0, false, false, false),
    Req(ACT_TRY_LOCK, 1, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockPostAcquireRevertMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixPostAcquireRevert = false;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptPostAcquireRevert()));
    }
  }
}

machine TestRbdLockPostAcquireRevertFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptPostAcquireRevert()));
    }
  }
}

// ============================================================================
// 10. Defect 10: PreReleaseRequest plugin/cache-invalidate error skips close_journal/
//     close_object_map while ManagedLock still unlocks / shuts down -> SIGABRT
// ============================================================================
fun ScriptPreReleaseCrash(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock (opens Journal & ObjectMap)
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Non-shutdown release with -EBLOCKLISTED plugin error (10B)
  sc += (sizeof(sc), P1(
    Req(ACT_RELEASE_LOCK, 0, 0, true, false, true),
    true
  ));
  // Phase 3: Re-acquire lock (asserts journal==nullptr && object_map==nullptr)
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 4: Close with plugin/cache-inv error during shutdown (10A -> CloseRequest SIGABRT)
  sc += (sizeof(sc), P1(
    Req(ACT_CLOSE, 0, 0, false, true, false),
    true
  ));
  return sc;
}

machine TestRbdLockPreReleaseCrashMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixPreReleaseCrash = false;
      c.numClients = 1;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptPreReleaseCrash()));
    }
  }
}

machine TestRbdLockPreReleaseCrashFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptPreReleaseCrash()));
    }
  }
}

// ============================================================================
// 11. Defect 11: CloseRequest unregisters watcher before flushing op_work_queue ->
//     C_NotifyUpdate posts notify_async_complete behind delete image_watcher -> UAF / SIGABRT
// ============================================================================
fun ScriptCloseNotifyUaf(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Client 1 sends forwarded RPC exercising C_NotifyUpdate -> notify_async_complete
  //          racing Client 0 CloseRequest
  sc += (sizeof(sc), P2(
    Req(ACT_FWD_RPC, 1, 0, false, false, true),
    Req(ACT_CLOSE, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockCloseNotifyUafMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixCloseNotifyUaf = false;
      new RbdDriver((cfg = c, script = ScriptCloseNotifyUaf()));
    }
  }
}

machine TestRbdLockCloseNotifyUafFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptCloseNotifyUaf()));
    }
  }
}

// ============================================================================
// 12. Defect 12: Permanent hang in STATE_WAITING_FOR_REGISTER on shut_down / -ENOENT +
//     append_context out-of-order coalescing + DisableFeaturesRequest missing return nullptr UAF
// ============================================================================
fun ScriptWaitRegHang(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: append_context out-of-order coalescing [ACQUIRE, RELEASE] + ACQUIRE (12B)
  sc += (sizeof(sc), P1(
    Req(ACT_COALESCE_SEQ, 0, 0, false, false, false),
    true
  ));
  // Phase 2: DisableFeaturesRequest missing return nullptr on -EINVAL retry (12C)
  sc += (sizeof(sc), P1(
    Req(ACT_DISABLE_FEATURES, 0, 0, false, false, false),
    true
  ));
  // Phase 3: Remove header & drop watch handle -> concurrent ACQUIRE + TRY_LOCK + SHUTDOWN (12A)
  sc += (sizeof(sc), P4(
    Req(ACT_OSD_REMOVE_HEADER, 0, 0, true, false, false),
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    Req(ACT_TRY_LOCK, 0, 0, false, false, false),
    Req(ACT_SHUTDOWN_LOCK, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockWaitRegHangMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixWaitRegAndCoalesce = false;
      c.numClients = 1;
      c.initOldOsdRejectJournaling = true;
      new RbdDriver((cfg = c, script = ScriptWaitRegHang()));
    }
  }
}

machine TestRbdLockWaitRegHangFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      c.initOldOsdRejectJournaling = true;
      new RbdDriver((cfg = c, script = ScriptWaitRegHang()));
    }
  }
}

// ============================================================================
// 13. Defect 13 (#81663 Assertion 1 + journal/blocked_writes siblings):
//     PreReleaseRequest::handle_prepare_lock(-ESHUTDOWN) ignores -ESHUTDOWN
//     when [REFRESH, CLOSE] is queued in ImageState -> RefreshRequest reopens
//     object_map and/or journal during STATE_PRE_RELEASING -> CloseRequest.cc:165-166
//     (or ~RefreshRequest() RefreshRequest.cc:57) SIGABRT
// ============================================================================
fun ScriptRefreshReopen(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock (opens ObjectMap & Journal)
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Concurrent Refresh + Close ([REFRESH, CLOSE] -> is_closed()==true) +
  //          Release (non-shutdown PreReleaseRequest ignores -ESHUTDOWN!) + header dirty
  sc += (sizeof(sc), P4(
    Req(ACT_SET_HEADER_DIRTY, 0, 0, false, false, false),
    Req(ACT_REFRESH, 0, 0, false, false, false),
    Req(ACT_RELEASE_LOCK, 0, 0, false, false, false),
    Req(ACT_CLOSE, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockRefreshReopenMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixRefreshReopen = false;
      c.numClients = 1;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptRefreshReopen()));
    }
  }
}

machine TestRbdLockRefreshReopenFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptRefreshReopen()));
    }
  }
}

// ============================================================================
// 14. Defect 14 (NEW P-chaos discovery): ~PreReleaseRequest() and ~PostAcquireRequest()
//     call ImageState::handle_prepare_lock_complete() synchronously on `delete this`
//     BEFORE async m_on_finish (ManagedLock::handle_pre_release_lock / handle_post_acquire_lock)
//     transitions STATE_PRE_RELEASING / STATE_POST_ACQUIRING -> STATE_RELEASING
//     (is_lock_owner() still true!), so a queued RefreshRequest reopens object_map/journal
//     even when prepare_lock()==0 (no CloseRequest racing!) -> CloseRequest.cc:165-166
//     / PostAcquireRequest.cc:334,337
// ============================================================================
fun ScriptPreReleaseUnlock(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock (opens ObjectMap & Journal)
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Ordinary ReleaseLock + Refresh (NO CloseRequest!) -> ~PreReleaseRequest unlocks ImageState early!
  sc += (sizeof(sc), P2(
    Req(ACT_RELEASE_LOCK, 0, 0, false, false, false),
    Req(ACT_REFRESH, 0, 0, false, false, false),
    true
  ));
  // Phase 3: Failing PostAcquireRequest (journal open error) + Refresh -> ~PostAcquireRequest unlocks ImageState early!
  sc += (sizeof(sc), P2(
    Req(ACT_ACQUIRE_LOCK, 0, 0, true, false, false),
    Req(ACT_REFRESH, 0, 0, false, false, false),
    true
  ));
  // Phase 4: Close image (hits CloseRequest.cc:165-166 if not already caught at Phase 2/3 quiescence)
  sc += (sizeof(sc), P1(
    Req(ACT_CLOSE, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockPreReleaseUnlockMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixPreReleaseEarlyUnlock = false;
      c.numClients = 1;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptPreReleaseUnlock()));
    }
  }
}

machine TestRbdLockPreReleaseUnlockFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptPreReleaseUnlock()));
    }
  }
}

// ============================================================================
// 14. Defect 14 (NEW sibling): PreAcquireRequest::handle_prepare_lock(-ESHUTDOWN)
//     ignores -ESHUTDOWN when [REFRESH, CLOSE] is queued in ImageState ->
//     PostAcquireRequest races concurrent RefreshRequest -> PostAcquireRequest.cc:334,337
//     / RefreshRequest.cc:1222 / Journal UAF / CloseRequest.cc:165-166
// ============================================================================
fun ScriptPreAcquireClose(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Client 0 starts ML_UNLOCKED; concurrent Refresh + Close + AcquireLock (zero faults!)
  sc += (sizeof(sc), P4(
    Req(ACT_SET_HEADER_DIRTY, 0, 0, false, false, false),
    Req(ACT_REFRESH, 0, 0, false, false, false),
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    Req(ACT_CLOSE, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockPreAcquireCloseMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixPreAcquireClose = false;
      c.numClients = 1;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptPreAcquireClose()));
    }
  }
}

machine TestRbdLockPreAcquireCloseFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      c.initFeatExcl = true;
      c.initFeatObjMap = true;
      c.initFeatJournal = true;
      new RbdDriver((cfg = c, script = ScriptPreAcquireClose()));
    }
  }
}

// ============================================================================
// 15. Defect 15 (NEW sibling): DisableFeaturesRequest / EnableFeaturesRequest
//     (m_image_ctx.async_requests) <-> SetSnapRequest / RefreshRequest (ImageState)
//     circular deadlock, plus DisableFeaturesRequest single-client self-deadlock
//     calling acquire_lock()/release_lock() while holding STATE_PREPARING_LOCK
// ============================================================================
fun ScriptFeatPrepDeadlock(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires lock
  sc += (sizeof(sc), P1(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Concurrent DisableFeaturesRequest + SetSnap(1) -> async_requests <-> ImageState circular deadlock!
  sc += (sizeof(sc), P2(
    Req(ACT_DISABLE_FEATURES, 0, 0, false, false, false),
    Req(ACT_SET_SNAP, 0, 1, false, false, false),
    true
  ));
  // Phase 3: Switch back to HEAD (exclusive_lock initialized ML_UNLOCKED) ->
  //          DisableFeaturesRequest holds IS_PREPARING_LOCK and calls acquire_lock()/release_lock() -> self-deadlock!
  sc += (sizeof(sc), P1(
    Req(ACT_SET_SNAP, 0, 0, false, false, false),
    true
  ));
  sc += (sizeof(sc), P1(
    Req(ACT_DISABLE_FEATURES, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockFeatPrepDeadlockMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixFeatPrepDeadlock = false;
      c.numClients = 1;
      c.initOldOsdRejectJournaling = false;
      new RbdDriver((cfg = c, script = ScriptFeatPrepDeadlock()));
    }
  }
}

machine TestRbdLockFeatPrepDeadlockFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      c.initOldOsdRejectJournaling = false;
      new RbdDriver((cfg = c, script = ScriptFeatPrepDeadlock()));
    }
  }
}

// ============================================================================
// 16. Combined All-Fixed Multi-Client Stress Test (all 15 fixes enabled)
// ============================================================================
fun ScriptRbdLockAllFixedStress(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Client 0 acquires, overlapping watch errors with cookie reuse & stale error, peer RequestLock & RPC
  sc += (sizeof(sc), P5(
    Req(ACT_ACQUIRE_LOCK, 0, 0, false, false, false),
    Req(ACT_WATCH_ERROR, 0, 0, false, false, true),
    Req(ACT_WATCH_ERROR, 0, 0, false, false, false),
    Req(ACT_FWD_RPC, 1, 0, true, false, true),
    Req(ACT_OWNER_START_OP, 0, 0, false, false, false),
    true
  ));
  // Phase 2: Lock handoff 0 -> 1 via RequestLock + forwarded RPC with -ERESTART + coalesce seq
  sc += (sizeof(sc), P4(
    Req(ACT_ACQUIRE_LOCK, 1, 0, false, false, false),
    Req(ACT_FWD_RPC, 0, 0, false, true, true),
    Req(ACT_OWNER_UNIQUE_WRITER, 0, 0, false, false, false),
    Req(ACT_REFRESH, 1, 0, false, false, false),
    true
  ));
  // Phase 3: PostAcquire journal failure revert + DisableFeaturesRequest retry + Refresh + SetSnap
  sc += (sizeof(sc), P5(
    Req(ACT_RELEASE_LOCK, 1, 0, true, false, false),
    Req(ACT_ACQUIRE_LOCK, 0, 0, true, false, false),
    Req(ACT_DISABLE_FEATURES, 0, 0, false, true, false),
    Req(ACT_REFRESH, 0, 0, false, false, false),
    Req(ACT_SET_SNAP, 1, 1, false, false, false),
    true
  ));
  // Phase 4: IO write + cache-inv fault + lagging finish_strand + Close on both clients
  sc += (sizeof(sc), P4(
    Req(ACT_IO_WRITE, 0, 0, false, false, false),
    Req(ACT_WATCH_ERROR, 0, 0, true, false, false),
    Req(ACT_CLOSE, 0, 0, false, true, false),
    Req(ACT_CLOSE, 1, 0, true, false, false),
    true
  ));
  return sc;
}

machine TestRbdLockAllFixedStress {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 2;
      c.initForceCookieReuse = true;
      c.initOldOsdRejectJournaling = true;
      new RbdDriver((cfg = c, script = ScriptRbdLockAllFixedStress()));
    }
  }
}

// ============================================================================
// 17. Unscripted Nondeterministic P Chaos Exploration Drivers (choose(...))
// ============================================================================
machine RbdChaosDriver {
  var cluster: RbdLockCluster;
  var numClients: int;
  var phasesLeft: int;
  var closedC0: bool;
  var closedC1: bool;
  var closingC0: bool;
  var closingC1: bool;
  var settled: bool;

  fun PickClient(): int {
    if (numClients < 2) {
      return 0;
    }
    return choose(2);
  }

  fun RandReq(): tRbdReq {
    var k: int;
    var cid: int;
    var snap: int;
    var toggleMode: int;

    cid = PickClient();

    // If picked client was closed in an earlier phase, occasionally reopen it
    if ((cid == 0 && closedC0) || (cid == 1 && closedC1)) {
      if ($) {
        if (cid == 0) { closedC0 = false; }
        else { closedC1 = false; }
        return Req(ACT_REOPEN, cid, 0, false, false, false);
      }
      if (numClients == 2) {
        cid = 1 - cid;
      }
    }

    k = choose(16);
    if (k == 0) {
      return Req(ACT_ACQUIRE_LOCK, cid, 0, $, false, false);
    } else if (k == 1) {
      return Req(ACT_TRY_LOCK, cid, 0, $, false, false);
    } else if (k == 2) {
      return Req(ACT_RELEASE_LOCK, cid, 0, $, $, $);
    } else if (k == 3) {
      return Req(ACT_IO_WRITE, cid, 0, false, false, false);
    } else if (k == 4) {
      return Req(ACT_WATCH_ERROR, cid, 0, $, false, $);
    } else if (k == 5) {
      return Req(ACT_STALE_WATCH_ERROR, cid, 0, false, false, false);
    } else if (k == 6) {
      if (numClients >= 2) {
        return Req(ACT_FWD_RPC, cid, 0, $, $, $);
      }
      return Req(ACT_COALESCE_SEQ, cid, 0, false, false, false);
    } else if (k == 7) {
      if (numClients >= 2) {
        return Req(ACT_REQUEST_LOCK_NOTIFY, cid, 0, false, false, false);
      }
      return Req(ACT_OWNER_START_OP, cid, 0, false, false, false);
    } else if (k == 8) {
      return Req(ACT_REFRESH, cid, 0, false, false, false);
    } else if (k == 9) {
      snap = choose(2);
      return Req(ACT_SET_SNAP, cid, snap, false, false, false);
    } else if (k == 10) {
      return Req(ACT_DISABLE_FEATURES, cid, 0, $, $, false);
    } else if (k == 11) {
      return Req(ACT_OWNER_START_OP, cid, 0, false, false, false);
    } else if (k == 12) {
      if (numClients >= 2 && $) {
        return Req(ACT_EXT_BREAK_LOCK, cid, 0, false, false, false);
      }
      return Req(ACT_OWNER_UNIQUE_WRITER, cid, 0, false, false, false);
    } else if (k == 13) {
      // Dynamic OSD feature toggles + header update (exercises RefreshRequest open/close object_map & journal)
      toggleMode = choose(3);
      if (toggleMode == 0) {
        return Req(ACT_OSD_ENABLE_FEAT, cid, 0, true, $, $);
      } else if (toggleMode == 1) {
        return Req(ACT_OSD_DISABLE_FEAT, cid, 0, false, true, false);
      }
      return Req(ACT_SET_HEADER_DIRTY, cid, 0, false, false, false);
    } else if (k == 14) {
      // Second refresh slot to increase Refresh x Close x PreRelease x PostAcquire collision rate
      return Req(ACT_REFRESH, cid, 0, false, false, false);
    } else {
      // Close client concurrently with other ops in the SAME phase (at most one CLOSE per client per phase)
      if (cid == 0 && !closedC0 && !closingC0) {
        closingC0 = true;
        return Req(ACT_CLOSE, 0, 0, $, $, false);
      } else if (cid == 1 && !closedC1 && !closingC1) {
        closingC1 = true;
        return Req(ACT_CLOSE, 1, 0, $, $, false);
      }
      return Req(ACT_RELEASE_LOCK, cid, 0, false, false, false);
    }
  }

  fun LaunchNextPhase() {
    var batch: seq[tRbdReq];
    var nOps: int;
    var i: int;

    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      closingC0 = false;
      closingC1 = false;
      nOps = 3 + choose(2); // 3..4 concurrent operations per chaos phase
      i = 0;
      while (i < nOps) {
        batch += (sizeof(batch), RandReq());
        i = i + 1;
      }
      send cluster, eRbdStartPhase, (
        reply = this,
        reqs = batch,
        checkQuiescent = true
      );
      return;
    }

    if (!settled) {
      settled = true;
      if (!closedC0) {
        closedC0 = true;
        batch += (sizeof(batch), Req(ACT_CLOSE, 0, 0, false, false, false));
      }
      if (numClients >= 2 && !closedC1) {
        closedC1 = true;
        batch += (sizeof(batch), Req(ACT_CLOSE, 1, 0, false, false, false));
      }
      if (sizeof(batch) > 0) {
        send cluster, eRbdStartPhase, (
          reply = this,
          reqs = batch,
          checkQuiescent = true
        );
      }
    }
  }

  start state Run {
    entry (p: (cfg: tRbdCfg, phases: int)) {
      cluster = new RbdLockCluster(p.cfg);
      numClients = p.cfg.numClients;
      phasesLeft = p.phases;
      closedC0 = false;
      closedC1 = false;
      closingC0 = false;
      closingC1 = false;
      settled = false;
      LaunchNextPhase();
    }

    on eRbdPhaseDone do {
      if (closingC0) { closedC0 = true; closingC0 = false; }
      if (closingC1) { closedC1 = true; closingC1 = false; }
      LaunchNextPhase();
    }
  }
}

machine TestRbdLockChaosSingle {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 1;
      c.initOldOsdRejectJournaling = true;
      c.chaosMode = true;
      new RbdChaosDriver((cfg = c, phases = 4));
    }
  }
}

machine TestRbdLockChaosMulti {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.numClients = 2;
      c.initOldOsdRejectJournaling = true;
      c.chaosMode = true;
      new RbdChaosDriver((cfg = c, phases = 4));
    }
  }
}
