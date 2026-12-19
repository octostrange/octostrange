// Test drivers, 20 paired Main vs Fix scenarios (15 mined Redmine/Telemetry clusters +
// 5 brand-new unreported defects on main @ 270313dc217), combined stress, and
// 2 unscripted choose(...) multi-rank P chaos drivers.

machine MdsDriver {
  var cluster: MdsCluster;
  var phases: seq[tMdsPhase];
  var curPhase: int;

  fun LaunchPhase() {
    var ph: tMdsPhase;
    if (curPhase >= sizeof(phases)) {
      return;
    }
    ph = phases[curPhase];
    send cluster, eMdsStartPhase, (
      reply = this,
      reqs = ph.reqs,
      drainBeforeCheck = ph.drainBeforeCheck,
      checkQuiescent = ph.checkQuiescent
    );
  }

  start state Run {
    entry (p: (cfg: tMdsCfg, script: seq[tMdsPhase])) {
      cluster = new MdsCluster(p.cfg);
      phases = p.script;
      curPhase = 0;
      LaunchPhase();
    }

    on eMdsPhaseDone do {
      curPhase = curPhase + 1;
      LaunchPhase();
    }
  }
}

fun MkReq(op: tMdsOpKind, rank: int, peer: int, dirId: int, ino: int, client: int, a1: int, a2: int): tMdsReq {
  return (
    op = op,
    rank = rank,
    peer = peer,
    dirId = dirId,
    ino = ino,
    client = client,
    arg1 = a1,
    arg2 = a2
  );
}

fun MdsCfgAllFixed(): tMdsCfg {
  return (
    fixExportCapIdZero = true,
    fixImportAbortSnapEval = true,
    fixFragFinishPinRef = true,
    fixFragRollbackProjVer = true,
    fixSubtreeMapReplay = true,
    fixFileLockRejoining = true,
    fixLockCacheMigrate = true,
    fixGetSessionInst = true,
    fixRenameRollbackRef = true,
    fixUnlinkStrayFirst = true,
    fixRejoinFetchComplete = true,
    fixRejoinWeakOrder = true,
    fixOpenInoLoop = true,
    fixDiscoverSelf = true,
    fixRejoinAuthUndef = true,
    fixImportLogStartAbort = true,
    fixConcForceOpenSess = true,
    fixStaleExportCancel = true,
    fixRejoinWeakNullInode = true,
    fixExportCapsRace = true,
    numRanks = 3,
    numClients = 2,
    numDirs = 3,
    enableBystander = true,
    injectAmbiguousSubtreeMap = false
  );
}

// =========================================================================
// 1. #84822: export_remaining_imported_caps sends cap_id = 0
// =========================================================================

fun ScriptExportCapIdZero(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  p0 += (sizeof(p0), MkReq(OP_EXPORT_REMAINING_CAPS, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsExportCapIdZeroMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixExportCapIdZero = false;
      new MdsDriver((cfg = c, script = ScriptExportCapIdZero()));
    }
  }
}

machine TestMdsExportCapIdZeroFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptExportCapIdZero()));
    }
  }
}

// =========================================================================
// 2. #83865: Import abort / snaplock eval on non-auth inode
// =========================================================================

fun ScriptImportAbortSnapEval(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  var p1: seq[tMdsReq];
  var p2: seq[tMdsReq];
  // Start export of d0 from rank 0 -> rank 1 with snaplock != SYNC (arg1 = 1), 2 ranks (no bystanders)
  p0 += (sizeof(p0), MkReq(OP_EXPORT_START, 0, 1, 0, 0, 0, 1, 0));
  // Step Discover -> DiscoverAck -> Prep -> PrepAck -> ExportDir (lands in IM_LOGGINGSTART with snapEvalPending)
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Advance export messages to IM_LOGGINGSTART, then fail exporter rank 0 so rank 1 runs import_reverse + C_Locker_Eval!
  p1 += (sizeof(p1), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p1 += (sizeof(p1), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p1 += (sizeof(p1), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p1 += (sizeof(p1), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p1, drainBeforeCheck = false, checkQuiescent = false));

  // Fail exporter rank 0 -> import_reverse queues AK_EVAL_WAITER -> Locker::try_eval on non-auth inode!
  p2 += (sizeof(p2), MkReq(OP_RANK_FAIL, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p2, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsImportAbortSnapEvalMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.fixImportAbortSnapEval = false;
      new MdsDriver((cfg = c, script = ScriptImportAbortSnapEval()));
    }
  }
}

machine TestMdsImportAbortSnapEvalFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      new MdsDriver((cfg = c, script = ScriptImportAbortSnapEval()));
    }
  }
}

// =========================================================================
// 3. #83858: Dirfrag split/merge CDir::finish_old_fragment pin/refcount assert
// =========================================================================

fun ScriptFragFinishPinRef(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  var p1: seq[tMdsReq];
  // Local split on rank 0 dir 0 while PIN_REQUEST is held (arg1 = 1), plus replica notify with held pin
  p0 += (sizeof(p0), MkReq(OP_FRAG_SPLIT_START, 0, -1, 0, 0, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p1 += (sizeof(p1), MkReq(OP_FRAG_SPLIT_COMMIT, 0, 1, 0, 0, 0, 0, 0));
  p1 += (sizeof(p1), MkReq(OP_FRAG_NOTIFY_REPLICA, 0, 1, 0, 0, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p1, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsFragFinishPinRefMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixFragFinishPinRef = false;
      new MdsDriver((cfg = c, script = ScriptFragFinishPinRef()));
    }
  }
}

machine TestMdsFragFinishPinRefFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptFragFinishPinRef()));
    }
  }
}

// =========================================================================
// 4. #82968 + NEW BUG 5: rollback_uncommitted_fragments projected_version != version -> encode_export_dir crash
// =========================================================================

fun ScriptFragRollbackProjVer(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  var p1: seq[tMdsReq];
  var p2: seq[tMdsReq];
  var p3: seq[tMdsReq];
  // Split d0 on rank 0 with subfrag mutation before OP_COMMIT (arg2 = 1), then crash rank 0!
  p0 += (sizeof(p0), MkReq(OP_FRAG_SPLIT_START, 0, -1, 0, 0, 0, 0, 1));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p1 += (sizeof(p1), MkReq(OP_RANK_FAIL, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p1, drainBeforeCheck = false, checkQuiescent = false));

  // Replay (runs rollback_uncommitted_fragments!), resolve, rejoin back to ACTIVE
  p2 += (sizeof(p2), MkReq(OP_RANK_RECOVER_REPLAY, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p2, drainBeforeCheck = false, checkQuiescent = false));

  p3 += (sizeof(p3), MkReq(OP_RANK_RECOVER_RESOLVE, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p3, drainBeforeCheck = false, checkQuiescent = false));

  p3 = default(seq[tMdsReq]);
  p3 += (sizeof(p3), MkReq(OP_RANK_RECOVER_REJOIN, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p3, drainBeforeCheck = true, checkQuiescent = false));

  // Export d0 from rank 0 -> rank 1 -> encode_export_dir hits ceph_assert(projected_version == version)!
  p3 = default(seq[tMdsReq]);
  p3 += (sizeof(p3), MkReq(OP_EXPORT_START, 0, 1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p3, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsFragRollbackProjVerMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.fixFragRollbackProjVer = false;
      new MdsDriver((cfg = c, script = ScriptFragRollbackProjVer()));
    }
  }
}

machine TestMdsFragRollbackProjVerFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      new MdsDriver((cfg = c, script = ScriptFragRollbackProjVer()));
    }
  }
}

// =========================================================================
// 5. #82971/#82939: ESubtreeMap / EImportFinish replay subtree mismatch
// =========================================================================

fun ScriptSubtreeMapReplay(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  var p1: seq[tMdsReq];
  var p2: seq[tMdsReq];
  // Log unmatched EImportFinish(true) + fail rank 1 + replay
  p0 += (sizeof(p0), MkReq(OP_SUBTREEMAP_REPLAY_CHECK, 1, 0, 0, 0, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p1 += (sizeof(p1), MkReq(OP_RANK_FAIL, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p1, drainBeforeCheck = false, checkQuiescent = false));

  p2 += (sizeof(p2), MkReq(OP_RANK_RECOVER_REPLAY, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p2, drainBeforeCheck = false, checkQuiescent = false));

  p2 = default(seq[tMdsReq]);
  p2 += (sizeof(p2), MkReq(OP_RANK_RECOVER_RESOLVE, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p2, drainBeforeCheck = false, checkQuiescent = false));

  p2 = default(seq[tMdsReq]);
  p2 += (sizeof(p2), MkReq(OP_RANK_RECOVER_REJOIN, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p2, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsSubtreeMapReplayMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.injectAmbiguousSubtreeMap = true;
      c.fixSubtreeMapReplay = false;
      new MdsDriver((cfg = c, script = ScriptSubtreeMapReplay()));
    }
  }
}

machine TestMdsSubtreeMapReplayFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.injectAmbiguousSubtreeMap = true;
      new MdsDriver((cfg = c, script = ScriptSubtreeMapReplay()));
    }
  }
}

// =========================================================================
// 6. #84409: Locker::handle_file_lock assert on active survivor while STATE_REJOINING
// =========================================================================

fun ScriptFileLockRejoining(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  var p1: seq[tMdsReq];
  // Fail rank 0, recover to REJOIN (survivor rank 1 marks inode 0 STATE_REJOINING!),
  // then rank 0 sends LOCK_AC_LOCK (arg1=1) while rank 1's replica is LOCK_LOCK (arg2=1) BEFORE OP_ACK!
  p0 += (sizeof(p0), MkReq(OP_RANK_FAIL, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REPLAY, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_RESOLVE, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REJOIN, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Send LOCK_AC_LOCK concurrently before OP_ACK clears STATE_REJOINING on survivor rank 1!
  p1 += (sizeof(p1), MkReq(OP_LOCK_SEND_MSG, 0, 1, 0, 0, 0, 1, 1));
  phases += (sizeof(phases), (reqs = p1, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsFileLockRejoiningMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.fixFileLockRejoining = false;
      new MdsDriver((cfg = c, script = ScriptFileLockRejoining()));
    }
  }
}

machine TestMdsFileLockRejoiningFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      new MdsDriver((cfg = c, script = ScriptFileLockRejoining()));
    }
  }
}

// =========================================================================
// 7. #69351: Locker::acquire_locks MDLockCache auth/frozen assertions
// =========================================================================

fun ScriptLockCacheMigrate(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // CREATE op (arg1=1) with lock_cache when inode becomes non-auth (arg2=1) or frozen (arg2=2)
  p0 += (sizeof(p0), MkReq(OP_LOCK_CACHE_OP, 0, -1, 0, 0, 0, 1, 2));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsLockCacheMigrateMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixLockCacheMigrate = false;
      new MdsDriver((cfg = c, script = ScriptLockCacheMigrate()));
    }
  }
}

machine TestMdsLockCacheMigrateFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptLockCacheMigrate()));
    }
  }
}

// =========================================================================
// 8. #60980: MDSRank::get_session inst == imported_session->info.inst
// =========================================================================

fun ScriptGetSessionInst(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Rank 1 force-opens imported session for client 0 with nonce=1 (arg2=1),
  // then client 0 reconnects with new nonce=2 (arg1=2)
  p0 += (sizeof(p0), MkReq(OP_SESSION_RECONNECT, 1, -1, 0, 0, 0, 2, 1));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsGetSessionInstMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixGetSessionInst = false;
      new MdsDriver((cfg = c, script = ScriptGetSessionInst()));
    }
  }
}

machine TestMdsGetSessionInstFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptGetSessionInst()));
    }
  }
}

// =========================================================================
// 9. #83853: Cross-MDS rename peer rollback CInode::put ref_map[by] > 0
// =========================================================================

fun ScriptRenameRollbackRef(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  var p1: seq[tMdsReq];
  // Peer rank 0 starts cross-MDS rename (leader rank 1) with ambiguous peer update (arg1=1)
  p0 += (sizeof(p0), MkReq(OP_PEER_RENAME_START, 0, 1, 0, 0, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Two rollback passes on preserved mdr (ambiguous peer update + subsequent leader abort)
  p1 += (sizeof(p1), MkReq(OP_PEER_RENAME_ABORT, 0, 1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p1, drainBeforeCheck = false, checkQuiescent = false));

  p1 = default(seq[tMdsReq]);
  p1 += (sizeof(p1), MkReq(OP_PEER_RENAME_ABORT, 0, 1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p1, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsRenameRollbackRefMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixRenameRollbackRef = false;
      new MdsDriver((cfg = c, script = ScriptRenameRollbackRef()));
    }
  }
}

machine TestMdsRenameRollbackRefFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptRenameRollbackRef()));
    }
  }
}

// =========================================================================
// 10. #60669: Server::_unlink_local in->first <= straydn->first
// =========================================================================

fun ScriptUnlinkStrayFirst(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  var p1: seq[tMdsReq];
  // Rank 0 creates snap (bumping inode 1's firstSnap on rank 1 while AK_SNAP_SYNC is still in flight!)
  p0 += (sizeof(p0), MkReq(OP_SNAP_CREATE, 0, 1, 1, 1, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Rank 1 runs _unlink_local on inode 1 BEFORE AK_SNAP_SYNC arrives!
  p1 += (sizeof(p1), MkReq(OP_UNLINK_STRAY, 1, -1, 1, 1, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p1, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsUnlinkStrayFirstMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixUnlinkStrayFirst = false;
      new MdsDriver((cfg = c, script = ScriptUnlinkStrayFirst()));
    }
  }
}

machine TestMdsUnlinkStrayFirstFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptUnlinkStrayFirst()));
    }
  }
}

// =========================================================================
// 11. #82399: up:rejoin open_undef_inodes_dirfrags CDir::fetch !is_complete()
// =========================================================================

fun ScriptRejoinFetchComplete(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  p0 += (sizeof(p0), MkReq(OP_RANK_FAIL, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REPLAY, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_RESOLVE, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Mark dir 0 complete & add inode 0 to rejoinUndefInodes, then enter REJOIN
  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_REJOIN_INVENT_UNDEF, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REJOIN, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsRejoinFetchCompleteMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.fixRejoinFetchComplete = false;
      new MdsDriver((cfg = c, script = ScriptRejoinFetchComplete()));
    }
  }
}

machine TestMdsRejoinFetchCompleteFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      new MdsDriver((cfg = c, script = ScriptRejoinFetchComplete()));
    }
  }
}

// =========================================================================
// 12. #82990: handle_cache_rejoin_weak out-of-order/dup (PreFix vs Main @ 270313dc217)
// =========================================================================

fun ScriptRejoinWeakOrder(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Active survivor rank 0 receives duplicate/early OP_WEAK from rank 1 (arg1 = 1)
  p0 += (sizeof(p0), MkReq(OP_REJOIN_SEND_WEAK, 1, 0, 0, -1, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsRejoinWeakOrderPreFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixRejoinWeakOrder = false;
      new MdsDriver((cfg = c, script = ScriptRejoinWeakOrder()));
    }
  }
}

machine TestMdsRejoinWeakOrderMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      // Already patched on upstream main @ 270313dc217!
      new MdsDriver((cfg = c, script = ScriptRejoinWeakOrder()));
    }
  }
}

// =========================================================================
// 13. #84179: Infinite open_ino peer hint / discover retry loop
// =========================================================================

fun ScriptOpenInoLoop(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Rank 0 opens inode 1 with mutual stale hints between rank 1 and rank 2 (arg2 = 1)
  p0 += (sizeof(p0), MkReq(OP_OPEN_INO_START, 0, 1, 1, 1, 0, 0, 1));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsOpenInoLoopMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixOpenInoLoop = false;
      new MdsDriver((cfg = c, script = ScriptOpenInoLoop()));
    }
  }
}

machine TestMdsOpenInoLoopFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptOpenInoLoop()));
    }
  }
}

// =========================================================================
// 14. #84224 + NEW BUG 6c: discover_dir_frag self-discover + discover_path(CInode*) waiter drop
// =========================================================================

fun ScriptDiscoverSelf(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Rank 1 has inode 0 in ambiguous auth (authRank = 1) and calls discover_dir_frag -> MDiscover to self!
  p0 += (sizeof(p0), MkReq(OP_DISCOVER_DIRFRAG, 1, 0, 0, 0, 0, 1, 0));
  // Rank 0 calls discover_path(CInode*) on its own auth inode 0 -> drops onfinish waiter (NEW BUG 6c)!
  p0 += (sizeof(p0), MkReq(OP_DISCOVER_PATH_INODE, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsDiscoverSelfMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixDiscoverSelf = false;
      new MdsDriver((cfg = c, script = ScriptDiscoverSelf()));
    }
  }
}

machine TestMdsDiscoverSelfFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptDiscoverSelf()));
    }
  }
}

// =========================================================================
// 15. #60986: rejoin_send_rejoins ceph_assert(auth >= 0) on CDIR_AUTH_UNDEF
// =========================================================================

fun ScriptRejoinAuthUndef(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Export d0 from rank 0 -> rank 1 (logs EExport on rank 0), crash rank 0,
  // replay sets d0 auth = CDIR_AUTH_UNDEF, resolve leaves it unclaimed (arg1 = 1), rejoin crashes!
  p0 += (sizeof(p0), MkReq(OP_EXPORT_START, 0, 1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_FAIL, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REPLAY, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_RESOLVE, 0, -1, 0, 0, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REJOIN, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsRejoinAuthUndefMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.fixRejoinAuthUndef = false;
      new MdsDriver((cfg = c, script = ScriptRejoinAuthUndef()));
    }
  }
}

machine TestMdsRejoinAuthUndefFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      new MdsDriver((cfg = c, script = ScriptRejoinAuthUndef()));
    }
  }
}

// =========================================================================
// 16. NEW BUG 1 (BRAND-NEW ON 270313dc217!):
// Exporter fails while importer is in IMPORT_LOGGINGSTART ->
// import_reverse erases import_state[df] (no bystanders) + leaks PIN_IMPORTINGCAPS & importing_count ->
// C_MDS_ImportDirLoggedStart -> import_logged_start hits ceph_assert(it != import_state.end())!
// =========================================================================

fun ScriptImportLogStartAbort(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // 2-rank cluster (no bystanders): start export d0 from rank 0 -> rank 1
  p0 += (sizeof(p0), MkReq(OP_EXPORT_START, 0, 1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Deliver exactly 5 messages: Discover, DiscoverAck, Prep, PrepAck, ExportDir
  // Rank 1 is now in IM_LOGGINGSTART with AK_IMPORT_LOGGED_START queued on the bus!
  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Exporter rank 0 fails BEFORE EImportStart flushes -> import_reverse erases import_state[d0]
  // Then drain delivers AK_IMPORT_LOGGED_START -> CRASH on ceph_assert(it != import_state.end())!
  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_FAIL, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsImportLogStartAbortMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.fixImportLogStartAbort = false;
      new MdsDriver((cfg = c, script = ScriptImportLogStartAbort()));
    }
  }
}

machine TestMdsImportLogStartAbortFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      new MdsDriver((cfg = c, script = ScriptImportLogStartAbort()));
    }
  }
}

// =========================================================================
// 17. NEW BUG 2 (BRAND-NEW ON 270313dc217!):
// Concurrent prepare_force_open_sessions across two imports ->
// finish_force_open_sessions (Server.cc:1162) & close_forced_opened_sessions (Server.cc:1193) SIGABRT!
// =========================================================================

fun ScriptConcForceOpenSess(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Exercise both Path 2a (finish with sseq=0 while STATE_OPENING) and Path 2b (close while importingCount > 0)
  p0 += (sizeof(p0), MkReq(OP_FORCE_OPEN_SESSION_RACE, 1, -1, 0, 0, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_FORCE_OPEN_SESSION_RACE, 2, -1, 0, 0, 1, 2, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsConcForceOpenSessMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixConcForceOpenSess = false;
      new MdsDriver((cfg = c, script = ScriptConcForceOpenSess()));
    }
  }
}

machine TestMdsConcForceOpenSessFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptConcForceOpenSess()));
    }
  }
}

// =========================================================================
// 18. NEW BUG 3 (BRAND-NEW ON 270313dc217!):
// Missing tid check in handle_export_cancel (Migrator.cc:2548) & handle_export_notify_ack (Migrator.cc:2268)
// =========================================================================

fun ScriptStaleExportCancel(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Start live export of d0 (rank 0 -> rank 1, gets tid = 2), step into IM_LOGGINGSTART
  p0 += (sizeof(p0), MkReq(OP_EXPORT_START, 0, 1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_STEP_BUS, 0, 0, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Delayed stale MExportDirCancel(dir=0, tid=1) arrives from rank 2 -> crashes handle_export_cancel!
  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_EXPORT_CANCEL_LOCAL, 2, 1, 0, 0, 0, 1, 1));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsStaleExportCancelMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.enableBystander = false;
      c.fixStaleExportCancel = false;
      new MdsDriver((cfg = c, script = ScriptStaleExportCancel()));
    }
  }
}

machine TestMdsStaleExportCancelFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.enableBystander = false;
      new MdsDriver((cfg = c, script = ScriptStaleExportCancel()));
    }
  }
}

// =========================================================================
// 19. NEW BUG 4 (BRAND-NEW ON 270313dc217!):
// handle_cache_rejoin_weak survivor cap_exports null CInode* dereference (MDCache.cc:4607-4621, 6066)
// =========================================================================

fun ScriptRejoinWeakNullInode(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Fail rank 1, recover to REJOIN with cap_exports[ino=0 -> rank 0];
  // meanwhile survivor rank 0 trims/purges inode 0 BEFORE OP_WEAK is handled!
  p0 += (sizeof(p0), MkReq(OP_RANK_FAIL, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REPLAY, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_RESOLVE, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  // Survivor rank 0 trims inode 0 (arg1 = 0) while rank 1 sends OP_WEAK with cap_exports[0 -> 0] (arg1 = 1)
  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_REJOIN_TRIM_INODE, 0, -1, 0, 0, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REJOIN, 1, 0, 0, 0, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = false));
  return phases;
}

machine TestMdsRejoinWeakNullInodeMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      c.fixRejoinWeakNullInode = false;
      new MdsDriver((cfg = c, script = ScriptRejoinWeakNullInode()));
    }
  }
}

machine TestMdsRejoinWeakNullInodeFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.numRanks = 2;
      c.enableBystander = false;
      new MdsDriver((cfg = c, script = ScriptRejoinWeakNullInode()));
    }
  }
}

// =========================================================================
// 20. NEW BUG 6a + 6b (BRAND-NEW ON 270313dc217!):
// MExportCaps in-flight migration race (Migrator.cc:3882-3883) +
// process_imported_caps rejoin_session_map.empty() cap drop (MDCache.cc:5755)
// =========================================================================

fun ScriptExportCapsRace(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Rank 1 sends MExportCaps(ino=0) to rank 0 while rank 0 concurrently exports d0 to rank 2!
  p0 += (sizeof(p0), MkReq(OP_EXPORT_CAPS_SEND, 1, 0, 0, 0, 0, 1, 0));
  p0 += (sizeof(p0), MkReq(OP_REJOIN_TRIM_INODE, 0, 2, 0, 0, 0, 1, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = false));
  return phases;
}

machine TestMdsExportCapsRaceMain {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      c.fixExportCapsRace = false;
      new MdsDriver((cfg = c, script = ScriptExportCapsRace()));
    }
  }
}

machine TestMdsExportCapsRaceFix {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptExportCapsRace()));
    }
  }
}

// =========================================================================
// Combined All-Fixed Multi-Rank Stress Workload
// =========================================================================

fun ScriptAllFixedStress(): seq[tMdsPhase] {
  var phases: seq[tMdsPhase];
  var p0: seq[tMdsReq];
  // Phase 1: 3-rank subtree export d0 (0 -> 1 with bystander 2) + concurrent d2 export (0 -> 2)
  p0 += (sizeof(p0), MkReq(OP_EXPORT_START, 0, 1, 0, 0, 0, 1, 0));
  p0 += (sizeof(p0), MkReq(OP_EXPORT_START, 0, 2, 2, 2, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_SNAP_CREATE, 0, 1, 1, 1, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));

  // Phase 2: Dirfrag split + commit + notify + lock_cache + unlink stray + reconnect
  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_FRAG_SPLIT_START, 1, -1, 0, 0, 0, 1, 1));
  p0 += (sizeof(p0), MkReq(OP_UNLINK_STRAY, 1, -1, 1, 1, 0, 0, 0));
  p0 += (sizeof(p0), MkReq(OP_SESSION_RECONNECT, 1, -1, 0, 0, 0, 2, 0));
  p0 += (sizeof(p0), MkReq(OP_LOCK_CACHE_OP, 1, -1, 1, 1, 0, 1, 2));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = false));

  // Phase 3: Crash rank 1 (while uncommitted frag exists!), recover REPLAY->RESOLVE->REJOIN
  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_FAIL, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REPLAY, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_RESOLVE, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_RANK_RECOVER_REJOIN, 1, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));

  // Phase 4: Cross-MDS peer rename + abort + open_ino + discover + export_remaining_imported_caps
  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_PEER_RENAME_START, 1, 0, 1, 1, 0, 1, 0));
  p0 += (sizeof(p0), MkReq(OP_OPEN_INO_START, 0, 1, 1, 1, 0, 0, 1));
  p0 += (sizeof(p0), MkReq(OP_DISCOVER_DIRFRAG, 1, 0, 0, 0, 0, 1, 0));
  p0 += (sizeof(p0), MkReq(OP_EXPORT_REMAINING_CAPS, 0, -1, 0, 0, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = false, checkQuiescent = false));

  p0 = default(seq[tMdsReq]);
  p0 += (sizeof(p0), MkReq(OP_PEER_RENAME_ABORT, 1, 0, 1, 1, 0, 0, 0));
  phases += (sizeof(phases), (reqs = p0, drainBeforeCheck = true, checkQuiescent = true));
  return phases;
}

machine TestMdsAllFixedStress {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsDriver((cfg = c, script = ScriptAllFixedStress()));
    }
  }
}

// =========================================================================
// Unscripted P Chaos Driver #1: Export / Import / Split / Lock / Session / Failover
// =========================================================================

machine MdsChaosExportLockDriver {
  var cluster: MdsCluster;
  var cfg: tMdsCfg;
  var stepsDone: int;
  var maxSteps: int;
  var cleanupStage: int;
  var cleanupRank: int;

  fun IssueRandomAction() {
    var pick: int;
    var r: int;
    var p: int;
    var d: int;
    var a1: int;
    var a2: int;
    var req: tMdsReq;

    pick = choose(11);
    r = choose(cfg.numRanks);
    p = choose(cfg.numRanks);
    d = choose(3);
    a1 = choose(2);
    a2 = choose(2);

    if (pick == 0) {
      req = MkReq(OP_EXPORT_START, r, p, d, d, 0, a1, 0);
    } else if (pick == 1) {
      req = MkReq(OP_EXPORT_CANCEL_LOCAL, r, p, d, d, 0, choose(3), 1);
    } else if (pick == 2) {
      req = MkReq(OP_FRAG_SPLIT_START, r, -1, d, d, 0, a1, a2);
    } else if (pick == 3) {
      req = MkReq(OP_FRAG_SPLIT_COMMIT, r, p, d, d, 0, 0, 0);
    } else if (pick == 4) {
      req = MkReq(OP_EXPORT_CAPS_SEND, r, p, d, d, 0, 0, 0);
    } else if (pick == 5) {
      req = MkReq(OP_LOCK_SEND_MSG, r, p, d, d, 0, choose(3), 0);
    } else if (pick == 6) {
      req = MkReq(OP_LOCK_CACHE_OP, r, -1, d, d, 0, 1 + a1, choose(3));
    } else if (pick == 7) {
      req = MkReq(OP_SESSION_RECONNECT, r, -1, 0, 0, choose(2), 1 + choose(3), 0);
    } else if (pick == 8) {
      req = MkReq(OP_FORCE_OPEN_SESSION_RACE, r, -1, 0, 0, choose(2), 1 + a1, 0);
    } else if (pick == 9) {
      // Fail a rank OR advance recovery
      if (a1 == 0) {
        req = MkReq(OP_RANK_FAIL, r, -1, 0, 0, 0, 0, 0);
      } else {
        if (choose(3) == 0) {
          req = MkReq(OP_RANK_RECOVER_REPLAY, r, -1, 0, 0, 0, 0, 0);
        } else if (choose(2) == 0) {
          req = MkReq(OP_RANK_RECOVER_RESOLVE, r, -1, 0, 0, 0, 0, 0);
        } else {
          req = MkReq(OP_RANK_RECOVER_REJOIN, r, -1, 0, 0, 0, 0, 0);
        }
      }
    } else {
      // Nondeterministic async bus step (deliver arbitrary FIFO-eligible RPC or journal callback)
      send cluster, eMdsBusStep, (reply = this, idx = -1);
      return;
    }
    send cluster, eMdsRunOp, (reply = this, req = req);
  }

  start state ChaosLoop {
    entry (c: tMdsCfg) {
      cfg = c;
      cluster = new MdsCluster(c);
      stepsDone = 0;
      maxSteps = 14;
      cleanupStage = 0;
      cleanupRank = 0;
      IssueRandomAction();
    }

    on eMdsOpDone do {
      stepsDone = stepsDone + 1;
      if (stepsDone >= maxSteps) {
        goto CleanupRecover;
      } else {
        IssueRandomAction();
      }
    }

    on eMdsBusStepDone do (didWork: bool) {
      stepsDone = stepsDone + 1;
      if (stepsDone >= maxSteps) {
        goto CleanupRecover;
      } else {
        IssueRandomAction();
      }
    }
  }

  state CleanupRecover {
    entry {
      // Drain any survivor-to-survivor exports first (matching MDCache::send_subtree_resolves),
      // then step all ranks cleanly through REPLAY -> RESOLVE -> REJOIN -> Drain -> CheckQuiescence
      send cluster, eMdsDrainBus, this;
    }

    on eMdsDrainDone do {
      if (cleanupStage == 0) {
        cleanupStage = 1;
        cleanupRank = 0;
        send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_REPLAY, cleanupRank, -1, 0, 0, 0, 0, 0));
      } else {
        send cluster, eMdsCheckQuiescence, this;
      }
    }

    on eMdsOpDone do {
      if (cleanupStage == 1) {
        cleanupRank = cleanupRank + 1;
        if (cleanupRank < cfg.numRanks) {
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_REPLAY, cleanupRank, -1, 0, 0, 0, 0, 0));
        } else {
          cleanupStage = 2;
          cleanupRank = 0;
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_RESOLVE, cleanupRank, -1, 0, 0, 0, 0, 0));
        }
      } else if (cleanupStage == 2) {
        cleanupRank = cleanupRank + 1;
        if (cleanupRank < cfg.numRanks) {
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_RESOLVE, cleanupRank, -1, 0, 0, 0, 0, 0));
        } else {
          cleanupStage = 3;
          cleanupRank = 0;
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_REJOIN, cleanupRank, -1, 0, 0, 0, 0, 0));
        }
      } else if (cleanupStage == 3) {
        cleanupRank = cleanupRank + 1;
        if (cleanupRank < cfg.numRanks) {
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_REJOIN, cleanupRank, -1, 0, 0, 0, 0, 0));
        } else {
          cleanupStage = 4;
          send cluster, eMdsDrainBus, this;
        }
      }
    }

    on eMdsQuiescenceDone do {
      goto Done;
    }
  }

  state Done {}
}

machine TestMdsChaosExportLockFailover {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsChaosExportLockDriver(c);
    }
  }
}

// =========================================================================
// Unscripted P Chaos Driver #2: Cross-MDS Rename / Unlink Stray / Rejoin / OpenIno / Discover
// =========================================================================

machine MdsChaosRenameRejoinDriver {
  var cluster: MdsCluster;
  var cfg: tMdsCfg;
  var stepsDone: int;
  var maxSteps: int;
  var cleanupStage: int;
  var cleanupRank: int;

  fun IssueRandomAction() {
    var pick: int;
    var r: int;
    var p: int;
    var d: int;
    var a1: int;
    var a2: int;
    var req: tMdsReq;

    pick = choose(12);
    r = choose(cfg.numRanks);
    p = choose(cfg.numRanks);
    d = choose(3);
    a1 = choose(2);
    a2 = choose(2);

    if (pick == 0) {
      req = MkReq(OP_PEER_RENAME_START, r, p, d, d, 0, a1, a2);
    } else if (pick == 1) {
      req = MkReq(OP_PEER_RENAME_ABORT, r, p, d, d, 0, 0, 0);
    } else if (pick == 2) {
      req = MkReq(OP_SNAP_CREATE, r, p, d, d, 0, 0, 0);
    } else if (pick == 3) {
      req = MkReq(OP_UNLINK_STRAY, r, -1, d, d, 0, 0, 0);
    } else if (pick == 4) {
      req = MkReq(OP_OPEN_INO_START, r, p, d, d, 0, a1, 0);
    } else if (pick == 5) {
      req = MkReq(OP_DISCOVER_DIRFRAG, r, p, d, d, 0, a1, 0);
    } else if (pick == 6) {
      req = MkReq(OP_DISCOVER_PATH_INODE, r, -1, d, d, 0, 0, 0);
    } else if (pick == 7) {
      req = MkReq(OP_EXPORT_START, r, p, d, d, 0, a1, 0);
    } else if (pick == 8) {
      req = MkReq(OP_EXPORT_REMAINING_CAPS, r, -1, d, d, 0, 0, 0);
    } else if (pick == 9) {
      req = MkReq(OP_REJOIN_SEND_WEAK, r, p, d, d, 0, a1, a2);
    } else if (pick == 10) {
      if (a1 == 0) {
        req = MkReq(OP_RANK_FAIL, r, -1, 0, 0, 0, 0, 0);
      } else {
        if (choose(3) == 0) {
          req = MkReq(OP_RANK_RECOVER_REPLAY, r, -1, 0, 0, 0, 0, 0);
        } else if (choose(2) == 0) {
          req = MkReq(OP_RANK_RECOVER_RESOLVE, r, -1, 0, 0, 0, a2, 0);
        } else {
          req = MkReq(OP_RANK_RECOVER_REJOIN, r, p, d, d, 0, a2, 0);
        }
      }
    } else {
      send cluster, eMdsBusStep, (reply = this, idx = -1);
      return;
    }
    send cluster, eMdsRunOp, (reply = this, req = req);
  }

  start state ChaosLoop {
    entry (c: tMdsCfg) {
      cfg = c;
      cluster = new MdsCluster(c);
      stepsDone = 0;
      maxSteps = 14;
      cleanupStage = 0;
      cleanupRank = 0;
      IssueRandomAction();
    }

    on eMdsOpDone do {
      stepsDone = stepsDone + 1;
      if (stepsDone >= maxSteps) {
        goto CleanupRecover;
      } else {
        IssueRandomAction();
      }
    }

    on eMdsBusStepDone do (didWork: bool) {
      stepsDone = stepsDone + 1;
      if (stepsDone >= maxSteps) {
        goto CleanupRecover;
      } else {
        IssueRandomAction();
      }
    }
  }

  state CleanupRecover {
    entry {
      send cluster, eMdsDrainBus, this;
    }

    on eMdsDrainDone do {
      if (cleanupStage == 0) {
        cleanupStage = 1;
        cleanupRank = 0;
        send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_REPLAY, cleanupRank, -1, 0, 0, 0, 0, 0));
      } else {
        send cluster, eMdsCheckQuiescence, this;
      }
    }

    on eMdsOpDone do {
      if (cleanupStage == 1) {
        cleanupRank = cleanupRank + 1;
        if (cleanupRank < cfg.numRanks) {
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_REPLAY, cleanupRank, -1, 0, 0, 0, 0, 0));
        } else {
          cleanupStage = 2;
          cleanupRank = 0;
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_RESOLVE, cleanupRank, -1, 0, 0, 0, 0, 0));
        }
      } else if (cleanupStage == 2) {
        cleanupRank = cleanupRank + 1;
        if (cleanupRank < cfg.numRanks) {
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_RESOLVE, cleanupRank, -1, 0, 0, 0, 0, 0));
        } else {
          cleanupStage = 3;
          cleanupRank = 0;
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_REJOIN, cleanupRank, -1, 0, 0, 0, 0, 0));
        }
      } else if (cleanupStage == 3) {
        cleanupRank = cleanupRank + 1;
        if (cleanupRank < cfg.numRanks) {
          send cluster, eMdsRunOp, (reply = this, req = MkReq(OP_RANK_RECOVER_REJOIN, cleanupRank, -1, 0, 0, 0, 0, 0));
        } else {
          cleanupStage = 4;
          send cluster, eMdsDrainBus, this;
        }
      }
    }

    on eMdsQuiescenceDone do {
      goto Done;
    }
  }

  state Done {}
}

machine TestMdsChaosRenameRejoin {
  start state Init {
    entry {
      var c: tMdsCfg;
      c = MdsCfgAllFixed();
      new MdsChaosRenameRejoinDriver(c);
    }
  }
}
