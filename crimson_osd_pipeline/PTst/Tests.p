// Test drivers and paired Main vs Fix scenarios for Crimson OSD pipeline, OBC, replication, and recovery model

machine OsdDriver {
  var cluster: CrimsonCluster;
  var phases: seq[seq[tOsdReq]];
  var curPhase: int;
  var pendingOps: int;
  var nextOpId: int;

  fun LaunchPhase() {
    var i: int;
    var reqs: seq[tOsdReq];
    if (curPhase >= sizeof(phases)) {
      return;
    }
    reqs = phases[curPhase];
    pendingOps = sizeof(reqs);
    i = 0;
    while (i < sizeof(reqs)) {
      nextOpId = nextOpId + 1;
      send cluster, eOsdRunOp, (reply = this, opId = nextOpId, req = reqs[i]);
      i = i + 1;
    }
  }

  start state Run {
    entry (p: (cfg: tOsdCfg, script: seq[seq[tOsdReq]])) {
      cluster = new CrimsonCluster(p.cfg);
      phases = p.script;
      curPhase = 0;
      pendingOps = 0;
      nextOpId = 0;
      LaunchPhase();
    }

    on eOsdOpDone do (res: (opId: int, ok: bool, rval: int, version: int, val: int, outCount: int)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        curPhase = curPhase + 1;
        LaunchPhase();
      }
    }
  }
}

fun OsdCfgAllFixed(): tOsdCfg {
  return (
    fixEmptyRepopSnapmap = true,
    fixReplicaReadObcRace = true,
    fixCloneLockType = true,
    fixCommittedToWatermark = true,
    fixRequestCommittedBounds = true,
    fixOmapRecoveryCursor = true,
    fixRequeueAppendAndOutdata = true,
    fixUnloadedAndPushLockExcl = true,
    fixRecoveringMapLeaks = true,
    fixStaleEpochAndLcod = true,
    fixErrorLogInterruptible = true,
    fixErrorLogSubmitCaptures = true,
    fixStandaloneDeleteFlush = true,
    fixRecoverObjectEnoent = true,
    replicaIsBackfillTarget = false
  );
}

fun R(kind: tOsdOpKind, oid: int, val: int, reqId: int, shard: int): tOsdReq {
  return (kind = kind, oid = oid, val = val, reqId = reqId, targetShard = shard);
}

fun O1(a: tOsdReq): seq[tOsdReq] {
  var s: seq[tOsdReq];
  s += (0, a);
  return s;
}

fun O2(a: tOsdReq, b: tOsdReq): seq[tOsdReq] {
  var s: seq[tOsdReq];
  s += (0, a);
  s += (1, b);
  return s;
}

fun O3(a: tOsdReq, b: tOsdReq, c: tOsdReq): seq[tOsdReq] {
  var s: seq[tOsdReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  return s;
}

// ============================================================================
// 1. OSD BUG-1: Empty MOSDRepOp + Clone sets transaction_applied=true ->
//    replica skips missing set & advances last_complete -> failover data loss!
// ============================================================================
fun ScriptEmptyRepopClone(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O1(R(OSD_OP_CLONE_WRITE, 0, 200, 1, 0)));
  sc += (sizeof(sc), O1(R(OSD_OP_PRIMARY_FAILOVER, 0, 0, 0, 0)));
  return sc;
}

machine TestOsdEmptyRepopCloneMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixEmptyRepopSnapmap = false;
      c.replicaIsBackfillTarget = true;
      new OsdDriver((cfg = c, script = ScriptEmptyRepopClone()));
    }
  }
}

machine TestOsdEmptyRepopCloneFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.replicaIsBackfillTarget = true;
      new OsdDriver((cfg = c, script = ScriptEmptyRepopClone()));
    }
  }
}

// ============================================================================
// 2. OSD BUG-2: Replica read vs MOSDRepOp clear_repop_obc race ->
//    permanent stale OBC cache poisoning / torn metadata+data / uncommitted read!
// ============================================================================
fun ScriptReplicaReadRace(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_WRITE, 0, 222, 1, 0),
    R(OSD_OP_BALANCE_READ, 0, 0, 2, 1)
  ));
  sc += (sizeof(sc), O1(R(OSD_OP_BALANCE_READ, 0, 0, 3, 1)));
  return sc;
}

machine TestOsdReplicaReadMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixReplicaReadObcRace = false;
      new OsdDriver((cfg = c, script = ScriptReplicaReadRace()));
    }
  }
}

machine TestOsdReplicaReadFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptReplicaReadRace()));
    }
  }
}

// ============================================================================
// 3. OSD BUG-3: ObjectContextLoader::load_and_lock_clone downgrades RWWRITE -> RWREAD!
//    SnapTrimObjSubEvent mutates head snapset & deletes clone concurrently with RWREAD!
// ============================================================================
fun ScriptCloneLockRace(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_SNAPTRIM_CLONE, 1, 0, 1, 0),
    R(OSD_OP_CLONE_READ, 1, 0, 2, 0)
  ));
  return sc;
}

machine TestOsdCloneLockMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixCloneLockType = false;
      new OsdDriver((cfg = c, script = ScriptCloneLockRace()));
    }
  }
}

machine TestOsdCloneLockFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptCloneLockRace()));
    }
  }
}

// ============================================================================
// 4. OSD BUG-4a: Out-of-order complete_write advances pg_committed_to past
//    earlier uncommitted write!
// ============================================================================
fun ScriptCommittedToOoo(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_WRITE, 0, 111, 10, 0),
    R(OSD_OP_WRITE, 2, 222, 11, 0)
  ));
  return sc;
}

machine TestOsdCommittedToMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixCommittedToWatermark = false;
      new OsdDriver((cfg = c, script = ScriptCommittedToOoo()));
    }
  }
}

machine TestOsdCommittedToFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptCommittedToOoo()));
    }
  }
}

// ============================================================================
// 5. OSD BUG-4b: ReplicatedBackend::request_committed OOB iterator dereference / crash
//    when v_later is absent from pending_trans (finished OOO or error-logged op) while v_earlier is pending!
// ============================================================================
fun ScriptRequestCommittedOob(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O3(
    R(OSD_OP_WRITE, 0, 111, 20, 0),
    R(OSD_OP_ERROR_LOG_WRITE, 2, 0, 21, 0),
    R(OSD_OP_DUP_REQ, 2, 0, 21, 0)
  ));
  return sc;
}

machine TestOsdReqCommittedMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixRequestCommittedBounds = false;
      new OsdDriver((cfg = c, script = ScriptRequestCommittedOob()));
    }
  }
}

machine TestOsdReqCommittedFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptRequestCommittedOob()));
    }
  }
}

// ============================================================================
// 6a. OSD BUG-5a: Multi-chunk OMAP recovery infinite loop (omap_recovered_to never updated)
// ============================================================================
fun ScriptOmapRecovery(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O1(R(OSD_OP_RECOVERY_OMAP, 0, 0, 1, 0)));
  return sc;
}

machine TestOsdOmapRecovMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixOmapRecoveryCursor = false;
      new OsdDriver((cfg = c, script = ScriptOmapRecovery()));
    }
  }
}

machine TestOsdOmapRecovFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptOmapRecovery()));
    }
  }
}

// ============================================================================
// 6b. OSD BUG-5b: OMAP recovery UPPER_BOUND seek on "" silently drops empty key ""
// ============================================================================
fun ScriptOmapEmptyKey(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O1(R(OSD_OP_RECOVERY_OMAP, 0, 1, 1, 0)));
  return sc;
}

machine TestOsdOmapEmptyKeyMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixOmapRecoveryCursor = false;
      new OsdDriver((cfg = c, script = ScriptOmapEmptyKey()));
    }
  }
}

machine TestOsdOmapEmptyKeyFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptOmapEmptyKey()));
    }
  }
}

// ============================================================================
// 7a. OSD BUG-7a: Interval-change requeue breaks APPEND (-EINVAL via std::move indata)
// ============================================================================
fun ScriptRequeueAppend(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_APPEND, 0, 333, 30, 0),
    R(OSD_OP_INTERVAL_CHANGE, 0, 1, 0, 0)
  ));
  return sc;
}

machine TestOsdRequeueAppendMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixRequeueAppendAndOutdata = false;
      new OsdDriver((cfg = c, script = ScriptRequeueAppend()));
    }
  }
}

machine TestOsdRequeueAppendFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptRequeueAppend()));
    }
  }
}

// ============================================================================
// 7b. OSD BUG-7b: Interval-change requeue duplicates osd_op.outdata on read/stat ops
// ============================================================================
fun ScriptRequeueOutdata(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_STAT_READ, 0, 0, 31, 0),
    R(OSD_OP_INTERVAL_CHANGE, 0, 1, 0, 0)
  ));
  return sc;
}

machine TestOsdRequeueOutdataMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixRequeueAppendAndOutdata = false;
      new OsdDriver((cfg = c, script = ScriptRequeueOutdata()));
    }
  }
}

machine TestOsdRequeueOutdataFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptRequeueOutdata()));
    }
  }
}

// ============================================================================
// 8a. OSD BUG-9: Unloaded OBC try_lock_cached_obc_for_read -> load_and_lock_head
//     lock_excl_sync() ceph_assert crash!
// ============================================================================
fun ScriptUnloadedLockCrash(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_CLONE_OVERLAP, 2, 0, 40, 0),
    R(OSD_OP_CLONE_OVERLAP, 2, 1, 41, 0)
  ));
  return sc;
}

machine TestOsdUnloadedLockMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixUnloadedAndPushLockExcl = false;
      new OsdDriver((cfg = c, script = ScriptUnloadedLockCrash()));
    }
  }
}

machine TestOsdUnloadedLockFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptUnloadedLockCrash()));
    }
  }
}

// ============================================================================
// 8b. OSD BUG-10a: Multi-chunk push leaves OBC unlocked between chunks ->
//     handle_push final chunk lock_excl_sync() ceph_assert crash!
// ============================================================================
fun ScriptPushLockCrash(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_RECOVERY_PUSH, 2, 0, 42, 1),
    R(OSD_OP_CLONE_OVERLAP, 2, 1, 43, 1)
  ));
  return sc;
}

machine TestOsdPushLockMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixUnloadedAndPushLockExcl = false;
      new OsdDriver((cfg = c, script = ScriptPushLockCrash()));
    }
  }
}

machine TestOsdPushLockFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptPushLockCrash()));
    }
  }
}

// ============================================================================
// 8c. OSD BUG-10b: local_recover_delete / handle_backfill_remove leaves stale OBC!
// ============================================================================
fun ScriptRecovDelStaleObc(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O1(R(OSD_OP_RECOVERY_DEL, 0, 0, 44, 1)));
  return sc;
}

machine TestOsdRecovDelObcMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixUnloadedAndPushLockExcl = false;
      new OsdDriver((cfg = c, script = ScriptRecovDelStaleObc()));
    }
  }
}

machine TestOsdRecovDelObcFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptRecovDelStaleObc()));
    }
  }
}

// ============================================================================
// 9. OSD BUG-11: Permanent recovering map leak on early exit -> client hang!
// ============================================================================
fun ScriptRecoveryLeak(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O1(R(OSD_OP_RECOVERY_LEAK, 0, 0, 50, 0)));
  return sc;
}

machine TestOsdRecovLeakMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixRecoveringMapLeaks = false;
      new OsdDriver((cfg = c, script = ScriptRecoveryLeak()));
    }
  }
}

machine TestOsdRecovLeakFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptRecoveryLeak()));
    }
  }
}

// ============================================================================
// 10a. OSD BUG-12a: LogMissingRequestReply missing can_discard_replica_op ->
//      stale-epoch reply hits ceph_abort_msg("got reply on unknown tid")!
// ============================================================================
fun ScriptStaleLogMissing(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_ERROR_LOG_WRITE, 2, 0, 61, 0),
    R(OSD_OP_INTERVAL_CHANGE, 0, 1, 0, 0)
  ));
  return sc;
}

machine TestOsdStaleLogMissMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixStaleEpochAndLcod = false;
      new OsdDriver((cfg = c, script = ScriptStaleLogMissing()));
    }
  }
}

machine TestOsdStaleLogMissFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptStaleLogMissing()));
    }
  }
}

// ============================================================================
// 10b. OSD BUG-12b: PGPCTRequest missing can_discard_replica_op ->
//      stale-epoch MOSDPGPCT advances pg_committed_to!
// ============================================================================
fun ScriptStalePct(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O1(R(OSD_OP_INTERVAL_CHANGE, 0, 0, 0, 0)));
  return sc;
}

machine TestOsdStalePctMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixStaleEpochAndLcod = false;
      new OsdDriver((cfg = c, script = ScriptStalePct()));
    }
  }
}

machine TestOsdStalePctFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptStalePct()));
    }
  }
}

// ============================================================================
// 10c. OSD BUG-13: Replica PG::handle_rep_op advances last_complete_ondisk
//      synchronously BEFORE with_store_do_transaction commits!
// ============================================================================
fun ScriptPrematureLcod(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O1(R(OSD_OP_WRITE, 0, 444, 62, 0)));
  return sc;
}

machine TestOsdPrematureLcodMain {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixStaleEpochAndLcod = false;
      new OsdDriver((cfg = c, script = ScriptPrematureLcod()));
    }
  }
}

machine TestOsdPrematureLcodFix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptPrematureLcod()));
    }
  }
}

// ============================================================================
// 11. Combined All-Fixed Stress Scenario
// ============================================================================
fun ScriptOsdAllFixedStress(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O3(
    R(OSD_OP_CLONE_WRITE, 0, 200, 100, 0),
    R(OSD_OP_WRITE, 2, 300, 101, 0),
    R(OSD_OP_BALANCE_READ, 0, 0, 102, 1)
  ));
  sc += (sizeof(sc), O3(
    R(OSD_OP_SNAPTRIM_CLONE, 1, 0, 103, 0),
    R(OSD_OP_CLONE_READ, 1, 0, 104, 0),
    R(OSD_OP_RECOVERY_OMAP, 0, 0, 105, 0)
  ));
  sc += (sizeof(sc), O3(
    R(OSD_OP_APPEND, 0, 400, 106, 0),
    R(OSD_OP_ERROR_LOG_WRITE, 2, 0, 107, 0),
    R(OSD_OP_INTERVAL_CHANGE, 0, 0, 0, 0)
  ));
  sc += (sizeof(sc), O3(
    R(OSD_OP_DUP_REQ, 2, 0, 107, 0),
    R(OSD_OP_RECOVERY_LEAK, 0, 0, 108, 0),
    R(OSD_OP_PRIMARY_FAILOVER, 0, 0, 0, 0)
  ));
  return sc;
}

machine TestOsdAllFixedStress {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.replicaIsBackfillTarget = true;
      new OsdDriver((cfg = c, script = ScriptOsdAllFixedStress()));
    }
  }
}

// ============================================================================
// Historical #72342 (b44c41f0 / fix PR #70648 50dedec41e):
// PG::complete_error_log() invokes peering_state.complete_write(v, lc) out of
// order ahead of an earlier uncommitted ReplicatedBackend write, advancing
// pg_committed_to past uncommitted versions!
// ============================================================================
fun ScriptT_72342(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O2(
    R(OSD_OP_WRITE, 0, 111, 82, 0),
    R(OSD_OP_ERROR_LOG_PRIMARY, 2, 0, 83, 0)
  ));
  return sc;
}

machine TestOsdT_72342_Post {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixCommittedToWatermark = false;
      new OsdDriver((cfg = c, script = ScriptT_72342()));
    }
  }
}

machine TestOsdT_72342_Fix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      new OsdDriver((cfg = c, script = ScriptT_72342()));
    }
  }
}

// ============================================================================
// Historical #70501 (360e6503 / fix PR #67925 011f9d6c9c):
// BackfillState::enqueue_standalone_delete omits maybe_flush() -> delayed
// MOSDPGBackfillRemove strands ghost object or fires after subsequent recreate
// push on multi-chunk backfill -> silent data loss on active+clean!
// ============================================================================
fun ScriptT_70501(): seq[seq[tOsdReq]] {
  var sc: seq[seq[tOsdReq]];
  sc += (sizeof(sc), O1(R(OSD_OP_BACKFILL_INIT, 0, 1, 210, 0)));
  sc += (sizeof(sc), O3(
    R(OSD_OP_BACKFILL_DELETE, 0, 0, 211, 0),
    R(OSD_OP_BACKFILL_RECREATE, 0, 333, 212, 0),
    R(OSD_OP_BACKFILL_START, 0, 0, 213, 0)
  ));
  sc += (sizeof(sc), O1(R(OSD_OP_BACKFILL_VERIFY, 0, 0, 214, 0)));
  return sc;
}

machine TestOsdT_70501_Post {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixStandaloneDeleteFlush = false;
      c.fixRecoverObjectEnoent = true;
      new OsdDriver((cfg = c, script = ScriptT_70501()));
    }
  }
}

machine TestOsdT_70501_Fix {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.fixStandaloneDeleteFlush = true;
      c.fixRecoverObjectEnoent = true;
      new OsdDriver((cfg = c, script = ScriptT_70501()));
    }
  }
}

// ============================================================================
// Unscripted choose(...) Chaos Drivers (AllFixed)
// ============================================================================
machine OsdChaosDriver {
  var cluster: CrimsonCluster;
  var phasesLeft: int;
  var peeringBackfillMode: bool;
  var pendingOps: int;
  var nextOpId: int;
  var nextReqId: int;
  var nextVal: int;
  var recentReqIds: seq[int];
  var bfInited: bool;
  var bfStarted: bool;
  var bfStartOpId: int;
  var bfCompleted: bool;
  var bfVerified: bool;
  var bfInterrupted: bool;
  var settled: bool;

  fun NextReqId(): int {
    nextReqId = nextReqId + 1;
    if (sizeof(recentReqIds) < 8) {
      recentReqIds += (sizeof(recentReqIds), nextReqId);
    } else {
      recentReqIds[nextReqId % 8] = nextReqId;
    }
    return nextReqId;
  }

  fun PickRecentReqId(): int {
    if (sizeof(recentReqIds) == 0) {
      return NextReqId();
    }
    return recentReqIds[choose(sizeof(recentReqIds))];
  }

  fun PickHeadOid(): int {
    if ($) { return 0; }
    return 2;
  }

  fun PickAnyOid(): int {
    return choose(3);
  }

  fun RandClientRecoveryOp(): tOsdReq {
    var k: int;
    var oid: int;
    var rid: int;
    var sh: int;
    nextVal = nextVal + 7;
    k = choose(17);
    if (k == 0) {
      oid = PickHeadOid();
      rid = NextReqId();
      return R(OSD_OP_WRITE, oid, nextVal, rid, 0);
    } else if (k == 1) {
      rid = NextReqId();
      return R(OSD_OP_CLONE_WRITE, 0, nextVal, rid, 0);
    } else if (k == 2) {
      oid = PickHeadOid();
      rid = NextReqId();
      return R(OSD_OP_ERROR_LOG_WRITE, oid, 0, rid, 0);
    } else if (k == 3) {
      oid = PickHeadOid();
      rid = NextReqId();
      return R(OSD_OP_ERROR_LOG_PRIMARY, oid, 0, rid, 0);
    } else if (k == 4) {
      oid = PickHeadOid();
      rid = PickRecentReqId();
      return R(OSD_OP_DUP_REQ, oid, 0, rid, 0);
    } else if (k == 5) {
      oid = PickHeadOid();
      return R(OSD_OP_BALANCE_READ, oid, 0, NextReqId(), 1);
    } else if (k == 6) {
      oid = PickHeadOid();
      return R(OSD_OP_STAT_READ, oid, 0, NextReqId(), 0);
    } else if (k == 7) {
      oid = PickHeadOid();
      return R(OSD_OP_APPEND, oid, nextVal, NextReqId(), 0);
    } else if (k == 8) {
      return R(OSD_OP_SNAPTRIM_CLONE, 1, 0, NextReqId(), 0);
    } else if (k == 9) {
      return R(OSD_OP_CLONE_READ, 1, 0, NextReqId(), 0);
    } else if (k == 10) {
      oid = PickAnyOid();
      sh = choose(2);
      return R(OSD_OP_SCRUB_CHUNK, oid, 0, NextReqId(), sh);
    } else if (k == 11) {
      oid = choose(2); // head 0 or clone 1
      return R(OSD_OP_SCRUB_DIGEST, oid, 0, NextReqId(), 0);
    } else if (k == 12) {
      // Multi-chunk OMAP recovery (val=0: 2 normal keys + ""; val=1: "" only)
      return R(OSD_OP_RECOVERY_OMAP, 0, choose(2), NextReqId(), 0);
    } else if (k == 13) {
      return R(OSD_OP_RECOVERY_PUSH, 2, 0, NextReqId(), 1);
    } else if (k == 14) {
      return R(OSD_OP_RECOVERY_DEL, 2, 0, NextReqId(), 1);
    } else if (k == 15) {
      oid = PickHeadOid();
      return R(OSD_OP_RECOVERY_LEAK, oid, 0, NextReqId(), 0);
    } else {
      // Same-primary interval change (val=0 sends stale MOSDPGPCT, val=1 no PCT)
      return R(OSD_OP_INTERVAL_CHANGE, 0, choose(2), 0, 0);
    }
  }

  fun RandPeeringBackfillOp(): tOsdReq {
    var k: int;
    var oid: int;
    var rid: int;
    var sh: int;
    nextVal = nextVal + 11;
    // If backfill is initialized and not yet started, bias towards starting it
    if (bfInited && !bfStarted && choose(3) == 0) {
      bfStarted = true;
      return R(OSD_OP_BACKFILL_START, 0, 0, NextReqId(), 0);
    }
    k = choose(16);
    if (k == 0) {
      return R(OSD_OP_CLONE_WRITE, 0, nextVal, NextReqId(), 0);
    } else if (k == 1) {
      oid = PickHeadOid();
      return R(OSD_OP_WRITE, oid, nextVal, NextReqId(), 0);
    } else if (k == 2) {
      if (bfInited) {
        return R(OSD_OP_BACKFILL_DELETE, 0, 0, NextReqId(), 0);
      }
      return R(OSD_OP_RECOVERY_DEL, 2, 0, NextReqId(), 1);
    } else if (k == 3) {
      if (bfInited) {
        return R(OSD_OP_BACKFILL_RECREATE, 0, nextVal, NextReqId(), 0);
      }
      return R(OSD_OP_WRITE, 0, nextVal, NextReqId(), 0);
    } else if (k == 4 || k == 5) {
      // Heavy peering interval changes & stale MOSDPGPCT
      if (bfStarted && !bfVerified) {
        bfInterrupted = true;
      }
      return R(OSD_OP_INTERVAL_CHANGE, 0, choose(2), 0, 0);
    } else if (k == 6) {
      oid = PickHeadOid();
      rid = NextReqId();
      return R(OSD_OP_ERROR_LOG_PRIMARY, oid, 0, rid, 0);
    } else if (k == 7) {
      oid = PickHeadOid();
      rid = NextReqId();
      return R(OSD_OP_ERROR_LOG_WRITE, oid, 0, rid, 0);
    } else if (k == 8) {
      oid = PickHeadOid();
      rid = PickRecentReqId();
      return R(OSD_OP_DUP_REQ, oid, 0, rid, 0);
    } else if (k == 9) {
      return R(OSD_OP_APPEND, PickHeadOid(), nextVal, NextReqId(), 0);
    } else if (k == 10) {
      return R(OSD_OP_STAT_READ, PickHeadOid(), 0, NextReqId(), 0);
    } else if (k == 11) {
      return R(OSD_OP_BALANCE_READ, PickHeadOid(), 0, NextReqId(), 1);
    } else if (k == 12) {
      oid = PickAnyOid();
      sh = choose(2);
      return R(OSD_OP_SCRUB_CHUNK, oid, 0, NextReqId(), sh);
    } else if (k == 13) {
      return R(OSD_OP_SCRUB_DIGEST, choose(2), 0, NextReqId(), 0);
    } else if (k == 14) {
      return R(OSD_OP_RECOVERY_OMAP, 0, choose(2), NextReqId(), 0);
    } else {
      if ($) {
        return R(OSD_OP_SNAPTRIM_CLONE, 1, 0, NextReqId(), 0);
      }
      return R(OSD_OP_CLONE_READ, 1, 0, NextReqId(), 0);
    }
  }

  fun LaunchNextPhase() {
    var batch: seq[tOsdReq];
    var nOps: int;
    var i: int;
    var req: tOsdReq;

    if (bfCompleted && !bfVerified && !bfInterrupted) {
      bfVerified = true;
      pendingOps = 1;
      nextOpId = nextOpId + 1;
      send cluster, eOsdRunOp, (
        reply = this,
        opId = nextOpId,
        req = R(OSD_OP_BACKFILL_VERIFY, 0, 0, NextReqId(), 0)
      );
      return;
    }

    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      nOps = 2 + choose(2); // 2..3 concurrent operations per phase
      i = 0;
      while (i < nOps) {
        if (peeringBackfillMode) {
          req = RandPeeringBackfillOp();
        } else {
          req = RandClientRecoveryOp();
        }
        batch += (sizeof(batch), req);
        i = i + 1;
      }
      pendingOps = sizeof(batch);
      i = 0;
      while (i < sizeof(batch)) {
        nextOpId = nextOpId + 1;
        if (batch[i].kind == OSD_OP_BACKFILL_START) {
          bfStartOpId = nextOpId;
        }
        send cluster, eOsdRunOp, (reply = this, opId = nextOpId, req = batch[i]);
        i = i + 1;
      }
      return;
    }

    if (!settled) {
      settled = true;
      batch = default(seq[tOsdReq]);
      batch += (sizeof(batch), R(OSD_OP_PRIMARY_FAILOVER, 0, 0, 0, 0));
      pendingOps = sizeof(batch);
      i = 0;
      while (i < sizeof(batch)) {
        nextOpId = nextOpId + 1;
        send cluster, eOsdRunOp, (reply = this, opId = nextOpId, req = batch[i]);
        i = i + 1;
      }
    }
  }

  start state Run {
    entry (p: (cfg: tOsdCfg, phases: int, peeringBackfillMode: bool)) {
      cluster = new CrimsonCluster(p.cfg);
      phasesLeft = p.phases;
      peeringBackfillMode = p.peeringBackfillMode;
      pendingOps = 0;
      nextOpId = 0;
      nextReqId = 500;
      nextVal = 1000;
      recentReqIds = default(seq[int]);
      bfInited = false;
      bfStarted = false;
      bfStartOpId = -1;
      bfCompleted = false;
      bfVerified = false;
      bfInterrupted = false;
      settled = false;

      if (peeringBackfillMode && $) {
        bfInited = true;
        pendingOps = 1;
        nextOpId = nextOpId + 1;
        send cluster, eOsdRunOp, (
          reply = this,
          opId = nextOpId,
          req = R(OSD_OP_BACKFILL_INIT, 0, choose(2), NextReqId(), 0)
        );
      } else {
        LaunchNextPhase();
      }
    }

    on eOsdOpDone do (res: (opId: int, ok: bool, rval: int, version: int, val: int, outCount: int)) {
      if (res.opId == bfStartOpId && res.ok) {
        bfCompleted = true;
      }
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        LaunchNextPhase();
      }
    }
  }
}

machine TestOsdChaosClientRecovery {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.replicaIsBackfillTarget = $;
      new OsdChaosDriver((cfg = c, phases = 6 + choose(3), peeringBackfillMode = false));
    }
  }
}

machine TestOsdChaosPeeringBackfill {
  start state Init {
    entry {
      var c: tOsdCfg;
      c = OsdCfgAllFixed();
      c.replicaIsBackfillTarget = true;
      new OsdChaosDriver((cfg = c, phases = 6 + choose(3), peeringBackfillMode = true));
    }
  }
}
