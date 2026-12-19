// Scripted paired Main vs Fix test drivers and unscripted choose(...) chaos drivers
// for Classic OSD Fast EC & PrimaryLogPG model (ceph/ceph main @ 270313dc217).

fun CfgAllFixed(): tCfg {
  return (
    fixEvalRepopOrder = true,
    fixLogOnlyProjectedLog = true,
    fixPwlcRollbackRange = true,
    fixEcReplicaBalanceRead = true,
    fixGetMissingDrop = true,
    fixFastEcActingBackfill = true,
    fixMclockBackfillRemoveOrder = true,
    fixDegradedSnapReadOrder = true,
    fixReplicaMtrimClamp = true,
    fixEcOmapEmptyKeySeek = true,
    fixCompoundReadEagain = true,
    fixOutOfOrderPct = true,
    fixFailedPullSnapBlock = true,
    shard2IsBackfillTarget = false,
    mclockEnabled = true
  );
}

fun MkOp(kind: tOpKind, cid: int, oid: int, tid: int, reqId: int, val: int): tClientOp {
  return (kind = kind, clientId = cid, oid = oid, tid = tid, reqId = reqId, val = val);
}

fun S1(a: tClientOp): seq[tClientOp] {
  var s: seq[tClientOp];
  s += (0, a);
  return s;
}

fun S2(a: tClientOp, b: tClientOp): seq[tClientOp] {
  var s: seq[tClientOp];
  s += (0, a);
  s += (1, b);
  return s;
}

fun S3(a: tClientOp, b: tClientOp, c: tClientOp): seq[tClientOp] {
  var s: seq[tClientOp];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  return s;
}

fun S4(a: tClientOp, b: tClientOp, c: tClientOp, d: tClientOp): seq[tClientOp] {
  var s: seq[tClientOp];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  return s;
}

// ============================================================================
// Scripted Phase Driver
// ============================================================================
machine ScriptDriver {
  var primary: PrimaryOsd;
  var phases: seq[seq[tClientOp]];
  var curPhase: int;
  var pendingOps: int;
  var nextOpId: int;

  fun LaunchPhase() {
    var i: int;
    var ops: seq[tClientOp];
    if (curPhase >= sizeof(phases)) {
      return;
    }
    ops = phases[curPhase];
    pendingOps = sizeof(ops);
    i = 0;
    while (i < sizeof(ops)) {
      nextOpId = nextOpId + 1;
      send primary, eDriverOp, (reply = this, opId = nextOpId, op = ops[i]);
      i = i + 1;
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, script: seq[seq[tClientOp]])) {
      primary = new PrimaryOsd(p.cfg);
      phases = p.script;
      curPhase = 0;
      pendingOps = 0;
      nextOpId = 0;
      LaunchPhase();
    }

    on eDriverOpDone do (res: (opId: int, ok: bool, rval: int, ver: int, seenVal: int)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        curPhase = curPhase + 1;
        LaunchPhase();
      }
    }
  }
}

// ============================================================================
// 1. #84325: Fast EC PrimaryLogPG::eval_repop
//    assert(waiting_for_ondisk.begin()->first == repop->v) when later log-only
//    write (v2) commits before earlier partial/fast write (v1) while both have
//    dup waiters queued in waiting_for_ondisk!
// ============================================================================
fun ScriptEvalRepopOrder(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  // Submit partial write W1 (reqId=10), dup of W1, log-only W2 (reqId=11), dup of W2 in one burst
  sc += (sizeof(sc), S4(
    MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 1, 10, 200),
    MkOp(OP_DUP_RESEND, 1, 0, 1, 10, 0),
    MkOp(OP_LOG_ONLY_ERROR, 1, 0, 2, 11, 0),
    MkOp(OP_DUP_RESEND, 1, 0, 2, 11, 0)
  ));
  sc += (sizeof(sc), S1(MkOp(OP_VERIFY_CONSISTENCY, 1, 0, 0, 0, 0)));
  return sc;
}

machine TestEvalRepopOrderMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixEvalRepopOrder = false;
      new ScriptDriver((cfg = c, script = ScriptEvalRepopOrder()));
    }
  }
}

machine TestEvalRepopOrderFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptEvalRepopOrder()));
    }
  }
}

// ============================================================================
// 2. #84324: EC log-only writes invisible to dup detection until earlier write
//    completes its RMW read -> dup re-executes out of order ("out of order op")!
// ============================================================================
fun ScriptLogOnlyDupDetect(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  // W1 (tid=1, reqId=20) parks in ECExtentCache::waiting_ops awaiting RMW read
  sc += (sizeof(sc), S1(MkOp(OP_PARTIAL_RMW_READ, 1, 0, 1, 20, 201)));
  // W2 (tid=2, reqId=21) log-only error defers merge_new_log_entries in add_on_write
  sc += (sizeof(sc), S1(MkOp(OP_LOG_ONLY_ERROR, 1, 0, 2, 21, 0)));
  // W3 (tid=3, reqId=22) newer write advances client debug_op_order to tid=3
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 3, 22, 202)));
  // Duplicate resend of W2 (tid=2, reqId=21) arrives before W1 finishes RMW read!
  sc += (sizeof(sc), S1(MkOp(OP_DUP_RESEND, 1, 0, 2, 21, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_FINISH_RMW_READ, 1, 0, 0, 0, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_VERIFY_CONSISTENCY, 1, 0, 0, 0, 0)));
  return sc;
}

machine TestLogOnlyDupDetectMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixLogOnlyProjectedLog = false;
      new ScriptDriver((cfg = c, script = ScriptLogOnlyDupDetect()));
    }
  }
}

machine TestLogOnlyDupDetectFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptLogOnlyDupDetect()));
    }
  }
}

// ============================================================================
// 3. #83363: Rolling back EC partial write range (pwlc) clobbers pwlc.first ->
//    PeeringState::Stray::react(MInfoRec) FAILED ceph_assert(ps->info.last_update >= pwlc.first)!
// ============================================================================
fun ScriptPwlcRollbackGap(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  // Full write v2 establishes shard 2 disk last_update = 2
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 1, 30, 300)));
  // Two partial writes v3 & v4 skipping non-primary shard 2 -> pwlc[2] = (2, 4)
  sc += (sizeof(sc), S1(MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 2, 31, 301)));
  sc += (sizeof(sc), S1(MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 3, 32, 302)));
  // Peering rolls back divergent v4 -> v3 via consider_adjusting_pwlc(3) + sends MInfoRec(3) to shard 2!
  sc += (sizeof(sc), S1(MkOp(OP_PEER_PWLC_ROLLBACK, 1, 0, 0, 0, 0)));
  return sc;
}

machine TestPwlcRollbackGapMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixPwlcRollbackRange = false;
      new ScriptDriver((cfg = c, script = ScriptPwlcRollbackGap()));
    }
  }
}

machine TestPwlcRollbackGapFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptPwlcRollbackGap()));
    }
  }
}

// ============================================================================
// 4. #83357: EC replica handling BALANCE_READS/LOCALIZE_READS hits
//    PrimaryLogPG.h:425 FAILED ceph_assert(m) in get_shard_missing()!
// ============================================================================
fun ScriptEcReplicaBalanceRead(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 1, 40, 400)));
  sc += (sizeof(sc), S1(MkOp(OP_REPLICA_BALANCE_READ, 1, 0, 2, 41, 0)));
  return sc;
}

machine TestEcReplicaBalanceReadMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixEcReplicaBalanceRead = false;
      new ScriptDriver((cfg = c, script = ScriptEcReplicaBalanceRead()));
    }
  }
}

machine TestEcReplicaBalanceReadFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptEcReplicaBalanceRead()));
    }
  }
}

// ============================================================================
// 5. #82691: EC peer missing set dropped in GetMissing after auth-log peer
//    rewinds unrollbackable divergent entries (PGLog::rewind_divergent_log + GetMissing)!
// ============================================================================
fun ScriptGetMissingDrop(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 1, 50, 500)));
  sc += (sizeof(sc), S1(MkOp(OP_PEER_REWIND_GETMISSING, 1, 0, 0, 0, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_VERIFY_CONSISTENCY, 1, 0, 0, 0, 0)));
  return sc;
}

machine TestGetMissingDropMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixGetMissingDrop = false;
      new ScriptDriver((cfg = c, script = ScriptGetMissingDrop()));
    }
  }
}

machine TestGetMissingDropFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptGetMissingDrop()));
    }
  }
}

// ============================================================================
// 6. #81183 & #59995: FastEC peering resets acting shard to empty (last_backfill=MIN)
//    without adding to backfill_targets -> PG goes clean -> first write asserts
//    PrimaryLogPG::should_send_op:622 FAILED ceph_assert(is_backfill_target(peer))!
// ============================================================================
fun ScriptFastEcEmptyActing(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 1, 60, 600)));
  sc += (sizeof(sc), S1(MkOp(OP_PEER_FASTEC_TAIL_GAP, 1, 0, 0, 0, 0)));
  // First write after PG activates clean triggers should_send_op(shard 1, oid 0)!
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 2, 61, 601)));
  return sc;
}

machine TestFastEcEmptyActingMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixFastEcActingBackfill = false;
      new ScriptDriver((cfg = c, script = ScriptFastEcEmptyActing()));
    }
  }
}

machine TestFastEcEmptyActingFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptFastEcEmptyActing()));
    }
  }
}

// ============================================================================
// 7. #83645: Under mClock, replica applies MOSDPGBackfillRemove (background_recovery)
//    AFTER a later MOSDECSubOpWrite (immediate) on the same object -> silent data loss!
// ============================================================================
fun ScriptMclockBackfillRemove(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  sc += (sizeof(sc), S1(MkOp(OP_BACKFILL_REMOVE_AND_WRITE, 1, 0, 1, 70, 700)));
  sc += (sizeof(sc), S1(MkOp(OP_VERIFY_CONSISTENCY, 1, 0, 0, 0, 0)));
  return sc;
}

machine TestMclockBackfillRemoveMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixMclockBackfillRemoveOrder = false;
      c.shard2IsBackfillTarget = true;
      c.mclockEnabled = true;
      new ScriptDriver((cfg = c, script = ScriptMclockBackfillRemove()));
    }
  }
}

machine TestMclockBackfillRemoveFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.shard2IsBackfillTarget = true;
      c.mclockEnabled = true;
      new ScriptDriver((cfg = c, script = ScriptMclockBackfillRemove()));
    }
  }
}

// ============================================================================
// 8. #80806: Snap rollback deferred on a degraded clone breaks per-object op
//    ordering because objects_blocked_on_degraded_snap is inside if (write_ordered)!
// ============================================================================
fun ScriptDegradedCloneRollback(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  // Head updated to 800 while clone snap1 holds 100 and is degraded
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 1, 80, 800)));
  sc += (sizeof(sc), S1(MkOp(OP_MARK_CLONE_DEGRADED, 1, 1, 0, 0, 100)));
  // Client submits ROLLBACK(head -> snap1) [tid=2], then READ(head) [tid=3]
  sc += (sizeof(sc), S1(MkOp(OP_SNAP_ROLLBACK, 1, 0, 2, 81, 100)));
  sc += (sizeof(sc), S1(MkOp(OP_CLIENT_READ_HEAD, 1, 0, 3, 82, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_CLONE_RECOVER_DONE, 1, 1, 0, 0, 0)));
  return sc;
}

machine TestDegradedCloneRollbackMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixDegradedSnapReadOrder = false;
      new ScriptDriver((cfg = c, script = ScriptDegradedCloneRollback()));
    }
  }
}

machine TestDegradedCloneRollbackFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptDegradedCloneRollback()));
    }
  }
}

// ============================================================================
// 9. NEW BUG #1: PeeringState::ReplicaActive::react(MTrim) PeeringState.cc:8533
//    passes unclamped `trim.trim_to` instead of clamped `trim_to` ->
//    PGLog.cc:64 FAILED ceph_assert(s <= can_rollback_to)!
// ============================================================================
fun ScriptEcReplicaMtrimCrash(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  // Partial writes advance primary last_update while shard 2 crt stays behind
  sc += (sizeof(sc), S1(MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 1, 90, 900)));
  sc += (sizeof(sc), S1(MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 2, 91, 901)));
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 3, 92, 902)));
  // Primary sends MTrim(info.last_update) to shard 2 while shard 2 crt < trim_to!
  sc += (sizeof(sc), S1(MkOp(OP_MTRIM_REPLICA, 1, 0, 0, 0, 0)));
  return sc;
}

machine TestEcReplicaMtrimCrashMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixReplicaMtrimClamp = false;
      new ScriptDriver((cfg = c, script = ScriptEcReplicaMtrimCrash()));
    }
  }
}

machine TestEcReplicaMtrimCrashFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptEcReplicaMtrimCrash()));
    }
  }
}

// ============================================================================
// 10. NEW BUG #2: ECBackend.cc:672-678 handle_sub_read seeks with UPPER_BOUND
//     at start_key="" during Fast EC OMAP recovery -> silently drops empty key ""!
// ============================================================================
fun ScriptEcOmapEmptyKeyDrop(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  sc += (sizeof(sc), S1(MkOp(OP_OMAP_WRITE_EMPTY_KEY, 1, 0, 1, 100, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_OMAP_RECOVER_SHARD1, 1, 0, 2, 101, 0)));
  return sc;
}

machine TestEcOmapEmptyKeyDropMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixEcOmapEmptyKeySeek = false;
      new ScriptDriver((cfg = c, script = ScriptEcOmapEmptyKeyDrop()));
    }
  }
}

machine TestEcOmapEmptyKeyDropFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptEcOmapEmptyKeyDrop()));
    }
  }
}

// ============================================================================
// 11. NEW BUG #3: PrimaryLogPG.cc:4681-4696 execute_ctx checks pending_async_reads
//     BEFORE result == -EAGAIN -> compound EC op [READ(head), ROLLBACK(degraded_clone)]
//     double-dispatches and hits PrimaryLogPG.cc:828
//     FAILED ceph_assert(objects_blocked_on_degraded_snap.count(head) == 0)!
// ============================================================================
fun ScriptEcCompoundReadRollback(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 1, 110, 1100)));
  sc += (sizeof(sc), S1(MkOp(OP_MARK_CLONE_DEGRADED, 1, 1, 0, 0, 100)));
  sc += (sizeof(sc), S1(MkOp(OP_COMPOUND_READ_ROLLBACK, 1, 0, 2, 111, 100)));
  sc += (sizeof(sc), S1(MkOp(OP_CLONE_RECOVER_DONE, 1, 1, 0, 0, 0)));
  return sc;
}

machine TestEcCompoundReadRollbackMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixCompoundReadEagain = false;
      new ScriptDriver((cfg = c, script = ScriptEcCompoundReadRollback()));
    }
  }
}

machine TestEcCompoundReadRollbackFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptEcCompoundReadRollback()));
    }
  }
}

// ============================================================================
// 12. NEW BUG #4: PrimaryLogPG.cc:12280 repop_all_committed calls
//     PeeringState::complete_write(repop->v) out of repop_queue order ->
//     pg_committed_to advances past uncommitted earlier write and later regresses!
// ============================================================================
fun ScriptOutOfOrderPct(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  // No duplicates needed! Concurrent partial write W1 (v2) + log-only W2 (v3)
  sc += (sizeof(sc), S2(
    MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 1, 120, 1200),
    MkOp(OP_LOG_ONLY_ERROR, 1, 0, 2, 121, 0)
  ));
  sc += (sizeof(sc), S1(MkOp(OP_VERIFY_CONSISTENCY, 1, 0, 0, 0, 0)));
  return sc;
}

machine TestOutOfOrderPctMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixOutOfOrderPct = false;
      new ScriptDriver((cfg = c, script = ScriptOutOfOrderPct()));
    }
  }
}

machine TestOutOfOrderPctFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptOutOfOrderPct()));
    }
  }
}

// ============================================================================
// 13. NEW BUG #5: PrimaryLogPG.cc:13498 on_failed_pull calls finish_degraded_object
//     which erases objects_blocked_on_degraded_snap[head] while leaving the deferred
//     ROLLBACK stuck in waiting_for_degraded_object[clone] -> later write overtakes!
// ============================================================================
fun ScriptFailedPullUnblockSnap(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 1, 130, 1300)));
  sc += (sizeof(sc), S1(MkOp(OP_MARK_CLONE_DEGRADED, 1, 1, 0, 0, 100)));
  // Deferred rollback (tid=2) parks in waiting_for_degraded_object[clone]
  sc += (sizeof(sc), S1(MkOp(OP_SNAP_ROLLBACK, 1, 0, 2, 131, 100)));
  // Pull attempt on clone fails -> on_failed_pull erases objects_blocked_on_degraded_snap[head]!
  sc += (sizeof(sc), S1(MkOp(OP_CLONE_PULL_FAIL, 1, 1, 0, 0, 0)));
  // Next write (tid=3) arrives -> bypasses deferred rollback and executes ahead of tid=2!
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 3, 132, 1301)));
  // Retry of clone pull succeeds -> deferred rollback (tid=2) executes AFTER tid=3!
  sc += (sizeof(sc), S1(MkOp(OP_CLONE_RECOVER_DONE, 1, 1, 0, 0, 0)));
  return sc;
}

machine TestFailedPullUnblockSnapMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixFailedPullSnapBlock = false;
      new ScriptDriver((cfg = c, script = ScriptFailedPullUnblockSnap()));
    }
  }
}

machine TestFailedPullUnblockSnapFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptFailedPullUnblockSnap()));
    }
  }
}

// ============================================================================
// 14. Combined AllFixed Stress Test (exercises all 13 mechanisms together!)
// ============================================================================
fun ScriptAllFixedCombinedStress(): seq[seq[tClientOp]] {
  var sc: seq[seq[tClientOp]];
  sc += (sizeof(sc), S1(MkOp(OP_OMAP_WRITE_EMPTY_KEY, 1, 0, 1, 200, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_OMAP_RECOVER_SHARD1, 1, 0, 2, 201, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 3, 202, 2000)));
  sc += (sizeof(sc), S4(
    MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 4, 203, 2001),
    MkOp(OP_DUP_RESEND, 1, 0, 4, 203, 0),
    MkOp(OP_LOG_ONLY_ERROR, 1, 0, 5, 204, 0),
    MkOp(OP_DUP_RESEND, 1, 0, 5, 204, 0)
  ));
  sc += (sizeof(sc), S1(MkOp(OP_PARTIAL_RMW_READ, 1, 0, 6, 205, 2002)));
  sc += (sizeof(sc), S1(MkOp(OP_LOG_ONLY_ERROR, 1, 0, 7, 206, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_DUP_RESEND, 1, 0, 7, 206, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_FINISH_RMW_READ, 1, 0, 0, 0, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 8, 207, 2003)));
  sc += (sizeof(sc), S1(MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, 9, 208, 2004)));
  sc += (sizeof(sc), S1(MkOp(OP_PEER_PWLC_ROLLBACK, 1, 0, 0, 0, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_MTRIM_REPLICA, 1, 0, 0, 0, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_REPLICA_BALANCE_READ, 1, 0, 10, 209, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_MARK_CLONE_DEGRADED, 1, 1, 0, 0, 100)));
  sc += (sizeof(sc), S1(MkOp(OP_COMPOUND_READ_ROLLBACK, 1, 0, 11, 210, 100)));
  sc += (sizeof(sc), S1(MkOp(OP_CLONE_PULL_FAIL, 1, 1, 0, 0, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_CLIENT_READ_HEAD, 1, 0, 12, 211, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_FULL_WRITE, 1, 0, 13, 212, 2005)));
  sc += (sizeof(sc), S1(MkOp(OP_CLONE_RECOVER_DONE, 1, 1, 0, 0, 0)));
  sc += (sizeof(sc), S1(MkOp(OP_VERIFY_CONSISTENCY, 1, 0, 0, 0, 0)));
  return sc;
}

machine TestEcAllFixedCombinedStress {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new ScriptDriver((cfg = c, script = ScriptAllFixedCombinedStress()));
    }
  }
}

// ============================================================================
// 15. Unscripted P Chaos Driver #1: Partial Writes, Log-Only Dup/Pct, MTrim,
//     OMAP Recovery, PWLC Rollback, Divergent Rewind / GetMissing, FastEC Tail Gap
// ============================================================================
machine EcChaosPeeringDriver {
  var primary: PrimaryOsd;
  var phasesLeft: int;
  var pendingOps: int;
  var nextOpId: int;
  var nextTid: int;
  var nextReqId: int;
  var nextVal: int;
  var recentReqIds: seq[int];
  var recentReqTids: seq[int];
  var rmwParked: bool;
  var omapWritten: bool;
  var fastEcGapDone: bool;
  var settled: bool;

  fun AllocTid(): int {
    nextTid = nextTid + 1;
    return nextTid;
  }

  fun AllocReqId(): int {
    nextReqId = nextReqId + 1;
    return nextReqId;
  }

  fun AllocVal(): int {
    nextVal = nextVal + 1;
    return nextVal;
  }

  fun RememberReq(rid: int, t: int) {
    recentReqIds += (sizeof(recentReqIds), rid);
    recentReqTids += (sizeof(recentReqTids), t);
  }

  fun LaunchNextPhase() {
    var k: int;
    var nOps: int;
    var i: int;
    var idx: int;
    var rid: int;
    var t: int;
    var v: int;
    var batch: seq[tClientOp];

    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      // Choose either a single-op peering/admin/recovery action or a concurrent 2..3 op client burst
      k = choose(11);
      if (k == 0) {
        // Peer PWLC rollback
        batch = S1(MkOp(OP_PEER_PWLC_ROLLBACK, 1, 0, 0, 0, 0));
        rmwParked = false;
      } else if (k == 1) {
        // Replica MTrim
        batch = S1(MkOp(OP_MTRIM_REPLICA, 1, 0, 0, 0, 0));
      } else if (k == 2) {
        // OMAP write or OMAP recovery
        if (!omapWritten || $) {
          omapWritten = true;
          batch = S1(MkOp(OP_OMAP_WRITE_EMPTY_KEY, 1, 0, AllocTid(), AllocReqId(), 0));
        } else {
          batch = S1(MkOp(OP_OMAP_RECOVER_SHARD1, 1, 0, AllocTid(), AllocReqId(), 0));
        }
      } else if (k == 3) {
        // Divergent rewind + GetMissing
        batch = S1(MkOp(OP_PEER_REWIND_GETMISSING, 1, 0, 0, 0, 0));
        rmwParked = false;
      } else if (k == 4 && !fastEcGapDone) {
        // Fast EC tail gap peering
        fastEcGapDone = true;
        batch = S1(MkOp(OP_PEER_FASTEC_TAIL_GAP, 1, 0, 0, 0, 0));
        rmwParked = false;
      } else if (k == 5 && rmwParked) {
        // Finish parked RMW reads
        rmwParked = false;
        batch = S1(MkOp(OP_FINISH_RMW_READ, 1, 0, 0, 0, 0));
      } else {
        // Concurrent 2..3 op burst: full writes, partial writes, RMW reads, log-only errors, dup resends
        nOps = 2 + choose(2);
        batch = default(seq[tClientOp]);
        i = 0;
        while (i < nOps) {
          k = choose(5);
          if (k == 0) {
            t = AllocTid(); rid = AllocReqId(); v = AllocVal();
            RememberReq(rid, t);
            batch += (sizeof(batch), MkOp(OP_FULL_WRITE, 1, 0, t, rid, v));
          } else if (k == 1) {
            t = AllocTid(); rid = AllocReqId(); v = AllocVal();
            RememberReq(rid, t);
            batch += (sizeof(batch), MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, t, rid, v));
          } else if (k == 2) {
            t = AllocTid(); rid = AllocReqId(); v = AllocVal();
            RememberReq(rid, t);
            rmwParked = true;
            batch += (sizeof(batch), MkOp(OP_PARTIAL_RMW_READ, 1, 0, t, rid, v));
          } else if (k == 3) {
            t = AllocTid(); rid = AllocReqId();
            RememberReq(rid, t);
            batch += (sizeof(batch), MkOp(OP_LOG_ONLY_ERROR, 1, 0, t, rid, 0));
          } else {
            if (sizeof(recentReqIds) > 0) {
              idx = choose(sizeof(recentReqIds));
              batch += (sizeof(batch), MkOp(OP_DUP_RESEND, 1, 0, recentReqTids[idx], recentReqIds[idx], 0));
            } else {
              t = AllocTid(); rid = AllocReqId(); v = AllocVal();
              RememberReq(rid, t);
              batch += (sizeof(batch), MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, t, rid, v));
            }
          }
          i = i + 1;
        }
      }

      pendingOps = sizeof(batch);
      i = 0;
      while (i < sizeof(batch)) {
        nextOpId = nextOpId + 1;
        send primary, eDriverOp, (reply = this, opId = nextOpId, op = batch[i]);
        i = i + 1;
      }
      return;
    }

    if (!settled) {
      settled = true;
      pendingOps = 1;
      nextOpId = nextOpId + 1;
      send primary, eDriverOp, (reply = this, opId = nextOpId, op = MkOp(OP_VERIFY_CONSISTENCY, 1, 0, 0, 0, 0));
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, phases: int)) {
      primary = new PrimaryOsd(p.cfg);
      phasesLeft = p.phases;
      pendingOps = 0;
      nextOpId = 0;
      nextTid = 0;
      nextReqId = 500;
      nextVal = 5000;
      recentReqIds = default(seq[int]);
      recentReqTids = default(seq[int]);
      rmwParked = false;
      omapWritten = false;
      fastEcGapDone = false;
      settled = false;
      LaunchNextPhase();
    }

    on eDriverOpDone do (res: (opId: int, ok: bool, rval: int, ver: int, seenVal: int)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        LaunchNextPhase();
      }
    }
  }
}

machine TestEcChaosPartialWritePeering {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new EcChaosPeeringDriver((cfg = c, phases = 6 + choose(3)));
    }
  }
}

// ============================================================================
// 16. Unscripted P Chaos Driver #2: mClock Backfill Remove vs Repops,
//     Degraded Clone Rollbacks, Compound [READ, ROLLBACK], on_failed_pull,
//     Replica Balance Reads, Concurrent Writes & Dups
// ============================================================================
machine EcChaosMclockRollbackDriver {
  var primary: PrimaryOsd;
  var phasesLeft: int;
  var pendingOps: int;
  var nextOpId: int;
  var nextTid: int;
  var nextReqId: int;
  var nextVal: int;
  var recentReqIds: seq[int];
  var recentReqTids: seq[int];
  var cloneIsDegraded: bool;
  var settled: bool;
  var bfRemoveDone: bool;

  fun AllocTid(): int {
    nextTid = nextTid + 1;
    return nextTid;
  }

  fun AllocReqId(): int {
    nextReqId = nextReqId + 1;
    return nextReqId;
  }

  fun AllocVal(): int {
    nextVal = nextVal + 1;
    return nextVal;
  }

  fun RememberReq(rid: int, t: int) {
    recentReqIds += (sizeof(recentReqIds), rid);
    recentReqTids += (sizeof(recentReqTids), t);
  }

  fun LaunchNextPhase() {
    var k: int;
    var nOps: int;
    var i: int;
    var idx: int;
    var rid: int;
    var t: int;
    var v: int;
    var batch: seq[tClientOp];

    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      k = choose(10);
      if (k == 0 && !bfRemoveDone) {
        bfRemoveDone = true;
        t = AllocTid(); rid = AllocReqId(); v = AllocVal();
        RememberReq(rid, t);
        batch = S1(MkOp(OP_BACKFILL_REMOVE_AND_WRITE, 1, 0, t, rid, v));
      } else if (k == 1 && !cloneIsDegraded) {
        cloneIsDegraded = true;
        batch = S1(MkOp(OP_MARK_CLONE_DEGRADED, 1, 1, 0, 0, 100));
      } else if (k == 2 && cloneIsDegraded) {
        batch = S1(MkOp(OP_CLONE_PULL_FAIL, 1, 1, 0, 0, 0));
      } else if (k == 3 && cloneIsDegraded) {
        cloneIsDegraded = false;
        batch = S1(MkOp(OP_CLONE_RECOVER_DONE, 1, 1, 0, 0, 0));
      } else if (k == 4) {
        batch = S1(MkOp(OP_REPLICA_BALANCE_READ, 1, 0, AllocTid(), AllocReqId(), 0));
      } else {
        // Concurrent 2..3 op client burst: writes, reads, rollbacks, compound [READ, ROLLBACK], log-only, dups
        nOps = 2 + choose(2);
        batch = default(seq[tClientOp]);
        i = 0;
        while (i < nOps) {
          k = choose(7);
          if (k == 0) {
            t = AllocTid(); rid = AllocReqId(); v = AllocVal();
            RememberReq(rid, t);
            batch += (sizeof(batch), MkOp(OP_FULL_WRITE, 1, 0, t, rid, v));
          } else if (k == 1) {
            t = AllocTid(); rid = AllocReqId(); v = AllocVal();
            RememberReq(rid, t);
            batch += (sizeof(batch), MkOp(OP_PARTIAL_WRITE_SKIP2, 1, 0, t, rid, v));
          } else if (k == 2) {
            t = AllocTid(); rid = AllocReqId();
            RememberReq(rid, t);
            batch += (sizeof(batch), MkOp(OP_SNAP_ROLLBACK, 1, 0, t, rid, 100));
          } else if (k == 3) {
            t = AllocTid(); rid = AllocReqId();
            RememberReq(rid, t);
            batch += (sizeof(batch), MkOp(OP_COMPOUND_READ_ROLLBACK, 1, 0, t, rid, 100));
          } else if (k == 4) {
            t = AllocTid(); rid = AllocReqId();
            batch += (sizeof(batch), MkOp(OP_CLIENT_READ_HEAD, 1, 0, t, rid, 0));
          } else if (k == 5) {
            t = AllocTid(); rid = AllocReqId();
            RememberReq(rid, t);
            batch += (sizeof(batch), MkOp(OP_LOG_ONLY_ERROR, 1, 0, t, rid, 0));
          } else {
            if (sizeof(recentReqIds) > 0) {
              idx = choose(sizeof(recentReqIds));
              batch += (sizeof(batch), MkOp(OP_DUP_RESEND, 1, 0, recentReqTids[idx], recentReqIds[idx], 0));
            } else {
              t = AllocTid(); rid = AllocReqId(); v = AllocVal();
              RememberReq(rid, t);
              batch += (sizeof(batch), MkOp(OP_FULL_WRITE, 1, 0, t, rid, v));
            }
          }
          i = i + 1;
        }
      }

      pendingOps = sizeof(batch);
      i = 0;
      while (i < sizeof(batch)) {
        nextOpId = nextOpId + 1;
        send primary, eDriverOp, (reply = this, opId = nextOpId, op = batch[i]);
        i = i + 1;
      }
      return;
    }

    if (cloneIsDegraded) {
      cloneIsDegraded = false;
      pendingOps = 1;
      nextOpId = nextOpId + 1;
      send primary, eDriverOp, (reply = this, opId = nextOpId, op = MkOp(OP_CLONE_RECOVER_DONE, 1, 1, 0, 0, 0));
      return;
    }

    if (!settled) {
      settled = true;
      pendingOps = 1;
      nextOpId = nextOpId + 1;
      send primary, eDriverOp, (reply = this, opId = nextOpId, op = MkOp(OP_VERIFY_CONSISTENCY, 1, 0, 0, 0, 0));
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, phases: int)) {
      primary = new PrimaryOsd(p.cfg);
      phasesLeft = p.phases;
      pendingOps = 0;
      nextOpId = 0;
      nextTid = 0;
      nextReqId = 700;
      nextVal = 7000;
      recentReqIds = default(seq[int]);
      recentReqTids = default(seq[int]);
      cloneIsDegraded = false;
      bfRemoveDone = false;
      settled = false;
      LaunchNextPhase();
    }

    on eDriverOpDone do (res: (opId: int, ok: bool, rval: int, ver: int, seenVal: int)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        LaunchNextPhase();
      }
    }
  }
}

machine TestEcChaosMclockBackfillRollback {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.shard2IsBackfillTarget = true;
      c.mclockEnabled = true;
      new EcChaosMclockRollbackDriver((cfg = c, phases = 6 + choose(3)));
    }
  }
}
