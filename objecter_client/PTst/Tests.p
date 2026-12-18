// Test drivers and paired Main vs Fix scenarios for Ceph RADOS Objecter client model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

type tObjPhase = (
  reqs: seq[tObjReq],
  checkQuiescent: bool
);

machine ObjDriver {
  var cluster: ObjecterCluster;
  var phases: seq[tObjPhase];
  var curPhase: int;

  fun LaunchPhase() {
    var ph: tObjPhase;
    if (curPhase >= sizeof(phases)) {
      return;
    }
    ph = phases[curPhase];
    send cluster, eObjStartPhase, (
      reply = this,
      reqs = ph.reqs,
      checkQuiescent = ph.checkQuiescent
    );
  }

  start state Run {
    entry (p: (cfg: tObjCfg, script: seq[tObjPhase])) {
      cluster = new ObjecterCluster(p.cfg);
      phases = p.script;
      curPhase = 0;
      LaunchPhase();
    }

    on eObjPhaseDone do {
      curPhase = curPhase + 1;
      LaunchPhase();
    }
  }
}

fun ObjCfgAllFixed(): tObjCfg {
  return (
    fixFinishMapCheckRace = true,
    fixInflightAccounting = true,
    fixSubsystemCancel = true,
    fixSplitAssembleCache = true,
    fixSplitCreateRelock = true,
    fixMultiEpochLinger = true,
    fixLingerEioNull = true,
    fixPoolEioMapCheck = true,
    fixBackoffCheckPaused = true,
    fixBackoffAckPriority = true,
    fixLingerReconnect = true,
    fixMigrationRelock = true,
    fixTimerRawPtr = true,
    fixAsioAndHomelessCancel = true,
    enableResubmitTimeoutModel = false,
    fixOpTimeoutResubmit = true,
    fixTargetPausedRwOrdered = true,
    initPauseWr = false,
    initPool1Migrating = false,
    initPool1Eio = false,
    initEpochBarrier = 0,
    initOsdmapFull = false
  );
}

fun Req(
  kind: tObjActionKind,
  pool: int,
  hobj: int,
  prio: int,
  subsys: int,
  mapKind: tMapUpdateKind,
  fA: bool,
  fB: bool,
  fC: bool
): tObjReq {
  return (
    kind = kind,
    pool = pool,
    hobj = hobj,
    priority = prio,
    subsystem = subsys,
    mapKind = mapKind,
    flagA = fA,
    flagB = fB,
    flagC = fC
  );
}

fun P1(a: tObjReq, chk: bool): tObjPhase {
  var s: seq[tObjReq];
  s += (0, a);
  return (reqs = s, checkQuiescent = chk);
}

fun P2(a: tObjReq, b: tObjReq, chk: bool): tObjPhase {
  var s: seq[tObjReq];
  s += (0, a);
  s += (1, b);
  return (reqs = s, checkQuiescent = chk);
}

fun P3(a: tObjReq, b: tObjReq, c: tObjReq, chk: bool): tObjPhase {
  var s: seq[tObjReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  return (reqs = s, checkQuiescent = chk);
}

fun P4(a: tObjReq, b: tObjReq, c: tObjReq, d: tObjReq, chk: bool): tObjPhase {
  var s: seq[tObjReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  return (reqs = s, checkQuiescent = chk);
}

fun P5(a: tObjReq, b: tObjReq, c: tObjReq, d: tObjReq, e: tObjReq, chk: bool): tObjPhase {
  var s: seq[tObjReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  s += (4, e);
  return (reqs = s, checkQuiescent = chk);
}

// ============================================================================
// 1. Defect 1: handle_osd_op_reply drops rwlock before complete_op_reply ->
//    _finish_op() check_latest_map_ops.find() races CB_Op_Map_Latest / _send_op_map_check
// ============================================================================
fun ScriptFinishMapCheckRace(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P2(
    Req(ACT_OP_READ, 1, 1, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_READ, 99, 2, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  return sc;
}

machine TestObjFinishMapCheckRaceMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixFinishMapCheckRace = false;
      new ObjDriver((cfg = c, script = ScriptFinishMapCheckRace()));
    }
  }
}

machine TestObjFinishMapCheckRaceFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptFinishMapCheckRace()));
    }
  }
}

// ============================================================================
// 2. Defect 2: handle_osd_op_reply -EAGAIN decrements num_in_flight while
//    inflight_accounted stays true -> underflow; SplitOp -EAGAIN -> POOL_EIO leaks num_in_flight
// ============================================================================
fun ScriptInflightUnderflow(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P3(
    Req(ACT_OP_READ, 1, 1, 0, 0, MAP_BUMP_ONLY, true, false, false),
    Req(ACT_SPLIT_READ, 2, 2, 0, 0, MAP_BUMP_ONLY, true, false, false),
    Req(ACT_OSD_MAP_UPDATE, 2, 0, 0, 0, MAP_SET_POOL_EIO, false, false, false),
    true
  ));
  return sc;
}

machine TestObjInflightUnderflowMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixInflightAccounting = false;
      new ObjDriver((cfg = c, script = ScriptInflightUnderflow()));
    }
  }
}

machine TestObjInflightUnderflowFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptInflightUnderflow()));
    }
  }
}

// ============================================================================
// 3. Defect 3: subsystem_cancel omits sl.lock() on homeless_session/splitop_session (EPERM)
//    AND op_cancel(splitop_session) leaves parent op while holding unique rwlock (deadlock)
// ============================================================================
fun ScriptSubsysCancelCrash(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P4(
    Req(ACT_OP_WRITE, 4, 1, 0, 1, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_SPLIT_READ, 2, 2, 0, 1, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_SUBSYS_CANCEL, 0, 0, 0, 1, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 4, 0, 0, 0, MAP_RECOVER_HOMELESS, false, false, false),
    true
  ));
  return sc;
}

machine TestObjSubsysCancelCrashMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixSubsystemCancel = false;
      new ObjDriver((cfg = c, script = ScriptSubsysCancelCrash()));
    }
  }
}

machine TestObjSubsysCancelCrashFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptSubsysCancelCrash()));
    }
  }
}

// ============================================================================
// 4. Defect 4: ~ECSplitOp() -> assemble_buffer_read() reads osdmap->get_pg_pool()
//    outside rwlock racing handle_osd_map() & ceph_assert(pi) crash on pool deletion
// ============================================================================
fun ScriptSplitAssembleRace(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P2(
    Req(ACT_SPLIT_READ, 2, 1, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 2, 0, 0, 0, MAP_DELETE_POOL, false, false, false),
    true
  ));
  return sc;
}

machine TestObjSplitAssembleRaceMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixSplitAssembleCache = false;
      new ObjDriver((cfg = c, script = ScriptSplitAssembleRace()));
    }
  }
}

machine TestObjSplitAssembleRaceFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptSplitAssembleRace()));
    }
  }
}

// ============================================================================
// 5. Defect 5: SplitOp::create() raw pi across _op_submit relock, post-submit sub_op UAF,
//    early parent publish cancel race, and -EAGAIN redrive skipping _maybe_arm_op_timeout
// ============================================================================
fun ScriptSplitCreateRelock(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P3(
    Req(ACT_SPLIT_READ, 2, 1, 0, 0, MAP_BUMP_ONLY, true, true, true),
    Req(ACT_OSD_MAP_UPDATE, 2, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_CANCEL_SPLIT, 2, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  return sc;
}

machine TestObjSplitCreateRelockMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixSplitCreateRelock = false;
      new ObjDriver((cfg = c, script = ScriptSplitCreateRelock()));
    }
  }
}

machine TestObjSplitCreateRelockFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptSplitCreateRelock()));
    }
  }
}

// ============================================================================
// 6. Defect 6: Multi-epoch handle_osd_map() appends raw LingerOp* to need_resend_linger
//    on epoch 1, cancels & nulls op->session on epoch 2 -> ceph_assert(op->session) / UAF
// ============================================================================
fun ScriptMultiEpochLinger(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P1(
    Req(ACT_LINGER_WATCH, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  sc += (sizeof(sc), P2(
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_MULTI_RESEND_DNE, false, false, false),
    Req(ACT_TICK, 0, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  return sc;
}

machine TestObjMultiEpochLingerMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixMultiEpochLinger = false;
      new ObjDriver((cfg = c, script = ScriptMultiEpochLinger()));
    }
  }
}

machine TestObjMultiEpochLingerFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptMultiEpochLinger()));
    }
  }
}

// ============================================================================
// 7. Defect 7: linger_watch on FLAG_EIO pool calls _check_linger_pool_eio (wrongly pool_dne)
//    and returns with info->session == nullptr -> linger_cancel() derefs nullptr->lock
// ============================================================================
fun ScriptLingerEioNull(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P2(
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_SET_POOL_EIO, false, false, false),
    Req(ACT_LINGER_WATCH, 1, 0, 0, 0, MAP_BUMP_ONLY, false, true, false),
    true
  ));
  return sc;
}

machine TestObjLingerEioNullMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixLingerEioNull = false;
      new ObjDriver((cfg = c, script = ScriptLingerEioNull()));
    }
  }
}

machine TestObjLingerEioNullFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptLingerEioNull()));
    }
  }
}

// ============================================================================
// 8. Defect 8: _check_op_pool_eio omits _op_cancel_map_check -> _finish_op abort;
//    _op_submit relock & handle_osd_map need_resend ignore RECALC_OP_TARGET_POOL_EIO
// ============================================================================
fun ScriptPoolEioMapCheck(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P3(
    Req(ACT_OP_READ, 3, 1, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_READ, 1, 2, 0, 0, MAP_BUMP_ONLY, false, true, false),
    Req(ACT_OSD_MAP_UPDATE, 3, 0, 0, 0, MAP_SET_POOL_EIO, false, false, true),
    true
  ));
  return sc;
}

machine TestObjPoolEioMapCheckMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixPoolEioMapCheck = false;
      new ObjDriver((cfg = c, script = ScriptPoolEioMapCheck()));
    }
  }
}

machine TestObjPoolEioMapCheckFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptPoolEioMapCheck()));
    }
  }
}

// ============================================================================
// 9. Defect 9: handle_osd_backoff(UNBLOCK) calls _send_op without checking !op->target.paused,
//    bypassing PAUSEWR / FULL / epoch_barrier
// ============================================================================
fun ScriptBackoffBypassPause(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P3(
    Req(ACT_OP_WRITE, 1, 5, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_BACKOFF_SEQ, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_CLEAR_PAUSEWR, false, false, false),
    true
  ));
  return sc;
}

machine TestObjBackoffBypassPauseMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixBackoffCheckPaused = false;
      c.initPauseWr = true;
      c.initEpochBarrier = 3;
      new ObjDriver((cfg = c, script = ScriptBackoffBypassPause()));
    }
  }
}

machine TestObjBackoffBypassPauseFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.initPauseWr = true;
      c.initEpochBarrier = 3;
      new ObjDriver((cfg = c, script = ScriptBackoffBypassPause()));
    }
  }
}

// ============================================================================
// 10. Defect 10: MOSDBackoff(ACK_BLOCK) prio 63 < custom high-priority MOSDOp 196
//     in ProtocolV2::out_queue -> OSD STATE_DELETING backoff drops op permanently
// ============================================================================
fun ScriptBackoffPrioInvert(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P2(
    Req(ACT_BACKOFF_SEQ, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_READ, 1, 5, 196, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  return sc;
}

machine TestObjBackoffPrioInvertMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixBackoffAckPriority = false;
      new ObjDriver((cfg = c, script = ScriptBackoffPrioInvert()));
    }
  }
}

machine TestObjBackoffPrioInvertFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptBackoffPrioInvert()));
    }
  }
}

// ============================================================================
// 11. Defect 11: Stale _linger_reconnect clears last_error (duplicate watch_error);
//     failed _linger_commit sets registered=true; _linger_cancel omits _linger_cancel_map_check
// ============================================================================
fun ScriptLingerReconnect(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  // Phase 1: L1 watch OK on pool 1; L2 watch fails -ENOENT; L3 on DNE pool 99 + cancel
  sc += (sizeof(sc), P1(
    Req(ACT_LINGER_WATCH, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  sc += (sizeof(sc), P3(
    Req(ACT_LINGER_WATCH, 1, 0, 0, 0, MAP_BUMP_ONLY, true, false, false),
    Req(ACT_LINGER_WATCH, 99, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_LINGER_CANCEL, 99, 3, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  // Phase 3: Reconnect L1 (primary switch) racing MWatchNotify(DISCONNECT) on L1
  sc += (sizeof(sc), P2(
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_BUMP_ONLY, true, false, false),
    Req(ACT_LINGER_DISCONNECT, 1, 1, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  // Phase 4: tick() pings registered watches with !last_error
  sc += (sizeof(sc), P1(
    Req(ACT_TICK, 0, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  return sc;
}

machine TestObjLingerReconnectMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixLingerReconnect = false;
      new ObjDriver((cfg = c, script = ScriptLingerReconnect()));
    }
  }
}

machine TestObjLingerReconnectFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptLingerReconnect()));
    }
  }
}

// ============================================================================
// 12. Defect 12: _op_submit relock checks only orig_epoch != osdmap->get_epoch(),
//     missing same-epoch migration watermark advance -> redirect ceph_assert(found)
// ============================================================================
fun ScriptMigrationRelock(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P2(
    Req(ACT_MIGRATION_REDIRECT, 1, 8, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_READ, 1, 5, 0, 0, MAP_BUMP_ONLY, false, true, false),
    true
  ));
  return sc;
}

machine TestObjMigrationRelockMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixMigrationRelock = false;
      c.initPool1Migrating = true;
      new ObjDriver((cfg = c, script = ScriptMigrationRelock()));
    }
  }
}

machine TestObjMigrationRelockFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.initPool1Migrating = true;
      new ObjDriver((cfg = c, script = ScriptMigrationRelock()));
    }
  }
}

// ============================================================================
// 13. Defect 13: CommandOp timeout lambda captures raw CommandOp* (c->session) across
//     ceph::timer unlocked callback window racing _finish_command / close_session
// ============================================================================
fun ScriptTimerRawPtrUaf(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P2(
    Req(ACT_SUBMIT_COMMAND, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_CLOSE_OSD0, false, false, false),
    true
  ));
  return sc;
}

machine TestObjTimerRawPtrUafMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixTimerRawPtr = false;
      new ObjDriver((cfg = c, script = ScriptTimerRawPtrUaf()));
    }
  }
}

machine TestObjTimerRawPtrUafFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptTimerRawPtrUaf()));
    }
  }
}

// ============================================================================
// 14. Defect 14: Asio op_cancellation passes +125 -> osdcode(+125) returns SUCCESS;
//     op_cancel_writes skips homeless_session so canceled homeless write executes
// ============================================================================
fun ScriptAsioCancelSuccess(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P5(
    Req(ACT_OP_READ, 1, 1, 0, 0, MAP_BUMP_ONLY, false, false, true),
    Req(ACT_ASIO_CANCEL, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_WRITE, 4, 2, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_CANCEL_WRITES, 4, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 4, 0, 0, 0, MAP_RECOVER_HOMELESS, false, false, false),
    true
  ));
  return sc;
}

machine TestObjAsioCancelSuccessMain {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixAsioAndHomelessCancel = false;
      new ObjDriver((cfg = c, script = ScriptAsioCancelSuccess()));
    }
  }
}

machine TestObjAsioCancelSuccessFix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      new ObjDriver((cfg = c, script = ScriptAsioCancelSuccess()));
    }
  }
}

// ============================================================================
// 15. Combined All-Fixed Stress Scenario (all 14 fixes enabled)
// ============================================================================
fun ScriptObjAllFixedStress(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  // Phase 1: Migration redirect + relocked read + paused write + backoff + high-prio read + pause clear
  sc += (sizeof(sc), P5(
    Req(ACT_MIGRATION_REDIRECT, 1, 8, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_READ, 1, 5, 196, 0, MAP_BUMP_ONLY, true, true, false),
    Req(ACT_OP_WRITE, 1, 6, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_BACKOFF_SEQ, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_CLEAR_PAUSEWR, false, false, false),
    true
  ));
  // Phase 2: Lingers (OK, ENOENT, DNE+cancel), Pool 3 DNE->EIO, homeless write + op_cancel_writes (pool 4 recovers in Phase 3)
  sc += (sizeof(sc), P5(
    Req(ACT_LINGER_WATCH, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_READ, 3, 1, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 3, 0, 0, 0, MAP_SET_POOL_EIO, false, false, false),
    Req(ACT_OP_WRITE, 4, 2, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_CANCEL_WRITES, 4, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    false
  ));
  // Phase 3: Recover pool 4 + watch reconnect/disconnect + tick + CommandOp/timer
  sc += (sizeof(sc), P4(
    Req(ACT_OSD_MAP_UPDATE, 4, 0, 0, 0, MAP_RECOVER_HOMELESS, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_BUMP_ONLY, true, false, false),
    Req(ACT_LINGER_DISCONNECT, 1, 1, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_SUBMIT_COMMAND, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  // Phase 4: EC SplitOp + subsystem_cancel + Asio cancel + multi-epoch DNE + pool 2 delete + tick
  sc += (sizeof(sc), P5(
    Req(ACT_SPLIT_READ, 2, 1, 0, 1, MAP_BUMP_ONLY, true, true, true),
    Req(ACT_SUBSYS_CANCEL, 0, 0, 0, 1, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 2, 0, 0, 0, MAP_DELETE_POOL, false, false, false),
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_MULTI_RESEND_DNE, false, false, false),
    Req(ACT_TICK, 0, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    true
  ));
  return sc;
}

machine TestObjAllFixedStress {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.initPauseWr = true;
      c.initPool1Migrating = true;
      c.initEpochBarrier = 3;
      new ObjDriver((cfg = c, script = ScriptObjAllFixedStress()));
    }
  }
}

// ============================================================================
// 16. Unscripted Nondeterministic Chaos Exploration (choose(...))
// ============================================================================
machine ObjChaosDriver {
  var cluster: ObjecterCluster;
  var phasesLeft: int;
  var heavyMapMode: bool;
  var settled: bool;
  var osd0Closed: bool;

  fun PickPool(): int {
    var r: int;
    r = choose(5);
    if (r == 0) { return 1; }
    if (r == 1) { return 2; }
    if (r == 2) { return 3; }
    if (r == 3) { return 4; }
    return 99;
  }

  fun PickWritablePool(): int {
    var r: int;
    r = choose(4);
    if (r == 0) { return 1; }
    if (r == 1) { return 3; }
    if (r == 2) { return 4; }
    return 99;
  }

  fun PickMapPool(): int {
    var r: int;
    r = choose(4);
    if (r == 0) { return 1; }
    if (r == 1) { return 2; }
    if (r == 2) { return 3; }
    return 4;
  }

  fun PickHobj(): int {
    var r: int;
    r = choose(4);
    if (r == 0) { return 1; }
    if (r == 1) { return 2; }
    if (r == 2) { return 5; }
    return 8;
  }

  fun PickMapKind(): tMapUpdateKind {
    var r: int;
    r = choose(8);
    if (r == 0) { return MAP_BUMP_ONLY; }
    if (r == 1) { return MAP_DELETE_POOL; }
    if (r == 2) { return MAP_SET_POOL_EIO; }
    if (r == 3) { return MAP_MULTI_RESEND_EIO; }
    if (r == 4) { return MAP_MULTI_RESEND_DNE; }
    if (r == 5) { return MAP_CLEAR_PAUSEWR; }
    if (r == 6) { return MAP_RECOVER_HOMELESS; }
    osd0Closed = true;
    return MAP_CLOSE_OSD0;
  }

  fun RandReq(): tObjReq {
    var k: int;
    var prio: int;
    var sub: int;
    var mk: tMapUpdateKind;
    var p: int;
    var h: int;

    prio = 0;
    if ($) { prio = 196; }
    sub = 0;
    if ($) { sub = 1; }

    if (heavyMapMode) {
      k = choose(12);
      if (k == 0) {
        return Req(ACT_SPLIT_READ, 2, choose(2) + 1, prio, sub, MAP_BUMP_ONLY, $, $, $);
      } else if (k == 1 || k == 2 || k == 3) {
        mk = PickMapKind();
        return Req(ACT_OSD_MAP_UPDATE, PickMapPool(), 0, 0, 0, mk, $, false, $);
      } else if (k == 4) {
        return Req(ACT_LINGER_WATCH, PickPool(), 0, 0, 0, MAP_BUMP_ONLY, $, $, false);
      } else if (k == 5) {
        return Req(ACT_LINGER_DISCONNECT, 1, choose(2) + 1, 0, 0, MAP_BUMP_ONLY, false, false, false);
      } else if (k == 6) {
        return Req(ACT_LINGER_CANCEL, 1, choose(2) + 1, 0, 0, MAP_BUMP_ONLY, false, false, false);
      } else if (k == 7) {
        return Req(ACT_SUBSYS_CANCEL, 0, 0, 0, 1, MAP_BUMP_ONLY, false, false, false);
      } else if (k == 8) {
        return Req(ACT_OP_CANCEL_SPLIT, 2, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
      } else if (k == 9) {
        return Req(ACT_SUBMIT_COMMAND, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
      } else if (k == 10) {
        return Req(ACT_OP_READ, PickPool(), PickHobj(), prio, sub, MAP_BUMP_ONLY, $, $, $);
      } else {
        return Req(ACT_TICK, 0, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
      }
    }

    k = choose(15);
    if (k == 0) {
      p = PickPool();
      h = PickHobj();
      return Req(ACT_OP_READ, p, h, prio, sub, MAP_BUMP_ONLY, $, $, $);
    } else if (k == 1) {
      p = PickWritablePool();
      h = PickHobj();
      return Req(ACT_OP_WRITE, p, h, prio, sub, MAP_BUMP_ONLY, false, $, $);
    } else if (k == 2) {
      return Req(ACT_SPLIT_READ, 2, choose(2) + 1, prio, sub, MAP_BUMP_ONLY, $, $, $);
    } else if (k == 3) {
      mk = PickMapKind();
      return Req(ACT_OSD_MAP_UPDATE, PickMapPool(), 0, 0, 0, mk, $, false, $);
    } else if (k == 4) {
      return Req(ACT_SUBSYS_CANCEL, 0, 0, 0, 1, MAP_BUMP_ONLY, false, false, false);
    } else if (k == 5) {
      return Req(ACT_ASIO_CANCEL, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
    } else if (k == 6) {
      return Req(ACT_OP_CANCEL_SPLIT, 2, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
    } else if (k == 7) {
      p = 4;
      if ($) { p = 1; }
      return Req(ACT_OP_CANCEL_WRITES, p, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
    } else if (k == 8) {
      return Req(ACT_LINGER_WATCH, PickPool(), 0, 0, 0, MAP_BUMP_ONLY, $, $, false);
    } else if (k == 9) {
      return Req(ACT_LINGER_DISCONNECT, 1, choose(2) + 1, 0, 0, MAP_BUMP_ONLY, false, false, false);
    } else if (k == 10) {
      return Req(ACT_LINGER_CANCEL, 1, choose(2) + 1, 0, 0, MAP_BUMP_ONLY, false, false, false);
    } else if (k == 11) {
      return Req(ACT_TICK, 0, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
    } else if (k == 12) {
      return Req(ACT_BACKOFF_SEQ, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
    } else if (k == 13) {
      return Req(ACT_MIGRATION_REDIRECT, 1, 8, 0, 0, MAP_BUMP_ONLY, false, false, false);
    } else {
      return Req(ACT_SUBMIT_COMMAND, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false);
    }
  }

  fun LaunchNextPhase() {
    var batch: seq[tObjReq];
    var nOps: int;
    var i: int;

    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      nOps = 3 + choose(2); // 3..4 concurrent operations per chaos phase
      i = 0;
      while (i < nOps) {
        batch += (sizeof(batch), RandReq());
        i = i + 1;
      }
      send cluster, eObjStartPhase, (
        reply = this,
        reqs = batch,
        checkQuiescent = false
      );
      return;
    }

    if (!settled) {
      settled = true;
      // Settlement phase: clear pauses, recover homeless pool 4, tick, and check inflight accounting if OSD 0 stayed up
      batch += (sizeof(batch), Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_CLEAR_PAUSEWR, false, false, false));
      batch += (sizeof(batch), Req(ACT_OSD_MAP_UPDATE, 4, 0, 0, 0, MAP_RECOVER_HOMELESS, false, false, false));
      batch += (sizeof(batch), Req(ACT_TICK, 0, 0, 0, 0, MAP_BUMP_ONLY, false, false, false));
      send cluster, eObjStartPhase, (
        reply = this,
        reqs = batch,
        checkQuiescent = !osd0Closed
      );
    }
  }

  start state Run {
    entry (p: (cfg: tObjCfg, phases: int, heavyMap: bool)) {
      cluster = new ObjecterCluster(p.cfg);
      phasesLeft = p.phases;
      heavyMapMode = p.heavyMap;
      settled = false;
      osd0Closed = false;
      LaunchNextPhase();
    }

    on eObjPhaseDone do {
      LaunchNextPhase();
    }
  }
}

machine TestObjChaosAllFixed {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.initPauseWr = $;
      c.initPool1Migrating = $;
      c.initPool1Eio = $;
      if ($) { c.initEpochBarrier = 3; }
      new ObjChaosDriver((cfg = c, phases = 3, heavyMap = false));
    }
  }
}

machine TestObjChaosHeavyMap {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.initPauseWr = $;
      c.initPool1Migrating = $;
      c.initPool1Eio = false;
      if ($) { c.initEpochBarrier = 3; }
      new ObjChaosDriver((cfg = c, phases = 4, heavyMap = true));
    }
  }
}

// ============================================================================
// Historical #80754 (PR #71984 / fix PR #72043):
// Redirect & -EAGAIN clear op->tid = 0 so resubmission assigns a new tid, but
// _maybe_arm_op_timeout() skips re-arming when op->ontimeout != 0, leaving the
// timer pointing at the retired tid so the resubmitted op never times out!
// ============================================================================
fun ScriptT_80754(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  sc += (sizeof(sc), P2(
    // Op 1: redirect reply -> op->tid = 0 -> new tid on osd.1 (stalled)
    Req(ACT_OP_RESUBMIT_TIMED, 1, 1, 0, 0, MAP_BUMP_ONLY, true, true, false),
    // Op 2: -EAGAIN reply -> op->tid = 0 -> new tid on osd.0 (stalled)
    Req(ACT_OP_RESUBMIT_TIMED, 1, 2, 0, 0, MAP_BUMP_ONLY, false, true, false),
    true
  ));
  return sc;
}

machine TestObjT_80754_Post {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.enableResubmitTimeoutModel = true;
      c.fixOpTimeoutResubmit = false;
      new ObjDriver((cfg = c, script = ScriptT_80754()));
    }
  }
}

machine TestObjT_80754_Fix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.enableResubmitTimeoutModel = true;
      c.fixOpTimeoutResubmit = true;
      new ObjDriver((cfg = c, script = ScriptT_80754()));
    }
  }
}

// ============================================================================
// Historical #81205 (130596f3 / fix PR #72289 98e925b7fd):
// target_should_be_paused() gates respects_full() behind CEPH_OSD_FLAG_WRITE,
// dropping CEPH_OSD_FLAG_RWORDERED on READ ops and letting them bypass a
// paused WRITE while the cluster/pool is FULL!
// ============================================================================
fun ScriptT_81205(): seq[tObjPhase] {
  var sc: seq[tObjPhase];
  // Phase 1: Submit WRITE while cluster is FULL -> paused in osd.0 session
  sc += (sizeof(sc), P1(
    Req(ACT_OP_WRITE, 1, 1, 0, 0, MAP_BUMP_ONLY, false, false, false),
    false
  ));
  // Phase 2: Submit READ|RWORDERED to same object (paused by _op_submit via respects_full())
  //          and WRITE|FULL_TRY to another object (must NOT pause; completes while FULL!)
  sc += (sizeof(sc), P2(
    Req(ACT_OP_READ_RWORDERED, 1, 1, 0, 0, MAP_BUMP_ONLY, false, false, false),
    Req(ACT_OP_WRITE_FULL_TRY, 1, 2, 0, 0, MAP_BUMP_ONLY, false, false, false),
    false
  ));
  // Phase 3: Unrelated OSDMap epoch bump while cluster is STILL FULL ->
  //          Post: target_should_be_paused returns false for READ|RWORDERED, unpausing & sending it ahead of paused WRITE!
  //          Fix: keeps both WRITE and READ|RWORDERED paused while FULL!
  sc += (sizeof(sc), P1(
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_BUMP_ONLY, false, false, false),
    false
  ));
  // Phase 4: Clear FULL -> both unpause and execute in strict RW order, reaching clean quiescence
  sc += (sizeof(sc), P1(
    Req(ACT_OSD_MAP_UPDATE, 1, 0, 0, 0, MAP_CLEAR_PAUSEWR, false, false, false),
    true
  ));
  return sc;
}

machine TestObjT_81205_Post {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixTargetPausedRwOrdered = false;
      c.initOsdmapFull = true;
      new ObjDriver((cfg = c, script = ScriptT_81205()));
    }
  }
}

machine TestObjT_81205_Fix {
  start state Init {
    entry {
      var c: tObjCfg;
      c = ObjCfgAllFixed();
      c.fixTargetPausedRwOrdered = true;
      c.initOsdmapFull = true;
      new ObjDriver((cfg = c, script = ScriptT_81205()));
    }
  }
}
