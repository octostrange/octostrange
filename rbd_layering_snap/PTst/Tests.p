// Test drivers, paired Main vs Fix scenarios, combined stress, and unscripted P chaos drivers
// for Ceph librbd + cls_rbd layering & snapshot model.
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

type tRbdPhase = (
  reqs: seq[tRbdReq],
  checkQuiescent: bool
);

machine RbdDriver {
  var cluster: RbdCluster;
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
      cluster = new RbdCluster(p.cfg);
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
    fixSnapcOrder = true,
    fixSnapRmDetach = true,
    fixRollbackFastDiff = true,
    fixSnapRmVsCreate = true,
    fixUnprotectRace = true,
    fixSnapObjMapErr = true,
    fixWriteBlockHang = true,
    fixCorObjMapUaf = true,
    fixDiffVsSnapCreate = true,
    fixClsRbdGuards = true,
    fixFlattenShrink = true,
    fixRestartFastDiff = true,
    fixFlattenVsSnap = true,
    fixRemoveMirror = true,
    fixDeepCopyCrypto = true,
    fixTrashAndClone = true,
    fixCopyupRemoveGuard = true,
    fixObjectMayNotExist = true
  );
}

fun Req(
  kind: tRbdActionKind,
  imgId: int,
  poolId: int,
  objNo: int,
  val: int,
  aux: int,
  fA: bool,
  fB: bool,
  fC: bool
): tRbdReq {
  return (
    kind = kind,
    imgId = imgId,
    poolId = poolId,
    objNo = objNo,
    val = val,
    aux = aux,
    flagA = fA,
    flagB = fB,
    flagC = fC
  );
}

fun Ph1(a: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  return (reqs = s, checkQuiescent = chk);
}

fun Ph2(a: tRbdReq, b: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  s += (1, b);
  return (reqs = s, checkQuiescent = chk);
}

fun Ph3(a: tRbdReq, b: tRbdReq, c: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  return (reqs = s, checkQuiescent = chk);
}

fun Ph4(a: tRbdReq, b: tRbdReq, c: tRbdReq, d: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  return (reqs = s, checkQuiescent = chk);
}

fun Ph5(a: tRbdReq, b: tRbdReq, c: tRbdReq, d: tRbdReq, e: tRbdReq, chk: bool): tRbdPhase {
  var s: seq[tRbdReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  s += (4, e);
  return (reqs = s, checkQuiescent = chk);
}

// ============================================================================
// 1. Defect 1: ImageCtx::add_snap() push_back ascending snaps ->
//    data_ctx.selfmanaged_snap_set_write_ctx -EINVAL & CopyupRequest rbegin..rend inversion
// ============================================================================
fun ScriptSnapcOrder(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Create parent img 1 (size 2), write obj 0 & obj 1, snap s0 (name 10)
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph2(
    Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false),
    Req(ACT_WRITE, 1, 1, 1, 12, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 10, 0, false, false, false), false));
  // Clone v2 img 2 from img 1@s0
  sc += (sizeof(sc), Ph1(Req(ACT_CLONE, 2, 1, 102, 1, 10, true, false, false), false));
  // Create S1 (name 1), write obj 1 = 22, create S2 (name 2) -> snaps=[S1,S2] ascending!
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 2, 1, 1, 22, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 2, 1, 0, 2, 0, false, false, false), false));
  // Trigger CoR copyup on obj 0 (CopyupRequest rbegin..rend inversion)
  sc += (sizeof(sc), Ph1(Req(ACT_COR_READ, 2, 1, 0, 0, 0, false, false, false), true));
  // Trigger Trim (Shrink 2 -> 1) using stale data_ctx.snapc -> corrupts S2 obj 1!
  sc += (sizeof(sc), Ph1(Req(ACT_RESIZE_SHRINK, 2, 1, 1, 0, 0, false, false, false), true));
  // Trigger Rollback to S1 (restores size 2, uses data_ctx.snapc)
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_ROLLBACK, 2, 1, 0, 1, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerSnapcOrderMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixSnapcOrder = false;
      new RbdDriver((cfg = c, script = ScriptSnapcOrder()));
    }
  }
}

machine TestRbdLayerSnapcOrderFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptSnapcOrder()));
    }
  }
}

// ============================================================================
// 2. Defect 2: SnapshotRemoveRequest::detach_child() runs BEFORE m_child_attached check
//    (3-level chain GP@s1 -> P -> P@s2 -> GC with flattened P HEAD)
// ============================================================================
fun ScriptSnapRmDetach(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // GP (img 1) -> write obj 0 = 11 -> GP@s1 (name 1)
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), false));
  // P (img 2) v2 clone of GP@s1 (shallow: deepFlatten=false)
  sc += (sizeof(sc), Ph1(Req(ACT_CLONE, 2, 1, 102, 1, 1, true, false, false), false));
  // Create P@s2 (name 2) & move GP@s1 to SNAP_NS_TRASH
  sc += (sizeof(sc), Ph2(
    Req(ACT_SNAP_CREATE, 2, 1, 0, 2, 0, false, false, false),
    Req(ACT_SNAP_TRASH_ADD, 1, 1, 0, 1, 0, false, false, false),
    false
  ));
  // GC (img 3) v2 clone of P@s2
  sc += (sizeof(sc), Ph1(Req(ACT_CLONE, 3, 1, 103, 2, 2, true, false, false), false));
  // Shallow flatten P HEAD (P HEAD detaches from GP@s1, P@s2 keeps GP@s1!)
  sc += (sizeof(sc), Ph1(Req(ACT_FLATTEN, 2, 1, 0, 0, 0, false, false, false), true));
  // Attempt snap rm on P@s2 (GC is attached -> must NOT detach P from GP@s1!)
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_REMOVE, 2, 1, 0, 2, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerSnapRmDetachMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixSnapRmDetach = false;
      new RbdDriver((cfg = c, script = ScriptSnapRmDetach()));
    }
  }
}

machine TestRbdLayerSnapRmDetachFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptSnapRmDetach()));
    }
  }
}

// ============================================================================
// 3. Defect 3: SnapshotRollbackRequest copies S1 map over HEAD without clearing
//    OBJECT_EXISTS_CLEAN -> OBJECT_EXISTS, omits invalid-flag propagation, and
//    overwrites HEAD object map before rolling back objects
// ============================================================================
fun ScriptRollbackFastDiff(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  // S0 (name 1): S0[0]=EXISTS, HEAD[0]=EXISTS_CLEAN
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), false));
  // S1 (name 2): S1[0]=EXISTS_CLEAN, HEAD[0]=EXISTS_CLEAN
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 2, 0, false, false, false), false));
  // Write obj 0 = 22 -> S2 (name 3): S2[0]=EXISTS, HEAD[0]=EXISTS_CLEAN
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 22, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 3, 0, false, false, false), false));
  // Rollback to S1 (name 2): HEAD becomes 11 while S2 is 22!
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_ROLLBACK, 1, 1, 0, 2, 0, false, false, false), true));
  // diff_iterate(S2, HEAD): HEAD[0] still EXISTS_CLEAN -> silently omits obj 0!
  sc += (sizeof(sc), Ph1(Req(ACT_DIFF_ITERATE, 1, 1, 0, 3, 0, false, false, false), true));
  // Also exercise rollback object failure (-EIO) to ensure HEAD map not clobbered before objects
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_ROLLBACK, 1, 1, 0, 3, 0, true, false, false), true));
  return sc;
}

machine TestRbdLayerRollbackFastDiffMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixRollbackFastDiff = false;
      new RbdDriver((cfg = c, script = ScriptRollbackFastDiff()));
    }
  }
}

machine TestRbdLayerRollbackFastDiffFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptRollbackFastDiff()));
    }
  }
}

// ============================================================================
// 4. Defect 4: Operations::m_in_flight_ops allows SNAP_REMOVE(S1) || SNAP_CREATE(S2)
//    -> merges S1 into stale HEAD skipping S2 + misses RBD_FLAG_FAST_DIFF_INVALID
// ============================================================================
fun ScriptSnapRmVsCreate(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  // S0 (name 1)
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), false));
  // Write obj 0 = 22 -> S1 (name 2)
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 22, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 2, 0, false, false, false), false));
  // Race SNAP_REMOVE(S1) || SNAP_CREATE(S2, name 3)
  sc += (sizeof(sc), Ph2(
    Req(ACT_SNAP_REMOVE, 1, 1, 0, 2, 0, false, false, false),
    Req(ACT_SNAP_CREATE, 1, 1, 0, 3, 0, false, false, false),
    true
  ));
  // diff_iterate(S0, S2): if S1 merged into HEAD skipping S2, S2[0] stays EXISTS_CLEAN!
  sc += (sizeof(sc), Ph1(Req(ACT_DIFF_ITERATE, 1, 1, 0, 1, 3, false, false, false), true));
  // Also test SnapshotRemoveRequest with RBD_FLAG_FAST_DIFF_INVALID on S0
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_REMOVE, 1, 1, 0, 1, 0, false, false, true), true));
  return sc;
}

machine TestRbdLayerSnapRmVsCreateMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixSnapRmVsCreate = false;
      new RbdDriver((cfg = c, script = ScriptSnapRmVsCreate()));
    }
  }
}

machine TestRbdLayerSnapRmVsCreateFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptSnapRmVsCreate()));
    }
  }
}

// ============================================================================
// 5. Defect 5: cls_rbd::set_protection_status lacks CAS guard + lockless
//    snap_protect / snap_unprotect race vs v1 clone in Pool 1
// ============================================================================
fun ScriptUnprotectRace(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_PROTECT, 1, 1, 0, 1, 0, false, false, false), false));
  // Concurrent Unprotect || Protect || v1 Clone in Pool 1
  sc += (sizeof(sc), Ph3(
    Req(ACT_SNAP_UNPROTECT, 1, 1, 0, 1, 0, false, false, false),
    Req(ACT_SNAP_PROTECT, 1, 1, 0, 1, 0, false, false, false),
    Req(ACT_CLONE, 2, 1, 102, 1, 1, false, false, false),
    true
  ));
  // Attempt snap rm on img 1@s1
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_REMOVE, 1, 1, 0, 1, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerUnprotectRaceMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixUnprotectRace = false;
      new RbdDriver((cfg = c, script = ScriptUnprotectRace()));
    }
  }
}

machine TestRbdLayerUnprotectRaceFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptUnprotectRace()));
    }
  }
}

// ============================================================================
// 6. Defect 6: object_map::SnapshotCreateRequest fails before snap_info insertion ->
//    Request::invalidate() -ENOENT skips invalidation & filter_return_code() returns 0
// ============================================================================
fun ScriptSnapObjMapErr(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 22, 0, false, false, false), false));
  // S2 (name 2) with flagA=true injects -EIO in object_map::SnapshotCreateRequest::send_write_map
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 2, 0, true, false, false), true));
  // Chain with SnapshotRemoveRequest(S1) which hits -ENOENT on S2's missing object map
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_REMOVE, 1, 1, 0, 1, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerSnapObjMapErrMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixSnapObjMapErr = false;
      new RbdDriver((cfg = c, script = ScriptSnapObjMapErr()));
    }
  }
}

machine TestRbdLayerSnapObjMapErrFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptSnapObjMapErr()));
    }
  }
}

// ============================================================================
// 7. Defect 7: WriteBlockImageDispatch permanent deadlock on block_writes flush fail,
//    handle_blocked_writes(r) swallowing r<0, and 32-bit FlushTracker wraparound hang
// ============================================================================
fun ScriptWriteBlockHang(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  // Concurrent SnapCreate (flagB=true: flush error) || Write (flagB=true: flush error on drain)
  sc += (sizeof(sc), Ph2(
    Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, true, false),
    Req(ACT_WRITE, 1, 1, 0, 11, 0, false, true, false),
    false
  ));
  // Follow-up write (hangs forever if m_write_blockers leaked!) + FlushTracker 32-bit wrap test
  sc += (sizeof(sc), Ph2(
    Req(ACT_WRITE, 1, 1, 1, 12, 0, false, false, false),
    Req(ACT_FLUSH_WRAP, 1, 1, 0, 0, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLayerWriteBlockHangMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixWriteBlockHang = false;
      new RbdDriver((cfg = c, script = ScriptWriteBlockHang()));
    }
  }
}

machine TestRbdLayerWriteBlockHangFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptWriteBlockHang()));
    }
  }
}

// ============================================================================
// 8. Defect 8: ObjectMap::aio_update lacks refcount + CoR not blocked by WriteBlock ->
//    SnapshotRollbackRequest::apply() frees ObjectMap (UAF) + UpdateRequest error mutation
// ============================================================================
fun ScriptCorObjMapUaf(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph2(
    Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false),
    Req(ACT_WRITE, 1, 1, 1, 12, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 10, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_CLONE, 2, 1, 102, 1, 10, true, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false), false));
  // Race CoRRead(obj 0) || SnapshotRollback(S1) -> UAF on freed ObjectMap!
  sc += (sizeof(sc), Ph2(
    Req(ACT_COR_READ, 2, 1, 0, 0, 0, false, false, false),
    Req(ACT_SNAP_ROLLBACK, 2, 1, 0, 1, 0, false, false, false),
    true
  ));
  // Also test UpdateRequest mutating in-memory map on -EIO (flagA=true on CoRRead obj 1)
  sc += (sizeof(sc), Ph1(Req(ACT_COR_READ, 2, 1, 1, 0, 0, true, false, false), true));
  return sc;
}

machine TestRbdLayerCorObjMapUafMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixCorObjMapUaf = false;
      new RbdDriver((cfg = c, script = ScriptCorObjMapUaf()));
    }
  }
}

machine TestRbdLayerCorObjMapUafFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptCorObjMapUaf()));
    }
  }
}

// ============================================================================
// 9. Defect 9: object_map::DiffRequest(S1, CEPH_NOSNAP) racing SnapshotCreate(S2)
//    skips S2 and reads HEAD OBJECT_EXISTS_CLEAN, silently omitting modified objects
// ============================================================================
fun ScriptDiffVsSnapCreate(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 22, 0, false, false, false), false));
  // Concurrent DiffIterate(S1, HEAD) || SnapshotCreate(S2)
  sc += (sizeof(sc), Ph2(
    Req(ACT_DIFF_ITERATE, 1, 1, 0, 1, 0, false, false, false),
    Req(ACT_SNAP_CREATE, 1, 1, 0, 2, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLayerDiffVsSnapCreateMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixDiffVsSnapCreate = false;
      new RbdDriver((cfg = c, script = ScriptDiffVsSnapCreate()));
    }
  }
}

machine TestRbdLayerDiffVsSnapCreateFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptDiffVsSnapCreate()));
    }
  }
}

// ============================================================================
// 10. Defect 10: cls_rbd guards: snap_limit == 0 bypassed, snapshot_remove/rename/trash_add
//     check r == -ENOENT instead of r < 0, and -ESTALE retry leaks selfmanaged snap ID
// ============================================================================
fun ScriptClsRbdGuards(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  // Set snap_limit = 0 and attempt SnapCreate
  sc += (sizeof(sc), Ph1(Req(ACT_SET_SNAP_LIMIT, 1, 1, 0, 0, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), true));
  // Raise snap_limit = 5, create S1 with injected -ESTALE (flagC=true), protect S1
  sc += (sizeof(sc), Ph1(Req(ACT_SET_SNAP_LIMIT, 1, 1, 5, 0, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 2, 0, false, false, true), true));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_PROTECT, 1, 1, 0, 2, 0, false, false, false), false));
  // Inject read_key -EIO on snapshot_remove, snapshot_trash_add, snapshot_rename
  sc += (sizeof(sc), Ph3(
    Req(ACT_SNAP_REMOVE, 1, 1, 0, 2, 0, true, false, false),
    Req(ACT_SNAP_TRASH_ADD, 1, 1, 0, 2, 0, true, false, false),
    Req(ACT_SNAP_RENAME, 1, 1, 99, 2, 0, true, false, false),
    true
  ));
  return sc;
}

machine TestRbdLayerClsRbdGuardsMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixClsRbdGuards = false;
      new RbdDriver((cfg = c, script = ScriptClsRbdGuards()));
    }
  }
}

machine TestRbdLayerClsRbdGuardsFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptClsRbdGuards()));
    }
  }
}

// ============================================================================
// 11. Defect 11: Clone shrunk to 0 & reopened (parent == nullptr while parent_md != -1):
//     FlattenRequest::detach_child() detaches parent, detach_parent() skips DetachParent
// ============================================================================
fun ScriptFlattenShrink(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 10, 0, false, false, false), false));
  // Clone v2 img 2 with DEEP_FLATTEN (flagB=true)
  sc += (sizeof(sc), Ph1(Req(ACT_CLONE, 2, 1, 102, 1, 10, true, true, false), false));
  // Create C@s1 and trash P@s0
  sc += (sizeof(sc), Ph2(
    Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false),
    Req(ACT_SNAP_TRASH_ADD, 1, 1, 0, 10, 0, false, false, false),
    false
  ));
  // Shrink C to 0 (copies up obj 0 for C@s1, sets overlap=0) then Reopen (parentOpened=false!)
  sc += (sizeof(sc), Ph1(Req(ACT_RESIZE_SHRINK, 2, 1, 0, 0, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_REOPEN, 2, 1, 0, 0, 0, false, false, false), false));
  // Flatten C -> detach_child deletes trashed P@s0, detach_parent skips due to !parentOpened!
  sc += (sizeof(sc), Ph1(Req(ACT_FLATTEN, 2, 1, 0, 0, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerFlattenShrinkMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixFlattenShrink = false;
      new RbdDriver((cfg = c, script = ScriptFlattenShrink()));
    }
  }
}

machine TestRbdLayerFlattenShrinkFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptFlattenShrink()));
    }
  }
}

// ============================================================================
// 12. Defect 12: AbstractObjectWriteRequest::handle_copyup(-ERESTART) jumps directly
//     to write_object() bypassing pre_write_object_map_update() after CoR marked
//     HEAD OBJECT_EXISTS_CLEAN -> silent FAST_DIFF data loss
// ============================================================================
fun ScriptRestartFastDiff(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 10, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_CLONE, 2, 1, 102, 1, 10, true, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false), false));
  // Concurrent CoRRead(obj 0) || Write(obj 0 = 22) -> Write lands in m_restart_requests!
  sc += (sizeof(sc), Ph2(
    Req(ACT_COR_READ, 2, 1, 0, 0, 0, false, false, false),
    Req(ACT_WRITE, 2, 1, 0, 22, 0, false, false, false),
    true
  ));
  // diff_iterate(S1, HEAD): silently omits obj 0 because HEAD stayed OBJECT_EXISTS_CLEAN!
  sc += (sizeof(sc), Ph1(Req(ACT_DIFF_ITERATE, 2, 1, 0, 1, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerRestartFastDiffMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixRestartFastDiff = false;
      new RbdDriver((cfg = c, script = ScriptRestartFastDiff()));
    }
  }
}

machine TestRbdLayerRestartFastDiffFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptRestartFastDiff()));
    }
  }
}

// ============================================================================
// 13. Defect 13: FlattenRequest / TrimRequest bypass WriteBlockImageDispatch and
//     race SnapshotCreateRequest (DEEP_FLATTEN silent zero, detach_child dangling parent,
//     TrimRequest deleting S1 objects)
// ============================================================================
fun ScriptFlattenVsSnap(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Parent img 1 (size 2) -> write obj 0=11, obj 1=12 -> snap s0 (name 10)
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph2(
    Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false),
    Req(ACT_WRITE, 1, 1, 1, 12, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 10, 0, false, false, false), false));
  // C1 (img 2, DEEP_FLATTEN), C2 (img 3, shallow), I3 (img 4, standalone size 2)
  sc += (sizeof(sc), Ph3(
    Req(ACT_CLONE, 2, 1, 102, 1, 10, true, true, false),
    Req(ACT_CLONE, 3, 1, 103, 1, 10, true, false, false),
    Req(ACT_CREATE_IMAGE, 4, 1, 2, 104, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 4, 1, 1, 44, 0, false, false, false), false));
  // Concurrent races:
  //   (a) C1 DEEP_FLATTEN || SnapCreate
  //   (b) C2 shallow Flatten || SnapCreate
  //   (c) I3 ResizeShrink(1) || SnapCreate
  sc += (sizeof(sc), Ph4(
    Req(ACT_FLATTEN, 2, 1, 0, 0, 0, false, false, false),
    Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false),
    Req(ACT_FLATTEN, 3, 1, 0, 0, 0, false, false, false),
    Req(ACT_SNAP_CREATE, 3, 1, 0, 1, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph2(
    Req(ACT_RESIZE_SHRINK, 4, 1, 1, 0, 0, false, false, false),
    Req(ACT_SNAP_CREATE, 4, 1, 0, 1, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLayerFlattenVsSnapMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixFlattenVsSnap = false;
      new RbdDriver((cfg = c, script = ScriptFlattenVsSnap()));
    }
  }
}

machine TestRbdLayerFlattenVsSnapFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptFlattenVsSnap()));
    }
  }
}

// ============================================================================
// 14. Defect 14: RemoveRequest::handle_disable_mirror() sets m_ret_val=-ENOTEMPTY
//     then calls send_close_image(0) overwriting m_ret_val=0 and removing header!
// ============================================================================
fun ScriptRemoveMirror(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Create img 1 with mirroring enabled (flagC=true)
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, true), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  // Create user snap S1 (name 1, aux=0) and mirror snap M1 (name 2, aux=2)
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 2, 2, false, false, false), false));
  // Attempt RemoveRequest on img 1 -> must fail -ENOTEMPTY and keep header + S1!
  sc += (sizeof(sc), Ph1(Req(ACT_REMOVE_IMAGE, 1, 1, 0, 0, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerRemoveMirrorMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixRemoveMirror = false;
      new RbdDriver((cfg = c, script = ScriptRemoveMirror()));
    }
  }
}

machine TestRbdLayerRemoveMirrorFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptRemoveMirror()));
    }
  }
}

// ============================================================================
// 15. Defect 15: deep_copy::ObjectCopyRequest hide_parent uses src->parent instead of
//     dst overlap, SnapshotCopyRequest::send_set_head passes overlap==0 (-EINVAL),
//     AND CopyupRequest drops OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE on encrypted write
// ============================================================================
fun ScriptDeepCopyCrypto(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Parent img 1 (size 2, encrypted=true via flagB=true) -> write obj 0=11, obj 1=12 -> P@s0
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, true, false), false));
  sc += (sizeof(sc), Ph2(
    Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false),
    Req(ACT_WRITE, 1, 1, 1, 12, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 10, 0, false, false, false), false));
  // Clone 2 (C_flat): take snap s1, shallow flatten HEAD (parentOpened=false), discard obj 0
  // Clone 3 (C_zero): shrink to 0, take snap s1 (overlap==0)
  // Clone 4 (C_enc): inherits encrypted=true from parent img 1
  sc += (sizeof(sc), Ph3(
    Req(ACT_CLONE, 2, 1, 102, 1, 10, true, false, false),
    Req(ACT_CLONE, 3, 1, 103, 1, 10, true, false, false),
    Req(ACT_CLONE, 4, 1, 104, 1, 10, true, false, false),
    false
  ));
  sc += (sizeof(sc), Ph2(
    Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false),
    Req(ACT_RESIZE_SHRINK, 3, 1, 0, 0, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph2(
    Req(ACT_FLATTEN, 2, 1, 0, 0, 0, false, false, false),
    Req(ACT_SNAP_CREATE, 3, 1, 0, 1, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_DISCARD, 2, 1, 0, 0, 0, false, false, false), false));
  // DeepCopy C_flat (2) -> dst 5 (resurrects parent data if hide_parent uses src->parent!)
  // DeepCopy C_zero (3) -> dst 6 (flagA=true: send_set_head passes overlap==0 -> -EINVAL!)
  // Encrypted unaligned write on C_enc (4) with CREATE_EXCLUSIVE (flagA=true)
  sc += (sizeof(sc), Ph3(
    Req(ACT_DEEP_COPY, 2, 1, 5, 105, 0, false, false, false),
    Req(ACT_DEEP_COPY, 3, 1, 6, 106, 0, true, false, false),
    Req(ACT_WRITE, 4, 1, 0, 99, 0, true, false, false),
    true
  ));
  return sc;
}

machine TestRbdLayerDeepCopyCryptoMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixDeepCopyCrypto = false;
      new RbdDriver((cfg = c, script = ScriptDeepCopyCrypto()));
    }
  }
}

machine TestRbdLayerDeepCopyCryptoFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptDeepCopyCrypto()));
    }
  }
}

// ============================================================================
// 16. Defect 16: api::Trash::move calls trash_state_set(NORMAL, MOVING) before
//     checking r<0, Trash::restore leaks stuck RESTORING, CloneRequest v1 collision returns 0
// ============================================================================
fun ScriptTrashAndClone(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Create img 1 (name 101), img 2 (name 102), v1 image img 3 (name 103, aux=1), parent img 4 (name 104)
  sc += (sizeof(sc), Ph4(
    Req(ACT_CREATE_IMAGE, 1, 1, 1, 101, 0, false, false, false),
    Req(ACT_CREATE_IMAGE, 2, 1, 1, 102, 0, false, false, false),
    Req(ACT_CREATE_IMAGE, 3, 1, 1, 103, 1, false, false, false),
    Req(ACT_CREATE_IMAGE, 4, 1, 1, 104, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 4, 1, 0, 10, 0, false, false, false), false));
  // Move img 1 with injected MoveRequest -EIO (flagA=true), move img 2 cleanly
  sc += (sizeof(sc), Ph2(
    Req(ACT_TRASH_MOVE, 1, 1, 0, 0, 0, true, false, false),
    Req(ACT_TRASH_MOVE, 2, 1, 0, 0, 0, false, false, false),
    false
  ));
  // Trash purge pool 1, Trash restore img 2 with -EIO (flagA=true), Clone colliding with v1 name 103
  sc += (sizeof(sc), Ph3(
    Req(ACT_TRASH_PURGE, 1, 1, 0, 0, 0, false, false, false),
    Req(ACT_TRASH_RESTORE, 2, 1, 0, 0, 0, true, false, false),
    Req(ACT_CLONE, 5, 1, 103, 4, 10, true, false, false),
    true
  ));
  return sc;
}

machine TestRbdLayerTrashAndCloneMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixTrashAndClone = false;
      new RbdDriver((cfg = c, script = ScriptTrashAndClone()));
    }
  }
}

machine TestRbdLayerTrashAndCloneFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptTrashAndClone()));
    }
  }
}

// ============================================================================
// 17. Combined Multi-Image, Multi-Snapshot Concurrent Stress Test (All 16 Fixes)
// ============================================================================
fun ScriptAllFixedStress(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Phase 1: Create GP (img 1, mirrored+encrypted), v1 image (img 7, name 107), and standalone img 8
  sc += (sizeof(sc), Ph3(
    Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, true, true),
    Req(ACT_CREATE_IMAGE, 7, 1, 1, 107, 1, false, false, false),
    Req(ACT_CREATE_IMAGE, 8, 1, 2, 108, 0, false, false, false),
    false
  ));
  // Phase 2: Write GP obj 0=11, obj 1=12, write img 8 obj 0=81, create GP@s1 (name 1)
  sc += (sizeof(sc), Ph3(
    Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false),
    Req(ACT_WRITE, 1, 1, 1, 12, 0, false, false, false),
    Req(ACT_WRITE, 8, 1, 0, 81, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph2(
    Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, true), // with -ESTALE retry
    Req(ACT_SNAP_CREATE, 8, 1, 0, 1, 0, false, false, false),
    false
  ));
  // Phase 3: Protect GP@s1, create v2 clone P (img 2) & v2 DEEP_FLATTEN clone C_df (img 4)
  sc += (sizeof(sc), Ph3(
    Req(ACT_SNAP_PROTECT, 1, 1, 0, 1, 0, false, false, false),
    Req(ACT_CLONE, 2, 1, 102, 1, 1, true, false, false),
    Req(ACT_CLONE, 4, 1, 104, 1, 1, true, true, false),
    false
  ));
  // Phase 4: Race Unprotect || Protect || v1 Clone (img 5) on GP@s1, plus P@s1 & P@s2
  sc += (sizeof(sc), Ph4(
    Req(ACT_SNAP_UNPROTECT, 1, 1, 0, 1, 0, false, false, false),
    Req(ACT_SNAP_PROTECT, 1, 1, 0, 1, 0, false, false, false),
    Req(ACT_CLONE, 5, 1, 105, 1, 1, false, false, false),
    Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false),
    false
  ));
  // Phase 5: 3-level chain GC (img 3) from P@s1 + concurrent CoR + Write + Rollback + Diff on P!
  sc += (sizeof(sc), Ph5(
    Req(ACT_CLONE, 3, 1, 103, 2, 1, true, false, false),
    Req(ACT_COR_READ, 2, 1, 0, 0, 0, false, false, false),
    Req(ACT_WRITE, 2, 1, 0, 22, 0, true, false, false),
    Req(ACT_SNAP_CREATE, 2, 1, 0, 2, 0, false, false, false),
    Req(ACT_DIFF_ITERATE, 2, 1, 0, 1, 0, false, false, false),
    true
  ));
  // Phase 6: Concurrent Flatten + SnapCreate + ResizeShrink on C_df (img 4), SnapRemove on P@s1 (blocked by GC), RemoveImage on mirrored GP
  sc += (sizeof(sc), Ph5(
    Req(ACT_FLATTEN, 4, 1, 0, 0, 0, false, false, false),
    Req(ACT_SNAP_CREATE, 4, 1, 0, 1, 0, false, false, false),
    Req(ACT_RESIZE_SHRINK, 4, 1, 1, 0, 0, false, false, false),
    Req(ACT_SNAP_REMOVE, 2, 1, 0, 1, 0, false, false, false),
    Req(ACT_REMOVE_IMAGE, 1, 1, 0, 0, 0, false, false, false),
    true
  ));
  // Phase 7: DeepCopy P -> dst 6, Trash move/restore errors on img 8, v1 name collision clone, FlushWrap
  sc += (sizeof(sc), Ph5(
    Req(ACT_DEEP_COPY, 2, 1, 6, 106, 0, true, false, false),
    Req(ACT_TRASH_MOVE, 8, 1, 0, 0, 0, true, false, false),
    Req(ACT_CLONE, 9, 1, 107, 1, 1, true, false, false),
    Req(ACT_FLUSH_WRAP, 2, 1, 0, 0, 0, false, false, false),
    Req(ACT_SNAP_ROLLBACK, 2, 1, 0, 1, 0, false, false, false),
    true
  ));
  return sc;
}

machine TestRbdLayerAllFixedStress {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptAllFixedStress()));
    }
  }
}

// ============================================================================
// 18. Unscripted Nondeterministic P Chaos Drivers (choose(...))
// ============================================================================
machine RbdChaosDriver {
  var cluster: RbdCluster;
  var phasesLeft: int;
  var cloneMode: bool;
  var initialized: bool;
  var settled: bool;
  var nextVal: int;

  fun PickSnapName(): int {
    return 1 + choose(3); // snap names 1..3
  }

  fun PickObj(): int {
    return choose(2); // obj 0..1
  }

  fun PickSingleReq(): tRbdReq {
    var k: int;
    var sn: int;
    var sn2: int;
    var ob: int;
    var v: int;
    nextVal = nextVal + 1;
    v = nextVal;
    sn = PickSnapName();
    ob = PickObj();
    k = choose(14);
    if (k == 0 || k == 1) {
      return Req(ACT_WRITE, 1, 1, ob, v, 0, false, $, false);
    } else if (k == 2) {
      return Req(ACT_DISCARD, 1, 1, ob, 0, 0, false, false, false);
    } else if (k == 3 || k == 4) {
      // Snap create with optional objmap -EIO (rare), flush fail, or -ESTALE
      return Req(ACT_SNAP_CREATE, 1, 1, 0, sn, 0, false, $, $);
    } else if (k == 5) {
      return Req(ACT_SNAP_REMOVE, 1, 1, 0, sn, 0, $, false, $);
    } else if (k == 6) {
      return Req(ACT_SNAP_ROLLBACK, 1, 1, 0, sn, 0, $, false, false);
    } else if (k == 7) {
      return Req(ACT_SNAP_PROTECT, 1, 1, 0, sn, 0, false, false, false);
    } else if (k == 8) {
      return Req(ACT_SNAP_UNPROTECT, 1, 1, 0, sn, 0, false, false, false);
    } else if (k == 9) {
      return Req(ACT_RESIZE_SHRINK, 1, 1, choose(2), 0, 0, false, false, false);
    } else if (k == 10) {
      return Req(ACT_RESIZE_GROW, 1, 1, 2, 0, 0, false, false, false);
    } else if (k == 11) {
      sn2 = 0;
      if ($) { sn2 = PickSnapName(); }
      return Req(ACT_DIFF_ITERATE, 1, 1, 0, sn, sn2, false, false, false);
    } else if (k == 12) {
      return Req(ACT_SET_SNAP_LIMIT, 1, 1, choose(4), 0, 0, false, false, false);
    } else {
      if ($) {
        return Req(ACT_SNAP_RENAME, 1, 1, 50 + choose(3), sn, 0, $, false, false);
      }
      return Req(ACT_FLUSH_WRAP, 1, 1, 0, 0, 0, false, false, false);
    }
  }

  fun PickCloneImg(): int {
    var r: int;
    r = choose(4);
    if (r == 0) { return 2; } // P (v2 clone of GP)
    if (r == 1) { return 3; } // GC (v2 clone of P)
    if (r == 2) { return 4; } // C_df (DEEP_FLATTEN v2 clone of GP)
    return 5;                 // C_v1 (v1 clone of GP)
  }

  fun PickCloneReq(): tRbdReq {
    var k: int;
    var img: int;
    var sn: int;
    var ob: int;
    var v: int;
    nextVal = nextVal + 1;
    v = nextVal;
    img = PickCloneImg();
    sn = PickSnapName();
    ob = PickObj();
    k = choose(18);
    if (k == 0 || k == 1) {
      return Req(ACT_WRITE, img, 1, ob, v, 0, $, false, false);
    } else if (k == 2) {
      return Req(ACT_DISCARD, img, 1, ob, 0, 0, false, false, false);
    } else if (k == 3 || k == 4) {
      return Req(ACT_COR_READ, img, 1, ob, 0, 0, $, false, false);
    } else if (k == 5) {
      return Req(ACT_SNAP_CREATE, img, 1, 0, sn, 0, false, $, $);
    } else if (k == 6) {
      return Req(ACT_SNAP_REMOVE, img, 1, 0, sn, 0, false, $, $);
    } else if (k == 7) {
      return Req(ACT_SNAP_ROLLBACK, img, 1, 0, sn, 0, false, false, false);
    } else if (k == 8) {
      return Req(ACT_SNAP_PROTECT, 1, 1, 0, 1, 0, false, false, false);
    } else if (k == 9) {
      return Req(ACT_SNAP_UNPROTECT, 1, 1, 0, 1, 0, false, false, false);
    } else if (k == 10) {
      return Req(ACT_FLATTEN, img, 1, 0, 0, 0, false, false, false);
    } else if (k == 11) {
      return Req(ACT_RESIZE_SHRINK, img, 1, choose(2), 0, 0, false, false, false);
    } else if (k == 12) {
      return Req(ACT_RESIZE_GROW, img, 1, 2, 0, 0, false, false, false);
    } else if (k == 13) {
      return Req(ACT_REOPEN, img, 1, 0, 0, 0, false, false, false);
    } else if (k == 14) {
      return Req(ACT_DIFF_ITERATE, img, 1, 0, sn, 0, false, false, false);
    } else if (k == 15) {
      return Req(ACT_DEEP_COPY, 2, 1, 6, 106, 0, $, $, false);
    } else if (k == 16) {
      if ($) {
        return Req(ACT_TRASH_MOVE, 8, 1, 0, 0, 0, $, false, false);
      }
      return Req(ACT_TRASH_RESTORE, 8, 1, 0, 0, 0, $, false, false);
    } else {
      if ($) {
        return Req(ACT_CLONE, 9, 1, 107, 1, 1, $, false, false); // collides with v1 image 7 (name 107)
      }
      return Req(ACT_REMOVE_IMAGE, 1, 1, 0, 0, 0, false, false, false);
    }
  }

  fun LaunchNextPhase() {
    var batch: seq[tRbdReq];
    var nOps: int;
    var i: int;

    if (!initialized) {
      initialized = true;
      if (!cloneMode) {
        // Bootstrap single image 1 (size 2) with initial data and S1
        batch += (sizeof(batch), Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false));
        send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = false);
        return;
      } else {
        // Bootstrap GP (1, encrypted+mirrored), v1 img 7 (name 107), trashable img 8
        batch += (sizeof(batch), Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, true, true));
        batch += (sizeof(batch), Req(ACT_CREATE_IMAGE, 7, 1, 1, 107, 1, false, false, false));
        batch += (sizeof(batch), Req(ACT_CREATE_IMAGE, 8, 1, 1, 108, 0, false, false, false));
        send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = false);
        return;
      }
    }

    if (cloneMode && phasesLeft == 6) {
      // Seed GP data + GP@s1
      phasesLeft = phasesLeft - 1;
      batch += (sizeof(batch), Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false));
      batch += (sizeof(batch), Req(ACT_WRITE, 1, 1, 1, 12, 0, false, false, false));
      send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = false);
      return;
    }

    if (cloneMode && phasesLeft == 5) {
      // Create & protect GP@s1
      phasesLeft = phasesLeft - 1;
      batch += (sizeof(batch), Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false));
      send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = false);
      return;
    }

    if (cloneMode && phasesLeft == 4) {
      // Protect GP@s1 + create v2 clone P (2) & DEEP_FLATTEN clone C_df (4)
      phasesLeft = phasesLeft - 1;
      batch += (sizeof(batch), Req(ACT_SNAP_PROTECT, 1, 1, 0, 1, 0, false, false, false));
      batch += (sizeof(batch), Req(ACT_CLONE, 2, 1, 102, 1, 1, true, false, false));
      batch += (sizeof(batch), Req(ACT_CLONE, 4, 1, 104, 1, 1, true, true, false));
      send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = false);
      return;
    }

    if (cloneMode && phasesLeft == 3) {
      // Create P@s1 + v1 clone C_v1 (5) + GC (3) on next phase
      phasesLeft = phasesLeft - 1;
      batch += (sizeof(batch), Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false));
      batch += (sizeof(batch), Req(ACT_CLONE, 5, 1, 105, 1, 1, false, false, false));
      send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = false);
      return;
    }

    if (cloneMode && phasesLeft == 2) {
      // Create 3-level grandchild GC (3) from P@s1 + run random concurrent chaos ops!
      phasesLeft = phasesLeft - 1;
      batch += (sizeof(batch), Req(ACT_CLONE, 3, 1, 103, 2, 1, true, false, false));
      batch += (sizeof(batch), PickCloneReq());
      batch += (sizeof(batch), PickCloneReq());
      send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = false);
      return;
    }

    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      nOps = 3 + choose(2); // 3..4 concurrent nondeterministic ops per chaos phase
      i = 0;
      while (i < nOps) {
        if (cloneMode) {
          batch += (sizeof(batch), PickCloneReq());
        } else {
          batch += (sizeof(batch), PickSingleReq());
        }
        i = i + 1;
      }
      send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = false);
      return;
    }

    if (!settled) {
      settled = true;
      batch += (sizeof(batch), Req(ACT_VERIFY_ALL, 1, 1, 0, 0, 0, false, false, false));
      send cluster, eRbdStartPhase, (reply = this, reqs = batch, checkQuiescent = true);
    }
  }

  start state Run {
    entry (p: (cfg: tRbdCfg, phases: int, cloneMode: bool)) {
      cluster = new RbdCluster(p.cfg);
      phasesLeft = p.phases;
      cloneMode = p.cloneMode;
      initialized = false;
      settled = false;
      nextVal = 20;
      LaunchNextPhase();
    }

    on eRbdPhaseDone do {
      LaunchNextPhase();
    }
  }
}

machine TestRbdLayerChaosSingle {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdChaosDriver((cfg = c, phases = 5, cloneMode = false));
    }
  }
}

machine TestRbdLayerChaosClones {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdChaosDriver((cfg = c, phases = 6, cloneMode = true));
    }
  }
}

// ============================================================================
// 17. Live main bug RL16 (discovered via zero-leakage blinded modeling of 31ed673a74):
//     CopyupRequest::remove_from_list() omits it->second == this check while
//     handle_copyup(r < 0) invokes complete_requests() -> remove_from_list() twice,
//     evicting a newly inserted active replacement CopyupRequest from copyup_list.
// ============================================================================
fun ScriptCopyupEvict(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 10, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_CLONE, 2, 1, 102, 1, 10, true, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 2, 1, 0, 1, 0, false, false, false), false));
  // Concurrent: W1 (RADOS copyup -EIO via flagC=true) || W2 (write 22) || W3 (write 33)
  sc += (sizeof(sc), Ph3(
    Req(ACT_WRITE, 2, 1, 0, 19, 0, false, false, true),
    Req(ACT_WRITE, 2, 1, 0, 22, 0, false, false, false),
    Req(ACT_WRITE, 2, 1, 0, 33, 0, false, false, false),
    true
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_DIFF_ITERATE, 2, 1, 0, 1, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerCopyupEvictMain {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixCopyupRemoveGuard = false;
      new RbdDriver((cfg = c, script = ScriptCopyupEvict()));
    }
  }
}

machine TestRbdLayerCopyupEvictFix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptCopyupEvict()));
    }
  }
}

// ============================================================================
// Historical Replay T44 / C15 (tracker #68998, PR #23941 -> fixed PR #61129):
// ObjectMap::object_may_not_exist() unsoundly treated OBJECT_EXISTS and
// OBJECT_EXISTS_CLEAN as guaranteed RADOS existence, causing FlattenRequest to
// skip copyup and detach parent -> silent data loss.
// ============================================================================
fun ScriptT68998(): seq[tRbdPhase] {
  var sc: seq[tRbdPhase];
  // Part 1 (deterministic #68998 flatten data-loss witness): Clone img 3 from parent img 2@s10;
  // failed full-object write leaves OM_EXISTS without RADOS obj; SnapCreate marks OM_EXISTS_CLEAN;
  // FlattenRequest using object_may_not_exist() skips obj 0 and detaches parent -> silent data_corruption!
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 2, 1, 2, 102, 0, false, false, false), false));
  sc += (sizeof(sc), Ph2(
    Req(ACT_WRITE, 2, 1, 0, 11, 0, false, false, false),
    Req(ACT_WRITE, 2, 1, 1, 12, 0, false, false, false),
    false
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 2, 1, 0, 10, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_CLONE, 3, 1, 103, 2, 10, true, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 3, 1, 0, 99, 0, false, false, true), true));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 3, 1, 0, 1, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_FLATTEN, 3, 1, 0, 0, 0, true, false, false), true));

  // Part 2 (additional Fix verification): zero-error concurrent Write || Discard + CoR on standalone img 1
  sc += (sizeof(sc), Ph1(Req(ACT_CREATE_IMAGE, 1, 1, 2, 101, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_WRITE, 1, 1, 0, 11, 0, false, false, false), false));
  sc += (sizeof(sc), Ph4(
    Req(ACT_WRITE, 1, 1, 0, 22, 0, false, false, false),
    Req(ACT_DISCARD, 1, 1, 0, 0, 0, false, false, false),
    Req(ACT_WRITE, 1, 1, 1, 12, 0, false, false, false),
    Req(ACT_CHECK_OBJ_MAY_NOT_EXIST, 1, 1, 1, 0, 0, false, false, false),
    true
  ));
  sc += (sizeof(sc), Ph1(Req(ACT_CHECK_OBJ_MAY_NOT_EXIST, 1, 1, 0, 0, 0, false, false, false), true));
  sc += (sizeof(sc), Ph1(Req(ACT_SNAP_CREATE, 1, 1, 0, 1, 0, false, false, false), false));
  sc += (sizeof(sc), Ph1(Req(ACT_CHECK_OBJ_MAY_NOT_EXIST, 1, 1, 0, 0, 0, false, false, false), true));
  return sc;
}

machine TestRbdLayerT_68998_Post {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      c.fixObjectMayNotExist = false;
      new RbdDriver((cfg = c, script = ScriptT68998()));
    }
  }
}

machine TestRbdLayerT_68998_Fix {
  start state Init {
    entry {
      var c: tRbdCfg;
      c = RbdCfgAllFixed();
      new RbdDriver((cfg = c, script = ScriptT68998()));
    }
  }
}
