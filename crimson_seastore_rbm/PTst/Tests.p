// Phase driver and scenario test machines for Crimson SeaStore RBM + CBJ model

machine Driver {
  var store: SeaStoreRbm;
  var phases: seq[seq[tOpReq]];
  var curPhase: int;
  var pendingOps: int;
  var nextOpId: int;

  fun LaunchPhase() {
    var i: int;
    var reqs: seq[tOpReq];
    if (curPhase >= sizeof(phases)) {
      return;
    }
    reqs = phases[curPhase];
    pendingOps = sizeof(reqs);
    i = 0;
    while (i < sizeof(reqs)) {
      nextOpId = nextOpId + 1;
      send store, eRunOp, (reply = this, opId = nextOpId, req = reqs[i]);
      i = i + 1;
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, script: seq[seq[tOpReq]])) {
      var dev: BlockDevice;
      dev = new BlockDevice(p.cfg);
      store = new SeaStoreRbm((cfg = p.cfg, dev = dev));
      phases = p.script;
      curPhase = 0;
      pendingOps = 0;
      nextOpId = 0;
      LaunchPhase();
    }

    on eOpDone do (res: (opId: int, ok: bool)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        curPhase = curPhase + 1;
        LaunchPhase();
      }
    }
  }
}

// Helper constructors
fun CfgMain(): tCfg {
  return (
    fixHeaderUpdateOrder = false,
    fixDoubleBufferedHeader = false,
    fixRollReplayOverlap = false,
    fixMutateUpdatesCjsTail = false,
    fixCbjFlush = false,
    fixCjsTracksAllocTail = false,
    fixNvmeFuaFlush = false,
    fixInplaceConflictGuard = false,
    fixInplaceSafeWrites = false,
    fixSecondarySegCleaner = true,
    hasVwc = false,
    allowHeaderTear = false,
    allowMultiBlockTear = false,
    tailIncludeAlloc = false,
    hasSecondarySegmented = false,
    deltaOverwriteEnabled = false,
    batchPendingBeforeFlush = false,
    ioDepthLimit = 5
  );
}

fun CfgAllFixed(): tCfg {
  return (
    fixHeaderUpdateOrder = true,
    fixDoubleBufferedHeader = true,
    fixRollReplayOverlap = true,
    fixMutateUpdatesCjsTail = true,
    fixCbjFlush = true,
    fixCjsTracksAllocTail = true,
    fixNvmeFuaFlush = true,
    fixInplaceConflictGuard = true,
    fixInplaceSafeWrites = true,
    fixSecondarySegCleaner = true,
    hasVwc = false,
    allowHeaderTear = false,
    allowMultiBlockTear = false,
    tailIncludeAlloc = false,
    hasSecondarySegmented = false,
    deltaOverwriteEnabled = false,
    batchPendingBeforeFlush = false,
    ioDepthLimit = 5
  );
}

fun OpCreate(extId: int, v0: int, v1: int): tOpReq {
  return (kind = OP_CREATE_EXT, extId = extId, blk = 2, val0 = v0, val1 = v1, mergeAdjacent = false);
}

fun OpDelta(extId: int, blk: int, v0: int, v1: int): tOpReq {
  return (kind = OP_DELTA_OVERWRITE, extId = extId, blk = blk, val0 = v0, val1 = v1, mergeAdjacent = false);
}

fun OpRemap(extId: int, blk: int, v0: int, v1: int): tOpReq {
  return (kind = OP_REMAP_OVERWRITE, extId = extId, blk = blk, val0 = v0, val1 = v1, mergeAdjacent = false);
}

fun OpDelete(extId: int): tOpReq {
  return (kind = OP_DELETE_EXT, extId = extId, blk = 0, val0 = 0, val1 = 0, mergeAdjacent = false);
}

fun OpTrimDirty(extId: int, mergeAdj: bool): tOpReq {
  return (kind = OP_TRIM_DIRTY, extId = extId, blk = 0, val0 = 0, val1 = 0, mergeAdjacent = mergeAdj);
}

fun OpTrimAlloc(): tOpReq {
  return (kind = OP_TRIM_ALLOC, extId = -1, blk = 0, val0 = 0, val1 = 0, mergeAdjacent = false);
}

fun OpFlush(): tOpReq {
  return (kind = OP_FLUSH, extId = -1, blk = 0, val0 = 0, val1 = 0, mergeAdjacent = false);
}

fun OpRead(extId: int): tOpReq {
  return (kind = OP_READ_VERIFY, extId = extId, blk = 0, val0 = 0, val1 = 0, mergeAdjacent = false);
}

fun OpCrash(): tOpReq {
  return (kind = OP_POWERLOSS_MOUNT, extId = -1, blk = 0, val0 = 0, val1 = 0, mergeAdjacent = false);
}

fun One(r: tOpReq): seq[tOpReq] {
  var s: seq[tOpReq];
  s += (0, r);
  return s;
}

fun Two(a: tOpReq, b: tOpReq): seq[tOpReq] {
  var s: seq[tOpReq];
  s += (0, a);
  s += (1, b);
  return s;
}

fun Three(a: tOpReq, b: tOpReq, c: tOpReq): seq[tOpReq] {
  var s: seq[tOpReq];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  return s;
}

// Concurrent sequential fiber runner (runs a seq of ops sequentially in parallel with other fibers)
machine SeqFiber {
  var store: SeaStoreRbm;
  var parent: machine;
  var fiberId: int;
  var ops: seq[tOpReq];
  var idx: int;

  start state Run {
    entry (p: (store: SeaStoreRbm, parent: machine, fiberId: int, ops: seq[tOpReq])) {
      store = p.store;
      parent = p.parent;
      fiberId = p.fiberId;
      ops = p.ops;
      idx = 0;
      if (sizeof(ops) == 0) {
        send parent, eOpDone, (opId = fiberId, ok = true);
      } else {
        send store, eRunOp, (reply = this, opId = fiberId * 100 + idx, req = ops[idx]);
      }
    }

    on eOpDone do (res: (opId: int, ok: bool)) {
      idx = idx + 1;
      if (idx < sizeof(ops)) {
        send store, eRunOp, (reply = this, opId = fiberId * 100 + idx, req = ops[idx]);
      } else {
        send parent, eOpDone, (opId = fiberId, ok = true);
      }
    }
  }
}

// Multi-fiber Driver: runs setup phases, then parallel SeqFibers, then post phases
machine FiberDriver {
  var store: SeaStoreRbm;
  var setup: seq[tOpReq];
  var fibers: seq[seq[tOpReq]];
  var post: seq[tOpReq];
  var stage: int; // 0 = setup, 1 = fibers, 2 = post
  var idx: int;
  var pending: int;

  fun Advance() {
    var i: int;
    if (stage == 0) {
      if (idx < sizeof(setup)) {
        send store, eRunOp, (reply = this, opId = idx + 1, req = setup[idx]);
        idx = idx + 1;
        return;
      }
      stage = 1;
      pending = sizeof(fibers);
      if (pending == 0) {
        stage = 2;
        idx = 0;
        Advance();
        return;
      }
      i = 0;
      while (i < sizeof(fibers)) {
        new SeqFiber((store = store, parent = this, fiberId = i + 1, ops = fibers[i]));
        i = i + 1;
      }
      return;
    }
    if (stage == 2) {
      if (idx < sizeof(post)) {
        send store, eRunOp, (reply = this, opId = 1000 + idx, req = post[idx]);
        idx = idx + 1;
      }
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, setup: seq[tOpReq], fibers: seq[seq[tOpReq]], post: seq[tOpReq])) {
      var dev: BlockDevice;
      dev = new BlockDevice(p.cfg);
      store = new SeaStoreRbm((cfg = p.cfg, dev = dev));
      setup = p.setup;
      fibers = p.fibers;
      post = p.post;
      stage = 0;
      idx = 0;
      pending = 0;
      Advance();
    }

    on eOpDone do (res: (opId: int, ok: bool)) {
      if (stage == 0 || stage == 2) {
        Advance();
      } else {
        pending = pending - 1;
        if (pending == 0) {
          stage = 2;
          idx = 0;
          Advance();
        }
      }
    }
  }
}

// ============================================================================
// Scenario 1: CBJ header update ordering race (Bug #1)
// 6-slot ring (0..5). ext 0 is dirty at (0,1) pinning on-disk dirty_tail=(0,1);
// ext 1 is created at (0,2) and dirty-mutated to (25,22) at (0,3).
// TRIM_DIRTY(0) at (0,5) cleans ext 0 and advances dirty_tail (0,1)->(0,3) in RAM
// BEFORE write_header((0,3)) hits disk!
// Fiber 2 writes (1,0) [advancing committed_to to (1,1)], then writes (1,1)
// [committed_to.seg=1 != 0] RIGHT ON TOP OF old_dirty_tail=(0,1) while
// write_header((0,3)) is still in-flight! PowerLoss drops write_header((0,3)) ->
// on reboot, diskHdr still points to (0,1) (seg 0) which now holds seg 1 ->
// IsRecordSeqInvalid rejects slot 1, skipping (0,2)..(0,5) and PERMANENTLY LOSING
// ext 1's acknowledged write (25,22) at (0,3)!
// ============================================================================
machine TestRbmHdrOrderMain {
  start state Init {
    entry {
      var c: tCfg;
      var setup: seq[tOpReq];
      var fibers: seq[seq[tOpReq]];
      var f1: seq[tOpReq];
      var f2: seq[tOpReq];
      var f3: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.fixHeaderUpdateOrder = false;
      c.fixMutateUpdatesCjsTail = false; // upstream main: MUTATE does not write CBJ header
      c.fixRollReplayOverlap = false;    // upstream main: replay does not bound rolled scan at oldTail.off
      c.deltaOverwriteEnabled = true;

      setup += (0, OpCreate(0, 11, 12));   // (0,0) -> dirtyTail=(0,0)
      setup += (1, OpDelta(0, 0, 15, 0));  // (0,1) -> ext 0 dirtyFrom=(0,1)
      setup += (2, OpCreate(1, 21, 22));   // (0,2) -> ext 1 created at (0,2) (> (0,1)!)
      setup += (3, OpTrimAlloc());         // (0,3) -> persists header dirtyTail=(0,1)
      setup += (4, OpTrimAlloc());         // (0,4)
      setup += (5, OpTrimAlloc());         // (0,5)
      setup += (6, OpTrimAlloc());         // (0,6) -> diskHdr.dirtyTail=(0,1)

      f1 += (0, OpTrimDirty(0, false));    // (0,7) -> cleans ext 0, advances dirtyTail (0,1)->(0,7), write_header in-flight!
      f2 += (0, OpRead(1));                // lets f1 pass STAGE_WAIT_OOL into STAGE_WAIT_HEADER
      f2 += (1, OpRemap(0, 2, 16, 17));    // rolls to (1,0), used=1<4, commits -> committed_to=(1,1)!
      f2 += (2, OpDelta(0, 0, 18, 0));     // writes (1,1) (used=2<4, committed_to.seg=1) OVER old_dirty_tail=(0,1)!
      f2 += (3, OpCrash());                // powerloss drops write_header((0,7)) -> skips (0,2)..(0,7), LOSES ext 1!

      fibers += (0, f1);
      fibers += (1, f2);
      new FiberDriver((cfg = c, setup = setup, fibers = fibers, post = post));
    }
  }
}

machine TestRbmHdrOrderFix {
  start state Init {
    entry {
      var c: tCfg;
      var setup: seq[tOpReq];
      var fibers: seq[seq[tOpReq]];
      var f1: seq[tOpReq];
      var f2: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.fixMutateUpdatesCjsTail = false; // identical to Main except fixHeaderUpdateOrder=true!
      c.fixRollReplayOverlap = false;
      c.deltaOverwriteEnabled = true;

      setup += (0, OpCreate(0, 11, 12));
      setup += (1, OpDelta(0, 0, 15, 0));
      setup += (2, OpCreate(1, 21, 22));
      setup += (3, OpTrimAlloc());
      setup += (4, OpTrimAlloc());
      setup += (5, OpTrimAlloc());
      setup += (6, OpTrimAlloc());

      f1 += (0, OpTrimDirty(0, false));
      f2 += (0, OpRead(1));
      f2 += (1, OpRemap(0, 2, 16, 17));
      f2 += (2, OpDelta(0, 0, 18, 0));
      f2 += (3, OpCrash());

      fibers += (0, f1);
      fibers += (1, f2);
      new FiberDriver((cfg = c, setup = setup, fibers = fibers, post = post));
    }
  }
}

// ============================================================================
// Scenario 2: Single in-place CBJ header torn on powerloss (Bug #2)
// ============================================================================
fun ScriptHdrTear(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));
  sc += (sizeof(sc), Two(OpTrimDirty(-1, false), OpCrash()));
  return sc;
}

machine TestRbmHdrTearMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixDoubleBufferedHeader = false;
      c.allowHeaderTear = true;
      new Driver((cfg = c, script = ScriptHdrTear()));
    }
  }
}

machine TestRbmHdrTearFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.allowHeaderTear = true;
      new Driver((cfg = c, script = ScriptHdrTear()));
    }
  }
}

// ============================================================================
// Scenario 3: Multi-roll pipelined io_depth > 1 leaves committedTo.seg == seg-2
// at slot 0 -> is_record_segment_seq_invalid() rejects valid post-roll record!
// ============================================================================
fun ScriptRollLag(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  // Advance seg 0 cleanly up to roll point (slots 0..3)
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));     // (0,0)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,1) -> tail=(0,1)
  sc += (sizeof(sc), One(OpRemap(0, 2, 11, 21)));   // (0,2)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,3) -> tail=(0,3), writtenTo=(0,4), committedTo=(0,4)
  // Now pipeline 3 writes + trim across roll seg 0->1 and seg 1->2 while committedTo is still in seg 0!
  sc += (sizeof(sc), Three(
    OpRemap(0, 2, 12, 22),  // rolls to (1,0), committedTo=(0,4)
    OpCreate(1, 30, 40),    // (1,1), committedTo=(0,4)
    OpTrimDirty(-1, false)  // (1,2), committedTo=(0,4) -> tail=(1,2)
  ));
  sc += (sizeof(sc), One(OpRemap(1, 2, 31, 41)));   // (1,3)
  sc += (sizeof(sc), One(OpCrash()));
  return sc;
}

// Even tighter multi-roll: 4 in-flight ops fill seg 1 and roll to seg 2 with committedTo.seg == 0
fun ScriptRollMultiSeg(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));     // (0,0)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,1)
  sc += (sizeof(sc), One(OpRemap(0, 2, 11, 21)));   // (0,2)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,3), tail=(0,3), committedTo=(0,4)
  // Write 3 slots in seg 1 cleanly so tail advances to (1,2), leaving 1 slot (1,3) before roll to seg 2
  sc += (sizeof(sc), One(OpRemap(0, 2, 12, 22)));   // (1,0)
  sc += (sizeof(sc), One(OpCreate(1, 30, 40)));     // (1,1)
  // Wait: to keep committedTo.seg == 0 across roll to seg 2, we need 4 concurrent writes in seg 1 + 1 in seg 2.
  // Actually let's test the real CBJ roll drain race: committedTo lags in seg 0 while rolling to seg 1,
  // or committedTo lags in seg 1 while rolling to seg 2!
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (1,2) -> tail=(1,2)
  sc += (sizeof(sc), Two(
    OpRemap(0, 2, 13, 23), // (1,3)
    OpRemap(1, 2, 32, 42)  // rolls to (2,0) while (1,3) still in-flight!
  ));
  sc += (sizeof(sc), One(OpCrash()));
  return sc;
}

// ============================================================================
// Scenario 4: MUTATE / DELETE advances trimmer.dirty_tail without updating
// cjs.header.dirty_tail -> CircularJournalSpace::write() ceph_abort! (Bug #4)
// ============================================================================
fun ScriptMutateStaleTail(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  // 8-slot ring (7 usable): 8 sequential MUTATE/REMAPs advance trimmerDirtyTail every time
  // without ever triggering TRIM_DIRTY. On the 8th op, cjsHdr.dirtyTail is STILL (0,0) -> abort!
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));
  sc += (sizeof(sc), One(OpRemap(0, 2, 11, 21)));
  sc += (sizeof(sc), One(OpRemap(0, 2, 12, 22)));
  sc += (sizeof(sc), One(OpRemap(0, 2, 13, 23)));
  sc += (sizeof(sc), One(OpRemap(0, 2, 14, 24)));
  sc += (sizeof(sc), One(OpRemap(0, 2, 15, 25)));
  sc += (sizeof(sc), One(OpRemap(0, 2, 16, 26)));
  sc += (sizeof(sc), One(OpRemap(0, 2, 17, 27)));
  return sc;
}

machine TestRbmMutateStaleTailMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixMutateUpdatesCjsTail = false;
      new Driver((cfg = c, script = ScriptMutateStaleTail()));
    }
  }
}

machine TestRbmMutateStaleTailFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new Driver((cfg = c, script = ScriptMutateStaleTail()));
    }
  }
}

// ============================================================================
// Scenario 5: CircularBoundedJournal::flush() is a no-op (Bug #5)
// Client queues Create(0), concurrently calls Flush(), then PowerLoss!
// ============================================================================
fun ScriptFlushNoop(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), Three(
    OpCreate(0, 77, 88),
    OpFlush(),
    OpCrash()
  ));
  return sc;
}

machine TestRbmFlushNoopMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixCbjFlush = false;
      new Driver((cfg = c, script = ScriptFlushNoop()));
    }
  }
}

machine TestRbmFlushNoopFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      new Driver((cfg = c, script = ScriptFlushNoop()));
    }
  }
}

// ============================================================================
// Scenario 6: CircularJournalSpace::get_records_used_size() ignores alloc_tail
// in multi-tier tail_include_alloc mode -> overwrites live alloc_tail slot! (Bug #6)
// ============================================================================
fun ScriptAllocTailWrap(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  // tailIncludeAlloc = true (6-slot ring): advance allocTail via OpTrimAlloc before wrap!
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));     // (0,0), allocTail=(0,0)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,1), dirtyTail=(0,1), allocTail=(0,0)
  sc += (sizeof(sc), One(OpTrimAlloc()));           // (0,2), allocTail=(0,1)
  sc += (sizeof(sc), One(OpRemap(0, 2, 11, 21)));   // (0,3)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,4)
  sc += (sizeof(sc), One(OpTrimAlloc()));           // (0,5), allocTail=(0,4)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // rolls cleanly to (1,0) (< allocTail=(0,4))!
  return sc;
}

fun ScriptAllocTailOverwriteMain(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  // 8-slot ring: dirtyTail advances while allocTail stays pinned at (0,0).
  // Unthrottled background TRIM_DIRTY (submit_transaction_direct) fills slots 0..7
  // and rolls to (1,0) — RIGHT ON TOP OF allocTail=(0,0)!
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));     // (0,0), allocTail=(0,0)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,1), dirtyTail=(0,1), allocTail=(0,0)
  sc += (sizeof(sc), One(OpRemap(0, 2, 11, 21)));   // (0,2)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,3)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,4)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,5)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,6)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,7)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // rolls to (1,0) -> OVERWRITES allocTail=(0,0)!
  return sc;
}

machine TestRbmAllocTailWrapMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixCjsTracksAllocTail = false;
      c.tailIncludeAlloc = true;
      new Driver((cfg = c, script = ScriptAllocTailOverwriteMain()));
    }
  }
}

machine TestRbmAllocTailWrapFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.tailIncludeAlloc = true;
      new Driver((cfg = c, script = ScriptAllocTailWrap()));
    }
  }
}

// ============================================================================
// Scenario 7: SPDK / Kernel PI omits FUA/Flush on drive with VWC (Bug #7)
// Powerloss drops VWC journal or reorders CBJ ahead of OOL data!
// ============================================================================
fun ScriptVwcPowerLoss(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), One(OpCreate(0, 50, 60)));
  sc += (sizeof(sc), One(OpRemap(0, 2, 51, 61)));
  sc += (sizeof(sc), One(OpCrash()));
  return sc;
}

machine TestRbmVwcReorderMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixNvmeFuaFlush = false;
      c.hasVwc = true;
      new Driver((cfg = c, script = ScriptVwcPowerLoss()));
    }
  }
}

machine TestRbmVwcReorderFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.hasVwc = true;
      new Driver((cfg = c, script = ScriptVwcPowerLoss()));
    }
  }
}

// ============================================================================
// Scenario 8a-del: Conflicted TRIM_DIRTY in-flight inplace NVMe write races
// with DELETE -> CREATE reusing paddr 0 -> live cross-object corruption! (Bug #8a)
// (ZERO powerloss needed!)
// ============================================================================
machine TestRbmInplaceDelRaceMain {
  start state Init {
    entry {
      var c: tCfg;
      var setup: seq[tOpReq];
      var fibers: seq[seq[tOpReq]];
      var f1: seq[tOpReq];
      var f2: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.fixInplaceConflictGuard = false;
      c.deltaOverwriteEnabled = true;

      setup += (0, OpCreate(0, 10, 20));   // ext 0 at paddr 0
      setup += (1, OpDelta(0, 0, 11, 0));  // ext 0 dirty (11, 20)

      // Fiber 1 starts slow inplace NVMe write(paddr 0, (11,20))
      f1 += (0, OpTrimDirty(0, false));
      // Fiber 2 deletes ext 0 (frees paddr 0 immediately!), then creates ext 1 at paddr 0!
      f2 += (0, OpDelete(0));
      f2 += (1, OpCreate(1, 99, 99));

      post += (0, OpRead(1));

      fibers += (0, f1);
      fibers += (1, f2);
      new FiberDriver((cfg = c, setup = setup, fibers = fibers, post = post));
    }
  }
}

machine TestRbmInplaceDelRaceFix {
  start state Init {
    entry {
      var c: tCfg;
      var setup: seq[tOpReq];
      var fibers: seq[seq[tOpReq]];
      var f1: seq[tOpReq];
      var f2: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.deltaOverwriteEnabled = true;

      setup += (0, OpCreate(0, 10, 20));
      setup += (1, OpDelta(0, 0, 11, 0));

      f1 += (0, OpTrimDirty(0, false));
      f2 += (0, OpDelete(0));
      f2 += (1, OpCreate(1, 99, 99));

      post += (0, OpRead(1));

      fibers += (0, f1);
      fibers += (1, f2);
      new FiberDriver((cfg = c, setup = setup, fibers = fibers, post = post));
    }
  }
}

// ============================================================================
// Scenario 8a-mut: Conflicted TRIM_DIRTY #1 in-flight inplace write races
// with DELTA(v2) -> TRIM_DIRTY #2 -> silent rollback from v2 to v1! (Bug #8a)
// ============================================================================
machine TestRbmInplaceMutRaceMain {
  start state Init {
    entry {
      var c: tCfg;
      var setup: seq[tOpReq];
      var fibers: seq[seq[tOpReq]];
      var f1: seq[tOpReq];
      var f2: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.fixInplaceConflictGuard = false;
      c.deltaOverwriteEnabled = true;

      setup += (0, OpCreate(0, 10, 20));   // ext 0 at paddr 0
      setup += (1, OpDelta(0, 0, 11, 0));  // dirty v1 = (11, 20)

      // Fiber 1 starts slow inplace NVMe write(paddr 0, (11, 20))
      f1 += (0, OpTrimDirty(0, false));
      // Fiber 2 mutates to v2=(12, 20), commits, then runs TRIM_DIRTY #2 writing (12, 20) & cleaning ext 0!
      // Slow TRIM_DIRTY #1 NVMe write lands LAST -> overwrites paddr 0 back to (11, 20)!
      f2 += (0, OpDelta(0, 0, 12, 0));
      f2 += (1, OpTrimDirty(0, false));

      post += (0, OpRead(0));

      fibers += (0, f1);
      fibers += (1, f2);
      new FiberDriver((cfg = c, setup = setup, fibers = fibers, post = post));
    }
  }
}

machine TestRbmInplaceMutRaceFix {
  start state Init {
    entry {
      var c: tCfg;
      var setup: seq[tOpReq];
      var fibers: seq[seq[tOpReq]];
      var f1: seq[tOpReq];
      var f2: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.deltaOverwriteEnabled = true;

      setup += (0, OpCreate(0, 10, 20));
      setup += (1, OpDelta(0, 0, 11, 0));

      f1 += (0, OpTrimDirty(0, false));
      f2 += (0, OpDelta(0, 0, 12, 0));
      f2 += (1, OpTrimDirty(0, false));

      post += (0, OpRead(0));

      fibers += (0, f1);
      fibers += (1, f2);
      new FiberDriver((cfg = c, setup = setup, fibers = fibers, post = post));
    }
  }
}

// ============================================================================
// Scenario 8b/8c: Adjacent merge pushes ex->get_bptr() (or gap-spanning
// modified_region) overwriting unmodified unjournaled blk1 in-place ->
// powerloss tear -> permanent CRC mismatch mount abort! (Bug #8b/8c)
// ============================================================================
fun ScriptInplaceTear(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));         // ext 0: (10, 20)
  sc += (sizeof(sc), One(OpDelta(0, 0, 11, 0)));        // ONLY blk0 modified (blk1 has NO delta!)
  // TRIM_DIRTY with mergeAdjacent=true writes full ex->get_bptr() (including unjournaled blk1!)
  // PowerLoss tears blk1 -> replay applies delta for blk0, blk1 stays torn -> CRC assert abort!
  sc += (sizeof(sc), Two(
    OpTrimDirty(0, true),
    OpCrash()
  ));
  return sc;
}

machine TestRbmInplaceTearMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixInplaceSafeWrites = false;
      c.deltaOverwriteEnabled = true;
      c.allowMultiBlockTear = true;
      new Driver((cfg = c, script = ScriptInplaceTear()));
    }
  }
}

machine TestRbmInplaceTearFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.deltaOverwriteEnabled = true;
      c.allowMultiBlockTear = true;
      new Driver((cfg = c, script = ScriptInplaceTear()));
    }
  }
}

// ============================================================================
// Scenario 9: Combined stress test with ALL fixes enabled + VWC + header tears
// + multi-block tears + delta-based inplace overwrite + concurrent trims/crash
// ============================================================================
fun ScriptAllFixedStress(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));
  sc += (sizeof(sc), One(OpCreate(1, 30, 40)));
  sc += (sizeof(sc), One(OpDelta(0, 0, 11, 0)));
  sc += (sizeof(sc), Three(
    OpTrimDirty(0, true),
    OpDelta(0, 0, 12, 0),
    OpRemap(1, 2, 31, 41)
  ));
  sc += (sizeof(sc), Two(
    OpTrimDirty(-1, true),
    OpFlush()
  ));
  sc += (sizeof(sc), One(OpRead(0)));
  sc += (sizeof(sc), One(OpRead(1)));
  sc += (sizeof(sc), One(OpCrash()));
  return sc;
}

machine TestRbmAllFixedStress {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.hasVwc = true;
      c.allowHeaderTear = true;
      c.allowMultiBlockTear = true;
      c.deltaOverwriteEnabled = true;
      new Driver((cfg = c, script = ScriptAllFixedStress()));
    }
  }
}

// ============================================================================
// Historical #75598 (0e0aa500 / fix PR #69153 dc2cf00e89):
// make_transaction_manager() drops secondary SEGMENTED sms and instantiates
// stub RBMCleaner instead of SegmentCleaner -> retired secondary segments are
// never reclaimed -> out-of-space fatal abort!
// ============================================================================
fun ScriptT_75598(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), Two(OpCreate(0, 10, 20), OpCreate(1, 30, 40)));
  sc += (sizeof(sc), Two(OpRemap(0, 2, 11, 21), OpRemap(1, 2, 31, 41)));
  sc += (sizeof(sc), Two(OpRemap(0, 2, 12, 22), OpRemap(1, 2, 32, 42)));
  sc += (sizeof(sc), Two(OpRead(0), OpRead(1)));
  sc += (sizeof(sc), One(OpCrash()));
  return sc;
}

machine TestRbmT_75598_Post {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.hasSecondarySegmented = true;
      c.fixSecondarySegCleaner = false;
      new Driver((cfg = c, script = ScriptT_75598()));
    }
  }
}

machine TestRbmT_75598_Fix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.hasSecondarySegmented = true;
      c.fixSecondarySegCleaner = true;
      new Driver((cfg = c, script = ScriptT_75598()));
    }
  }
}
