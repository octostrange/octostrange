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
    fixPostRollCommittedTo = false,
    fixSecondarySegCleaner = true,
    fixUmountDrain = false,
    fixCloneRangePolicy = false,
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
    fixPostRollCommittedTo = true,
    fixSecondarySegCleaner = true,
    fixUmountDrain = true,
    fixCloneRangePolicy = true,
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

fun OpUmount(): tOpReq {
  return (kind = OP_UMOUNT, extId = -1, blk = 0, val0 = 0, val1 = 0, mergeAdjacent = false);
}

fun OpRemount(): tOpReq {
  return (kind = OP_REMOUNT, extId = -1, blk = 0, val0 = 0, val1 = 0, mergeAdjacent = false);
}

fun OpCloneRange(srcExt: int, dstExt: int): tOpReq {
  return (kind = OP_CLONERANGE, extId = dstExt, blk = 2, val0 = srcExt, val1 = 0, mergeAdjacent = false);
}

fun OpWriteCloneRange(srcExt: int, dstExt: int, tmpVal: int): tOpReq {
  return (kind = OP_WRITE_CLONERANGE, extId = dstExt, blk = 2, val0 = srcExt, val1 = tmpVal, mergeAdjacent = false);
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
      var f4: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.fixHeaderUpdateOrder = false;
      c.deltaOverwriteEnabled = true;

      // Advance cleanly to seg 1 so ext 0's dirty delta lands at (1,0) and ext 1 at (1,1)
      setup += (0, OpCreate(0, 11, 12));   // (0,0)
      setup += (1, OpCreate(1, 21, 22));   // (0,1)
      setup += (2, OpTrimAlloc());         // (0,2)
      setup += (3, OpTrimAlloc());         // (0,3)
      setup += (4, OpTrimAlloc());         // (0,4)
      setup += (5, OpTrimAlloc());         // (0,5)
      setup += (6, OpTrimAlloc());         // (0,6)
      setup += (7, OpTrimAlloc());         // (0,7) -> writtenTo=(0,8)
      setup += (8, OpDelta(0, 0, 15, 0));  // (1,0) -> ext 0 dirtyFrom=(1,0), diskHdr.dirtyTail=(1,0)
      setup += (9, OpRemap(1, 2, 29, 30)); // (1,1) -> ext 1=(29,30) (> (1,0)!)
      setup += (10, OpTrimAlloc());        // (1,2) -> diskHdr.dirtyTail=(1,0), used=3
      setup += (11, OpTrimAlloc());        // (1,3) -> used=4
      setup += (12, OpTrimAlloc());        // (1,4) -> used=5
      setup += (13, OpTrimAlloc());        // (1,5) -> writtenTo=(1,6), diskHdr.dirtyTail=(1,0), used=6, avail=1

      // f1 holds WritePipeline::Finalize across write_header((1,6)) while advancing dirtyTail (1,0)->(1,6)
      // in RAM BEFORE write_header hits disk! f2 and f3 wake from spaceWaiters, enter OrderedConcurrent
      // device_submission: f2 writes (1,7), f3 rolls to (2,0) with committedTo=(1,7), overwriting slot (1,0)!
      f1 += (0, OpTrimDirty(0, false));    // (1,6) -> cleans ext 0, advances dirtyTail=(1,6) before write_header!
      f2 += (0, OpDelta(1, 0, 31, 0));     // (1,7) -> blocks in spaceWaiters until f1 advances dirtyTail
      f3 += (0, OpRemap(0, 2, 16, 17));    // rolls to (2,0) with committedTo=(1,7), overwriting old_dirty_tail=(1,0)!
      f4 += (0, OpRead(1));
      f4 += (1, OpRead(1));
      f4 += (2, OpRead(1));
      f4 += (3, OpCrash());                // powerloss drops write_header((1,6)) -> rejects (1,0), LOSES ext 1!

      fibers += (0, f1);
      fibers += (1, f2);
      fibers += (2, f3);
      fibers += (3, f4);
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
      var f3: seq[tOpReq];
      var f4: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.deltaOverwriteEnabled = true;

      setup += (0, OpCreate(0, 11, 12));
      setup += (1, OpCreate(1, 21, 22));
      setup += (2, OpTrimAlloc());
      setup += (3, OpTrimAlloc());
      setup += (4, OpTrimAlloc());
      setup += (5, OpTrimAlloc());
      setup += (6, OpTrimAlloc());
      setup += (7, OpTrimAlloc());
      setup += (8, OpDelta(0, 0, 15, 0));
      setup += (9, OpRemap(1, 2, 29, 30));
      setup += (10, OpTrimAlloc());
      setup += (11, OpTrimAlloc());
      setup += (12, OpTrimAlloc());
      setup += (13, OpTrimAlloc());

      f1 += (0, OpTrimDirty(0, false));
      f2 += (0, OpDelta(1, 0, 31, 0));
      f3 += (0, OpRemap(0, 2, 16, 17));
      f4 += (0, OpRead(1));
      f4 += (1, OpRead(1));
      f4 += (2, OpRead(1));
      f4 += (3, OpCrash());

      fibers += (0, f1);
      fibers += (1, f2);
      fibers += (2, f3);
      fibers += (3, f4);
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

// ============================================================================
// Scenario 10 (DISCOVERED BY CHAOS): Pipelined post-roll record at (seg, off>0)
// carries committed_to.segment_seq = seg-1; once min(dirty_tail, alloc_tail)
// advances to (seg, off>0), cold mount starts scan_valid_records_cursor(tail)
// with cursor.last_committed = JOURNAL_SEQ_NULL -> is_record_segment_seq_invalid()
// rejects the first live record -> SILENT PERMANENT DATA LOSS! (Default RBM+CBJ)
// @ceph-anchor circular_bounded_journal.cc:121-132,280-327
// @ceph-anchor record_submitter.cc:319-349 + seastore_types.h:1008,3112,3157-3159
// ============================================================================
fun ScriptPostRollTail(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  // Advance seg 0 cleanly to the roll boundary writtenTo=(0,8), committedTo=(0,8)
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));     // (0,0)
  sc += (sizeof(sc), One(OpRemap(0, 2, 11, 21)));   // (0,1)
  sc += (sizeof(sc), One(OpRemap(0, 2, 12, 22)));   // (0,2)
  sc += (sizeof(sc), One(OpRemap(0, 2, 13, 23)));   // (0,3)
  sc += (sizeof(sc), One(OpRemap(0, 2, 14, 24)));   // (0,4)
  sc += (sizeof(sc), One(OpRemap(0, 2, 15, 25)));   // (0,5)
  sc += (sizeof(sc), One(OpRemap(0, 2, 16, 26)));   // (0,6)
  sc += (sizeof(sc), One(OpTrimDirty(-1, false)));  // (0,7) -> writtenTo=(0,8), dirtyTail=(0,7)
  // Pipeline TRIM_DIRTY at (1,0) and DELTA(0, (77,88)) at (1,1):
  // DELTA is stamped with committedTo=(0,8) while (1,0) is still in flight;
  // then dirtyTail/allocTail advance to (1,1) and header is persisted to disk!
  sc += (sizeof(sc), Two(
    OpTrimDirty(-1, false),
    OpDelta(0, 2, 77, 88)
  ));
  // Persist header at dirtyTail=(1,1) via TRIM_DIRTY on clean ext 1 (reproduces even without Fix #4)
  sc += (sizeof(sc), One(OpTrimDirty(1, false)));
  // Powerloss + cold mount starting at tail=(1,1) with cursor.last_committed=NULL!
  sc += (sizeof(sc), One(OpCrash()));
  return sc;
}

machine TestRbmPostRollTailMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixPostRollCommittedTo = false;
      new Driver((cfg = c, script = ScriptPostRollTail()));
    }
  }
}

machine TestRbmPostRollTailFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixPostRollCommittedTo = true;
      new Driver((cfg = c, script = ScriptPostRollTail()));
    }
  }
}

// ============================================================================
// Unscripted choose(...) Chaos Drivers (AllFixed)
// ============================================================================
machine RbmChaosDriver {
  var store: SeaStoreRbm;
  var cfg: tCfg;
  var inplaceMode: bool;
  var phasesLeft: int;
  var pendingOps: int;
  var nextOpId: int;
  var nextVal: int;
  var slotsSinceTrim: int;
  // Post-crash verification & cleanup state machine:
  // 0 = normal chaos, 1 = post-crash verify ext 0, 2 = post-crash verify ext 1,
  // 3 = trim-drain step 1 (TRIM_DIRTY), 4 = trim-drain step 2 (TRIM_ALLOC), 5 = trim-drain step 3 (TRIM_DIRTY),
  // 6 = final crash, 7 = final verify ext 0, 8 = final verify ext 1, 9 = done
  var subStage: int;
  var sawCrash: bool;

  fun SendOne(r: tOpReq) {
    nextOpId = nextOpId + 1;
    pendingOps = pendingOps + 1;
    send store, eRunOp, (reply = this, opId = nextOpId, req = r);
  }

  fun LaunchChaosBatch() {
    var batchSize: int;
    var i: int;
    var k: int;
    var ext: int;
    var blk: int;
    var v0: int;
    var v1: int;
    var usedMut0: bool;
    var usedMut1: bool;
    var usedRead: bool;
    var usedCrash: bool;
    var wantFlush: bool;
    var launchedAny: bool;
    var mergeAdj: bool;

    // Periodic trim drain so journal never stalls user ops in spaceWaiters or overflows 8-slot ring
    // (@ceph-anchor async_cleaner.cc:608-635: JournalTrimmerImpl trims dirty & alloc together)
    if (slotsSinceTrim >= 2) {
      subStage = 3;
      mergeAdj = $;
      SendOne(OpTrimDirty(-1, mergeAdj));
      return;
    }

    batchSize = 1 + choose(3); // 1..3 concurrent ops per phase
    usedMut0 = false;
    usedMut1 = false;
    usedRead = false;
    usedCrash = false;
    wantFlush = false;
    launchedAny = false;
    i = 0;
    while (i < batchSize) {
      nextVal = nextVal + 3;
      v0 = nextVal;
      v1 = nextVal + 1;
      ext = choose(2);

      if (inplaceMode) {
        // Heavily exercise DELTA + TRIM_DIRTY(mergeAdj) + DELETE/REMAP + FLUSH + mid-flight POWERLOSS
        k = choose(11);
      } else {
        // Default RBM+CBJ + VWC + header tears + secondary cleaner + mid-flight POWERLOSS
        k = choose(10);
      }

      if (k == 0) {
        if ((!cfg.tailIncludeAlloc || slotsSinceTrim < 2) &&
            ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1))) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpCreate(ext, v0, v1));
          launchedAny = true;
        }
      } else if (k == 1 || (inplaceMode && k == 10)) {
        if ((!cfg.tailIncludeAlloc || slotsSinceTrim < 2) &&
            ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1))) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          blk = choose(3);
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpDelta(ext, blk, v0, v1));
          launchedAny = true;
        }
      } else if (k == 2 || k == 3) {
        if ((!cfg.tailIncludeAlloc || slotsSinceTrim < 2) &&
            ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1))) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          blk = choose(3);
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpRemap(ext, blk, v0, v1));
          launchedAny = true;
        }
      } else if (k == 4) {
        if ((!cfg.tailIncludeAlloc || slotsSinceTrim < 2) &&
            ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1))) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpDelete(ext));
          launchedAny = true;
        }
      } else if (k == 5 || k == 6) {
        // Concurrent TRIM_DIRTY (races with DELTA/DELETE/REMAP/POWERLOSS on same ext!)
        if (!cfg.tailIncludeAlloc || slotsSinceTrim < 2) {
          mergeAdj = $;
          if ($) { ext = -1; }
          if (cfg.tailIncludeAlloc) {
            slotsSinceTrim = slotsSinceTrim + 1;
          }
          SendOne(OpTrimDirty(ext, mergeAdj));
          launchedAny = true;
        }
      } else if (k == 7) {
        if (cfg.tailIncludeAlloc) {
          if (slotsSinceTrim < 2) {
            slotsSinceTrim = slotsSinceTrim + 1;
            SendOne(OpTrimAlloc());
            launchedAny = true;
          }
        } else {
          wantFlush = true;
        }
      } else if (k == 8) {
        if ($) {
          wantFlush = true;
        } else if (!usedRead && ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1))) {
          usedRead = true;
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          SendOne(OpRead(ext));
          launchedAny = true;
        }
      } else {
        // Sudden mid-flight powerloss + cold mount replay!
        if (!usedCrash) {
          usedCrash = true;
          sawCrash = true;
          launchedAny = true;
        }
      }
      i = i + 1;
    }

    // Emit FLUSH after user writes in the batch (so flush covers writes submitted before flush)
    if (wantFlush) {
      SendOne(OpFlush());
      launchedAny = true;
    }
    // Emit mid-flight POWERLOSS concurrently with active writes/flushes/trims
    if (usedCrash) {
      SendOne(OpCrash());
      // After cold replay finishes, verify ext 0 & 1 and then drain tails before further writes
      subStage = 1;
      slotsSinceTrim = 2;
      return;
    }
    if (!launchedAny) {
      SendOne(OpFlush());
    }
  }

  fun Advance() {
    var mergeAdj: bool;
    if (subStage == 1) {
      subStage = 2;
      SendOne(OpRead(0));
      return;
    }
    if (subStage == 2) {
      subStage = 0;
      SendOne(OpRead(1));
      return;
    }
    if (subStage == 3) {
      subStage = 4;
      mergeAdj = $;
      SendOne(OpTrimDirty(-1, mergeAdj));
      return;
    }
    if (subStage == 4) {
      if (cfg.tailIncludeAlloc) {
        subStage = 5;
        SendOne(OpTrimAlloc());
      } else {
        subStage = 5;
        mergeAdj = $;
        SendOne(OpTrimDirty(-1, mergeAdj));
      }
      return;
    }
    if (subStage == 5) {
      slotsSinceTrim = 0;
      subStage = 0;
      // Continue with next chaos phase (do not decrement phasesLeft for trim drain)
      if (phasesLeft > 0) {
        phasesLeft = phasesLeft - 1;
        LaunchChaosBatch();
      } else {
        subStage = 6;
        Advance();
      }
      return;
    }
    if (subStage == 6) {
      // Final powerloss + cold replay + post-mount read verification
      subStage = 7;
      SendOne(OpCrash());
      return;
    }
    if (subStage == 7) {
      subStage = 8;
      SendOne(OpRead(0));
      return;
    }
    if (subStage == 8) {
      subStage = 9;
      SendOne(OpRead(1));
      return;
    }
    if (subStage == 9) {
      return;
    }

    // subStage == 0: normal chaos phase
    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      LaunchChaosBatch();
    } else {
      subStage = 6;
      Advance();
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, inplaceMode: bool, numPhases: int)) {
      var dev: BlockDevice;
      cfg = p.cfg;
      inplaceMode = p.inplaceMode;
      phasesLeft = p.numPhases;
      pendingOps = 0;
      nextOpId = 0;
      nextVal = 100;
      slotsSinceTrim = 0;
      subStage = 0;
      sawCrash = false;

      dev = new BlockDevice(cfg);
      store = new SeaStoreRbm((cfg = cfg, dev = dev));

      // Seed initial extent(s) nondeterministically so DELTA/REMAP/DELETE/TRIM hit live state early
      if ($) {
        SendOne(OpCreate(0, 10, 20));
        slotsSinceTrim = 1;
        if ($) {
          SendOne(OpCreate(1, 30, 40));
          slotsSinceTrim = 2;
        }
      } else {
        Advance();
      }
    }

    on eOpDone do (res: (opId: int, ok: bool)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        Advance();
      }
    }
  }
}

machine TestRbmChaosPowerloss {
  start state Init {
    entry {
      var c: tCfg;
      var numPhases: int;
      c = CfgAllFixed();
      c.hasVwc = true;
      c.allowHeaderTear = true;
      c.tailIncludeAlloc = $;
      c.hasSecondarySegmented = $;
      c.deltaOverwriteEnabled = false;
      numPhases = 6 + choose(4); // 6..9 chaos phases + final crash/verify
      new RbmChaosDriver((cfg = c, inplaceMode = false, numPhases = numPhases));
    }
  }
}

machine TestRbmChaosInplaceDelta {
  start state Init {
    entry {
      var c: tCfg;
      var numPhases: int;
      c = CfgAllFixed();
      c.deltaOverwriteEnabled = true;
      c.hasVwc = true;
      c.allowHeaderTear = true;
      c.allowMultiBlockTear = true;
      c.tailIncludeAlloc = $;
      c.hasSecondarySegmented = false;
      numPhases = 6 + choose(4); // 6..9 chaos phases + final crash/verify
      new RbmChaosDriver((cfg = c, inplaceMode = true, numPhases = numPhases));
    }
  }
}

// ============================================================================
// Scenario 11 (#83624): SIGTERM shutdown SeaStore::umount -> TransactionManager::close
// -> CircularBoundedJournal::close -> RecordSubmitter::close() ceph_assert(state == IDLE)
// while an in-flight client transaction (e.g. osdmap store_maps) is still in CBJ!
// @ceph-anchor src/crimson/os/seastore/seastore.cc:863-880,2147
// @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:221-236
// @ceph-anchor src/crimson/os/seastore/journal/record_submitter.cc:462-475
// ============================================================================
fun ScriptRbmUmountIdle(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), One(OpCreate(0, 10, 20)));
  // Submit inline delta write (e.g. store_maps during OSD::stop) and concurrently call
  // SeaStore::umount() while CBJ RecordSubmitter is PENDING (never drained by SeaStore::umount)!
  sc += (sizeof(sc), Two(OpDelta(0, 2, 11, 21), OpUmount()));
  sc += (sizeof(sc), One(OpRemount()));
  sc += (sizeof(sc), One(OpRead(0)));
  return sc;
}

machine TestRbmUmountIdleMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixUmountDrain = false;
      new Driver((cfg = c, script = ScriptRbmUmountIdle()));
    }
  }
}

machine TestRbmUmountIdleFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.fixUmountDrain = true;
      new Driver((cfg = c, script = ScriptRbmUmountIdle()));
    }
  }
}

// ============================================================================
// Scenario 12 (#83624 + RBM-BUG-4): Caller explicitly calls flush() BEFORE umount()!
// Because CircularBoundedJournal::flush() (circular_bounded_journal.h:89-94) is a no-op,
// flush() returns immediately while CBJ RecordSubmitter is still PENDING -> umount()
// STILL crashes RecordSubmitter::close() ceph_assert(state == state_t::IDLE)!
// ============================================================================
machine TestRbmFlushUmountMain {
  start state Init {
    entry {
      var c: tCfg;
      var setup: seq[tOpReq];
      var fibers: seq[seq[tOpReq]];
      var f1: seq[tOpReq];
      var f2: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.fixCbjFlush = false;
      c.fixUmountDrain = false;

      setup += (0, OpCreate(0, 10, 20));
      // Fiber 1 submits a write; Fiber 2 explicitly flushes then umounts!
      f1 += (0, OpDelta(0, 2, 33, 44));
      f2 += (0, OpFlush());
      f2 += (1, OpUmount());

      post += (0, OpRemount());
      post += (1, OpRead(0));

      fibers += (0, f1);
      fibers += (1, f2);
      new FiberDriver((cfg = c, setup = setup, fibers = fibers, post = post));
    }
  }
}

machine TestRbmFlushUmountFix {
  start state Init {
    entry {
      var c: tCfg;
      var setup: seq[tOpReq];
      var fibers: seq[seq[tOpReq]];
      var f1: seq[tOpReq];
      var f2: seq[tOpReq];
      var post: seq[tOpReq];

      c = CfgAllFixed();
      c.fixCbjFlush = true;
      c.fixUmountDrain = true;

      setup += (0, OpCreate(0, 10, 20));
      f1 += (0, OpDelta(0, 2, 33, 44));
      f2 += (0, OpFlush());
      f2 += (1, OpUmount());

      post += (0, OpRemount());
      post += (1, OpRead(0));

      fibers += (0, f1);
      fibers += (1, f2);
      new FiberDriver((cfg = c, setup = setup, fibers = fibers, post = post));
    }
  }
}

// ============================================================================
// Scenario 13 (NEW BUG #1a from #71268 audit): ObjectDataHandler::clone_range
// under --seastore_data_delta_based_overwrite > 0!
// get_edge_handle_policy() (object_data_handler.h:505-513) forgets op_type_t::OP_CLONERANGE,
// routing aligned clone_range(src -> dst) to DELTA_BASED_PUNCH -> delta_based_overwrite
// with data.bl == std::nullopt -> bl.append_zero() (object_data_handler.cc:264) ->
// SILENT ZERO CORRUPTION of destination object!
// ============================================================================
fun ScriptCloneDeltaZero(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), One(OpCreate(0, 55, 66)));       // src ext 0 = (55, 66)
  sc += (sizeof(sc), One(OpCreate(1, 77, 88)));       // dst ext 1 = (77, 88)
  sc += (sizeof(sc), One(OpCloneRange(0, 1)));        // clone_range(0 -> 1): MUST become (55, 66)!
  sc += (sizeof(sc), One(OpRead(1)));                 // Main reads (0, 0) -> Live data corruption!
  sc += (sizeof(sc), One(OpCrash()));
  return sc;
}

machine TestRbmCloneDeltaZeroMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.deltaOverwriteEnabled = true;
      c.fixCloneRangePolicy = false;
      new Driver((cfg = c, script = ScriptCloneDeltaZero()));
    }
  }
}

machine TestRbmCloneDeltaZeroFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.deltaOverwriteEnabled = true;
      c.fixCloneRangePolicy = true;
      new Driver((cfg = c, script = ScriptCloneDeltaZero()));
    }
  }
}

// ============================================================================
// Scenario 14 (NEW BUG #1b — DEFAULT CONFIG seastore_data_delta_based_overwrite == 0!):
// Same-transaction write(dst) [is_initial_pending()] + clone_range(src -> dst):
// get_edge_handle_policy() (object_data_handler.h:491-497) returns MERGE_INPLACE BEFORE
// checking op_type_t::OP_CLONERANGE -> merge_into_mapping() (object_data_handler.cc:705)
// sees data.bl == std::nullopt -> bl.append_zero() -> SILENT ZERO CORRUPTION!
// ============================================================================
fun ScriptClonePendZero(): seq[seq[tOpReq]] {
  var sc: seq[seq[tOpReq]];
  sc += (sizeof(sc), One(OpCreate(0, 91, 92)));          // src ext 0 = (91, 92)
  sc += (sizeof(sc), One(OpWriteCloneRange(0, 1, 44)));  // same-tx write(1) + clone_range(0 -> 1)
  sc += (sizeof(sc), One(OpRead(1)));                    // Main reads (0, 0) -> Live data corruption!
  sc += (sizeof(sc), One(OpCrash()));
  return sc;
}

machine TestRbmClonePendZeroMain {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.deltaOverwriteEnabled = false; // DEFAULT config!
      c.fixCloneRangePolicy = false;
      new Driver((cfg = c, script = ScriptClonePendZero()));
    }
  }
}

machine TestRbmClonePendZeroFix {
  start state Init {
    entry {
      var c: tCfg;
      c = CfgAllFixed();
      c.deltaOverwriteEnabled = false; // DEFAULT config!
      c.fixCloneRangePolicy = true;
      new Driver((cfg = c, script = ScriptClonePendZero()));
    }
  }
}

// ============================================================================
// Unscripted choose(...) Chaos over Shutdown (UMOUNT+REMOUNT) + CloneRange +
// Delta-Based Overwrite + VWC + Header Tears + PowerLoss!
// ============================================================================
machine RbmShutdownCloneChaosDriver {
  var store: SeaStoreRbm;
  var cfg: tCfg;
  var phasesLeft: int;
  var pendingOps: int;
  var nextOpId: int;
  var nextVal: int;
  var slotsSinceTrim: int;
  // subStage: 0=chaos, 1=remount after umount, 2=read0, 3=read1,
  // 4=trim1, 5=trim2, 6=final umount, 7=final remount, 8=final read0, 9=final read1, 10=done
  var subStage: int;

  fun SendOne(r: tOpReq) {
    nextOpId = nextOpId + 1;
    pendingOps = pendingOps + 1;
    send store, eRunOp, (reply = this, opId = nextOpId, req = r);
  }

  fun LaunchBatch() {
    var batchSize: int;
    var i: int;
    var k: int;
    var ext: int;
    var src: int;
    var v0: int;
    var v1: int;
    var usedMut0: bool;
    var usedMut1: bool;
    var usedUmount: bool;
    var usedCrash: bool;
    var wantFlush: bool;
    var launchedAny: bool;

    if (slotsSinceTrim >= 2) {
      subStage = 4;
      SendOne(OpTrimDirty(-1, $));
      return;
    }

    batchSize = 1 + choose(3);
    usedMut0 = false;
    usedMut1 = false;
    usedUmount = false;
    usedCrash = false;
    wantFlush = false;
    launchedAny = false;
    i = 0;
    while (i < batchSize) {
      nextVal = nextVal + 3;
      v0 = nextVal;
      v1 = nextVal + 1;
      ext = choose(2);
      src = 1 - ext;
      k = choose(11);

      if (k == 0) {
        if ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1)) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpCreate(ext, v0, v1));
          launchedAny = true;
        }
      } else if (k == 1) {
        if ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1)) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpDelta(ext, choose(3), v0, v1));
          launchedAny = true;
        }
      } else if (k == 2) {
        if ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1)) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpRemap(ext, choose(3), v0, v1));
          launchedAny = true;
        }
      } else if (k == 3) {
        if (!usedMut0 && !usedMut1) {
          usedMut0 = true; usedMut1 = true;
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpCloneRange(src, ext));
          launchedAny = true;
        }
      } else if (k == 4) {
        if (!usedMut0 && !usedMut1) {
          usedMut0 = true; usedMut1 = true;
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpWriteCloneRange(src, ext, v0));
          launchedAny = true;
        }
      } else if (k == 5) {
        if ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1)) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          slotsSinceTrim = slotsSinceTrim + 1;
          SendOne(OpDelete(ext));
          launchedAny = true;
        }
      } else if (k == 6) {
        SendOne(OpTrimDirty(-1, $));
        launchedAny = true;
      } else if (k == 7) {
        wantFlush = true;
      } else if (k == 8) {
        if ((ext == 0 && !usedMut0) || (ext == 1 && !usedMut1)) {
          if (ext == 0) { usedMut0 = true; } else { usedMut1 = true; }
          SendOne(OpRead(ext));
          launchedAny = true;
        }
      } else if (k == 9) {
        if (!usedUmount && !usedCrash) {
          usedUmount = true;
          launchedAny = true;
        }
      } else {
        if (!usedCrash && !usedUmount) {
          usedCrash = true;
          launchedAny = true;
        }
      }
      i = i + 1;
    }

    if (wantFlush) {
      SendOne(OpFlush());
      launchedAny = true;
    }
    if (usedUmount) {
      SendOne(OpUmount());
      subStage = 1;
      slotsSinceTrim = 2;
      return;
    }
    if (usedCrash) {
      SendOne(OpCrash());
      subStage = 2;
      slotsSinceTrim = 2;
      return;
    }
    if (!launchedAny) {
      SendOne(OpFlush());
    }
  }

  fun Advance() {
    if (subStage == 1) {
      subStage = 2;
      SendOne(OpRemount());
      return;
    }
    if (subStage == 2) {
      subStage = 3;
      SendOne(OpRead(0));
      return;
    }
    if (subStage == 3) {
      subStage = 0;
      SendOne(OpRead(1));
      return;
    }
    if (subStage == 4) {
      subStage = 5;
      SendOne(OpTrimDirty(-1, $));
      return;
    }
    if (subStage == 5) {
      slotsSinceTrim = 0;
      subStage = 0;
      if (phasesLeft > 0) {
        phasesLeft = phasesLeft - 1;
        LaunchBatch();
      } else {
        subStage = 6;
        Advance();
      }
      return;
    }
    if (subStage == 6) {
      subStage = 7;
      SendOne(OpUmount());
      return;
    }
    if (subStage == 7) {
      subStage = 8;
      SendOne(OpRemount());
      return;
    }
    if (subStage == 8) {
      subStage = 9;
      SendOne(OpRead(0));
      return;
    }
    if (subStage == 9) {
      subStage = 10;
      SendOne(OpRead(1));
      return;
    }
    if (subStage == 10) {
      return;
    }
    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      LaunchBatch();
    } else {
      subStage = 6;
      Advance();
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, numPhases: int)) {
      var dev: BlockDevice;
      cfg = p.cfg;
      phasesLeft = p.numPhases;
      pendingOps = 0;
      nextOpId = 0;
      nextVal = 200;
      slotsSinceTrim = 0;
      subStage = 0;

      dev = new BlockDevice(cfg);
      store = new SeaStoreRbm((cfg = cfg, dev = dev));
      SendOne(OpCreate(0, 10, 20));
      SendOne(OpCreate(1, 30, 40));
      slotsSinceTrim = 2;
    }

    on eOpDone do (res: (opId: int, ok: bool)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        Advance();
      }
    }
  }
}

machine TestRbmChaosShutdownClone {
  start state Init {
    entry {
      var c: tCfg;
      var numPhases: int;
      c = CfgAllFixed();
      c.hasVwc = true;
      c.allowHeaderTear = true;
      c.allowMultiBlockTear = true;
      c.deltaOverwriteEnabled = $;
      numPhases = 6 + choose(4);
      new RbmShutdownCloneChaosDriver((cfg = c, numPhases = numPhases));
    }
  }
}
