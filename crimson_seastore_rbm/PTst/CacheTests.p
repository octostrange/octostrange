// Paired Main (violated) vs Fix (holds) tests + unscripted chaos for
// Crimson SeaStore Cache / LinkedTree / laddr_index / ExtentCommitter lifecycle model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

fun CacheCfgAllFixed(): tCacheCfg {
  return (
    fixForceRewriteConflictHooks = true,
    fixLaddrIndexAllPaths = true,
    fixLogNodeExistMutationDelta = true,
    fixPromoteCleanerRace = true,
    fixDemoteCleanerShadowRace = true
  );
}

fun COpOmapList(): tCacheOpReq {
  return (kind = COP_OMAP_LIST, laddr = 0, val = 0, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpRead(laddr: int): tCacheOpReq {
  return (kind = COP_READ_EXTENT, laddr = laddr, val = 0, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpMutate(laddr: int, val: int, viaMut: bool): tCacheOpReq {
  return (kind = COP_MUTATE, laddr = laddr, val = val, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = viaMut);
}

fun COpRemove(laddr: int): tCacheOpReq {
  return (kind = COP_REMOVE, laddr = laddr, val = 0, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpRelocateLog(sameTxMut: bool, val: int): tCacheOpReq {
  return (kind = COP_RELOCATE_LOG, laddr = 2, val = val, forceSplit = false, sameTxMutate = sameTxMut, viaMutableByLaddr = false);
}

fun COpTrimDirty(laddr: int, forceSplit: bool): tCacheOpReq {
  return (kind = COP_TRIM_DIRTY, laddr = laddr, val = 0, forceSplit = forceSplit, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpCleanerMain(laddr: int, forceSplit: bool): tCacheOpReq {
  return (kind = COP_CLEANER_MAIN, laddr = laddr, val = 0, forceSplit = forceSplit, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpCleanerCold(laddr: int, forceSplit: bool): tCacheOpReq {
  return (kind = COP_CLEANER_COLD, laddr = laddr, val = 0, forceSplit = forceSplit, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpPromote(laddr: int, forceSplit: bool): tCacheOpReq {
  return (kind = COP_PROMOTE, laddr = laddr, val = 0, forceSplit = forceSplit, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpDemote(laddr: int): tCacheOpReq {
  return (kind = COP_DEMOTE, laddr = laddr, val = 0, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpEvict(laddr: int): tCacheOpReq {
  return (kind = COP_EVICT, laddr = laddr, val = 0, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpReplayMount(): tCacheOpReq {
  return (kind = COP_REPLAY_MOUNT, laddr = 0, val = 0, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpHoldReadRef(laddr: int): tCacheOpReq {
  return (kind = COP_HOLD_READ_REF, laddr = laddr, val = 0, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COpDropReadRef(): tCacheOpReq {
  return (kind = COP_DROP_READ_REF, laddr = 0, val = 0, forceSplit = false, sameTxMutate = false, viaMutableByLaddr = false);
}

fun COne(a: tCacheOpReq): seq[tCacheOpReq] {
  var s: seq[tCacheOpReq];
  s += (0, a);
  return s;
}

fun CTwo(a: tCacheOpReq, b: tCacheOpReq): seq[tCacheOpReq] {
  var s: seq[tCacheOpReq];
  s += (0, a);
  s += (1, b);
  return s;
}

// ============================================================================
// Drivers (phase-based & multi-fiber for true interleaving across eCacheStep!)
// ============================================================================
event eCacheFiberDone;

machine CacheOpActor {
  var parent: machine;
  start state Send {
    entry (p: (cache: CacheLifecycle, parent: machine, opId: int, req: tCacheOpReq)) {
      parent = p.parent;
      send p.cache, eCacheOp, (reply = this, opId = p.opId, req = p.req);
    }
    on eCacheOpDone do (res: (opId: int, ok: bool)) {
      send parent, eCacheOpDone, res;
    }
  }
}

machine CacheDriver {
  var cache: CacheLifecycle;
  var script: seq[seq[tCacheOpReq]];
  var phaseIdx: int;
  var pendingOps: int;
  var nextOpId: int;

  fun LaunchPhase() {
    var batch: seq[tCacheOpReq];
    var i: int;
    if (phaseIdx >= sizeof(script)) {
      return;
    }
    batch = script[phaseIdx];
    phaseIdx = phaseIdx + 1;
    pendingOps = sizeof(batch);
    i = 0;
    while (i < sizeof(batch)) {
      nextOpId = nextOpId + 1;
      // Use separate CacheOpActor per op so P can interleave ops between eCacheStep stages!
      new CacheOpActor((cache = cache, parent = this, opId = nextOpId, req = batch[i]));
      i = i + 1;
    }
  }

  start state Run {
    entry (p: (cfg: tCacheCfg, script: seq[seq[tCacheOpReq]])) {
      script = p.script;
      phaseIdx = 0;
      pendingOps = 0;
      nextOpId = 0;
      cache = new CacheLifecycle(p.cfg);
      LaunchPhase();
    }

    on eCacheOpDone do (res: (opId: int, ok: bool)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        LaunchPhase();
      }
    }
  }
}

machine CacheSeqFiber {
  var cache: CacheLifecycle;
  var parent: machine;
  var ops: seq[tCacheOpReq];
  var idx: int;
  var baseOpId: int;

  fun SendNext() {
    if (idx >= sizeof(ops)) {
      send parent, eCacheFiberDone;
      return;
    }
    send cache, eCacheOp, (reply = this, opId = baseOpId + idx, req = ops[idx]);
    idx = idx + 1;
  }

  start state Run {
    entry (p: (cache: CacheLifecycle, parent: machine, ops: seq[tCacheOpReq], baseOpId: int)) {
      cache = p.cache;
      parent = p.parent;
      ops = p.ops;
      idx = 0;
      baseOpId = p.baseOpId;
      SendNext();
    }

    on eCacheOpDone do (res: (opId: int, ok: bool)) {
      SendNext();
    }
  }
}

machine CacheFiberDriver {
  var cache: CacheLifecycle;
  var setup: seq[tCacheOpReq];
  var fibers: seq[seq[tCacheOpReq]];
  var post: seq[tCacheOpReq];
  var stage: int; // 0=setup, 1=fibers, 2=post, 3=done
  var idx: int;
  var pendingFibers: int;

  fun StepSetup() {
    if (idx >= sizeof(setup)) {
      stage = 1;
      LaunchFibers();
      return;
    }
    send cache, eCacheOp, (reply = this, opId = 100 + idx, req = setup[idx]);
    idx = idx + 1;
  }

  fun LaunchFibers() {
    var i: int;
    pendingFibers = sizeof(fibers);
    if (pendingFibers == 0) {
      stage = 2;
      idx = 0;
      StepPost();
      return;
    }
    i = 0;
    while (i < sizeof(fibers)) {
      new CacheSeqFiber((cache = cache, parent = this, ops = fibers[i], baseOpId = 1000 + i * 100));
      i = i + 1;
    }
  }

  fun StepPost() {
    if (idx >= sizeof(post)) {
      stage = 3;
      return;
    }
    send cache, eCacheOp, (reply = this, opId = 9000 + idx, req = post[idx]);
    idx = idx + 1;
  }

  start state Run {
    entry (p: (cfg: tCacheCfg, setup: seq[tCacheOpReq], fibers: seq[seq[tCacheOpReq]], post: seq[tCacheOpReq])) {
      setup = p.setup;
      fibers = p.fibers;
      post = p.post;
      stage = 0;
      idx = 0;
      pendingFibers = 0;
      cache = new CacheLifecycle(p.cfg);
      StepSetup();
    }

    on eCacheOpDone do (res: (opId: int, ok: bool)) {
      if (stage == 0) { StepSetup(); }
      else if (stage == 2) { StepPost(); }
    }

    on eCacheFiberDone do {
      pendingFibers = pendingFibers - 1;
      if (pendingFibers == 0) {
        stage = 2;
        idx = 0;
        StepPost();
      }
    }
  }
}

// ============================================================================
// Scenario C1 (#84577): TRIM_DIRTY batch with data split sets t.force_rewrite_conflict=true,
// Cache::prepare_record invalidates old OMapLeafNode (cache.cc:1779), while
// OMapLeafNode::prepare_commit (omap_btree_node_impl.h:348) checks is_rewrite_transaction()
// and SKIPS take_parent_from_prior() -> concurrent OMapInnerNode::list() hits
// Cache::get_extent_viewable_by_trans: Assertion 'extent->is_valid()' failed (cache.h:622)!
// ============================================================================
fun ScriptCacheOmapInvalid(): seq[seq[tCacheOpReq]] {
  var sc: seq[seq[tCacheOpReq]];
  sc += (sizeof(sc), COne(COpMutate(0, 15, false)));   // make OMapLeafNode (laddr 0) DIRTY
  sc += (sizeof(sc), COne(COpHoldReadRef(0)));         // concurrent tx holds read_set ref to C_old across co_await
  sc += (sizeof(sc), COne(COpTrimDirty(0, true)));     // TRIM_DIRTY(force_rewrite_conflict=true) invalidates C_old; C_old stays CS_INVALID (refCount=1)
  sc += (sizeof(sc), COne(COpOmapList()));             // OMapInnerNode::list() -> Cache::get_extent_viewable_by_trans: Assertion 'extent->is_valid()' failed (#84577)!
  sc += (sizeof(sc), COne(COpDropReadRef()));
  return sc;
}

machine TestCacheOmapInvalidMain {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixForceRewriteConflictHooks = false;
      new CacheDriver((cfg = c, script = ScriptCacheOmapInvalid()));
    }
  }
}

machine TestCacheOmapInvalidFix {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixForceRewriteConflictHooks = true;
      new CacheDriver((cfg = c, script = ScriptCacheOmapInvalid()));
    }
  }
}

// ============================================================================
// Scenario C2 (#84539): Non-debug UAF/SIGSEGV counterpart of #84577!
// TRIM_DIRTY with force_rewrite_conflict=true completes and drops last ref to C_old ->
// ~OMapLeafNode() (omap_btree_node_impl.h:390-397) skips unlink because !is_stable() ->
// C_old is FREED while OMapInnerNode::children[0] STILL dangles to it ->
// subsequent OMapInnerNode::list() (e.g. replica scrub) dereferences freed C_old -> SIGSEGV!
// ============================================================================
fun ScriptCacheOmapUaf(): seq[seq[tCacheOpReq]] {
  var sc: seq[seq[tCacheOpReq]];
  sc += (sizeof(sc), COne(COpMutate(0, 19, false))); // OMapLeafNode DIRTY
  sc += (sizeof(sc), COne(COpTrimDirty(0, true)));   // finishes & frees C_old leaving dangling OMapInnerNode::children[0]
  sc += (sizeof(sc), COne(COpOmapList()));           // scrub OMapInnerNode::list -> SIGSEGV UAF!
  return sc;
}

machine TestCacheOmapUafMain {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixForceRewriteConflictHooks = false;
      new CacheDriver((cfg = c, script = ScriptCacheOmapUaf()));
    }
  }
}

machine TestCacheOmapUafFix {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixForceRewriteConflictHooks = true;
      new CacheDriver((cfg = c, script = ScriptCacheOmapUaf()));
    }
  }
}

// ============================================================================
// Scenario C3 (#82533 Path 1): Cache::replay_delta (cache.cc:2639-2701) +
// TransactionManager::mount -> init_cached_extent (tm.cc:151) links dirty LogNode
// into LBALeafNode without calling laddr_index_insert() -> subsequent remove()
// hits Cache::laddr_index_erase: Assertion 'lref.laddr_index_hook.is_linked()' failed!
// ============================================================================
fun ScriptCacheLaddrReplay(): seq[seq[tCacheOpReq]] {
  var sc: seq[seq[tCacheOpReq]];
  sc += (sizeof(sc), COne(COpMutate(1, 25, false))); // dirty LogNode at laddr 1
  sc += (sizeof(sc), COne(COpReplayMount()));        // mount replays dirty LogNode without laddr_index_insert!
  sc += (sizeof(sc), COne(COpRemove(1)));            // TransactionManager::remove -> laddr_index_erase assert!
  return sc;
}

machine TestCacheLaddrReplayMain {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixLaddrIndexAllPaths = false;
      new CacheDriver((cfg = c, script = ScriptCacheLaddrReplay()));
    }
  }
}

machine TestCacheLaddrReplayFix {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixLaddrIndexAllPaths = true;
      new CacheDriver((cfg = c, script = ScriptCacheLaddrReplay()));
    }
  }
}

// ============================================================================
// Scenario C4 (#82533 Path 2): Cache::prepare_record existing_block_list (cache.cc:1998)
// installs relocated LogNode (from move_region / rename) without laddr_index_insert() ->
// subsequent remove() hits Cache::laddr_index_erase: Assertion 'lref.laddr_index_hook.is_linked()' failed!
// ============================================================================
fun ScriptCacheLaddrReloc(): seq[seq[tCacheOpReq]] {
  var sc: seq[seq[tCacheOpReq]];
  sc += (sizeof(sc), COne(COpRemove(2)));                // free laddr 2 slot
  sc += (sizeof(sc), COne(COpRelocateLog(false, 20)));   // move_region LogNode 1->2 (EXIST_CLEAN, skips laddr_index_insert!)
  sc += (sizeof(sc), COne(COpRemove(2)));                // remove(2) -> laddr_index_erase assert!
  return sc;
}

machine TestCacheLaddrRelocMain {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixLaddrIndexAllPaths = false;
      new CacheDriver((cfg = c, script = ScriptCacheLaddrReloc()));
    }
  }
}

machine TestCacheLaddrRelocFix {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixLaddrIndexAllPaths = true;
      new CacheDriver((cfg = c, script = ScriptCacheLaddrReloc()));
    }
  }
}

// ============================================================================
// Scenario C5 (BRAND-NEW BUG #2): LogNode::maybe_get_delta_buffer() (log_node.h:829)
// checks is_mutation_pending() instead of has_mutation() (missing EXIST_MUTATION_PENDING)!
// Relocating clean LogNode (move_region -> EXIST_CLEAN) and mutating it in the same tx/batch
// leaves delta_buffer empty -> LogNode::prepare_commit() hits ceph_assert(!delta_buffer.empty())
// at log_node.h:1041 (and assert(delta_length) at cache.cc:1630)!
// ============================================================================
fun ScriptCacheLogExistMut(): seq[seq[tCacheOpReq]] {
  var sc: seq[seq[tCacheOpReq]];
  sc += (sizeof(sc), COne(COpRemove(2)));               // free laddr 2 slot
  sc += (sizeof(sc), COne(COpRelocateLog(true, 99)));   // move_region 1->2 + same-tx mutate -> EXIST_MUTATION_PENDING!
  sc += (sizeof(sc), COne(COpRead(2)));
  return sc;
}

machine TestCacheLogExistMutMain {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixLogNodeExistMutationDelta = false;
      new CacheDriver((cfg = c, script = ScriptCacheLogExistMut()));
    }
  }
}

machine TestCacheLogExistMutFix {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixLogNodeExistMutationDelta = true;
      new CacheDriver((cfg = c, script = ScriptCacheLogExistMut()));
    }
  }
}

// ============================================================================
// Scenario C6 (BRAND-NEW BUG #3): Concurrent PROMOTE (run_promote) vs CLEANER_COLD
// (do_background_cycle) on cold extent laddr 3! Both use should_use_no_conflict_publish=true
// without conflicting:
// - CLEANER_COLD first -> LBALeafNode::merge_content_to (lba_btree_node.h:351) skips PROMOTE's
//   mutable child entry -> PROMOTE commits freed shadow_paddr (btree_lba_manager.cc:423)!
// - PROMOTE first -> commit_shadow_promote adds shadow to CLEANER_COLD's retired_set ->
//   CLEANER_COLD frees shadow without E.reset_shadow() (cache.cc:1767,2238, logical_child_node.h:53)!
// ============================================================================
fun ScriptCachePromoteClean(): seq[seq[tCacheOpReq]] {
  var sc: seq[seq[tCacheOpReq]];
  sc += (sizeof(sc), CTwo(COpPromote(3, false), COpCleanerCold(3, false)));
  sc += (sizeof(sc), COne(COpRead(3)));
  return sc;
}

machine TestCachePromoteCleanMain {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixPromoteCleanerRace = false;
      new CacheDriver((cfg = c, script = ScriptCachePromoteClean()));
    }
  }
}

machine TestCachePromoteCleanFix {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixPromoteCleanerRace = true;
      new CacheDriver((cfg = c, script = ScriptCachePromoteClean()));
    }
  }
}

// ============================================================================
// Scenario C7 (BRAND-NEW BUG #4): Concurrent DEMOTE + CLEANER_MAIN (same seastar::when_all
// in ExtentPlacementManager::do_background_cycle at extent_placement_manager.cc:1149-1200!)
// on a promoted hot extent with cold shadow!
// rewrite_logical_extent (tm.cc:1042) retires prior E WITHOUT retiring E->get_shadow(), so
// when DEMOTE commits first, ExtentCommitter::commit_shadow_demote (cached_extent.cc:648)
// hits assert(removed)!
// ============================================================================
fun ScriptCacheDemoteClean(): seq[seq[tCacheOpReq]] {
  var sc: seq[seq[tCacheOpReq]];
  sc += (sizeof(sc), COne(COpPromote(3, false)));                            // promote cold laddr 3 -> hot + shadow
  sc += (sizeof(sc), CTwo(COpDemote(3), COpCleanerMain(3, false)));          // concurrent DEMOTE + CLEANER_MAIN!
  sc += (sizeof(sc), COne(COpRead(3)));
  return sc;
}

machine TestCacheDemoteCleanMain {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixDemoteCleanerShadowRace = false;
      new CacheDriver((cfg = c, script = ScriptCacheDemoteClean()));
    }
  }
}

machine TestCacheDemoteCleanFix {
  start state Init {
    entry {
      var c: tCacheCfg;
      c = CacheCfgAllFixed();
      c.fixDemoteCleanerShadowRace = true;
      new CacheDriver((cfg = c, script = ScriptCacheDemoteClean()));
    }
  }
}

// ============================================================================
// Unscripted choose(...) P Chaos over CacheLifecycle (all 12 COP_* operations!)
// ============================================================================
machine CacheChaosDriver {
  var cache: CacheLifecycle;
  var cfg: tCacheCfg;
  var phasesLeft: int;
  var pendingOps: int;
  var nextOpId: int;
  var nextVal: int;
  var finalStage: int; // 0=chaos, 1=replay_mount, 2=verify_reads, 3=done

  fun SpawnOp(r: tCacheOpReq) {
    nextOpId = nextOpId + 1;
    pendingOps = pendingOps + 1;
    new CacheOpActor((cache = cache, parent = this, opId = nextOpId, req = r));
  }

  fun LaunchBatch() {
    var batchSize: int;
    var i: int;
    var k: int;
    var laddr: int;
    var usedMount: bool;

    batchSize = 1 + choose(3); // 1..3 concurrent operations per phase
    usedMount = false;
    i = 0;
    while (i < batchSize) {
      nextVal = nextVal + 5;
      laddr = choose(4);
      k = choose(12);

      if (k == 0) {
        SpawnOp(COpOmapList());
      } else if (k == 1) {
        SpawnOp(COpRead(laddr));
      } else if (k == 2) {
        SpawnOp(COpMutate(laddr, nextVal, $));
      } else if (k == 3) {
        // Keep laddr 0 alive most of the time so OMap/trim keep exercising
        if (laddr == 0 && $) {
          SpawnOp(COpOmapList());
        } else {
          SpawnOp(COpRemove(laddr));
        }
      } else if (k == 4) {
        SpawnOp(COpRelocateLog($, nextVal));
      } else if (k == 5) {
        SpawnOp(COpTrimDirty(laddr, $));
      } else if (k == 6) {
        SpawnOp(COpCleanerMain(laddr, $));
      } else if (k == 7) {
        SpawnOp(COpCleanerCold(3, $));
      } else if (k == 8) {
        SpawnOp(COpPromote(3, $));
      } else if (k == 9) {
        SpawnOp(COpDemote(3));
      } else if (k == 10) {
        SpawnOp(COpEvict(laddr));
      } else {
        if (!usedMount && i == 0 && batchSize == 1) {
          usedMount = true;
          SpawnOp(COpReplayMount());
        } else {
          SpawnOp(COpRead(laddr));
        }
      }
      i = i + 1;
    }
  }

  fun Advance() {
    if (finalStage == 1) {
      finalStage = 2;
      SpawnOp(COpOmapList());
      SpawnOp(COpRead(1));
      SpawnOp(COpRead(2));
      SpawnOp(COpRead(3));
      return;
    }
    if (finalStage == 2) {
      finalStage = 3;
      return;
    }
    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      LaunchBatch();
    } else {
      finalStage = 1;
      SpawnOp(COpReplayMount());
    }
  }

  start state Run {
    entry (p: (cfg: tCacheCfg, numPhases: int)) {
      cfg = p.cfg;
      phasesLeft = p.numPhases;
      pendingOps = 0;
      nextOpId = 0;
      nextVal = 100;
      finalStage = 0;
      cache = new CacheLifecycle(cfg);
      Advance();
    }

    on eCacheOpDone do (res: (opId: int, ok: bool)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        Advance();
      }
    }
  }
}

machine TestCacheChaosLifecycle {
  start state Init {
    entry {
      var c: tCacheCfg;
      var numPhases: int;
      c = CacheCfgAllFixed();
      numPhases = 7 + choose(4); // 7..10 chaos phases + final replay_mount & read verification
      new CacheChaosDriver((cfg = c, numPhases = numPhases));
    }
  }
}
