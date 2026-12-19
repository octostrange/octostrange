// Faithful Crimson SeaStore Cache + LinkedTree + laddr_index + ExtentCommitter lifecycle model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/crimson/os/seastore/cache.{h,cc}
// @ceph-anchor src/crimson/os/seastore/cached_extent.{h,cc}
// @ceph-anchor src/crimson/os/seastore/transaction.h
// @ceph-anchor src/crimson/os/seastore/transaction_manager.{h,cc}
// @ceph-anchor src/crimson/os/seastore/linked_tree_node.h
// @ceph-anchor src/crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.{h,cc}
// @ceph-anchor src/crimson/os/seastore/omap_manager/log/log_node.h
// @ceph-anchor src/crimson/os/seastore/extent_pinboard.cc
// @ceph-anchor src/crimson/os/seastore/extent_placement_manager.cc

enum tCacheExtKind {
  CK_OMAP_LEAF,    // OMapLeafNode: child of OMapInnerNode + LBALeafNode, NOT laddr_indexed
  CK_LOG_NODE,     // LogNode: is_laddr_indexed = true, supports move_region -> EXIST_CLEAN -> EXIST_MUTATION_PENDING
  CK_ONODE_BLOCK,  // ONODE_BLOCK_STAGED: is_laddr_indexed = true
  CK_DATA_BLOCK    // ObjectDataBlock: hot/cold tiering (PROMOTE/CLEANER_COLD), can split on rewrite
}

enum tCacheExtState {
  CS_INITIAL_PENDING,
  CS_MUTATION_PENDING,
  CS_CLEAN,
  CS_DIRTY,
  CS_EXIST_CLEAN,
  CS_EXIST_MUTATION_PENDING,
  CS_INVALID,
  CS_FREED
}

enum tCacheTxSrc {
  CTX_MUTATE,
  CTX_REMOVE,
  CTX_RELOCATE,      // ObjectDataHandler::rename -> move_region -> relocate_logical_extent
  CTX_TRIM_DIRTY,
  CTX_CLEANER_MAIN,
  CTX_CLEANER_COLD,
  CTX_PROMOTE,
  CTX_DEMOTE
}

enum tCacheTxStage {
  CTS_BUILT,         // Built read/write/retire sets; waiting on OOL IO / lock_mutated_nodes
  CTS_IN_JOURNAL,    // prepare_record() done; journal IO in flight
  CTS_COMMITTED      // complete_commit() done; tx object alive until destruct
}

enum tCacheOpKind {
  COP_OMAP_LIST,          // OMapInnerNode::list -> get_child_node -> Cache::get_extent_viewable_by_trans
  COP_READ_EXTENT,        // TransactionManager::read_extent (laddr_index_lookup -> LBA walk -> laddr_index_insert)
  COP_MUTATE,             // User MUTATE (optionally via get_mutable_extent_by_laddr which skips laddr_index_insert)
  COP_REMOVE,             // TransactionManager::remove(t, laddr) via get_extent_if_linked
  COP_RELOCATE_LOG,       // move_region(laddr 1 -> laddr 2) creating EXIST_CLEAN LogNode (+ optional same-tx mutate!)
  COP_TRIM_DIRTY,         // Background TRIM_DIRTY (optionally with data split setting t.force_rewrite_conflict)
  COP_CLEANER_MAIN,       // SegmentCleaner main tier (cursor_to_extent_by_type + optional force_rewrite_conflict)
  COP_CLEANER_COLD,       // SegmentCleaner cold tier (concurrent with run_promote!)
  COP_PROMOTE,            // ExtentPinboard::run_promote() promoting cold laddr 3 -> hot tier with shadow
  COP_DEMOTE,             // LogicalBucket::demote() demoting hot laddr 3 -> cold tier
  COP_EVICT,              // ExtentPinboard LRU/2Q evicts a CLEAN extent (destructor runs if refCount == 0)
  COP_REPLAY_MOUNT,       // Restart / mount: Cache::replay_delta() + lba_manager->init_cached_extent()
  COP_HOLD_READ_REF,      // Concurrent Transaction holds CachedExtentRef in read_set across co_await
  COP_DROP_READ_REF       // Concurrent Transaction drops its read_set CachedExtentRef
}

type tCacheCfg = (
  // #84577 + #84539: omap_btree_node_impl.h:84,118,348,382 + fixed_kv_node.h:189,252,686,695 +
  // logical_child_node.h:64 + root_block.cc:15,38 check is_rewrite_transaction(t.get_src())
  // instead of should_use_no_conflict_publish(t, get_type())!
  fixForceRewriteConflictHooks: bool,

  // #82533: cache.h:872,891 + cache.cc:1970-2006,2639-2701 + transaction_manager.h:750-771,1915-1955
  // Missing laddr_index_insert on replay_delta, cursor_to_extent_by_type, existing_block_list, get_mutable_extent_by_laddr
  fixLaddrIndexAllPaths: bool,

  // NEW Bug #2: omap_manager/log/log_node.h:829,1040-1041 + cache.cc:1630
  // LogNode::maybe_get_delta_buffer() checks is_mutation_pending() instead of has_mutation()
  // (missing EXIST_MUTATION_PENDING!) -> ceph_assert(!delta_buffer.empty())
  fixLogNodeExistMutationDelta: bool,

  // NEW Bug #3: extent_placement_manager.cc:1182,1219 + lba_btree_node.h:351 + cache.cc:1767,2238 + cached_extent.cc:672
  // Concurrent PROMOTE vs CLEANER_COLD both use no_conflict_publish without conflicting ->
  // (3a) LBALeafNode commits freed shadow_paddr (btree_lba_manager.cc:423) or
  // (3b) CLEANER_COLD frees shadow without E.reset_shadow() (logical_child_node.h:53 / double-free)!
  fixPromoteCleanerRace: bool,

  // NEW Bug #4: extent_placement_manager.cc:1149-1200 + transaction_manager.cc:1042 + cached_extent.cc:633-652
  // Concurrent CLEANER_MAIN + DEMOTE (same when_all!) on a promoted extent with shadow:
  // rewrite_logical_extent() retires prior E WITHOUT retiring E->get_shadow(), so when DEMOTE
  // commits first, ExtentCommitter::commit_shadow_demote() hits assert(removed) at cached_extent.cc:648!
  fixDemoteCleanerShadowRace: bool
);

type tCacheOpReq = (
  kind: tCacheOpKind,
  laddr: int,
  val: int,
  forceSplit: bool,       // simulates data extent split in rewrite batch -> t.force_rewrite_conflict = true
  sameTxMutate: bool,     // for COP_RELOCATE_LOG: mutate relocated EXIST_CLEAN LogNode in same tx
  viaMutableByLaddr: bool // for COP_MUTATE: use TransactionManager::get_mutable_extent_by_laddr (skips laddr_index_insert)
);

type tExtObj = (
  objId: int,
  kind: tCacheExtKind,
  laddr: int,
  paddr: int,
  isCold: bool,
  extState: tCacheExtState,
  isRewrite: bool,
  priorObjId: int,
  ioWait: bool,
  ioWaitStableView: bool,
  fullyLoaded: bool,
  hasCommitter: bool,
  refCount: int,
  inExtentsIndex: bool,
  inDirtyList: bool,
  inPinboard: bool,
  laddrIndexLinked: bool,
  hasOmapParentTracker: bool,
  omapParentPos: int,
  hasLbaParentTracker: bool,
  isShadow: bool,
  shadowObjId: int,
  deltaRecorded: bool,
  version: int,
  dataVal: int,
  ownerTxId: int
);

type tCacheTx = (
  txId: int,
  opId: int,
  reply: machine,
  req: tCacheOpReq,
  txSrc: tCacheTxSrc,
  stage: tCacheTxStage,
  conflicted: bool,
  forceRewriteConflict: bool,
  holdsLbaLock: bool,
  targetLaddr: int,
  targetObjId: int,       // stable extent being read/mutated/rewritten/retired
  newObjId: int,          // fresh/mutated/exist_clean replacement extent
  shadowObjId: int,       // shadow extent created by PROMOTE (or relocated by DEMOTE)
  lbaShadowPaddr: int,    // shadow_paddr recorded in tx's LBALeafNode delta (btree_lba_manager.cc:375)
  retiredShadowObjId: int,// shadow extent explicitly added to tx.retired_set (e.g., by PROMOTE/DEMOTE/REMOVE, NOT CLEANER_MAIN!)
  extraRetireShadow: int, // shadow added to retired_set by concurrent commit_shadow_promote (cached_extent.cc:672)
  oldLaddr: int,          // for COP_RELOCATE_LOG
  oldObjId: int           // retired source extent for COP_RELOCATE_LOG
);

event eCacheOp: (reply: machine, opId: int, req: tCacheOpReq);
event eCacheOpDone: (opId: int, ok: bool);
event eCacheStep;

fun IsLaddrIndexedKind(k: tCacheExtKind): bool {
  // @ceph-anchor src/crimson/os/seastore/cache.h:793-802
  return k == CK_LOG_NODE || k == CK_ONODE_BLOCK;
}

fun IsRewriteTxSrc(s: tCacheTxSrc): bool {
  // @ceph-anchor src/crimson/os/seastore/seastore_types.h:2787-2793
  return s == CTX_TRIM_DIRTY || s == CTX_CLEANER_MAIN || s == CTX_CLEANER_COLD ||
         s == CTX_PROMOTE || s == CTX_DEMOTE;
}

fun ShouldUseNoConflictPublish(txSrc: tCacheTxSrc, forceRewriteConflict: bool): bool {
  // @ceph-anchor src/crimson/os/seastore/transaction.h:1116-1127
  return (!forceRewriteConflict) && IsRewriteTxSrc(txSrc);
}

fun IsStableState(st: tCacheExtState): bool {
  return st == CS_CLEAN || st == CS_DIRTY;
}

fun IsValidState(st: tCacheExtState): bool {
  return st != CS_INVALID && st != CS_FREED;
}

machine CacheLifecycle {
  var cfg: tCacheCfg;
  var nextObjId: int;
  var nextTxId: int;
  var nextHotPaddr: int;
  var nextColdPaddr: int;

  // Heap of CachedExtent objects (keeps ST_FREED tombstones to detect UAF/SIGSEGV!)
  var objs: map[int, tExtObj];
  // Cache::extents_index (paddr -> objId)
  var extentsIndex: map[int, int];
  // Cache::laddr_index (laddr -> objId, intrusive auto_unlink)
  var laddrIndex: map[int, int];
  // Allocator live map (paddr -> allocated/live)
  var paddrLive: map[int, bool];
  // Raw non-owning child pointers (linked_tree_node.h:1045)
  var omapChildren: seq[int]; // pos 0 -> OMapLeafNode for laddr 0
  var lbaChildren: seq[int];  // laddr 0..3 -> LogicalChildNode

  // Live LBA tree mapping presence (updated atomically in prepare_record on LBALeafNode replace)
  var lbaPresent: seq[bool];
  // Disk-level ground truth per laddr (0..3)
  var diskPresent: seq[bool];
  var diskKind: seq[tCacheExtKind];
  var diskPaddr: seq[int];
  var diskIsCold: seq[bool];
  var diskVal: seq[int];
  var diskShadowPaddr: seq[int];
  // Dirty journal deltas awaiting replay on mount (paddr -> latest dirty val)
  var journalDirtyPresent: seq[bool];
  var journalDirtyPaddr: seq[int];
  var journalDirtyVal: seq[int];

  // Active transactions & LBA leaf commit_lock (transaction_manager.cc:807)
  var txns: map[int, tCacheTx];
  var lbaLockOwner: int; // -1 if unlocked, else txId holding unique_lock
  var heldReadRefOid: int; // CachedExtentRef held in a suspended concurrent Transaction::read_set (-1 if none)

  // Each background loop in ExtentPlacementManager runs at most 1 tx of its own src at a time,
  // while DIFFERENT background loops (CLEANER_MAIN, CLEANER_COLD, DEMOTE, PROMOTE) run in parallel!
  // @ceph-anchor src/crimson/os/seastore/extent_placement_manager.cc:1149-1222
  fun HasActiveBgSrc(s: tCacheTxSrc): bool {
    var ks: seq[int];
    var i: int;
    ks = keys(txns);
    i = 0;
    while (i < sizeof(ks)) {
      if (txns[ks[i]].txSrc == s) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  fun AllocPaddr(isColdTier: bool): int {
    var p: int;
    if (isColdTier) {
      nextColdPaddr = nextColdPaddr + 1;
      p = nextColdPaddr;
    } else {
      nextHotPaddr = nextHotPaddr + 1;
      p = nextHotPaddr;
    }
    paddrLive[p] = true;
    return p;
  }

  fun AddRef(oid: int) {
    var o: tExtObj;
    if (oid < 0 || !(oid in objs)) { return; }
    o = objs[oid];
    o.refCount = o.refCount + 1;
    objs[oid] = o;
  }

  // @ceph-anchor src/crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h:390-397 (~OMapLeafNode)
  // @ceph-anchor src/crimson/os/seastore/cached_extent.h:1578 (~LogicalCachedExtent auto_unlink)
  fun ReleaseRef(oid: int) {
    var o: tExtObj;
    var shId: int;
    if (oid < 0 || !(oid in objs)) { return; }
    o = objs[oid];
    if (o.extState == CS_FREED) { return; }
    o.refCount = o.refCount - 1;
    if (o.refCount > 0) {
      objs[oid] = o;
      return;
    }
    // refCount == 0: C++ destructor runs!
    // 1. ~OMapLeafNode(): ONLY clears parent->children[pos] if is_stable() && hasParentTracker!
    if (o.kind == CK_OMAP_LEAF && IsStableState(o.extState) && o.hasOmapParentTracker) {
      if (o.omapParentPos >= 0 && o.omapParentPos < sizeof(omapChildren) &&
          omapChildren[o.omapParentPos] == oid) {
        omapChildren[o.omapParentPos] = -1;
      }
    }
    // 2. ~LogicalChildNode(): ONLY clears LBALeafNode->children[laddr] if is_stable() && hasLbaParentTracker!
    if (IsStableState(o.extState) && o.hasLbaParentTracker && !o.isShadow) {
      if (o.laddr >= 0 && o.laddr < sizeof(lbaChildren) &&
          lbaChildren[o.laddr] == oid) {
        lbaChildren[o.laddr] = -1;
      }
    }
    // 3. ~LogicalCachedExtent(): laddr_index_hook is auto_unlink
    if (o.laddrIndexLinked) {
      if ((o.laddr in laddrIndex) && laddrIndex[o.laddr] == oid) {
        laddrIndex -= (o.laddr);
      }
      o.laddrIndexLinked = false;
    }
    // 4. ~CachedExtent(): unlink from extents_index
    if (o.inExtentsIndex) {
      if ((o.paddr in extentsIndex) && extentsIndex[o.paddr] == oid) {
        extentsIndex -= (o.paddr);
      }
      o.inExtentsIndex = false;
    }
    shId = o.shadowObjId;
    o.shadowObjId = -1;
    o.extState = CS_FREED;
    objs[oid] = o;
    if (shId >= 0) {
      ReleaseRef(shId);
    }
  }

  // @ceph-anchor src/crimson/os/seastore/cache.h:844-860 (laddr_index_insert)
  fun LaddrIndexInsert(oid: int) {
    var o: tExtObj;
    if (oid < 0 || !(oid in objs)) { return; }
    o = objs[oid];
    if (!IsLaddrIndexedKind(o.kind) || o.isShadow || !IsValidState(o.extState) || !IsStableState(o.extState)) {
      return;
    }
    if (o.laddrIndexLinked) {
      return;
    }
    if (o.laddr in laddrIndex) {
      announce eCacheAbort, "Cache::laddr_index_insert: duplicate occupant at laddr (replace/erase was skipped)";
      return;
    }
    laddrIndex[o.laddr] = oid;
    o.laddrIndexLinked = true;
    objs[oid] = o;
  }

  // @ceph-anchor src/crimson/os/seastore/cache.h:866-879 (laddr_index_replace)
  fun LaddrIndexReplace(nextId: int, prevId: int) {
    var prev: tExtObj;
    var next: tExtObj;
    prev = objs[prevId];
    next = objs[nextId];
    if (!IsLaddrIndexedKind(prev.kind) || prev.isShadow) {
      return;
    }
    if (!prev.laddrIndexLinked) {
      announce eCacheAbort, "Cache::laddr_index_replace: Assertion 'lprev.laddr_index_hook.is_linked()' failed (#82533)";
      return;
    }
    if ((prev.laddr in laddrIndex) && laddrIndex[prev.laddr] == prevId) {
      laddrIndex -= (prev.laddr);
    }
    prev.laddrIndexLinked = false;
    objs[prevId] = prev;
    laddrIndex[next.laddr] = nextId;
    next.laddrIndexLinked = true;
    objs[nextId] = next;
  }

  // @ceph-anchor src/crimson/os/seastore/cache.h:886-894 (laddr_index_erase)
  fun LaddrIndexErase(oid: int) {
    var o: tExtObj;
    o = objs[oid];
    if (!IsLaddrIndexedKind(o.kind) || o.isShadow) {
      return;
    }
    if (!o.laddrIndexLinked) {
      announce eCacheAbort, "Cache::laddr_index_erase: Assertion 'lref.laddr_index_hook.is_linked()' failed (#82533)";
      return;
    }
    if ((o.laddr in laddrIndex) && laddrIndex[o.laddr] == oid) {
      laddrIndex -= (o.laddr);
    }
    o.laddrIndexLinked = false;
    objs[oid] = o;
  }

  // Cache::add_extent() only populates extents_index while booting == true (cache.cc:902)
  fun AddToExtentsIndex(oid: int) {
    var o: tExtObj;
    o = objs[oid];
    if (o.inExtentsIndex) { return; }
    extentsIndex[o.paddr] = oid;
    o.inExtentsIndex = true;
    objs[oid] = o;
  }

  fun RemoveFromCacheContainers(oid: int) {
    var o: tExtObj;
    var decRef: int;
    o = objs[oid];
    decRef = 0;
    if (o.inDirtyList) {
      o.inDirtyList = false;
      decRef = decRef + 1;
    }
    if (o.inPinboard) {
      o.inPinboard = false;
      decRef = decRef + 1;
    }
    if (o.inExtentsIndex) {
      if ((o.paddr in extentsIndex) && extentsIndex[o.paddr] == oid) {
        extentsIndex -= (o.paddr);
      }
      o.inExtentsIndex = false;
    }
    objs[oid] = o;
    while (decRef > 0) {
      ReleaseRef(oid);
      decRef = decRef - 1;
    }
  }

  // @ceph-anchor src/crimson/os/seastore/cache.cc:1131-1163 (invalidate_extent)
  // @ceph-anchor src/crimson/os/seastore/cached_extent.cc:202-208 (set_invalid)
  // @ceph-anchor src/crimson/os/seastore/linked_tree_node.h:1115-1117 (ChildNode::on_invalidated)
  fun InvalidateExtent(oid: int, byTxId: int) {
    var o: tExtObj;
    var ks: seq[int];
    var i: int;
    var k: int;
    var tx: tCacheTx;

    o = objs[oid];
    // Mark all conflicting concurrent transactions whose readSet contains oid
    ks = keys(txns);
    i = 0;
    while (i < sizeof(ks)) {
      k = ks[i];
      if (k != byTxId) {
        tx = txns[k];
        if (!tx.conflicted && tx.stage == CTS_BUILT &&
            (tx.targetObjId == oid || tx.oldObjId == oid)) {
          tx.conflicted = true;
          txns[k] = tx;
        }
      }
      i = i + 1;
    }

    o = objs[oid];
    o.extState = CS_INVALID;
    // ChildNode::on_invalidated() ONLY resets parent_tracker to nullptr!
    // It does NOT clear parent->children[pos] (that was supposed to be overwritten by take_parent_from_prior())!
    o.hasOmapParentTracker = false;
    o.hasLbaParentTracker = false;
    objs[oid] = o;
  }

  // @ceph-anchor src/crimson/os/seastore/cache.cc:1051-1061 (commit_retire_extent)
  fun CommitRetireExtent(oid: int, byTxId: int) {
    RemoveFromCacheContainers(oid);
    LaddrIndexErase(oid);
    InvalidateExtent(oid, byTxId);
  }

  // @ceph-anchor src/crimson/os/seastore/cache.cc:1099-1129 (commit_replace_extent)
  fun CommitReplaceExtent(nextId: int, prevId: int, byTxId: int) {
    var prev: tExtObj;
    var next: tExtObj;
    RemoveFromCacheContainers(prevId);
    next = objs[nextId];
    next.inDirtyList = true;
    objs[nextId] = next;
    AddRef(nextId);
    AddToExtentsIndex(nextId);
    LaddrIndexReplace(nextId, prevId);
    InvalidateExtent(prevId, byTxId);
  }

  // @ceph-anchor src/crimson/os/seastore/cache.h:617-715 (Cache::get_extent_viewable_by_trans)
  fun CheckGetExtentViewableByTrans(oid: int, callerTxId: int, siteName: string): bool {
    var o: tExtObj;
    if (oid < 0 || !(oid in objs)) {
      announce eCacheAbort, format("Cache::get_extent_viewable_by_trans ({0}): null/missing extent pointer", siteName);
      return false;
    }
    o = objs[oid];
    if (o.extState == CS_FREED) {
      announce eCacheAbort, format("Cache::get_extent_viewable_by_trans ({0}): SIGSEGV dereferencing freed child extent (#84539)", siteName);
      return false;
    }
    if (!IsValidState(o.extState)) {
      announce eCacheAbort, format("Cache::get_extent_viewable_by_trans ({0}): Assertion 'extent->is_valid()' failed (#84577)", siteName);
      return false;
    }
    if (!IsStableState(o.extState)) {
      // @ceph-anchor src/crimson/os/seastore/cache.h:683
      if (o.ioWait && o.extState != CS_EXIST_CLEAN) {
        announce eCacheAbort, format("Cache::get_extent_viewable_by_trans ({0}): Assertion '!extent->is_pending_io()' failed (#74017)", siteName);
        return false;
      }
      if (o.ownerTxId != callerTxId) {
        announce eCacheAbort, format("Cache::get_extent_viewable_by_trans ({0}): foreign pending extent exposed to another transaction", siteName);
        return false;
      }
    }
    return true;
  }

  fun NewStableExtent(
    kind: tCacheExtKind,
    laddr: int,
    paddr: int,
    isCold: bool,
    val: int,
    dirty: bool,
    linkLba: bool,
    linkOmap: bool,
    linkLaddrIdx: bool
  ): int {
    var oid: int;
    var st: tCacheExtState;
    var o: tExtObj;
    nextObjId = nextObjId + 1;
    oid = nextObjId;
    if (dirty) { st = CS_DIRTY; } else { st = CS_CLEAN; }
    o = (
      objId = oid,
      kind = kind,
      laddr = laddr,
      paddr = paddr,
      isCold = isCold,
      extState = st,
      isRewrite = false,
      priorObjId = -1,
      ioWait = false,
      ioWaitStableView = false,
      fullyLoaded = true,
      hasCommitter = false,
      refCount = 1, // held by dirty list or pinboard
      inExtentsIndex = false,
      inDirtyList = dirty,
      inPinboard = !dirty,
      laddrIndexLinked = false,
      hasOmapParentTracker = linkOmap,
      omapParentPos = 0,
      hasLbaParentTracker = linkLba,
      isShadow = false,
      shadowObjId = -1,
      deltaRecorded = false,
      version = 0,
      dataVal = val,
      ownerTxId = -1
    );
    if (dirty) { o.version = 1; }
    objs[oid] = o;
    AddToExtentsIndex(oid);
    if (linkLba) {
      lbaChildren[laddr] = oid;
    }
    if (linkOmap && kind == CK_OMAP_LEAF) {
      omapChildren[0] = oid;
    }
    if (linkLaddrIdx) {
      LaddrIndexInsert(oid);
    }
    return oid;
  }

  // Load a cold extent via TransactionManager::read_extent (links LBA + OMap + laddr_index)
  fun LoadViaReadExtent(laddr: int): int {
    var oid: int;
    if (!lbaPresent[laddr]) { return -1; }
    // 1. laddr_index_lookup (transaction_manager.h:290)
    if (IsLaddrIndexedKind(diskKind[laddr]) && (laddr in laddrIndex)) {
      oid = laddrIndex[laddr];
      if (!CheckGetExtentViewableByTrans(oid, -1, "laddr_index_lookup")) {
        return -1;
      }
      return oid;
    }
    // 2. LBA walk -> get_extent_if_linked (transaction_manager.h:343)
    if (lbaChildren[laddr] >= 0) {
      oid = lbaChildren[laddr];
      if (!CheckGetExtentViewableByTrans(oid, -1, "read_pin")) {
        return -1;
      }
      // TransactionManager::read_extent calls laddr_index_insert (transaction_manager.h:346,380)
      LaddrIndexInsert(oid);
      return oid;
    }
    // 3. Cold load from disk (links LBA child + OMap child if OMAP_LEAF + laddr_index_insert)
    oid = NewStableExtent(
      diskKind[laddr], laddr, diskPaddr[laddr], diskIsCold[laddr],
      diskVal[laddr], false, true, (diskKind[laddr] == CK_OMAP_LEAF), true
    );
    return oid;
  }

  // Load a cold extent via SegmentCleaner cursor_to_extent_by_type (transaction_manager.h:1915-1955)
  // NOTE: Links into LBALeafNode::children[], NEVER calls laddr_index_insert when !cfg.fixLaddrIndexAllPaths!
  fun LoadViaCursorByType(laddr: int): int {
    var oid: int;
    if (!lbaPresent[laddr]) { return -1; }
    if (lbaChildren[laddr] >= 0) {
      oid = lbaChildren[laddr];
      if (!CheckGetExtentViewableByTrans(oid, -1, "read_cursor_by_type")) {
        return -1;
      }
      return oid;
    }
    oid = NewStableExtent(
      diskKind[laddr], laddr, diskPaddr[laddr], diskIsCold[laddr],
      diskVal[laddr], false, true, (diskKind[laddr] == CK_OMAP_LEAF),
      cfg.fixLaddrIndexAllPaths
    );
    return oid;
  }

  fun DestructTx(txId: int) {
    var tx: tCacheTx;
    if (!(txId in txns)) { return; }
    tx = txns[txId];
    if (tx.holdsLbaLock && lbaLockOwner == txId) {
      lbaLockOwner = -1;
      tx.holdsLbaLock = false;
    }
    txns -= (txId);
    // Drop Transaction's CachedExtentRef holdings -> triggers ~OMapLeafNode / ~LogicalChildNode!
    if (tx.targetObjId >= 0) { ReleaseRef(tx.targetObjId); }
    if (tx.newObjId >= 0) { ReleaseRef(tx.newObjId); }
    if (tx.shadowObjId >= 0) { ReleaseRef(tx.shadowObjId); }
    if (tx.retiredShadowObjId >= 0) { ReleaseRef(tx.retiredShadowObjId); }
    if (tx.extraRetireShadow >= 0) { ReleaseRef(tx.extraRetireShadow); }
    if (tx.oldObjId >= 0) { ReleaseRef(tx.oldObjId); }
    send tx.reply, eCacheOpDone, (opId = tx.opId, ok = !tx.conflicted);
  }

  // @ceph-anchor src/crimson/os/seastore/cache.cc:1575-2028 (Cache::prepare_record)
  fun RunPrepareRecord(txId: int) {
    var tx: tCacheTx;
    var tgt: tExtObj;
    var neo: tExtObj;
    var sh: tExtObj;
    var oldO: tExtObj;
    var useNoConflict: bool;
    var nodeHookSkipsRewrite: bool;

    tx = txns[txId];
    if (tx.conflicted) {
      DestructTx(txId);
      return;
    }

    // Validate read_set (cache.cc:1593-1598)
    if (tx.targetObjId >= 0 && !IsValidState(objs[tx.targetObjId].extState)) {
      announce eCacheAbort, "Cache::prepare_record: invalid extent in transaction read_set (cache.cc:1597)";
      tx.conflicted = true;
      txns[txId] = tx;
      DestructTx(txId);
      return;
    }
    if (tx.oldObjId >= 0 && !IsValidState(objs[tx.oldObjId].extState)) {
      announce eCacheAbort, "Cache::prepare_record: invalid old extent in transaction read_set (cache.cc:1597)";
      tx.conflicted = true;
      txns[txId] = tx;
      DestructTx(txId);
      return;
    }

    // Acquire LBA commit_lock (transaction_manager.cc:788-820)
    if (lbaLockOwner != -1 && lbaLockOwner != txId) {
      return; // wait until lock released
    }
    lbaLockOwner = txId;
    tx.holdsLbaLock = true;
    txns[txId] = tx;

    // -------------------------------------------------------------------------
    // Case 1: User MUTATE (commit_replace_extent)
    // -------------------------------------------------------------------------
    if (tx.txSrc == CTX_MUTATE) {
      tgt = objs[tx.targetObjId];
      neo = objs[tx.newObjId];
      // OMapLeafNode::do_on_replace_prior / LogicalChildNode::on_replace_prior updates parent pointers
      if (neo.kind == CK_OMAP_LEAF && tgt.hasOmapParentTracker) {
        omapChildren[tgt.omapParentPos] = tx.newObjId;
        neo.hasOmapParentTracker = true;
        neo.omapParentPos = tgt.omapParentPos;
      }
      if (tgt.hasLbaParentTracker) {
        lbaChildren[neo.laddr] = tx.newObjId;
        neo.hasLbaParentTracker = true;
      }
      neo.extState = CS_DIRTY;
      neo.ioWait = true;
      neo.ioWaitStableView = false;
      objs[tx.newObjId] = neo;
      CommitReplaceExtent(tx.newObjId, tx.targetObjId, txId);
      tx.stage = CTS_IN_JOURNAL;
      txns[txId] = tx;
      send this, eCacheStep;
      return;
    }

    // -------------------------------------------------------------------------
    // Case 2: User REMOVE (commit_retire_extent)
    // -------------------------------------------------------------------------
    if (tx.txSrc == CTX_REMOVE) {
      tgt = objs[tx.targetObjId];
      if (tgt.kind == CK_OMAP_LEAF && tgt.hasOmapParentTracker) {
        omapChildren[tgt.omapParentPos] = -1;
      }
      if (tgt.hasLbaParentTracker) {
        lbaChildren[tgt.laddr] = -1;
      }
      // LBALeafNode mapping removal is published atomically in prepare_record (cache.cc:1745)
      lbaPresent[tgt.laddr] = false;
      CommitRetireExtent(tx.targetObjId, txId);
      tx.stage = CTS_IN_JOURNAL;
      txns[txId] = tx;
      send this, eCacheStep;
      return;
    }

    // -------------------------------------------------------------------------
    // Case 3: RELOCATE LogNode (move_region -> existing_block_list + optional EXIST_MUTATION_PENDING)
    // @ceph-anchor src/crimson/os/seastore/cache.cc:1612-1655,1970-2006
    // @ceph-anchor src/crimson/os/seastore/omap_manager/log/log_node.h:829,1040-1041
    // -------------------------------------------------------------------------
    if (tx.txSrc == CTX_RELOCATE) {
      neo = objs[tx.newObjId];
      if (neo.extState == CS_EXIST_MUTATION_PENDING) {
        // LogNode::prepare_commit() checks ceph_assert(!delta_buffer.empty()) (log_node.h:1041)
        // and Cache::prepare_record() checks assert(delta_length) (cache.cc:1630)!
        if (!neo.deltaRecorded) {
          announce eCacheAbort, "LogNode::prepare_commit: ceph_assert(!delta_buffer.empty()) failed on EXIST_MUTATION_PENDING (log_node.h:829,1041)";
          tx.conflicted = true;
          txns[txId] = tx;
          DestructTx(txId);
          return;
        }
        neo.extState = CS_DIRTY;
        neo.ioWait = true;
        neo.ioWaitStableView = false;
        neo.inDirtyList = true;
        objs[tx.newObjId] = neo;
        AddRef(tx.newObjId);
      } else {
        // EXIST_CLEAN -> CLEAN (cache.cc:1976-1983)
        neo.extState = CS_CLEAN;
        neo.ownerTxId = -1;
        neo.inPinboard = true;
        objs[tx.newObjId] = neo;
        AddRef(tx.newObjId);
      }
      // Retire old source laddr extent first (cache.cc:1779)
      if (tx.oldObjId >= 0) {
        oldO = objs[tx.oldObjId];
        if (oldO.hasLbaParentTracker && lbaChildren[oldO.laddr] == tx.oldObjId) {
          lbaChildren[oldO.laddr] = -1;
        }
        lbaPresent[oldO.laddr] = false;
        CommitRetireExtent(tx.oldObjId, txId);
      }
      // Cache::prepare_record() existing_block_list (cache.cc:1998):
      // Calls add_extent(i) and links LBALeafNode child — MISSING laddr_index_insert() when !fixLaddrIndexAllPaths!
      AddToExtentsIndex(tx.newObjId);
      neo = objs[tx.newObjId];
      neo.hasLbaParentTracker = true;
      objs[tx.newObjId] = neo;
      lbaChildren[neo.laddr] = tx.newObjId;
      lbaPresent[neo.laddr] = true;
      diskKind[neo.laddr] = neo.kind;
      if (!neo.ioWait) {
        // EXIST_CLEAN -> CLEAN (cache.cc:1976-1982) has no io_wait and is immediately readable!
        diskVal[neo.laddr] = neo.dataVal;
      }
      if (cfg.fixLaddrIndexAllPaths) {
        LaddrIndexInsert(tx.newObjId);
      }
      tx.stage = CTS_IN_JOURNAL;
      txns[txId] = tx;
      send this, eCacheStep;
      return;
    }

    // -------------------------------------------------------------------------
    // Case 4: Background REWRITE (TRIM_DIRTY / CLEANER_MAIN / CLEANER_COLD / PROMOTE / DEMOTE)
    // @ceph-anchor src/crimson/os/seastore/cache.cc:1717-1940
    // @ceph-anchor src/crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h:84,348
    // -------------------------------------------------------------------------
    useNoConflict = ShouldUseNoConflictPublish(tx.txSrc, tx.forceRewriteConflict);
    // CRITICAL UPSTREAM BUG (#84577 / #84539):
    // OMapLeafNode::prepare_commit() (omap_btree_node_impl.h:348) checks
    //   `if (is_rewrite_transaction(t.get_src())) return;`
    // instead of `should_use_no_conflict_publish(t, get_type())`!
    if (cfg.fixForceRewriteConflictHooks) {
      nodeHookSkipsRewrite = useNoConflict;
    } else {
      nodeHookSkipsRewrite = IsRewriteTxSrc(tx.txSrc);
    }

    tgt = objs[tx.targetObjId];
    neo = objs[tx.newObjId];

    // Step 4a: fresh_block->prepare_commit(t) (cache.cc:1722)
    if (!nodeHookSkipsRewrite) {
      // Properly calls take_parent_from_prior() -> updates OMapInnerNode::children[] & LBALeafNode::children[]!
      if (neo.kind == CK_OMAP_LEAF && tgt.hasOmapParentTracker) {
        omapChildren[tgt.omapParentPos] = tx.newObjId;
        neo.hasOmapParentTracker = true;
        neo.omapParentPos = tgt.omapParentPos;
      }
      if (tgt.hasLbaParentTracker) {
        lbaChildren[neo.laddr] = tx.newObjId;
        neo.hasLbaParentTracker = true;
      }
      objs[tx.newObjId] = neo;
    }

    // Step 4b: retired_set handling (cache.cc:1760-1780)
    if (useNoConflict) {
      // Keep prior valid; only remove from dirty list if dirty
      if (tgt.inDirtyList) {
        tgt.inDirtyList = false;
        tgt.version = 0;
        objs[tx.targetObjId] = tgt;
        ReleaseRef(tx.targetObjId);
      }
      // NOTE (NEW Bug #3): If concurrent PROMOTE added extraRetireShadow to this CLEANER_COLD's
      // retired_set (cached_extent.cc:672), cache.cc:1767 skips commit_retire_extent for it
      // because useNoConflict == true! So extraRetireShadow stays in extentsIndex even though
      // complete_commit() frees its paddr!
    } else {
      // t.force_rewrite_conflict == true -> falls back to classic commit_retire_extent(t, prior)!
      // Calls laddr_index_erase(prior) (#82533 if unindexed!) AND invalidate_extent(t, *prior) (#84577/#84539!)
      CommitRetireExtent(tx.targetObjId, txId);
    }

    // Step 4c: ool_block_list / fresh_block_list setup (cache.cc:1926-1938)
    neo = objs[tx.newObjId];
    tgt = objs[tx.targetObjId];
    if (useNoConflict) {
      if (tgt.hasCommitter) {
        announce eCacheAbort, "Cache::prepare_record: assert(!prior->committer) failed under concurrent rewrite (cache.cc:1929)";
        tx.conflicted = true;
        txns[txId] = tx;
        DestructTx(txId);
        return;
      }
      if (tgt.ioWait) {
        announce eCacheAbort, "CachedExtent::set_io_wait: ceph_assert(!io_wait) failed on prior (cached_extent.h:992)";
        tx.conflicted = true;
        txns[txId] = tx;
        DestructTx(txId);
        return;
      }
      neo.hasCommitter = true;
      tgt.hasCommitter = true;
      tgt.ioWait = true;
      tgt.ioWaitStableView = true;
      tgt.extState = CS_CLEAN;
      objs[tx.targetObjId] = tgt;
    }
    neo.ioWait = true;
    neo.ioWaitStableView = useNoConflict;
    neo.extState = CS_CLEAN;
    objs[tx.newObjId] = neo;

    // Step 4d: PROMOTE shadow extent in existing_block_list (cache.cc:1970-2005)
    // and LBALeafNode shadow_paddr check (lba_btree_node.h:351, btree_lba_manager.cc:375,423)
    if (tx.txSrc == CTX_PROMOTE && tx.shadowObjId >= 0) {
      sh = objs[tx.shadowObjId];
      sh.extState = CS_CLEAN;
      sh.ownerTxId = -1;
      sh.inPinboard = true;
      objs[tx.shadowObjId] = sh;
      AddRef(tx.shadowObjId);
      // Check NEW Bug #3a: did concurrent CLEANER_COLD already free tx.lbaShadowPaddr
      // while LBALeafNode::merge_content_to (lba_btree_node.h:351) skipped updating PROMOTE's LBA delta?!
      if (!(tx.lbaShadowPaddr in paddrLive) || !paddrLive[tx.lbaShadowPaddr] || tx.lbaShadowPaddr != sh.paddr) {
        announce eCacheAbort, "PROMOTE vs CLEANER_COLD race: LBALeafNode committed freed/stale shadow_paddr (lba_btree_node.h:351, btree_lba_manager.cc:375,423)";
        tx.conflicted = true;
        txns[txId] = tx;
        DestructTx(txId);
        return;
      }
      AddToExtentsIndex(tx.shadowObjId);
    }

    tx.stage = CTS_IN_JOURNAL;
    txns[txId] = tx;
    send this, eCacheStep;
  }

  // @ceph-anchor src/crimson/os/seastore/cache.cc:2223-2447 (Cache::complete_commit)
  fun RunCompleteCommit(txId: int) {
    var tx: tCacheTx;
    var tgt: tExtObj;
    var neo: tExtObj;
    var sh: tExtObj;
    var oldO: tExtObj;
    var useNoConflict: bool;
    var ks: seq[int];
    var i: int;
    var k: int;
    var other: tCacheTx;

    tx = txns[txId];
    if (tx.conflicted) {
      DestructTx(txId);
      return;
    }

    if (tx.txSrc == CTX_MUTATE) {
      neo = objs[tx.newObjId];
      neo.ioWait = false;
      neo.ownerTxId = -1;
      objs[tx.newObjId] = neo;
      diskVal[neo.laddr] = neo.dataVal;
      journalDirtyPresent[neo.laddr] = true;
      journalDirtyPaddr[neo.laddr] = neo.paddr;
      journalDirtyVal[neo.laddr] = neo.dataVal;
    } else if (tx.txSrc == CTX_REMOVE) {
      tgt = objs[tx.targetObjId];
      paddrLive[tgt.paddr] = false;
      if (tx.retiredShadowObjId >= 0) {
        paddrLive[objs[tx.retiredShadowObjId].paddr] = false;
      }
      diskPresent[tgt.laddr] = false;
      lbaPresent[tgt.laddr] = false;
      diskPaddr[tgt.laddr] = -1;
      diskShadowPaddr[tgt.laddr] = -1;
      journalDirtyPresent[tgt.laddr] = false;
    } else if (tx.txSrc == CTX_RELOCATE) {
      neo = objs[tx.newObjId];
      neo.ioWait = false;
      neo.ownerTxId = -1;
      objs[tx.newObjId] = neo;
      diskPresent[tx.oldLaddr] = false;
      diskPaddr[tx.oldLaddr] = -1;
      journalDirtyPresent[tx.oldLaddr] = false;
      diskPresent[neo.laddr] = true;
      diskKind[neo.laddr] = neo.kind;
      diskPaddr[neo.laddr] = neo.paddr;
      diskIsCold[neo.laddr] = neo.isCold;
      diskVal[neo.laddr] = neo.dataVal;
      if (neo.extState == CS_DIRTY) {
        journalDirtyPresent[neo.laddr] = true;
        journalDirtyPaddr[neo.laddr] = neo.paddr;
        journalDirtyVal[neo.laddr] = neo.dataVal;
      } else {
        journalDirtyPresent[neo.laddr] = false;
      }
    } else {
      // Rewrite transactions: TRIM_DIRTY / CLEANER_MAIN / CLEANER_COLD / PROMOTE / DEMOTE
      useNoConflict = ShouldUseNoConflictPublish(tx.txSrc, tx.forceRewriteConflict);
      tgt = objs[tx.targetObjId];
      neo = objs[tx.newObjId];

      // Mark retired extent paddr free (cache.cc:2238)
      paddrLive[tgt.paddr] = false;
      if (tx.extraRetireShadow >= 0) {
        sh = objs[tx.extraRetireShadow];
        paddrLive[sh.paddr] = false;
        // NEW Bug #3b: PROMOTE added sh to CLEANER_COLD's retired_set (cached_extent.cc:672),
        // cache.cc:1767 skipped commit_retire_extent because useNoConflict == true,
        // cache.cc:2238 freed sh.paddr, and CLEANER_COLD never calls prior.reset_shadow()!
        // Result: prior stays with dangling tgt.shadowObjId == sh pointing to freed paddr
        // (next PROMOTE hits assert(!shadow) at logical_child_node.h:53, next retire double-frees)!
        if (tgt.shadowObjId == tx.extraRetireShadow) {
          announce eCacheAbort, "PROMOTE vs CLEANER_COLD race: CLEANER_COLD freed shadow without prior.reset_shadow() (cache.cc:1767,2238, logical_child_node.h:53)";
          tx.conflicted = true;
          txns[txId] = tx;
          DestructTx(txId);
          return;
        }
      }

      if (useNoConflict) {
        // Publish new paddr/state into prior in place (cache.cc:2263-2289)
        if (tgt.inExtentsIndex && (tgt.paddr in extentsIndex) && extentsIndex[tgt.paddr] == tx.targetObjId) {
          extentsIndex -= (tgt.paddr);
          tgt.inExtentsIndex = false;
        }
        // CachedExtent::commit_and_share_paddr() (cached_extent.cc:537-556) updates
        // prior.paddr AND any concurrent tx's pending shadow EXIST_CLEAN paddr in write_set
        // (transaction.h:421-458), EXCEPT LBALeafNode::merge_content_to (lba_btree_node.h:351)
        // skips mutable child entries so PROMOTE's tx.lbaShadowPaddr stays stale!
        ks = keys(txns);
        i = 0;
        while (i < sizeof(ks)) {
          k = ks[i];
          if (k != txId) {
            other = txns[k];
            if (!other.conflicted && other.stage == CTS_BUILT &&
                other.txSrc == CTX_PROMOTE && other.shadowObjId >= 0 &&
                objs[other.shadowObjId].paddr == tgt.paddr) {
              sh = objs[other.shadowObjId];
              sh.paddr = neo.paddr;
              objs[other.shadowObjId] = sh;
            }
          }
          i = i + 1;
        }

        tgt.paddr = neo.paddr;
        tgt.isCold = neo.isCold;
        tgt.extState = CS_CLEAN;
        tgt.version = 0;
        tgt.ioWait = false;
        tgt.hasCommitter = false;
        if (!tgt.inPinboard) {
          tgt.inPinboard = true;
          objs[tx.targetObjId] = tgt;
          AddRef(tx.targetObjId);
        } else {
          objs[tx.targetObjId] = tgt;
        }
        AddToExtentsIndex(tx.targetObjId);

        if (tx.txSrc == CTX_PROMOTE && tx.shadowObjId >= 0) {
          // @ceph-anchor cached_extent.cc:654-675 (commit_shadow_promote)
          tgt = objs[tx.targetObjId];
          if (tgt.shadowObjId >= 0) {
            announce eCacheAbort, "LogicalChildNode::set_shadow: assert(!shadow) failed (logical_child_node.h:53)";
            tx.conflicted = true;
            txns[txId] = tx;
            DestructTx(txId);
            return;
          }
          tgt.shadowObjId = tx.shadowObjId;
          objs[tx.targetObjId] = tgt;
          AddRef(tx.shadowObjId);
          // Re-mark shadow cold paddr used (existing_block_list, cache.cc:2396)
          paddrLive[objs[tx.shadowObjId].paddr] = true;
          diskShadowPaddr[tgt.laddr] = tx.lbaShadowPaddr;
          // Add shadow to any concurrent tx retiring prior (cached_extent.cc:665-673)!
          ks = keys(txns);
          i = 0;
          while (i < sizeof(ks)) {
            k = ks[i];
            if (k != txId) {
              other = txns[k];
              if (!other.conflicted && other.stage == CTS_BUILT && other.targetObjId == tx.targetObjId) {
                if (cfg.fixPromoteCleanerRace && IsRewriteTxSrc(other.txSrc)) {
                  other.conflicted = true;
                  txns[k] = other;
                } else {
                  other.extraRetireShadow = tx.shadowObjId;
                  AddRef(tx.shadowObjId);
                  txns[k] = other;
                }
              }
            }
            i = i + 1;
          }
        } else if (tx.txSrc == CTX_DEMOTE) {
          // @ceph-anchor cache.cc:2409-2412 + cached_extent.cc:633-652 (commit_shadow_demote)
          tgt = objs[tx.targetObjId];
          if (tgt.shadowObjId >= 0) {
            // Re-mark existing cold shadow paddr live (cache.cc:2396)
            paddrLive[objs[tgt.shadowObjId].paddr] = true;
            // commit_shadow_demote iterates prior.retired_transactions and asserts removed!
            ks = keys(txns);
            i = 0;
            while (i < sizeof(ks)) {
              k = ks[i];
              if (k != txId) {
                other = txns[k];
                if (!other.conflicted && other.stage == CTS_BUILT && other.targetObjId == tx.targetObjId &&
                    (other.txSrc == CTX_REMOVE || IsRewriteTxSrc(other.txSrc))) {
                  if (other.retiredShadowObjId == tgt.shadowObjId) {
                    ReleaseRef(other.retiredShadowObjId);
                    other.retiredShadowObjId = -1;
                    txns[k] = other;
                  } else if (other.extraRetireShadow == tgt.shadowObjId) {
                    ReleaseRef(other.extraRetireShadow);
                    other.extraRetireShadow = -1;
                    txns[k] = other;
                  } else if (!cfg.fixDemoteCleanerShadowRace) {
                    // NEW Bug #4: CLEANER_MAIN (rewrite_logical_extent at tm.cc:1042) retired prior
                    // WITHOUT retiring prior->get_shadow() -> assert(removed) at cached_extent.cc:648!
                    announce eCacheAbort, "ExtentCommitter::commit_shadow_demote: assert(removed) failed against concurrent CLEANER_MAIN (cached_extent.cc:648, transaction_manager.cc:1042)";
                    tx.conflicted = true;
                    txns[txId] = tx;
                    DestructTx(txId);
                    return;
                  } else {
                    other.conflicted = true;
                    txns[k] = other;
                  }
                }
              }
              i = i + 1;
            }
            ReleaseRef(tgt.shadowObjId);
            tgt.shadowObjId = -1;
            objs[tx.targetObjId] = tgt;
          } else if (cfg.fixPromoteCleanerRace) {
            ks = keys(txns);
            i = 0;
            while (i < sizeof(ks)) {
              k = ks[i];
              if (k != txId) {
                other = txns[k];
                if (!other.conflicted && other.stage == CTS_BUILT &&
                    other.targetObjId == tx.targetObjId && IsRewriteTxSrc(other.txSrc)) {
                  other.conflicted = true;
                  txns[k] = other;
                }
              }
              i = i + 1;
            }
          }
          diskShadowPaddr[tgt.laddr] = -1;
        } else if (cfg.fixPromoteCleanerRace) {
          // Fix: invalidate concurrent conflicting rewrite (e.g., PROMOTE) on the same extent!
          ks = keys(txns);
          i = 0;
          while (i < sizeof(ks)) {
            k = ks[i];
            if (k != txId) {
              other = txns[k];
              if (!other.conflicted && other.stage == CTS_BUILT &&
                  other.targetObjId == tx.targetObjId && IsRewriteTxSrc(other.txSrc)) {
                other.conflicted = true;
                txns[k] = other;
              }
            }
            i = i + 1;
          }
        }

        // Invalidate the temporary rewritten fresh extent (cache.cc:2434-2436)
        neo = objs[tx.newObjId];
        neo.ioWait = false;
        neo.hasCommitter = false;
        neo.extState = CS_INVALID;
        objs[tx.newObjId] = neo;
      } else {
        // Classic replace path (force_rewrite_conflict == true): install neo as fresh extent!
        neo = objs[tx.newObjId];
        neo.ioWait = false;
        neo.ownerTxId = -1;
        neo.extState = CS_CLEAN;
        neo.inPinboard = true;
        objs[tx.newObjId] = neo;
        AddRef(tx.newObjId);
        AddToExtentsIndex(tx.newObjId);
        // cache.cc:2297-2300: fresh indexed extents are inserted into laddr_index
        if (IsLaddrIndexedKind(neo.kind)) {
          LaddrIndexInsert(tx.newObjId);
        }
      }

      diskPaddr[neo.laddr] = neo.paddr;
      diskIsCold[neo.laddr] = neo.isCold;
      diskVal[neo.laddr] = neo.dataVal;
      journalDirtyPresent[neo.laddr] = false;
    }

    // Release LBA commit_lock (transaction_manager.cc:914)
    if (tx.holdsLbaLock && lbaLockOwner == txId) {
      lbaLockOwner = -1;
      tx.holdsLbaLock = false;
    }
    tx.stage = CTS_COMMITTED;
    txns[txId] = tx;
    send this, eCacheStep;
  }

  start state Ready {
    entry (c: tCacheCfg) {
      var i: int;
      var p: int;
      var oid: int;
      cfg = c;
      nextObjId = 0;
      nextTxId = 0;
      nextHotPaddr = 100;
      nextColdPaddr = 500;
      objs = default(map[int, tExtObj]);
      extentsIndex = default(map[int, int]);
      laddrIndex = default(map[int, int]);
      paddrLive = default(map[int, bool]);
      txns = default(map[int, tCacheTx]);
      lbaLockOwner = -1;
      heldReadRefOid = -1;

      omapChildren = default(seq[int]);
      omapChildren += (0, -1);

      lbaChildren = default(seq[int]);
      lbaPresent = default(seq[bool]);
      diskPresent = default(seq[bool]);
      diskKind = default(seq[tCacheExtKind]);
      diskPaddr = default(seq[int]);
      diskIsCold = default(seq[bool]);
      diskVal = default(seq[int]);
      diskShadowPaddr = default(seq[int]);
      journalDirtyPresent = default(seq[bool]);
      journalDirtyPaddr = default(seq[int]);
      journalDirtyVal = default(seq[int]);

      i = 0;
      while (i < 4) {
        lbaChildren += (i, -1);
        lbaPresent += (i, false);
        diskPresent += (i, false);
        diskKind += (i, CK_DATA_BLOCK);
        diskPaddr += (i, -1);
        diskIsCold += (i, false);
        diskVal += (i, 0);
        diskShadowPaddr += (i, -1);
        journalDirtyPresent += (i, false);
        journalDirtyPaddr += (i, -1);
        journalDirtyVal += (i, 0);
        i = i + 1;
      }

      // Seed initial 4 extents on disk + in cache:
      // laddr 0: OMAP_LEAF (hot, linked under OMapInnerNode root & LBALeafNode)
      p = AllocPaddr(false);
      lbaPresent[0] = true; diskPresent[0] = true; diskKind[0] = CK_OMAP_LEAF; diskPaddr[0] = p; diskIsCold[0] = false; diskVal[0] = 10;
      oid = NewStableExtent(CK_OMAP_LEAF, 0, p, false, 10, false, true, true, false);

      // laddr 1: LOG_NODE (hot, laddr_indexed)
      p = AllocPaddr(false);
      lbaPresent[1] = true; diskPresent[1] = true; diskKind[1] = CK_LOG_NODE; diskPaddr[1] = p; diskIsCold[1] = false; diskVal[1] = 20;
      oid = NewStableExtent(CK_LOG_NODE, 1, p, false, 20, false, true, false, true);

      // laddr 2: ONODE_BLOCK_STAGED (hot, laddr_indexed)
      p = AllocPaddr(false);
      lbaPresent[2] = true; diskPresent[2] = true; diskKind[2] = CK_ONODE_BLOCK; diskPaddr[2] = p; diskIsCold[2] = false; diskVal[2] = 30;
      oid = NewStableExtent(CK_ONODE_BLOCK, 2, p, false, 30, false, true, false, true);

      // laddr 3: OBJECT_DATA_BLOCK (cold tier, eligible for PROMOTE & CLEANER_COLD!)
      p = AllocPaddr(true);
      lbaPresent[3] = true; diskPresent[3] = true; diskKind[3] = CK_DATA_BLOCK; diskPaddr[3] = p; diskIsCold[3] = true; diskVal[3] = 40;
      oid = NewStableExtent(CK_DATA_BLOCK, 3, p, true, 40, false, true, false, false);
    }

    on eCacheOp do (op: (reply: machine, opId: int, req: tCacheOpReq)) {
      var oid: int;
      var newId: int;
      var shId: int;
      var p: int;
      var txId: int;
      var o: tExtObj;
      var neo: tExtObj;
      var sh: tExtObj;
      var tx: tCacheTx;
      var ks: seq[int];
      var i: int;

      // -----------------------------------------------------------------------
      // COP_OMAP_LIST: OMapInnerNode::list -> get_child_node -> ParentNode::get_child<OMapLeafNode>
      // -> Cache::get_extent_viewable_by_trans (#84577 & #84539)
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_OMAP_LIST) {
        if (!lbaPresent[0]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        oid = omapChildren[0];
        if (oid >= 0) {
          if (!CheckGetExtentViewableByTrans(oid, -1, "OMapInnerNode::list")) {
            send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
            return;
          }
          if (!objs[oid].ioWait) {
            announce eCacheReadCheck, (laddr = 0, expVal = diskVal[0], gotVal = objs[oid].dataVal);
          }
        } else {
          // Cold load OMapLeafNode and link into OMapInnerNode::children[0]
          oid = LoadViaReadExtent(0);
          if (oid >= 0) {
            o = objs[oid];
            o.hasOmapParentTracker = true;
            o.omapParentPos = 0;
            objs[oid] = o;
            omapChildren[0] = oid;
            if (!o.ioWait) {
              announce eCacheReadCheck, (laddr = 0, expVal = diskVal[0], gotVal = o.dataVal);
            }
          }
        }
        send op.reply, eCacheOpDone, (opId = op.opId, ok = true);
        return;
      }

      // -----------------------------------------------------------------------
      // COP_READ_EXTENT: TransactionManager::read_extent
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_READ_EXTENT) {
        if (!lbaPresent[op.req.laddr]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        oid = LoadViaReadExtent(op.req.laddr);
        if (oid >= 0 && !objs[oid].ioWait) {
          announce eCacheReadCheck, (laddr = op.req.laddr, expVal = diskVal[op.req.laddr], gotVal = objs[oid].dataVal);
        }
        send op.reply, eCacheOpDone, (opId = op.opId, ok = true);
        return;
      }

      // -----------------------------------------------------------------------
      // COP_EVICT: ExtentPinboard evicts a CLEAN extent (if refCount drops to 0, destructor runs)
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_EVICT) {
        oid = lbaChildren[op.req.laddr];
        if (oid >= 0 && (oid in objs)) {
          o = objs[oid];
          if (o.extState == CS_CLEAN && o.inPinboard && !o.ioWait && !o.hasCommitter) {
            o.inPinboard = false;
            objs[oid] = o;
            ReleaseRef(oid);
          }
        }
        send op.reply, eCacheOpDone, (opId = op.opId, ok = true);
        return;
      }

      // -----------------------------------------------------------------------
      // COP_REPLAY_MOUNT: Restart / mount -> Cache::replay_delta() + init_cached_extent()
      // @ceph-anchor src/crimson/os/seastore/cache.cc:2639-2701
      // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:147-153
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_REPLAY_MOUNT) {
        // Only run mount when no txns active (represents clean/crash restart)
        if (sizeof(txns) > 0) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        // Clear volatile RAM cache structures (extents_index, laddr_index, tree child pointers)
        extentsIndex = default(map[int, int]);
        laddrIndex = default(map[int, int]);
        omapChildren[0] = -1;
        i = 0;
        while (i < 4) {
          lbaChildren[i] = -1;
          lbaPresent[i] = diskPresent[i];
          i = i + 1;
        }
        // Replay dirty extents from journal (cache.cc:2639-2701) + init_cached_extent (tm.cc:151)!
        // Upstream bug (#82533): replay_delta() links into extents_index + dirty + LBALeafNode,
        // NEVER calls laddr_index_insert()!
        i = 0;
        while (i < 4) {
          if (diskPresent[i] && journalDirtyPresent[i]) {
            oid = NewStableExtent(
              diskKind[i], i, journalDirtyPaddr[i], diskIsCold[i],
              journalDirtyVal[i], true, true, (diskKind[i] == CK_OMAP_LEAF),
              cfg.fixLaddrIndexAllPaths
            );
          }
          i = i + 1;
        }
        send op.reply, eCacheOpDone, (opId = op.opId, ok = true);
        return;
      }

      // -----------------------------------------------------------------------
      // COP_MUTATE: User MUTATE (duplicate_for_write -> MUTATION_PENDING -> commit_replace_extent)
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_MUTATE) {
        if (!lbaPresent[op.req.laddr]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (op.req.viaMutableByLaddr) {
          // TransactionManager::get_mutable_extent_by_laddr() calls read_pin() directly
          // WITHOUT laddr_index_insert() when !fixLaddrIndexAllPaths!
          oid = LoadViaCursorByType(op.req.laddr);
        } else {
          oid = LoadViaReadExtent(op.req.laddr);
        }
        if (oid < 0 || !IsStableState(objs[oid].extState) || objs[oid].ioWait) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        o = objs[oid];
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        nextObjId = nextObjId + 1;
        newId = nextObjId;
        neo = o;
        neo.objId = newId;
        neo.extState = CS_MUTATION_PENDING;
        neo.isRewrite = false;
        neo.priorObjId = oid;
        neo.ioWait = false;
        neo.hasCommitter = false;
        neo.refCount = 1; // held by tx
        neo.inExtentsIndex = false;
        neo.inDirtyList = false;
        neo.inPinboard = false;
        neo.laddrIndexLinked = false;
        neo.hasOmapParentTracker = false;
        neo.hasLbaParentTracker = false;
        neo.shadowObjId = -1;
        neo.deltaRecorded = true;
        neo.version = o.version + 1;
        neo.dataVal = op.req.val;
        neo.ownerTxId = txId;
        objs[newId] = neo;
        AddRef(oid); // tx read_set ref

        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = CTX_MUTATE, stage = CTS_BUILT, conflicted = false,
          forceRewriteConflict = false, holdsLbaLock = false,
          targetLaddr = op.req.laddr, targetObjId = oid, newObjId = newId,
          shadowObjId = -1, lbaShadowPaddr = -1, retiredShadowObjId = -1,
          extraRetireShadow = -1, oldLaddr = -1, oldObjId = -1
        );
        txns[txId] = tx;
        send this, eCacheStep;
        return;
      }

      // -----------------------------------------------------------------------
      // COP_REMOVE: TransactionManager::remove(t, laddr) via get_extent_if_linked (#82533!)
      // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:291-393
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_REMOVE) {
        if (!lbaPresent[op.req.laddr]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        oid = lbaChildren[op.req.laddr];
        if (oid >= 0) {
          if (!CheckGetExtentViewableByTrans(oid, -1, "TransactionManager::_remove")) {
            send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
            return;
          }
          if (!IsStableState(objs[oid].extState) || objs[oid].ioWait) {
            send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
            return;
          }
        } else {
          // retire_absent_extent_addr_by_type() (commit 04b6d805d71 inserts into laddr_index!)
          oid = NewStableExtent(
            diskKind[op.req.laddr], op.req.laddr, diskPaddr[op.req.laddr],
            diskIsCold[op.req.laddr], diskVal[op.req.laddr],
            false, true, (diskKind[op.req.laddr] == CK_OMAP_LEAF), true
          );
          o = objs[oid];
          o.fullyLoaded = false;
          objs[oid] = o;
        }
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        AddRef(oid); // tx retired_set + read_set ref
        shId = objs[oid].shadowObjId;
        if (shId >= 0) {
          AddRef(shId); // transaction_manager.cc:358 retires shadow too
        }
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = CTX_REMOVE, stage = CTS_BUILT, conflicted = false,
          forceRewriteConflict = false, holdsLbaLock = false,
          targetLaddr = op.req.laddr, targetObjId = oid, newObjId = -1,
          shadowObjId = -1, lbaShadowPaddr = -1, retiredShadowObjId = shId,
          extraRetireShadow = -1, oldLaddr = -1, oldObjId = -1
        );
        txns[txId] = tx;
        send this, eCacheStep;
        return;
      }

      // -----------------------------------------------------------------------
      // COP_RELOCATE_LOG: ObjectDataHandler::rename -> move_region -> relocate_logical_extent
      // Relocates clean LOG_NODE from laddr 1 -> laddr 2 (creating EXIST_CLEAN LogNode),
      // optionally followed in the SAME tx by mutating it (-> EXIST_MUTATION_PENDING)!
      // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:518-594,1375
      // @ceph-anchor src/crimson/os/seastore/omap_manager/log/log_node.h:829,1040-1041
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_RELOCATE_LOG) {
        if (!lbaPresent[1] || diskKind[1] != CK_LOG_NODE || lbaPresent[2] || diskPresent[2]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        oid = LoadViaReadExtent(1);
        if (oid < 0 || objs[oid].extState != CS_CLEAN || objs[oid].ioWait) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        o = objs[oid];
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        nextObjId = nextObjId + 1;
        newId = nextObjId;
        neo = (
          objId = newId,
          kind = CK_LOG_NODE,
          laddr = 2,
          paddr = o.paddr,
          isCold = o.isCold,
          extState = CS_EXIST_CLEAN,
          isRewrite = false,
          priorObjId = -1,
          ioWait = false,
          ioWaitStableView = false,
          fullyLoaded = true,
          hasCommitter = false,
          refCount = 1, // held by tx existing_block_list
          inExtentsIndex = false,
          inDirtyList = false,
          inPinboard = false,
          laddrIndexLinked = false,
          hasOmapParentTracker = false,
          omapParentPos = 0,
          hasLbaParentTracker = false,
          isShadow = false,
          shadowObjId = -1,
          deltaRecorded = false,
          version = 0,
          dataVal = o.dataVal,
          ownerTxId = txId
        );
        if (op.req.sameTxMutate) {
          // Cache::duplicate_for_write() turns EXIST_CLEAN -> EXIST_MUTATION_PENDING (cache.cc:1520-1524)
          neo.extState = CS_EXIST_MUTATION_PENDING;
          neo.version = 1;
          neo.dataVal = op.req.val;
          // NEW Bug #2: LogNode::maybe_get_delta_buffer() (log_node.h:829) checks
          // `is_mutation_pending()` instead of `has_mutation()` -> returns nullptr on
          // EXIST_MUTATION_PENDING -> delta_buffer stays EMPTY!
          neo.deltaRecorded = cfg.fixLogNodeExistMutationDelta;
        }
        objs[newId] = neo;
        AddRef(oid); // tx retired_set ref for old laddr 1 extent

        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = CTX_RELOCATE, stage = CTS_BUILT, conflicted = false,
          forceRewriteConflict = false, holdsLbaLock = false,
          targetLaddr = 2, targetObjId = -1, newObjId = newId,
          shadowObjId = -1, lbaShadowPaddr = -1, retiredShadowObjId = -1,
          extraRetireShadow = -1, oldLaddr = 1, oldObjId = oid
        );
        txns[txId] = tx;
        send this, eCacheStep;
        return;
      }

      // -----------------------------------------------------------------------
      // COP_TRIM_DIRTY / COP_CLEANER_MAIN / COP_CLEANER_COLD: Background rewrite
      // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:964-1122
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_TRIM_DIRTY ||
          op.req.kind == COP_CLEANER_MAIN ||
          op.req.kind == COP_CLEANER_COLD) {
        if ((op.req.kind == COP_TRIM_DIRTY && HasActiveBgSrc(CTX_TRIM_DIRTY)) ||
            (op.req.kind == COP_CLEANER_MAIN && HasActiveBgSrc(CTX_CLEANER_MAIN)) ||
            (op.req.kind == COP_CLEANER_COLD && HasActiveBgSrc(CTX_CLEANER_COLD))) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (!lbaPresent[op.req.laddr]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (op.req.kind == COP_CLEANER_COLD && !diskIsCold[op.req.laddr]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (op.req.kind == COP_CLEANER_MAIN && diskIsCold[op.req.laddr]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (op.req.kind == COP_TRIM_DIRTY) {
          oid = lbaChildren[op.req.laddr];
          if (oid < 0 || objs[oid].extState != CS_DIRTY || objs[oid].ioWait) {
            send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
            return;
          }
        } else {
          // SegmentCleaner loads via cursor_to_extent_by_type() (skips laddr_index_insert!)
          oid = LoadViaCursorByType(op.req.laddr);
          if (oid < 0 || !IsStableState(objs[oid].extState) || objs[oid].ioWait) {
            send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
            return;
          }
        }
        o = objs[oid];
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        p = AllocPaddr(o.isCold);
        nextObjId = nextObjId + 1;
        newId = nextObjId;
        neo = o;
        neo.objId = newId;
        neo.paddr = p;
        neo.extState = CS_INITIAL_PENDING;
        neo.isRewrite = true;
        neo.priorObjId = oid;
        neo.ioWait = false;
        neo.hasCommitter = false;
        neo.refCount = 1; // held by tx fresh_block_list
        neo.inExtentsIndex = false;
        neo.inDirtyList = false;
        neo.inPinboard = false;
        neo.laddrIndexLinked = false;
        neo.hasOmapParentTracker = false;
        neo.hasLbaParentTracker = false;
        neo.shadowObjId = -1;
        neo.version = 0;
        neo.ownerTxId = txId;
        objs[newId] = neo;
        AddRef(oid); // tx read_set + retired_set ref

        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = CTX_TRIM_DIRTY, stage = CTS_BUILT, conflicted = false,
          forceRewriteConflict = op.req.forceSplit, holdsLbaLock = false,
          targetLaddr = op.req.laddr, targetObjId = oid, newObjId = newId,
          shadowObjId = -1, lbaShadowPaddr = -1, retiredShadowObjId = -1,
          extraRetireShadow = -1, oldLaddr = -1, oldObjId = -1
        );
        if (op.req.kind == COP_CLEANER_MAIN) { tx.txSrc = CTX_CLEANER_MAIN; }
        if (op.req.kind == COP_CLEANER_COLD) { tx.txSrc = CTX_CLEANER_COLD; }
        txns[txId] = tx;
        send this, eCacheStep;
        return;
      }

      // -----------------------------------------------------------------------
      // COP_PROMOTE: run_promote() promotes cold clean extent (laddr 3) -> hot tier + shadow
      // @ceph-anchor src/crimson/os/seastore/extent_pinboard.cc:381-416
      // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:1547-1597
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_PROMOTE) {
        if (HasActiveBgSrc(CTX_PROMOTE) || !lbaPresent[op.req.laddr] || !diskIsCold[op.req.laddr]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        oid = LoadViaCursorByType(op.req.laddr);
        if (oid < 0 || objs[oid].extState != CS_CLEAN || objs[oid].ioWait || !objs[oid].isCold) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        o = objs[oid];
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        p = AllocPaddr(false); // hot tier!
        nextObjId = nextObjId + 1;
        newId = nextObjId;
        neo = o;
        neo.objId = newId;
        neo.paddr = p;
        neo.isCold = false;
        neo.extState = CS_INITIAL_PENDING;
        neo.isRewrite = true;
        neo.priorObjId = oid;
        neo.ioWait = false;
        neo.hasCommitter = false;
        neo.refCount = 1;
        neo.inExtentsIndex = false;
        neo.inDirtyList = false;
        neo.inPinboard = false;
        neo.laddrIndexLinked = false;
        neo.hasOmapParentTracker = false;
        neo.hasLbaParentTracker = false;
        neo.shadowObjId = -1;
        neo.ownerTxId = txId;
        objs[newId] = neo;

        // Allocate cold shadow remapped_cold_extent pointing to o.paddr!
        nextObjId = nextObjId + 1;
        shId = nextObjId;
        sh = o;
        sh.objId = shId;
        sh.extState = CS_EXIST_CLEAN;
        sh.isRewrite = false;
        sh.priorObjId = -1;
        sh.ioWait = false;
        sh.hasCommitter = false;
        sh.refCount = 1;
        sh.inExtentsIndex = false;
        sh.inDirtyList = false;
        sh.inPinboard = false;
        sh.laddrIndexLinked = false;
        sh.hasOmapParentTracker = false;
        sh.hasLbaParentTracker = false;
        sh.isShadow = true;
        sh.shadowObjId = -1;
        sh.ownerTxId = txId;
        objs[shId] = sh;

        AddRef(oid); // tx read_set + retired_set ref
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = CTX_PROMOTE, stage = CTS_BUILT, conflicted = false,
          forceRewriteConflict = op.req.forceSplit, holdsLbaLock = false,
          targetLaddr = op.req.laddr, targetObjId = oid, newObjId = newId,
          shadowObjId = shId, lbaShadowPaddr = o.paddr, retiredShadowObjId = -1,
          extraRetireShadow = -1, oldLaddr = -1, oldObjId = -1
        );
        txns[txId] = tx;
        send this, eCacheStep;
        return;
      }

      // -----------------------------------------------------------------------
      // COP_DEMOTE: LogicalBucket::demote() moves hot clean extent -> cold tier
      // (either relocate_shadow_extent if shadow exists, or rewrite_extents to COLD!)
      // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:629-663,1722-1754
      // -----------------------------------------------------------------------
      if (op.req.kind == COP_DEMOTE) {
        if (HasActiveBgSrc(CTX_DEMOTE) || !lbaPresent[op.req.laddr] || diskIsCold[op.req.laddr]) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        oid = LoadViaCursorByType(op.req.laddr);
        if (oid < 0 || objs[oid].extState != CS_CLEAN || objs[oid].ioWait || objs[oid].isCold) {
          send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
          return;
        }
        o = objs[oid];
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        if (o.shadowObjId >= 0) {
          // relocate_shadow_extent (transaction_manager.cc:636-662): reuse existing cold shadow paddr!
          p = objs[o.shadowObjId].paddr;
          shId = o.shadowObjId;
          AddRef(shId);
        } else {
          p = AllocPaddr(true); // fresh cold tier allocation
          shId = -1;
        }
        nextObjId = nextObjId + 1;
        newId = nextObjId;
        neo = o;
        neo.objId = newId;
        neo.paddr = p;
        neo.isCold = true;
        neo.extState = CS_INITIAL_PENDING;
        neo.isRewrite = true;
        neo.priorObjId = oid;
        neo.ioWait = false;
        neo.hasCommitter = false;
        neo.refCount = 1;
        neo.inExtentsIndex = false;
        neo.inDirtyList = false;
        neo.inPinboard = false;
        neo.laddrIndexLinked = false;
        neo.hasOmapParentTracker = false;
        neo.hasLbaParentTracker = false;
        neo.shadowObjId = -1;
        neo.ownerTxId = txId;
        objs[newId] = neo;
        AddRef(oid);

        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = CTX_DEMOTE, stage = CTS_BUILT, conflicted = false,
          forceRewriteConflict = false, holdsLbaLock = false,
          targetLaddr = op.req.laddr, targetObjId = oid, newObjId = newId,
          shadowObjId = -1, lbaShadowPaddr = -1, retiredShadowObjId = shId,
          extraRetireShadow = -1, oldLaddr = -1, oldObjId = -1
        );
        txns[txId] = tx;
        send this, eCacheStep;
        return;
      }

      if (op.req.kind == COP_HOLD_READ_REF) {
        if (heldReadRefOid >= 0) {
          ReleaseRef(heldReadRefOid);
          heldReadRefOid = -1;
        }
        oid = LoadViaReadExtent(op.req.laddr);
        if (oid >= 0) {
          AddRef(oid);
          heldReadRefOid = oid;
        }
        send op.reply, eCacheOpDone, (opId = op.opId, ok = (oid >= 0));
        return;
      }

      if (op.req.kind == COP_DROP_READ_REF) {
        if (heldReadRefOid >= 0) {
          ReleaseRef(heldReadRefOid);
          heldReadRefOid = -1;
        }
        send op.reply, eCacheOpDone, (opId = op.opId, ok = true);
        return;
      }

      send op.reply, eCacheOpDone, (opId = op.opId, ok = false);
    }

    // Nondeterministically advance ONE active transaction across pipeline stages
    on eCacheStep do {
      var ks: seq[int];
      var runnable: seq[int];
      var i: int;
      var k: int;
      var tx: tCacheTx;
      var pick: int;

      ks = keys(txns);
      if (sizeof(ks) == 0) {
        return;
      }
      runnable = default(seq[int]);
      i = 0;
      while (i < sizeof(ks)) {
        k = ks[i];
        tx = txns[k];
        if (tx.conflicted || tx.stage != CTS_BUILT || lbaLockOwner == -1 || lbaLockOwner == k) {
          runnable += (sizeof(runnable), k);
        }
        i = i + 1;
      }
      if (sizeof(runnable) == 0) {
        return;
      }
      pick = runnable[choose(sizeof(runnable))];
      tx = txns[pick];
      if (tx.conflicted) {
        DestructTx(pick);
      } else if (tx.stage == CTS_BUILT) {
        RunPrepareRecord(pick);
      } else if (tx.stage == CTS_IN_JOURNAL) {
        RunCompleteCommit(pick);
      } else {
        DestructTx(pick);
      }
      if (sizeof(txns) > 0) {
        send this, eCacheStep;
      }
    }
  }
}
