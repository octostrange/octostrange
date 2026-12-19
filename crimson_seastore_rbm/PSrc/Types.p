// Types, configuration flags, and events for Crimson SeaStore RBM + CBJ powerloss model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/crimson/os/seastore/journal/circular_bounded_journal.{h,cc}
// @ceph-anchor src/crimson/os/seastore/journal/circular_journal_space.{h,cc}
// @ceph-anchor src/crimson/os/seastore/journal/record_submitter.{h,cc}
// @ceph-anchor src/crimson/os/seastore/record_scanner.cc
// @ceph-anchor src/crimson/os/seastore/journal.cc
// @ceph-anchor src/crimson/os/seastore/seastore.cc
// @ceph-anchor src/crimson/os/seastore/cache.{h,cc}
// @ceph-anchor src/crimson/os/seastore/cached_extent.{h,cc}
// @ceph-anchor src/crimson/os/seastore/transaction.h
// @ceph-anchor src/crimson/os/seastore/transaction_manager.{h,cc}
// @ceph-anchor src/crimson/os/seastore/extent_placement_manager.{h,cc}
// @ceph-anchor src/crimson/os/seastore/object_data_handler.{h,cc}
// @ceph-anchor src/crimson/os/seastore/linked_tree_node.h
// @ceph-anchor src/crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.{h,cc}
// @ceph-anchor src/crimson/os/seastore/omap_manager/log/log_node.h
// @ceph-anchor src/crimson/os/seastore/btree/fixed_kv_node.h
// @ceph-anchor src/crimson/os/seastore/root_block.cc
// @ceph-anchor src/crimson/os/seastore/random_block_manager/{nvme_io_driver,spdk_nvme_io_driver,nvme_block_device}.cc

// Journal ring has 4 usable record slots (offsets 0..3; sentinel/header modeled separately)
// Physical RBM data pool has 4 extent slots (paddrs 0..3), each extent has 2 blocks (blk0, blk1).
// Logical address space has 2 extents (extId 0..1), each 2 blocks (blk0, blk1).

enum tTxSrc {
  TX_MUTATE,
  TX_TRIM_DIRTY,
  TX_TRIM_ALLOC,
  TX_DELETE
}

enum tRsState {
  RS_IDLE,
  RS_PENDING,
  RS_FULL
}

enum tOpKind {
  OP_CREATE_EXT,        // Allocate fresh OOL extent (extId, v0, v1) and commit
  OP_DELTA_OVERWRITE,   // Delta-based partial overwrite on extId (blk 0 or 1 -> val)
  OP_REMAP_OVERWRITE,   // Remap overwrite (retire old paddr, allocate new paddr, write OOL, commit)
  OP_DELETE_EXT,        // Retire extId (free paddr in complete_commit)
  OP_TRIM_DIRTY,        // Background TRIM_DIRTY (inplace rewrite if deltaOverwriteEnabled, else remap)
  OP_TRIM_ALLOC,        // Background TRIM_ALLOC (advance alloc_tail)
  OP_FLUSH,             // SeaStore::Shard::flush -> TransactionManager::flush -> CBJ::flush
  OP_READ_VERIFY,       // Read extId from disk (simulating cache eviction + cold read)
  OP_POWERLOSS_MOUNT,   // Sudden power loss + cold mount + CircularBoundedJournal::replay()
  OP_UMOUNT,            // SIGTERM clean shutdown: SeaStore::umount -> TM::close -> CBJ::close -> RS::close (#83624)
  OP_REMOUNT,           // Clean mount after clean umount (verifies all committed state survives shutdown)
  OP_CLONERANGE,        // ObjectDataHandler::clone_range(src=val0 -> dst=extId) via get_edge_handle_policy
  OP_WRITE_CLONERANGE   // Same-tx write(dst=extId, blk0=val1) + clone_range(src=val0 -> dst=extId) (initial_pending dst!)
}

type tSeq = (
  seg: int,  // segment_seq (-1 = JOURNAL_SEQ_NULL)
  off: int   // slot offset 0..3
);

type tCbjHeader = (
  dirtyTail: tSeq,
  allocTail: tSeq,
  magic: int,
  crcOk: bool,
  hdrGen: int // monotonic header write generation (for A/B double-buffered fix)
);

// Physical 2-block extent stored on RBM data device
type tDataExtent = (
  blk0: int,
  blk1: int,
  torn0: bool, // sub-block / multi-block powerloss tear on blk0
  torn1: bool  // sub-block / multi-block powerloss tear on blk1
);

// One record group stored in a CBJ journal slot
type tJRecord = (
  present: bool,
  torn: bool,
  magic: int,
  committedTo: tSeq,
  txId: int,
  txSrc: tTxSrc,
  extId: int,
  paddr: int,
  isInplaceType: bool,  // ObjectDataBlock (can_inplace_rewrite) vs metadata extent
  hasDelta: bool,
  deltaBlk: int,        // 0 = blk0 only, 1 = blk1 only, 2 = both
  deltaVal0: int,
  deltaVal1: int,
  pversion: int,
  prevCrc: int,
  finalCrc: int,
  hasCreate: bool,      // creates/maps extId -> paddr (OOL fresh extent)
  hasRetire: bool,      // ALLOC_INFO(CLEAR) for retirePaddr
  retirePaddr: int,
  retireExtId: int,
  hasTailDelta: bool,   // JOURNAL_TAIL delta
  tailDirty: tSeq,
  tailAlloc: tSeq
);

// Configuration toggles: false = upstream Ceph main @ 270313dc217, true = fixed
type tCfg = (
  // Bug 1: circular_bounded_journal.cc:132,136-140 + circular_journal_space.h:240-250
  // Persisting write_header() BEFORE updating in-memory header.dirty_tail & trimmer tails
  fixHeaderUpdateOrder: bool,

  // Bug 2: circular_journal_space.cc:178-237 + circular_bounded_journal.cc:337-342
  // Double-buffered A/B CBJ header + checked read_header() fallback instead of single in-place + *p UB
  fixDoubleBufferedHeader: bool,

  // Bug 3: circular_bounded_journal.cc:289-325 + record_submitter.cc:240-296
  // Drain in-flight journal IOs on roll_segment() (or bound scan at dirty_tail) so replay never
  // wraps around and replays gen-g records twice under io_depth > 1
  fixRollReplayOverlap: bool,

  // Bug 4: circular_bounded_journal.cc:136 + transaction_manager.cc:915 + circular_journal_space.cc:57-58
  // Update CBJ header when MUTATE/DELETE advances trimmer.dirty_tail, not only on is_trim_transaction()
  fixMutateUpdatesCjsTail: bool,

  // Bug 5: circular_bounded_journal.h:89-94
  // Implement CBJ::flush() to flush pending RecordSubmitter batches and await in-flight IOs
  fixCbjFlush: bool,

  // Bug 6: circular_journal_space.h:180-210
  // Account min(dirty_tail, alloc_tail) in get_records_used_size() when tail_include_alloc is true
  fixCjsTracksAllocTail: bool,

  // Bug 7: spdk_nvme_io_driver.cc:45,120-138 + nvme_io_driver.cc:219-240
  // Enforce NVMe FUA / Flush barrier on drives with volatile write cache (SPDK & Kernel PI paths)
  fixNvmeFuaFlush: bool,

  // Bug 8a: cache.cc:1211-1230,1942-1961 + extent_placement_manager.cc:1296-1319
  // Guard pre_inplace_rewrite_list with io_wait / deferred free against conflicted TRIM_DIRTY NVMe races
  fixInplaceConflictGuard: bool,

  // Bug 8b/8c: extent_placement_manager.cc:1350-1385 + object_data_handler.h:285-291 + nvme_block_device.cc:72
  // Merge uses bp (not ex->get_bptr()), never overwrites unjournaled unmodified blocks in-place
  fixInplaceSafeWrites: bool,

  // Bug 9 (discovered via unscripted chaos): circular_bounded_journal.cc:121-132,280-327 +
  // record_submitter.cc:319-349 + seastore_types.h:1008,3112,3157-3159
  // Wait for first post-roll record at (seg, 0) to advance committed_to.segment_seq == seg before
  // submitting (seg, off > 0), preventing is_record_segment_seq_invalid() from rejecting the first
  // live record at min(dirty_tail, alloc_tail) == (seg, off > 0) when cursor.last_committed == NULL!
  fixPostRollCommittedTo: bool,

  // Historical #75598 (0e0aa500 / fix PR #69153 dc2cf00e89):
  // make_transaction_manager() drops secondary SEGMENTED sms and instantiates RBMCleaner
  fixSecondarySegCleaner: bool,

  // Tracker #83624: seastore.cc:863-880,2147 + transaction_manager.cc:221-236 +
  // circular_bounded_journal.cc:60-63 + circular_bounded_journal.h:89-94 + record_submitter.cc:466
  // Drain in-flight user transactions / write_pipeline / CBJ RecordSubmitter before Cache::close() & RecordSubmitter::close()
  fixUmountDrain: bool,

  // NEW Bug (from #71268 audit): object_data_handler.h:478-514 + object_data_handler.cc:261-267,685-711,1073-1086,1289-1355
  // ObjectDataHandler::get_edge_handle_policy() omits op_type_t::OP_CLONERANGE, routing clone_range to
  // DELTA_BASED_PUNCH (delta_based_overwrite > 0) or MERGE_INPLACE (same-tx pending dst, even under default == 0)
  // where data.bl == std::nullopt triggers bl.append_zero() -> silent zero corruption!
  fixCloneRangePolicy: bool,

  // Environment / SeaStore runtime configuration:
  hasVwc: bool,                 // Drive has volatile write cache (SPDK / Kernel PI without O_DSYNC)
  allowHeaderTear: bool,        // Powerloss may tear a single in-place header write
  allowMultiBlockTear: bool,    // Powerloss may tear a multi-block / gap-spanning in-place write
  tailIncludeAlloc: bool,       // Multi-tier mode where alloc_tail lags behind dirty_tail
  hasSecondarySegmented: bool,  // Multi-tier RBM primary + SEGMENTED secondary_devices in make_transaction_manager
  deltaOverwriteEnabled: bool,  // seastore_data_delta_based_overwrite > 0
  batchPendingBeforeFlush: bool,// RecordSubmitter holds record in pending batch until flush/next submit
  ioDepthLimit: int             // seastore_journal_iodepth_limit (default 5 in Ceph; 2 in model)
);

type tOpReq = (
  kind: tOpKind,
  extId: int,
  blk: int,      // 0 = blk0, 1 = blk1, 2 = both
  val0: int,
  val1: int,
  mergeAdjacent: bool // simulate adjacent write merge in RandomBlockOolWriter::do_write (line 1378)
);

// Helper functions for journal_seq_t ordering and extent CRC modeling
fun SeqNull(): tSeq {
  return (seg = -1, off = 0);
}

fun SeqEq(a: tSeq, b: tSeq): bool {
  return a.seg == b.seg && a.off == b.off;
}

fun SeqLt(a: tSeq, b: tSeq): bool {
  if (a.seg < b.seg) { return true; }
  if (a.seg > b.seg) { return false; }
  return a.off < b.off;
}

fun SeqLe(a: tSeq, b: tSeq): bool {
  return SeqLt(a, b) || SeqEq(a, b);
}

fun SeqGt(a: tSeq, b: tSeq): bool {
  return SeqLt(b, a);
}

fun SeqMin(a: tSeq, b: tSeq): tSeq {
  if (SeqLe(a, b)) { return a; }
  return b;
}

fun SeqMax(a: tSeq, b: tSeq): tSeq {
  if (SeqLe(a, b)) { return b; }
  return a;
}

// Deterministic collision-free CRC model over (blk0, blk1, torn0, torn1)
fun CalcExtentCrc(blk0: int, blk1: int, torn0: bool, torn1: bool): int {
  if (torn0 || torn1) {
    return -999; // Torn block never matches any valid CRC
  }
  return blk0 * 1009 + blk1 * 37 + 7;
}

// Events between SeaStore and BlockDevice
event eDevWriteData: (
  reply: machine,
  ioId: int,
  paddr: int,
  writeBlk0: bool,
  writeBlk1: bool,
  val0: int,
  val1: int,
  isInplace: bool,
  touchesUnjournaled: bool, // true if writing unmodified block in-place (gap/merge bug)
  fua: bool
);
event eDevWriteDataDone: (ioId: int, ok: bool);

event eDevWriteJournal: (
  reply: machine,
  ioId: int,
  slot: int,
  rec: tJRecord,
  fua: bool
);
event eDevWriteJournalDone: (ioId: int, ok: bool);

event eDevWriteHeader: (
  reply: machine,
  ioId: int,
  hdr: tCbjHeader,
  doubleBuffered: bool,
  fua: bool
);
event eDevWriteHeaderDone: (ioId: int, ok: bool);

event eDevFlush: (reply: machine, ioId: int);
event eDevFlushDone: int;

// Synchronous read & powerloss control between SeaStore and BlockDevice
event eDevReadAll: machine;
event eDevSnapshot: (
  hdrA: tCbjHeader,
  hdrB: tCbjHeader,
  journal: seq[tJRecord],
  extents: seq[tDataExtent]
);

event eDevPowerLoss: machine;
event eDevPowerLossDone: (
  hdrA: tCbjHeader,
  hdrB: tCbjHeader,
  journal: seq[tJRecord],
  extents: seq[tDataExtent]
);

// Driver <-> SeaStore events
event eRunOp: (reply: machine, opId: int, req: tOpReq);
event eOpDone: (opId: int, ok: bool);

// Internal worker completion to SeaStore
event eWorkerDone: int;
// Background cleaner tick (ExtentPlacementManager::BackgroundProcess -> AsyncCleaner::clean_space)
event eBgCleanTick;

// Spec monitor events
event eSpecQueueExt: (extId: int, present: bool, blk0: int, blk1: int);
event eSpecCommitExt: (extId: int, present: bool, blk0: int, blk1: int);
event eSpecFlushDone: bool;
event eSpecReadResult: (extId: int, present: bool, blk0: int, blk1: int, torn: bool);
event eSpecPostCrashExt: (extId: int, present: bool, blk0: int, blk1: int, torn: bool);
event eSpecAbort: string;
event eSpecAllocTailOverwritten: string;

// Cache lifecycle spec monitor events (PSrc/CacheLifecycle.p -> PSpec/Specs.p)
event eCacheAbort: string;
event eCacheReadCheck: (laddr: int, expVal: int, gotVal: int);
