// Faithful Crimson SeaStore RBM + CircularBoundedJournal + TransactionManager + Cache model
//
// @ceph-anchor src/crimson/os/seastore/transaction_manager.cc (do_submit_transaction, rewrite_extent, flush, mount)
// @ceph-anchor src/crimson/os/seastore/cache.cc (mark_transaction_conflicted, prepare_record, complete_commit, replay_delta)
// @ceph-anchor src/crimson/os/seastore/journal/circular_bounded_journal.cc (submit_record, replay, is_record_segment_seq_invalid)
// @ceph-anchor src/crimson/os/seastore/journal/circular_journal_space.{h,cc} (get_records_used_size, write, read_header, write_header)
// @ceph-anchor src/crimson/os/seastore/journal/record_submitter.cc (roll_segment, submit)
// @ceph-anchor src/crimson/os/seastore/journal.cc (scan_alloc_map)
// @ceph-anchor src/crimson/os/seastore/extent_placement_manager.cc (RandomBlockOolWriter::do_write, alloc_write_ool_extents)

enum tPaddrState {
  PADDR_FREE,
  PADDR_ALLOC_UNCOMMITTED,
  PADDR_ALLOC_COMMITTED,
  PADDR_DEFERRED_FREE,
  PADDR_SEG_CLOSED_DEAD
}

type tCleanWaitOp = (
  reply: machine,
  opId: int,
  req: tOpReq
);

type tCacheExt = (
  present: bool,
  paddr: int,
  blk0: int,
  blk1: int,
  dirty: bool,
  dirtyFrom: tSeq,
  version: int,
  modBlk0: bool,
  modBlk1: bool,
  isInplaceType: bool,
  ioWait: bool
);

enum tTxStage {
  STAGE_WAIT_OOL,
  STAGE_WAIT_SPACE,
  STAGE_WAIT_ROLL_DRAIN,
  STAGE_WAIT_JOURNAL,
  STAGE_WAIT_HEADER,
  STAGE_WAIT_FLUSH
}

type tActiveTx = (
  txId: int,
  opId: int,
  reply: machine,
  req: tOpReq,
  txSrc: tTxSrc,
  stage: tTxStage,
  conflicted: bool,
  extId: int,
  newPaddr: int,
  oldPaddr: int,
  isInplaceWrite: bool,
  touchesUnjournaled: bool,
  newBlk0: int,
  newBlk1: int,
  semBlk0: int,
  semBlk1: int,
  useDeltaClone: bool,
  rec: tJRecord,
  jSlot: int,
  jStartSeq: tSeq,
  pendingNewDirtyTail: tSeq,
  pendingNewAllocTail: tSeq,
  pendingHdr: tCbjHeader,
  ioId: int
);

// @ceph-anchor src/crimson/os/seastore/journal/circular_bounded_journal.cc:280-327
fun IsRecordSeqInvalid(cursorSeq: tSeq, lastCommitted: tSeq, r: tJRecord): bool {
  if (cursorSeq.off == 0) {
    if (cursorSeq.seg == 0) {
      if (r.committedTo.seg != -1) {
        return true;
      }
      return false;
    } else {
      if (r.committedTo.seg != cursorSeq.seg - 1) {
        return true;
      }
      return false;
    }
  } else if (r.committedTo.seg != cursorSeq.seg) {
    // circular_bounded_journal.cc:319-323:
    // Allows pipelined post-roll records whose committed_to is in seg - 1,
    // using `>=` which erroneously accepts already-replayed gen-(seg-1) records
    // when the cursor wraps around to dirty_tail!
    if (r.committedTo.off >= lastCommitted.off &&
        r.committedTo.seg == lastCommitted.seg &&
        r.committedTo.seg == cursorSeq.seg - 1) {
      return false;
    }
    return true;
  }
  return false;
}

machine SeaStoreRbm {
  var cfg: tCfg;
  var dev: BlockDevice;

  // Boot generation (increments on powerloss to discard stale DMA completions)
  var bootEpoch: int;
  var nextTxId: int;
  var nextIoId: int;
  var headerGen: int;

  // Volatile RAM state wiped on powerloss:
  // 1. Cache (extId 0..1)
  var cache: seq[tCacheExt];
  // 2. AvlAllocator (paddr 0..3)
  var paddrState: seq[tPaddrState];
  var inplaceIoCount: seq[int]; // count of in-flight inplace NVMe writes per paddr
  // 3. JournalTrimmerImpl state
  var trimmerHead: tSeq;
  var trimmerDirtyTail: tSeq;
  var trimmerAllocTail: tSeq;
  // 4. CircularJournalSpace & RecordSubmitter state
  var cjsHdr: tCbjHeader;
  var writtenTo: tSeq;
  var committedTo: tSeq;
  var numOutstandingJIo: int;
  var rsState: tRsState;
  // Shutdown / umount state (#83624)
  // @ceph-anchor src/crimson/os/seastore/seastore.cc:863-880
  // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:221-236
  // @ceph-anchor src/crimson/os/seastore/journal/record_submitter.cc:463-488
  var storeClosing: bool;
  var storeClosed: bool;
  var cacheClosed: bool;
  var hasPendingUmount: bool;
  var pendingUmountReply: machine;
  var pendingUmountOpId: int;
  var pendingUmountFlushIoId: int;
  var hasPendingRemount: bool;
  var pendingRemountReply: machine;
  var pendingRemountOpId: int;
  // 5. Active transactions (keyed by txId) and IO->txId maps
  var txns: map[int, tActiveTx];
  var dataIoToTx: map[int, int];
  var dataIoEpoch: map[int, int];
  var jIoToTx: map[int, int];
  var jIoEpoch: map[int, int];
  var hdrIoToTx: map[int, int];
  var hdrIoEpoch: map[int, int];
  var flushIoEpoch: map[int, int];
  // Pending roll waiters (when fixRollReplayOverlap waits for in-flight J IOs)
  var rollWaiters: seq[int];
  // Pending JournalTrimmerImpl space waiters (should_block_io_on_trim)
  var spaceWaiters: seq[int];
  // Pending flush waiters (when fixCbjFlush waits for in-flight J IOs)
  var flushWaiters: seq[int];
  // AsyncCleaner selection & secondary segmented tier cleaner state (#75598)
  // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:make_transaction_manager
  // @ceph-anchor src/crimson/os/seastore/async_cleaner.cc:RBMCleaner
  var cleanerIsRbm: bool;
  var bgCleanScheduled: bool;
  var cleanWaiters: seq[tCleanWaitOp];
  // @ceph-anchor circular_bounded_journal.cc:127-140 + ordering_handle.h:29-31 (WritePipeline::Finalize):
  // OrderedExclusive stage ensuring journal completions AND write_header() finalize strictly serially!
  var finalizeOrder: seq[int];
  var journalDoneSet: map[int, bool];
  var finalizeInProgress: bool;
  // Pending live read verify
  var pendingReadReply: machine;
  var pendingReadOpId: int;
  var pendingReadExtId: int;
  var hasPendingRead: bool;
  // Pending powerloss
  var pendingCrashReply: machine;
  var pendingCrashOpId: int;
  var inPowerLoss: bool;

  // Ground-truth mirror of committed disk-level extent locations (updated by replay on mount)
  // Used only for simulating cold read_verify / clean extent lookup.
  var lbaPaddr: seq[int];

  fun InitVolatileState() {
    var i: int;
    cache = default(seq[tCacheExt]);
    lbaPaddr = default(seq[int]);
    i = 0;
    while (i < 2) {
      cache += (i, (
        present = false, paddr = -1, blk0 = 0, blk1 = 0,
        dirty = false, dirtyFrom = SeqNull(), version = 0,
        modBlk0 = false, modBlk1 = false, isInplaceType = false,
        ioWait = false
      ));
      lbaPaddr += (i, -1);
      i = i + 1;
    }

    paddrState = default(seq[tPaddrState]);
    inplaceIoCount = default(seq[int]);
    i = 0;
    while (i < 4) {
      paddrState += (i, PADDR_FREE);
      inplaceIoCount += (i, 0);
      i = i + 1;
    }

    cjsHdr = (
      dirtyTail = (seg = 0, off = 0),
      allocTail = (seg = 0, off = 0),
      magic = 42,
      crcOk = true,
      hdrGen = 0
    );
    writtenTo = (seg = 0, off = 0);
    committedTo = SeqNull();
    trimmerHead = (seg = 0, off = 0);
    trimmerDirtyTail = (seg = 0, off = 0);
    trimmerAllocTail = (seg = 0, off = 0);
    numOutstandingJIo = 0;
    rsState = RS_IDLE;
    storeClosing = false;
    storeClosed = false;
    cacheClosed = false;
    hasPendingUmount = false;
    pendingUmountFlushIoId = -1;
    hasPendingRemount = false;

    txns = default(map[int, tActiveTx]);
    dataIoToTx = default(map[int, int]);
    dataIoEpoch = default(map[int, int]);
    jIoToTx = default(map[int, int]);
    jIoEpoch = default(map[int, int]);
    hdrIoToTx = default(map[int, int]);
    hdrIoEpoch = default(map[int, int]);
    flushIoEpoch = default(map[int, int]);
    rollWaiters = default(seq[int]);
    spaceWaiters = default(seq[int]);
    flushWaiters = default(seq[int]);
    // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:make_transaction_manager
    if (cfg.hasSecondarySegmented && cfg.fixSecondarySegCleaner) {
      cleanerIsRbm = false;
    } else {
      cleanerIsRbm = true;
    }
    bgCleanScheduled = false;
    cleanWaiters = default(seq[tCleanWaitOp]);
    finalizeOrder = default(seq[int]);
    journalDoneSet = default(map[int, bool]);
    finalizeInProgress = false;
    hasPendingRead = false;
  }

  // @ceph-anchor src/crimson/os/seastore/journal/record_submitter.cc:477-488
  fun UpdateRsState() {
    if (numOutstandingJIo == 0) {
      rsState = RS_IDLE;
    } else if (numOutstandingJIo < cfg.ioDepthLimit) {
      rsState = RS_PENDING;
    } else {
      rsState = RS_FULL;
    }
  }

  // @ceph-anchor src/crimson/os/seastore/journal/record_submitter.cc:462-475
  fun DoCloseStore(reply: machine, opId: int) {
    // Cache::close() runs before journal->close() (transaction_manager.cc:226-229)
    cacheClosed = true;
    // RecordSubmitter::close() checks state == state_t::IDLE (record_submitter.cc:466)
    if (rsState != RS_IDLE || numOutstandingJIo != 0) {
      announce eSpecAbort, "RecordSubmitter::close: ceph_assert(state == state_t::IDLE) failed during SeaStore::umount (#83624)";
      send reply, eOpDone, (opId = opId, ok = false);
      return;
    }
    storeClosed = true;
    storeClosing = false;
    hasPendingUmount = false;
    pendingUmountFlushIoId = -1;
    send reply, eOpDone, (opId = opId, ok = true);
  }

  fun MaybeFinishUmount() {
    var ioId: int;
    if (!hasPendingUmount || pendingUmountFlushIoId >= 0) {
      return;
    }
    if (sizeof(txns) > 0 || numOutstandingJIo > 0 ||
        sizeof(dataIoToTx) > 0 || sizeof(hdrIoToTx) > 0 ||
        sizeof(cleanWaiters) > 0 || hasPendingRead ||
        sizeof(finalizeOrder) > 0) {
      return;
    }
    if (cfg.hasVwc) {
      nextIoId = nextIoId + 1;
      ioId = nextIoId;
      pendingUmountFlushIoId = ioId;
      flushIoEpoch[ioId] = bootEpoch;
      send dev, eDevFlush, (reply = this, ioId = ioId);
    } else {
      DoCloseStore(pendingUmountReply, pendingUmountOpId);
    }
  }

  fun AllocPaddr(): int {
    var i: int;
    i = 0;
    while (i < 4) {
      if (paddrState[i] == PADDR_FREE) {
        paddrState[i] = PADDR_ALLOC_UNCOMMITTED;
        return i;
      }
      i = i + 1;
    }
    return -1;
  }

  fun FreePaddrCount(): int {
    var i: int;
    var cnt: int;
    cnt = 0;
    i = 0;
    while (i < 4) {
      if (paddrState[i] == PADDR_FREE) {
        cnt = cnt + 1;
      }
      i = i + 1;
    }
    return cnt;
  }

  fun HasReclaimableSegment(): bool {
    var i: int;
    i = 0;
    while (i < 4) {
      if (paddrState[i] == PADDR_SEG_CLOSED_DEAD) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  // @ceph-anchor src/crimson/os/seastore/async_cleaner.h:should_clean_space
  fun ShouldCleanSpace(): bool {
    if (cleanerIsRbm) {
      return false; // RBMCleaner::should_clean_space() always returns false
    }
    return HasReclaimableSegment();
  }

  // @ceph-anchor src/crimson/os/seastore/async_cleaner.h:should_block_io_on_clean
  fun ShouldBlockIoOnClean(): bool {
    if (cleanerIsRbm) {
      return false; // RBMCleaner::should_block_io_on_clean() always returns false
    }
    return HasReclaimableSegment() && FreePaddrCount() <= 1;
  }

  fun MaybeWakeBgCleaner() {
    if (cfg.hasSecondarySegmented && !bgCleanScheduled && ShouldCleanSpace()) {
      bgCleanScheduled = true;
      send this, eBgCleanTick;
    }
  }

  fun MarkSpaceFree(p: int) {
    if (p < 0 || p >= 4) {
      return;
    }
    if (cfg.hasSecondarySegmented) {
      // Secondary SEGMENTED device: retiring an extent leaves the closed segment dead
      // until SegmentCleaner::mark_space_free + clean_space() -> release_segment() reclaims it.
      // Under RBMCleaner (Post), mark_space_free() is a no-op and should_clean_space() == false.
      paddrState[p] = PADDR_SEG_CLOSED_DEAD;
      MaybeWakeBgCleaner();
      return;
    }
    if (cfg.fixInplaceConflictGuard && inplaceIoCount[p] > 0) {
      paddrState[p] = PADDR_DEFERRED_FREE;
    } else {
      paddrState[p] = PADDR_FREE;
    }
  }

  // @ceph-anchor src/crimson/os/seastore/journal/circular_journal_space.h:180-199
  // Total ring capacity = 8 slots (0..7); 1 slot reserved as end sentinel => 7 usable slots
  fun CjsRecordsUsedSize(): int {
    var w: int;
    var t: int;
    var tailSeq: tSeq;
    w = writtenTo.off;
    if (w >= 8) {
      w = 0;
    }
    if (cfg.fixCjsTracksAllocTail && cfg.tailIncludeAlloc) {
      tailSeq = SeqMin(cjsHdr.dirtyTail, cjsHdr.allocTail);
    } else {
      // BUG #6: circular_journal_space.h:182 uses get_dirty_tail() only, ignoring alloc_tail!
      tailSeq = cjsHdr.dirtyTail;
    }
    t = tailSeq.off;
    if (writtenTo.seg > tailSeq.seg && w >= t) {
      return 8;
    }
    if (w >= t) {
      return w - t;
    } else {
      return w + 8 - t;
    }
  }

  fun CjsRecordsAvailableSize(): int {
    // 7 usable slots out of 8 (1 sentinel slot)
    return 7 - CjsRecordsUsedSize();
  }

  // @ceph-anchor src/crimson/os/seastore/async_cleaner.h:532-538,668-682
  // @ceph-anchor src/crimson/os/seastore/async_cleaner.cc:365-370 (max_journal_bytes = roll_size / 2)
  // JournalTrimmerImpl blocks user transactions (MUTATE/DELETE) at 4 of 8 slots (exact 50% headroom
  // reserved for unthrottled background TRIM_DIRTY/TRIM_ALLOC).
  fun TrimmerRecordsAvailableSize(): int {
    var w: int;
    var t: int;
    var tailSeq: tSeq;
    var used: int;
    w = writtenTo.off;
    if (w >= 8) {
      w = 0;
    }
    if (cfg.tailIncludeAlloc) {
      tailSeq = SeqMin(trimmerDirtyTail, trimmerAllocTail);
    } else {
      tailSeq = trimmerDirtyTail;
    }
    t = tailSeq.off;
    if (writtenTo.seg > tailSeq.seg && w >= t) {
      used = 8;
    } else if (w >= t) {
      used = w - t;
    } else {
      used = w + 8 - t;
    }
    return 4 - used;
  }

  fun MaybeWakeSpaceWaiters() {
    var waiters: seq[int];
    var i: int;
    var txId: int;
    if (sizeof(spaceWaiters) == 0) {
      return;
    }
    if (TrimmerRecordsAvailableSize() < 1) {
      return;
    }
    waiters = spaceWaiters;
    spaceWaiters = default(seq[int]);
    i = 0;
    while (i < sizeof(waiters)) {
      txId = waiters[i];
      if (txId in txns) {
        SubmitJournalRecord(txId);
      }
      i = i + 1;
    }
  }

  fun OldestDirtyFromExcept(skipExtId: int): tSeq {
    var res: tSeq;
    var i: int;
    res = SeqNull();
    i = 0;
    while (i < 2) {
      if (i != skipExtId && cache[i].present && cache[i].dirty) {
        if (res.seg == -1 || SeqLt(cache[i].dirtyFrom, res)) {
          res = cache[i].dirtyFrom;
        }
      }
      i = i + 1;
    }
    return res;
  }

  fun OldestDirtyFrom(): tSeq {
    return OldestDirtyFromExcept(-1);
  }

  // @ceph-anchor src/crimson/os/seastore/cache.cc:1165-1230 (mark_transaction_conflicted)
  fun InvalidateConflictingTxns(extId: int, excludeTxId: int) {
    var k: int;
    var ks: seq[int];
    var i: int;
    var tx: tActiveTx;
    ks = keys(txns);
    i = 0;
    while (i < sizeof(ks)) {
      k = ks[i];
      if (k != excludeTxId) {
        tx = txns[k];
        if (!tx.conflicted && tx.extId == extId && tx.stage == STAGE_WAIT_OOL) {
          tx.conflicted = true;
          txns[k] = tx;
          // Note: pre_alloc_list frees are deferred in real Ceph for newPaddr,
          // but pre_inplace_rewrite_list (tx.isInplaceWrite) is NOT tracked in pending_ool!
        }
      }
      i = i + 1;
    }
  }

  // Submit prepared record into CircularBoundedJournal (handling roll & space check)
  // @ceph-anchor src/crimson/os/seastore/journal/circular_bounded_journal.cc:80-126
  // @ceph-anchor src/crimson/os/seastore/journal/circular_journal_space.cc:40-77
  fun SubmitJournalRecord(txId: int) {
    var tx: tActiveTx;
    var slot: int;
    var startSeq: tSeq;
    var nextOff: int;
    var ioId: int;
    var avail: int;
    var fua: bool;
    var r: tJRecord;
    var trueTail: tSeq;

    tx = txns[txId];

    // User transactions (MUTATE/DELETE) respect JournalTrimmerImpl::should_block_io_on_trim()
    // Background TRIM transactions use submit_transaction_direct() (bypass throttling).
    if ((tx.txSrc == TX_MUTATE || tx.txSrc == TX_DELETE) &&
        TrimmerRecordsAvailableSize() < 1) {
      tx.stage = STAGE_WAIT_SPACE;
      txns[txId] = tx;
      spaceWaiters += (sizeof(spaceWaiters), txId);
      return;
    }

    // Background trim transactions wait if a previous header write is in flight
    // and fixHeaderUpdateOrder is enabled (so the ring doesn't overflow while waiting
    // for header persistence in our 4-slot ring).
    if (cfg.fixHeaderUpdateOrder &&
        CjsRecordsAvailableSize() < 1 &&
        sizeof(hdrIoToTx) > 0) {
      tx.stage = STAGE_WAIT_SPACE;
      txns[txId] = tx;
      spaceWaiters += (sizeof(spaceWaiters), txId);
      return;
    }

    // Check if roll needed (at end of ring: off >= 8 -> roll to off=0, seg+1)
    if (writtenTo.off >= 8) {
      // @ceph-anchor src/crimson/os/seastore/journal/record_submitter.cc:240-296
      if (cfg.fixRollReplayOverlap && numOutstandingJIo > 0) {
        tx.stage = STAGE_WAIT_ROLL_DRAIN;
        txns[txId] = tx;
        rollWaiters += (sizeof(rollWaiters), txId);
        return;
      }
      // CircularJournalSpace::roll()
      writtenTo = (seg = writtenTo.seg + 1, off = 0);
    }

    // FIX-10: After rolling to (seg, 0), drain the first post-roll record at offset 0 so
    // committedTo.seg == writtenTo.seg before submitting any record at (seg, off > 0).
    // @ceph-anchor circular_bounded_journal.cc:121-132,280-327 + record_submitter.cc:319-349
    if (cfg.fixPostRollCommittedTo && writtenTo.off > 0 && committedTo.seg != writtenTo.seg) {
      tx.stage = STAGE_WAIT_ROLL_DRAIN;
      txns[txId] = tx;
      rollWaiters += (sizeof(rollWaiters), txId);
      return;
    }

    // Check CircularJournalSpace::write() space invariant
    // @ceph-anchor src/crimson/os/seastore/journal/circular_journal_space.cc:57-59
    avail = CjsRecordsAvailableSize();
    if (avail < 1) {
      announce eSpecAbort, "CircularJournalSpace::write: should be impossible with EPM reservation (stale cjs.header.dirty_tail)";
      send tx.reply, eOpDone, (opId = tx.opId, ok = false);
      txns -= (txId);
      return;
    }

    // Check Bug #6: did CBJ overwrite a live record at alloc_tail while tail_include_alloc is active?
    if (cfg.tailIncludeAlloc) {
      trueTail = SeqMin(cjsHdr.dirtyTail, cjsHdr.allocTail);
      if (writtenTo.seg > trueTail.seg && writtenTo.off == trueTail.off) {
        announce eSpecAllocTailOverwritten, "CBJ wrapped and overwrote live alloc_tail slot because get_records_used_size() ignores alloc_tail";
      }
    }

    slot = writtenTo.off;
    startSeq = writtenTo;
    nextOff = slot + 1;
    writtenTo = (seg = writtenTo.seg, off = nextOff);

    // Stamp committed_to from RecordSubmitter::get_committed_to()
    r = tx.rec;
    r.present = true;
    r.torn = false;
    r.magic = cjsHdr.magic;
    r.committedTo = committedTo;

    tx.rec = r;
    tx.jSlot = slot;
    tx.jStartSeq = startSeq;
    tx.stage = STAGE_WAIT_JOURNAL;

    nextIoId = nextIoId + 1;
    ioId = nextIoId;
    tx.ioId = ioId;
    txns[txId] = tx;

    jIoToTx[ioId] = txId;
    jIoEpoch[ioId] = bootEpoch;
    finalizeOrder += (sizeof(finalizeOrder), txId);
    numOutstandingJIo = numOutstandingJIo + 1;
    UpdateRsState();

    fua = (!cfg.hasVwc) || cfg.fixNvmeFuaFlush;
    send dev, eDevWriteJournal, (
      reply = this,
      ioId = ioId,
      slot = slot,
      rec = r,
      fua = fua
    );
  }

  // @ceph-anchor src/crimson/os/seastore/cache.cc:1760-2085 (prepare_record)
  fun PrepareAndSubmitJournal(txId: int) {
    var tx: tActiveTx;
    var ext: tCacheExt;
    var r: tJRecord;
    var prevCrc: int;
    var finalCrc: int;
    var oldDirty: tSeq;
    var newDirty: tSeq;
    var newAlloc: tSeq;

    tx = txns[txId];
    r = EmptyRecord();
    r.txId = tx.txId;
    r.txSrc = tx.txSrc;
    r.extId = tx.extId;

    if (tx.req.kind == OP_CREATE_EXT) {
      r.paddr = tx.newPaddr;
      r.isInplaceType = cfg.deltaOverwriteEnabled;
      r.hasCreate = true;
      r.deltaVal0 = tx.newBlk0;
      r.deltaVal1 = tx.newBlk1;
      r.finalCrc = CalcExtentCrc(tx.newBlk0, tx.newBlk1, false, false);
      tx.rec = r;
      txns[txId] = tx;
      SubmitJournalRecord(txId);
      return;
    }

    if (tx.req.kind == OP_DELTA_OVERWRITE ||
        (tx.req.kind == OP_CLONERANGE && tx.useDeltaClone)) {
      ext = cache[tx.extId];
      if (!ext.present) {
        send tx.reply, eOpDone, (opId = tx.opId, ok = false);
        txns -= (txId);
        MaybeFinishUmount();
        return;
      }
      prevCrc = CalcExtentCrc(ext.blk0, ext.blk1, false, false);
      if (tx.req.kind == OP_CLONERANGE) {
        // Buggy ObjectDataHandler::delta_based_overwrite(ctx, 0, len, mapping, std::nullopt):
        // @ceph-anchor src/crimson/os/seastore/object_data_handler.h:505-513
        // @ceph-anchor src/crimson/os/seastore/object_data_handler.cc:261-267
        // data.bl is std::nullopt -> bl.append_zero(unaligned_len) -> zeroes dst!
        tx.newBlk0 = 0;
        tx.newBlk1 = 0;
      } else if (tx.req.blk == 0) {
        tx.newBlk0 = tx.req.val0;
        tx.newBlk1 = ext.blk1;
        tx.semBlk0 = tx.newBlk0;
        tx.semBlk1 = tx.newBlk1;
      } else if (tx.req.blk == 1) {
        tx.newBlk0 = ext.blk0;
        tx.newBlk1 = tx.req.val1;
        tx.semBlk0 = tx.newBlk0;
        tx.semBlk1 = tx.newBlk1;
      } else {
        tx.newBlk0 = tx.req.val0;
        tx.newBlk1 = tx.req.val1;
        tx.semBlk0 = tx.newBlk0;
        tx.semBlk1 = tx.newBlk1;
      }
      finalCrc = CalcExtentCrc(tx.newBlk0, tx.newBlk1, false, false);

      // Invalidate any in-flight TRIM_DIRTY on extId
      InvalidateConflictingTxns(tx.extId, txId);

      // @ceph-anchor cache.cc:2000: prepare_record() mutates cached extent and sets io_wait
      // so concurrent TRIM_DIRTY (get_next_dirty_extents -> ext->wait_io(), cache.cc:2753)
      // cannot read pre-mutation bytes while this journal write is in flight.
      ext.blk0 = tx.newBlk0;
      ext.blk1 = tx.newBlk1;
      if (tx.req.blk == 0 || tx.req.blk == 2 || tx.req.kind == OP_CLONERANGE) { ext.modBlk0 = true; }
      if (tx.req.blk == 1 || tx.req.blk == 2 || tx.req.kind == OP_CLONERANGE) { ext.modBlk1 = true; }
      ext.ioWait = true;
      cache[tx.extId] = ext;

      r.paddr = ext.paddr;
      r.isInplaceType = ext.isInplaceType;
      r.hasDelta = true;
      if (tx.req.kind == OP_CLONERANGE) { r.deltaBlk = 2; } else { r.deltaBlk = tx.req.blk; }
      r.deltaVal0 = tx.newBlk0;
      r.deltaVal1 = tx.newBlk1;
      r.pversion = ext.version;
      r.prevCrc = prevCrc;
      r.finalCrc = finalCrc;
      tx.rec = r;
      txns[txId] = tx;
      SubmitJournalRecord(txId);
      return;
    }

    if (tx.req.kind == OP_REMAP_OVERWRITE ||
        (tx.req.kind == OP_CLONERANGE && !tx.useDeltaClone) ||
        tx.req.kind == OP_WRITE_CLONERANGE) {
      ext = cache[tx.extId];
      if (!ext.present && tx.req.kind != OP_WRITE_CLONERANGE) {
        MarkSpaceFree(tx.newPaddr);
        send tx.reply, eOpDone, (opId = tx.opId, ok = false);
        txns -= (txId);
        MaybeFinishUmount();
        return;
      }
      InvalidateConflictingTxns(tx.extId, txId);
      // @ceph-anchor cache.cc:1779,1936: prepare_record retires old extent and sets io_wait
      // on the replacement so concurrent TRIM_DIRTY cannot rewrite the retired extent
      ext.ioWait = true;
      cache[tx.extId] = ext;
      r.paddr = tx.newPaddr;
      r.isInplaceType = cfg.deltaOverwriteEnabled;
      r.hasCreate = true;
      if (ext.present) {
        tx.oldPaddr = ext.paddr;
        r.hasRetire = true;
        r.retirePaddr = ext.paddr;
        r.retireExtId = tx.extId;
      } else {
        tx.oldPaddr = -1;
      }
      r.deltaVal0 = tx.newBlk0;
      r.deltaVal1 = tx.newBlk1;
      r.finalCrc = CalcExtentCrc(tx.newBlk0, tx.newBlk1, false, false);
      tx.rec = r;
      txns[txId] = tx;
      SubmitJournalRecord(txId);
      return;
    }

    if (tx.req.kind == OP_DELETE_EXT) {
      ext = cache[tx.extId];
      if (!ext.present) {
        send tx.reply, eOpDone, (opId = tx.opId, ok = false);
        txns -= (txId);
        MaybeFinishUmount();
        return;
      }
      InvalidateConflictingTxns(tx.extId, txId);
      // @ceph-anchor cache.cc:1779: prepare_record retires extent immediately (no concurrent TRIM_DIRTY)
      ext.ioWait = true;
      cache[tx.extId] = ext;
      tx.oldPaddr = ext.paddr;
      r.paddr = -1;
      r.hasRetire = true;
      r.retirePaddr = ext.paddr;
      r.retireExtId = tx.extId;
      tx.rec = r;
      txns[txId] = tx;
      SubmitJournalRecord(txId);
      return;
    }

    if (tx.req.kind == OP_TRIM_DIRTY) {
      ext = cache[tx.extId];
      if (tx.conflicted || !ext.present || !ext.dirty) {
        if (!tx.isInplaceWrite && tx.newPaddr >= 0) {
          MarkSpaceFree(tx.newPaddr);
        }
        send tx.reply, eOpDone, (opId = tx.opId, ok = false);
        txns -= (txId);
        MaybeFinishUmount();
        return;
      }
      if (tx.isInplaceWrite) {
        // @ceph-anchor src/crimson/os/seastore/cache.cc:1942-1961
        // Mark extent CLEAN and reset version = 0 in prepare_record() (no io_wait!)
        ext.dirty = false;
        ext.dirtyFrom = SeqNull();
        ext.version = 0;
        ext.modBlk0 = false;
        ext.modBlk1 = false;
        cache[tx.extId] = ext;
      } else {
        // Remap rewrite: retire oldPaddr, point to newPaddr on complete_commit
        // (@ceph-anchor cache.cc:1940-1985: old cached extent stays valid/dirty for live
        // readers until complete_commit atomically installs newPaddr!)
        r.paddr = tx.newPaddr;
        r.hasCreate = true;
        r.hasRetire = true;
        r.retirePaddr = ext.paddr;
        r.retireExtId = tx.extId;
        r.deltaVal0 = ext.blk0;
        r.deltaVal1 = ext.blk1;
        r.finalCrc = CalcExtentCrc(ext.blk0, ext.blk1, false, false);
        tx.oldPaddr = ext.paddr;
      }
      // Compute JOURNAL_TAIL delta (cache.cc:2040-2080)
      oldDirty = OldestDirtyFromExcept(tx.extId);
      if (oldDirty.seg == -1) {
        newDirty = trimmerHead;
      } else {
        newDirty = oldDirty;
      }
      if (SeqLt(newDirty, trimmerDirtyTail)) {
        newDirty = trimmerDirtyTail;
      }
      newAlloc = trimmerAllocTail;
      if (!cfg.tailIncludeAlloc) {
        newAlloc = newDirty;
      }
      r.hasTailDelta = true;
      r.tailDirty = newDirty;
      r.tailAlloc = newAlloc;
      tx.pendingNewDirtyTail = newDirty;
      tx.pendingNewAllocTail = newAlloc;
      tx.rec = r;
      txns[txId] = tx;
      SubmitJournalRecord(txId);
      return;
    }

    if (tx.req.kind == OP_TRIM_ALLOC) {
      newDirty = trimmerDirtyTail;
      newAlloc = trimmerHead;
      if (SeqLt(newAlloc, trimmerAllocTail)) {
        newAlloc = trimmerAllocTail;
      }
      r.hasTailDelta = true;
      r.tailDirty = newDirty;
      r.tailAlloc = newAlloc;
      tx.pendingNewDirtyTail = newDirty;
      tx.pendingNewAllocTail = newAlloc;
      tx.rec = r;
      txns[txId] = tx;
      SubmitJournalRecord(txId);
      return;
    }
  }

  // Wake any roll waiters / flush waiters once numOutstandingJIo == 0
  fun MaybeWakeDrainWaiters() {
    var waiters: seq[int];
    var i: int;
    var txId: int;
    var tx: tActiveTx;

    if (numOutstandingJIo > 0) {
      return;
    }

    if (sizeof(rollWaiters) > 0 &&
        (!cfg.fixPostRollCommittedTo || writtenTo.off == 0 || writtenTo.off >= 8 ||
         committedTo.seg == writtenTo.seg)) {
      waiters = rollWaiters;
      rollWaiters = default(seq[int]);
      i = 0;
      while (i < sizeof(waiters)) {
        txId = waiters[i];
        if (txId in txns) {
          SubmitJournalRecord(txId);
        }
        i = i + 1;
      }
    }

    if (sizeof(flushWaiters) > 0 &&
        sizeof(dataIoToTx) == 0 &&
        sizeof(hdrIoToTx) == 0 &&
        sizeof(finalizeOrder) == 0) {
      waiters = flushWaiters;
      flushWaiters = default(seq[int]);
      i = 0;
      while (i < sizeof(waiters)) {
        txId = waiters[i];
        if (txId in txns) {
          tx = txns[txId];
          if (cfg.hasVwc) {
            // Issue device flush for VWC before completing flush
            nextIoId = nextIoId + 1;
            tx.ioId = nextIoId;
            txns[txId] = tx;
            flushIoEpoch[nextIoId] = bootEpoch;
            send dev, eDevFlush, (reply = this, ioId = nextIoId);
          } else {
            announce eSpecFlushDone, true;
            send tx.reply, eOpDone, (opId = tx.opId, ok = true);
            txns -= (txId);
          }
        }
        i = i + 1;
      }
    }
    MaybeFinishUmount();
  }

  // Drain WritePipeline::Finalize (OrderedExclusive across on_submission + update_journal_tail)
  // @ceph-anchor ordering_handle.h:29-31 + circular_bounded_journal.cc:127-140
  fun DrainFinalize() {
    var headTxId: int;
    while (!finalizeInProgress && sizeof(finalizeOrder) > 0) {
      headTxId = finalizeOrder[0];
      if (!(headTxId in journalDoneSet)) {
        break;
      }
      finalizeOrder -= (0);
      journalDoneSet -= (headTxId);
      if (headTxId in txns) {
        OnJournalWriteComplete(headTxId);
      }
    }
  }

  // Finalize a journal write completion
  // @ceph-anchor src/crimson/os/seastore/journal/circular_bounded_journal.cc:127-141
  // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:906-923
  // @ceph-anchor src/crimson/os/seastore/cache.cc:2223-2340
  fun OnJournalWriteComplete(txId: int) {
    var tx: tActiveTx;
    var ext: tCacheExt;
    var endSeq: tSeq;
    var oldDirty: tSeq;
    var newDirty: tSeq;
    var newAlloc: tSeq;
    var needHeaderWrite: bool;
    var nextHdr: tCbjHeader;
    var ioId: int;
    var fua: bool;

    tx = txns[txId];
    if (cacheClosed) {
      announce eSpecAbort, "Cache::complete_commit called after Cache::close during SeaStore::umount (#83624)";
      send tx.reply, eOpDone, (opId = tx.opId, ok = false);
      txns -= (txId);
      return;
    }
    endSeq = (seg = tx.jStartSeq.seg, off = tx.jStartSeq.off + 1);
    if (committedTo.seg == -1 || SeqGt(endSeq, committedTo)) {
      committedTo = endSeq;
    }
    if (SeqGt(tx.jStartSeq, trimmerHead)) {
      trimmerHead = tx.jStartSeq;
    }

    // Cache::complete_commit()
    if (tx.req.kind == OP_CREATE_EXT) {
      paddrState[tx.newPaddr] = PADDR_ALLOC_COMMITTED;
      cache[tx.extId] = (
        present = true,
        paddr = tx.newPaddr,
        blk0 = tx.newBlk0,
        blk1 = tx.newBlk1,
        dirty = false,
        dirtyFrom = SeqNull(),
        version = 0,
        modBlk0 = false,
        modBlk1 = false,
        isInplaceType = cfg.deltaOverwriteEnabled,
        ioWait = false
      );
      lbaPaddr[tx.extId] = tx.newPaddr;
      extLastSeq[tx.extId] = tx.jStartSeq;
      announce eSpecCommitExt, (
        extId = tx.extId, present = true, blk0 = tx.newBlk0, blk1 = tx.newBlk1
      );
    } else if (tx.req.kind == OP_DELTA_OVERWRITE ||
               (tx.req.kind == OP_CLONERANGE && tx.useDeltaClone)) {
      ext = cache[tx.extId];
      ext.blk0 = tx.newBlk0;
      ext.blk1 = tx.newBlk1;
      if (!ext.dirty) {
        ext.dirty = true;
        ext.dirtyFrom = tx.jStartSeq;
      }
      ext.version = ext.version + 1;
      if (tx.req.blk == 0 || tx.req.blk == 2 || tx.req.kind == OP_CLONERANGE) { ext.modBlk0 = true; }
      if (tx.req.blk == 1 || tx.req.blk == 2 || tx.req.kind == OP_CLONERANGE) { ext.modBlk1 = true; }
      ext.ioWait = false;
      cache[tx.extId] = ext;
      extLastSeq[tx.extId] = tx.jStartSeq;
      announce eSpecCommitExt, (
        extId = tx.extId, present = true, blk0 = tx.semBlk0, blk1 = tx.semBlk1
      );
    } else if (tx.req.kind == OP_REMAP_OVERWRITE ||
               (tx.req.kind == OP_CLONERANGE && !tx.useDeltaClone) ||
               tx.req.kind == OP_WRITE_CLONERANGE) {
      if (tx.oldPaddr >= 0) {
        MarkSpaceFree(tx.oldPaddr);
      }
      paddrState[tx.newPaddr] = PADDR_ALLOC_COMMITTED;
      cache[tx.extId] = (
        present = true,
        paddr = tx.newPaddr,
        blk0 = tx.newBlk0,
        blk1 = tx.newBlk1,
        dirty = false,
        dirtyFrom = SeqNull(),
        version = 0,
        modBlk0 = false,
        modBlk1 = false,
        isInplaceType = cfg.deltaOverwriteEnabled,
        ioWait = false
      );
      lbaPaddr[tx.extId] = tx.newPaddr;
      extLastSeq[tx.extId] = tx.jStartSeq;
      announce eSpecCommitExt, (
        extId = tx.extId, present = true, blk0 = tx.semBlk0, blk1 = tx.semBlk1
      );
    } else if (tx.req.kind == OP_DELETE_EXT) {
      MarkSpaceFree(tx.oldPaddr);
      cache[tx.extId] = (
        present = false,
        paddr = -1,
        blk0 = 0,
        blk1 = 0,
        dirty = false,
        dirtyFrom = SeqNull(),
        version = 0,
        modBlk0 = false,
        modBlk1 = false,
        isInplaceType = false,
        ioWait = false
      );
      lbaPaddr[tx.extId] = -1;
      extLastSeq[tx.extId] = tx.jStartSeq;
      announce eSpecCommitExt, (
        extId = tx.extId, present = false, blk0 = 0, blk1 = 0
      );
    } else if (tx.req.kind == OP_TRIM_DIRTY) {
      if (!tx.isInplaceWrite && tx.extId >= 0) {
        MarkSpaceFree(tx.oldPaddr);
        paddrState[tx.newPaddr] = PADDR_ALLOC_COMMITTED;
        ext = cache[tx.extId];
        ext.paddr = tx.newPaddr;
        ext.dirty = false;
        ext.dirtyFrom = SeqNull();
        ext.version = 0;
        ext.modBlk0 = false;
        ext.modBlk1 = false;
        cache[tx.extId] = ext;
        lbaPaddr[tx.extId] = tx.newPaddr;
        extLastSeq[tx.extId] = tx.jStartSeq;
      } else if (tx.isInplaceWrite && tx.extId >= 0) {
        extLastSeq[tx.extId] = tx.jStartSeq;
      }
    }

    // Compute updated trimmer tails (transaction_manager.cc:915-917)
    oldDirty = OldestDirtyFrom();
    if (oldDirty.seg == -1) {
      newDirty = tx.jStartSeq;
    } else {
      newDirty = oldDirty;
    }
    if (SeqLt(newDirty, trimmerDirtyTail)) {
      newDirty = trimmerDirtyTail;
    }
    if (tx.req.kind == OP_TRIM_ALLOC) {
      newAlloc = tx.pendingNewAllocTail;
    } else if (!cfg.tailIncludeAlloc) {
      newAlloc = newDirty;
    } else {
      newAlloc = trimmerAllocTail;
    }

    // Decide whether CBJ writes the header block
    // @ceph-anchor circular_bounded_journal.cc:136-140
    needHeaderWrite = (tx.txSrc == TX_TRIM_DIRTY || tx.txSrc == TX_TRIM_ALLOC);
    if (cfg.fixMutateUpdatesCjsTail &&
        (SeqGt(newDirty, cjsHdr.dirtyTail) || SeqGt(newAlloc, cjsHdr.allocTail))) {
      needHeaderWrite = true;
    }

    if (!needHeaderWrite) {
      // BUG #4 path: transaction_manager.cc:915 updates trimmerDirtyTail,
      // while cjsHdr.dirtyTail is NOT updated!
      trimmerDirtyTail = newDirty;
      trimmerAllocTail = newAlloc;
      CheckpointTrimmedLba(newDirty);
      send tx.reply, eOpDone, (opId = tx.opId, ok = true);
      txns -= (txId);
      MaybeWakeSpaceWaiters();
      MaybeWakeDrainWaiters();
      return;
    }

    // The LBA tree / clean extents trimmed up to newDirty are durable on disk
    // once this trim record commits to CBJ (before write_header persists newDirty).
    CheckpointTrimmedLba(newDirty);

    headerGen = headerGen + 1;
    nextHdr = (
      dirtyTail = newDirty,
      allocTail = newAlloc,
      magic = cjsHdr.magic,
      crcOk = true,
      hdrGen = headerGen
    );

    if (!cfg.fixHeaderUpdateOrder) {
      // BUG #1: circular_bounded_journal.cc:132 + circular_journal_space.h:243
      // Both trimmerDirtyTail AND cjsHdr.dirtyTail are updated in memory BEFORE
      // write_header() hits persistent media!
      trimmerDirtyTail = newDirty;
      trimmerAllocTail = newAlloc;
      cjsHdr = nextHdr;
    }

    tx.pendingNewDirtyTail = newDirty;
    tx.pendingNewAllocTail = newAlloc;
    tx.pendingHdr = nextHdr;
    tx.stage = STAGE_WAIT_HEADER;

    nextIoId = nextIoId + 1;
    ioId = nextIoId;
    tx.ioId = ioId;
    txns[txId] = tx;

    hdrIoToTx[ioId] = txId;
    hdrIoEpoch[ioId] = bootEpoch;
    finalizeInProgress = true;

    fua = (!cfg.hasVwc) || cfg.fixNvmeFuaFlush;
    send dev, eDevWriteHeader, (
      reply = this,
      ioId = ioId,
      hdr = nextHdr,
      doubleBuffered = cfg.fixDoubleBufferedHeader,
      fua = fua
    );
    if (!cfg.fixHeaderUpdateOrder) {
      MaybeWakeSpaceWaiters();
    }
    MaybeWakeDrainWaiters();
  }

  // Exact 3-pass CircularBoundedJournal::replay() from persistent media
  // @ceph-anchor src/crimson/os/seastore/journal/circular_bounded_journal.cc:329-406
  // @ceph-anchor src/crimson/os/seastore/journal.cc:10-34 (scan_alloc_map)
  // @ceph-anchor src/crimson/os/seastore/cache.cc:2585-2704 (replay_delta)
  fun RunColdReplay(
    hdrA: tCbjHeader,
    hdrB: tCbjHeader,
    diskJ: seq[tJRecord],
    diskD: seq[tDataExtent]
  ) {
    var hdr: tCbjHeader;
    var oldTail: tSeq;
    var curDirtyTail: tSeq;
    var curAllocTail: tSeq;
    var newTail: tSeq;

    // Scanner state
    var cursorSeq: tSeq;
    var lastCommitted: tSeq;
    var rolled: bool;
    var doneScan: bool;
    var steps: int;
    var r: tJRecord;

    // Pass 2: alloc_map_t (paddr -> latest CLEAR seq)
    var allocMap: map[int, tSeq];

    // Pass 3: replayed cache & logical extents & post-replay crc_info
    var recPresent: seq[bool];
    var recPaddr: seq[int];
    var recBlk0: seq[int];
    var recBlk1: seq[int];
    var recTorn0: seq[bool];
    var recTorn1: seq[bool];
    var recVer: seq[int];
    var recDirty: seq[bool];
    var recDirtyFrom: seq[tSeq];
    var recModBlk0: seq[bool];
    var recModBlk1: seq[bool];
    var recLastSeq: seq[tSeq];
    var recCached: seq[bool]; // cached by paddr
    var recDataByPaddr: seq[tDataExtent];
    var recVerByPaddr: seq[int];
    var recDirtyByPaddr: seq[bool];
    var recDirtyFromByPaddr: seq[tSeq];
    var recMod0ByPaddr: seq[bool];
    var recMod1ByPaddr: seq[bool];
    var crcCheckHas: seq[bool];
    var crcCheckExp: seq[int];
    var crcCheckExtId: seq[int];
    var i: int;
    var curCrc: int;
    var extD: tDataExtent;
    var skipByAllocMap: bool;
    var replayedSeq: tSeq;

    // Step 0: read_header()
    // @ceph-anchor circular_journal_space.cc:178-216 + circular_bounded_journal.cc:337-341
    if (!cfg.fixDoubleBufferedHeader) {
      if (!hdrA.crcOk) {
        announce eSpecAbort, "read_header returned nullopt: unchecked *p dereference on torn CBJ header";
        return;
      }
      hdr = hdrA;
    } else {
      if (hdrA.crcOk && hdrB.crcOk) {
        if (hdrA.hdrGen >= hdrB.hdrGen) { hdr = hdrA; } else { hdr = hdrB; }
      } else if (hdrA.crcOk) {
        hdr = hdrA;
      } else if (hdrB.crcOk) {
        hdr = hdrB;
      } else {
        announce eSpecAbort, "both A/B CBJ headers corrupted";
        return;
      }
    }

    cjsHdr = hdr;
    curDirtyTail = hdr.dirtyTail;
    curAllocTail = hdr.allocTail;
    oldTail = SeqMin(curDirtyTail, curAllocTail);
    writtenTo = oldTail;

    // =========================================================================
    // PASS 1: find_tail (scan_valid_record_delta starting at oldTail)
    // =========================================================================
    cursorSeq = oldTail;
    lastCommitted = SeqNull();
    rolled = false;
    doneScan = false;
    steps = 0;
    while (!doneScan && steps < 24) {
      steps = steps + 1;
      if (cursorSeq.off >= 8 ||
          (cfg.fixRollReplayOverlap && rolled && cursorSeq.off >= oldTail.off)) {
        if (!rolled) {
          cursorSeq = (seg = cursorSeq.seg + 1, off = 0);
          rolled = true;
        } else {
          doneScan = true;
        }
      } else {
        r = diskJ[cursorSeq.off];
        if (!r.present || r.torn || r.magic != hdr.magic ||
            IsRecordSeqInvalid(cursorSeq, lastCommitted, r)) {
          if (!rolled) {
            cursorSeq = (seg = cursorSeq.seg + 1, off = 0);
            rolled = true;
          } else {
            doneScan = true;
          }
        } else {
          // Valid record group found!
          if (r.committedTo.seg != -1 &&
              (lastCommitted.seg == -1 || SeqGt(r.committedTo, lastCommitted))) {
            lastCommitted = r.committedTo;
          }
          if (r.hasTailDelta) {
            if (SeqGt(r.tailDirty, curDirtyTail)) {
              curDirtyTail = r.tailDirty;
            }
            if (SeqLe(curAllocTail, r.tailAlloc)) {
              curAllocTail = r.tailAlloc;
            }
          }
          writtenTo = (seg = cursorSeq.seg, off = cursorSeq.off + 1);
          cursorSeq = (seg = cursorSeq.seg, off = cursorSeq.off + 1);
        }
      }
    }

    cjsHdr.dirtyTail = curDirtyTail;
    cjsHdr.allocTail = curAllocTail;
    newTail = SeqMin(curDirtyTail, curAllocTail);

    // =========================================================================
    // PASS 2: scan_alloc_map (journal.cc:10-34, starts at newTail)
    // =========================================================================
    allocMap = default(map[int, tSeq]);
    cursorSeq = newTail;
    lastCommitted = SeqNull();
    rolled = false;
    doneScan = false;
    steps = 0;
    while (!doneScan && steps < 24) {
      steps = steps + 1;
      if (cursorSeq.off >= 8 ||
          (cfg.fixRollReplayOverlap && rolled && cursorSeq.off >= newTail.off)) {
        if (!rolled) {
          cursorSeq = (seg = cursorSeq.seg + 1, off = 0);
          rolled = true;
        } else {
          doneScan = true;
        }
      } else {
        r = diskJ[cursorSeq.off];
        if (!r.present || r.torn || r.magic != hdr.magic ||
            IsRecordSeqInvalid(cursorSeq, lastCommitted, r)) {
          if (!rolled) {
            cursorSeq = (seg = cursorSeq.seg + 1, off = 0);
            rolled = true;
          } else {
            doneScan = true;
          }
        } else {
          if (r.committedTo.seg != -1 &&
              (lastCommitted.seg == -1 || SeqGt(r.committedTo, lastCommitted))) {
            lastCommitted = r.committedTo;
          }
          if (r.hasRetire && r.retirePaddr >= 0) {
            allocMap[r.retirePaddr] = cursorSeq;
          }
          cursorSeq = (seg = cursorSeq.seg, off = cursorSeq.off + 1);
        }
      }
    }

    // =========================================================================
    // PASS 3: Replay deltas (circular_bounded_journal.cc:365-395, starts at oldTail)
    // =========================================================================
    recPresent = default(seq[bool]);
    recPaddr = default(seq[int]);
    recBlk0 = default(seq[int]);
    recBlk1 = default(seq[int]);
    recTorn0 = default(seq[bool]);
    recTorn1 = default(seq[bool]);
    recVer = default(seq[int]);
    recDirty = default(seq[bool]);
    recDirtyFrom = default(seq[tSeq]);
    recModBlk0 = default(seq[bool]);
    recModBlk1 = default(seq[bool]);
    recLastSeq = default(seq[tSeq]);
    i = 0;
    while (i < 2) {
      recPresent += (i, false);
      recPaddr += (i, -1);
      recBlk0 += (i, 0);
      recBlk1 += (i, 0);
      recTorn0 += (i, false);
      recTorn1 += (i, false);
      recVer += (i, 0);
      recDirty += (i, false);
      recDirtyFrom += (i, SeqNull());
      recModBlk0 += (i, false);
      recModBlk1 += (i, false);
      recLastSeq += (i, SeqNull());
      i = i + 1;
    }

    recCached = default(seq[bool]);
    recDataByPaddr = default(seq[tDataExtent]);
    recVerByPaddr = default(seq[int]);
    recDirtyByPaddr = default(seq[bool]);
    recDirtyFromByPaddr = default(seq[tSeq]);
    recMod0ByPaddr = default(seq[bool]);
    recMod1ByPaddr = default(seq[bool]);
    crcCheckHas = default(seq[bool]);
    crcCheckExp = default(seq[int]);
    crcCheckExtId = default(seq[int]);
    i = 0;
    while (i < 4) {
      recCached += (i, false);
      recDataByPaddr += (i, diskD[i]);
      recVerByPaddr += (i, 0);
      recDirtyByPaddr += (i, false);
      recDirtyFromByPaddr += (i, SeqNull());
      recMod0ByPaddr += (i, false);
      recMod1ByPaddr += (i, false);
      crcCheckHas += (i, false);
      crcCheckExp += (i, 0);
      crcCheckExtId += (i, -1);
      i = i + 1;
    }

    // Start from pre-journal persisted LBA state? Wait: all creations/retires
    // since mkfs are tracked; for extents trimmed before oldTail, their persisted
    // mapping survives in the LBA tree on disk (modeled by pre-crash lbaPaddr
    // ONLY for extents whose creation was committed before oldTail).
    // Wait: to catch lost writes accurately, we track `persistedBeforeOldTail`!
    // We seed recPresent/recPaddr from records strictly < oldTail ONLY IF committed
    // before oldTail, i.e., we reconstruct cleanly from journal + on-disk data!
    // Specifically: if an extent was created in a record at seq < oldTail (and not
    // retired before oldTail), its LBA entry is already on disk, so Pass 3 loads
    // its bytes from diskD[paddr].
    i = 0;
    while (i < 2) {
      if (lbaPaddr[i] >= 0 && oldTail.seg >= 0 && (oldTail.seg > 0 || oldTail.off > 0)) {
        // Seed LBA-persisted mapping for extents already trimmed prior to oldTail
        // ONLY if the mapping wasn't solely from an uncommitted / post-oldTail create.
        // We check whether diskD[lbaPaddr[i]] has valid data; any post-oldTail creates
        // will overwrite or be replayed below.
        // Note: if Pass 1 stopped early at oldTail (Bug #1!), post-oldTail creates are
        // NOT in LBA yet, so we must NOT leak volatile RAM lbaPaddr into cold replay!
      }
      i = i + 1;
    }

    cursorSeq = oldTail;
    lastCommitted = SeqNull();
    rolled = false;
    doneScan = false;
    steps = 0;
    while (!doneScan && steps < 24) {
      steps = steps + 1;
      if (cursorSeq.off >= 8 ||
          (cfg.fixRollReplayOverlap && rolled && cursorSeq.off >= oldTail.off)) {
        if (!rolled) {
          cursorSeq = (seg = cursorSeq.seg + 1, off = 0);
          rolled = true;
        } else {
          doneScan = true;
        }
      } else {
        r = diskJ[cursorSeq.off];
        if (!r.present || r.torn || r.magic != hdr.magic ||
            IsRecordSeqInvalid(cursorSeq, lastCommitted, r)) {
          if (!rolled) {
            cursorSeq = (seg = cursorSeq.seg + 1, off = 0);
            rolled = true;
          } else {
            doneScan = true;
          }
        } else {
          replayedSeq = cursorSeq;
          if (r.committedTo.seg != -1 &&
              (lastCommitted.seg == -1 || SeqGt(r.committedTo, lastCommitted))) {
            lastCommitted = r.committedTo;
          }

          // Skip deltas/creates for retired paddrs via allocMap (circular_bounded_journal.cc:370-371)
          skipByAllocMap = false;
          if ((r.hasDelta || r.hasCreate) && r.paddr >= 0 && (r.paddr in allocMap)) {
            if (SeqGt(allocMap[r.paddr], replayedSeq)) {
              skipByAllocMap = true;
            }
          }

          if (!skipByAllocMap) {
            // Replay retire (LBA removal)
            if (r.hasRetire && r.retireExtId >= 0) {
              if (!SeqLt(replayedSeq, curDirtyTail)) {
                recPresent[r.retireExtId] = false;
                recPaddr[r.retireExtId] = -1;
                recDirty[r.retireExtId] = false;
                recDirtyFrom[r.retireExtId] = SeqNull();
                recModBlk0[r.retireExtId] = false;
                recModBlk1[r.retireExtId] = false;
                recLastSeq[r.retireExtId] = replayedSeq;
              }
            }

            // Replay OOL extent creation (LBA insert pointing to diskD[r.paddr])
            if (r.hasCreate && r.extId >= 0) {
              if (!SeqLt(replayedSeq, curDirtyTail)) {
                recPresent[r.extId] = true;
                recPaddr[r.extId] = r.paddr;
                extD = diskD[r.paddr];
                recDataByPaddr[r.paddr] = extD;
                recCached[r.paddr] = true;
                recVerByPaddr[r.paddr] = 0;
                recDirtyByPaddr[r.paddr] = false;
                recDirtyFromByPaddr[r.paddr] = SeqNull();
                recMod0ByPaddr[r.paddr] = false;
                recMod1ByPaddr[r.paddr] = false;
                recBlk0[r.extId] = extD.blk0;
                recBlk1[r.extId] = extD.blk1;
                recTorn0[r.extId] = extD.torn0;
                recTorn1[r.extId] = extD.torn1;
                recVer[r.extId] = 0;
                recDirty[r.extId] = false;
                recDirtyFrom[r.extId] = SeqNull();
                recModBlk0[r.extId] = false;
                recModBlk1[r.extId] = false;
                recLastSeq[r.extId] = replayedSeq;
                // Verify OOL extent CRC on cold read (catches VWC reordering where CBJ
                // landed without OOL data!)
                curCrc = CalcExtentCrc(extD.blk0, extD.blk1, extD.torn0, extD.torn1);
                if (curCrc != r.finalCrc) {
                  announce eSpecAbort, "OOL extent CRC mismatch on mount (CBJ committed before OOL data reached disk)";
                  return;
                }
              }
            }

            // Replay delta (cache.cc:2601-2703)
            if (r.hasDelta && r.extId >= 0 && r.paddr >= 0) {
              if (!SeqLt(replayedSeq, curDirtyTail)) {
                if (r.pversion == 0 && !recCached[r.paddr]) {
                  // Load from RBM disk
                  recDataByPaddr[r.paddr] = diskD[r.paddr];
                  recCached[r.paddr] = true;
                  recVerByPaddr[r.paddr] = 0;
                }
                if (recCached[r.paddr]) {
                  extD = recDataByPaddr[r.paddr];
                  if (!r.isInplaceType) {
                    // cache.cc:2677-2681: strict prev_crc + version check
                    curCrc = CalcExtentCrc(extD.blk0, extD.blk1, extD.torn0, extD.torn1);
                    if (curCrc != r.prevCrc || recVerByPaddr[r.paddr] != r.pversion) {
                      announce eSpecAbort, "Cache::replay_delta ceph_assert_always prev_crc/pversion mismatch (duplicate replay or overwritten block)";
                      return;
                    }
                  }
                  // Apply delta
                  if (r.deltaBlk == 0 || r.deltaBlk == 2) {
                    extD.blk0 = r.deltaVal0;
                    extD.torn0 = false;
                  }
                  if (r.deltaBlk == 1 || r.deltaBlk == 2) {
                    extD.blk1 = r.deltaVal1;
                    extD.torn1 = false;
                  }
                  recDataByPaddr[r.paddr] = extD;
                  recVerByPaddr[r.paddr] = recVerByPaddr[r.paddr] + 1;
                  if (!recDirtyByPaddr[r.paddr]) {
                    recDirtyByPaddr[r.paddr] = true;
                    recDirtyFromByPaddr[r.paddr] = replayedSeq;
                  }
                  if (r.deltaBlk == 0 || r.deltaBlk == 2) {
                    recMod0ByPaddr[r.paddr] = true;
                  }
                  if (r.deltaBlk == 1 || r.deltaBlk == 2) {
                    recMod1ByPaddr[r.paddr] = true;
                  }

                  if (!r.isInplaceType) {
                    curCrc = CalcExtentCrc(extD.blk0, extD.blk1, extD.torn0, extD.torn1);
                    if (curCrc != r.finalCrc) {
                      announce eSpecAbort, "Cache::replay_delta ceph_assert_always final_crc mismatch";
                      return;
                    }
                  } else {
                    // Record for post-replay CRC check (circular_bounded_journal.cc:380-394)
                    crcCheckHas[r.paddr] = true;
                    crcCheckExp[r.paddr] = r.finalCrc;
                    crcCheckExtId[r.paddr] = r.extId;
                  }

                  recPresent[r.extId] = true;
                  recPaddr[r.extId] = r.paddr;
                  recBlk0[r.extId] = extD.blk0;
                  recBlk1[r.extId] = extD.blk1;
                  recTorn0[r.extId] = extD.torn0;
                  recTorn1[r.extId] = extD.torn1;
                  recVer[r.extId] = recVerByPaddr[r.paddr];
                  recDirty[r.extId] = recDirtyByPaddr[r.paddr];
                  recDirtyFrom[r.extId] = recDirtyFromByPaddr[r.paddr];
                  recModBlk0[r.extId] = recMod0ByPaddr[r.paddr];
                  recModBlk1[r.extId] = recMod1ByPaddr[r.paddr];
                  recLastSeq[r.extId] = replayedSeq;
                }
              }
            }
          }

          cursorSeq = (seg = cursorSeq.seg, off = cursorSeq.off + 1);
        }
      }
    }

    // Post-replay inplace-rewrite CRC verification (circular_bounded_journal.cc:392-394)
    i = 0;
    while (i < 4) {
      if (crcCheckHas[i]) {
        extD = recDataByPaddr[i];
        curCrc = CalcExtentCrc(extD.blk0, extD.blk1, extD.torn0, extD.torn1);
        if (curCrc != crcCheckExp[i]) {
          announce eSpecAbort, "CircularBoundedJournal::replay ceph_assert_always inplace-rewrite final_crc mismatch";
          return;
        }
      }
      i = i + 1;
    }

    // Restore trimmed-before-curDirtyTail extents from durable disk data (LBA tree)
    // ONLY for extents whose last state was committed & trimmed AT OR BEFORE curDirtyTail!
    // Wait: if curDirtyTail moved past an extent's creation/trim, its data lives in diskD[paddr]
    // and its LBA mapping lives on disk; we track durableTrimmedLba[] separately so we NEVER
    // accidentally leak un-trimmed volatile state!
    i = 0;
    while (i < 2) {
      if (!recPresent[i] && durTrimmedPresent[i] && SeqLe(durTrimmedAtSeq[i], curDirtyTail)) {
        // Check if a record >= curDirtyTail retired it (already reflected in recPresent=false)
        // Only restore if NOT retired in [curDirtyTail .. end]
        if (!WasRetiredInReplay(i, oldTail, curDirtyTail, hdr, diskJ)) {
          extD = diskD[durTrimmedPaddr[i]];
          recPresent[i] = true;
          recPaddr[i] = durTrimmedPaddr[i];
          recBlk0[i] = extD.blk0;
          recBlk1[i] = extD.blk1;
          recTorn0[i] = extD.torn0;
          recTorn1[i] = extD.torn1;
          recDirty[i] = false;
          recDirtyFrom[i] = SeqNull();
          recModBlk0[i] = false;
          recModBlk1[i] = false;
          recLastSeq[i] = durTrimmedAtSeq[i];
        }
      }
      i = i + 1;
    }

    // Repopulate post-mount volatile RAM state so post-mount reads, writes, and
    // repeated powerloss operate on the exact replayed state!
    // @ceph-anchor circular_bounded_journal.cc:397-405 + transaction_manager.cc:139-154
    headerGen = hdr.hdrGen;
    if (writtenTo.seg > 0 || writtenTo.off > 0) {
      committedTo = writtenTo;
    } else {
      committedTo = SeqNull();
    }
    trimmerHead = writtenTo;
    trimmerDirtyTail = curDirtyTail;
    trimmerAllocTail = curAllocTail;

    i = 0;
    while (i < 2) {
      if (recPresent[i]) {
        cache[i] = (
          present = true,
          paddr = recPaddr[i],
          blk0 = recBlk0[i],
          blk1 = recBlk1[i],
          dirty = recDirty[i],
          dirtyFrom = recDirtyFrom[i],
          version = recVer[i],
          modBlk0 = recModBlk0[i],
          modBlk1 = recModBlk1[i],
          isInplaceType = cfg.deltaOverwriteEnabled,
          ioWait = false
        );
        lbaPaddr[i] = recPaddr[i];
        if (recPaddr[i] >= 0 && recPaddr[i] < 4) {
          paddrState[recPaddr[i]] = PADDR_ALLOC_COMMITTED;
        }
        extLastSeq[i] = recLastSeq[i];
        if (!recDirty[i] && SeqLe(recLastSeq[i], curDirtyTail)) {
          durTrimmedPresent[i] = true;
          durTrimmedPaddr[i] = recPaddr[i];
          durTrimmedAtSeq[i] = curDirtyTail;
        } else if (!recDirty[i] || (durTrimmedPresent[i] && durTrimmedPaddr[i] != recPaddr[i])) {
          durTrimmedPresent[i] = false;
          durTrimmedPaddr[i] = -1;
          durTrimmedAtSeq[i] = SeqNull();
        }
      } else {
        cache[i] = (
          present = false,
          paddr = -1,
          blk0 = 0,
          blk1 = 0,
          dirty = false,
          dirtyFrom = SeqNull(),
          version = 0,
          modBlk0 = false,
          modBlk1 = false,
          isInplaceType = false,
          ioWait = false
        );
        lbaPaddr[i] = -1;
        extLastSeq[i] = SeqNull();
        durTrimmedPresent[i] = false;
        durTrimmedPaddr[i] = -1;
        durTrimmedAtSeq[i] = SeqNull();
      }
      i = i + 1;
    }

    // Publish recovered state to safety monitor!
    i = 0;
    while (i < 2) {
      announce eSpecPostCrashExt, (
        extId = i,
        present = recPresent[i],
        blk0 = recBlk0[i],
        blk1 = recBlk1[i],
        torn = (recTorn0[i] || recTorn1[i])
      );
      i = i + 1;
    }
  }

  // Persisted LBA checkpoints for extents that were cleanly written/trimmed to disk
  // (represents the on-disk LBA tree nodes persisted once dirty_tail advances past extLastSeq)
  var durTrimmedPresent: seq[bool];
  var durTrimmedPaddr: seq[int];
  var durTrimmedAtSeq: seq[tSeq];
  var extLastSeq: seq[tSeq];

  fun WasRetiredInReplay(
    extId: int,
    oldTail: tSeq,
    curDirtyTail: tSeq,
    hdr: tCbjHeader,
    diskJ: seq[tJRecord]
  ): bool {
    var cursorSeq: tSeq;
    var lastCommitted: tSeq;
    var rolled: bool;
    var doneScan: bool;
    var steps: int;
    var r: tJRecord;
    var retired: bool;

    cursorSeq = oldTail;
    lastCommitted = SeqNull();
    rolled = false;
    doneScan = false;
    steps = 0;
    retired = false;
    while (!doneScan && steps < 24) {
      steps = steps + 1;
      if (cursorSeq.off >= 8 ||
          (cfg.fixRollReplayOverlap && rolled && cursorSeq.off >= oldTail.off)) {
        if (!rolled) {
          cursorSeq = (seg = cursorSeq.seg + 1, off = 0);
          rolled = true;
        } else {
          doneScan = true;
        }
      } else {
        r = diskJ[cursorSeq.off];
        if (!r.present || r.torn || r.magic != hdr.magic ||
            IsRecordSeqInvalid(cursorSeq, lastCommitted, r)) {
          if (!rolled) {
            cursorSeq = (seg = cursorSeq.seg + 1, off = 0);
            rolled = true;
          } else {
            doneScan = true;
          }
        } else {
          if (r.committedTo.seg != -1 &&
              (lastCommitted.seg == -1 || SeqGt(r.committedTo, lastCommitted))) {
            lastCommitted = r.committedTo;
          }
          if (!SeqLt(cursorSeq, curDirtyTail)) {
            if (r.hasRetire && r.retireExtId == extId) {
              retired = true;
            }
            if (r.hasCreate && r.extId == extId) {
              retired = false;
            }
          }
          cursorSeq = (seg = cursorSeq.seg, off = cursorSeq.off + 1);
        }
      }
    }
    return retired;
  }

  // Record an LBA checkpoint whenever dirty_tail advances past a clean extent.
  // An extent created/modified at extLastSeq[i] is ONLY in the pre-dirtyTail LBA tree
  // once curDirtyTail reaches AT LEAST extLastSeq[i] (never before its own creation seq!).
  fun CheckpointTrimmedLba(dirtyTailSeq: tSeq) {
    var i: int;
    var reqSeq: tSeq;
    i = 0;
    while (i < 2) {
      if (cache[i].present && !cache[i].dirty) {
        reqSeq = SeqMax(dirtyTailSeq, extLastSeq[i]);
        if (!durTrimmedPresent[i] || durTrimmedPaddr[i] != cache[i].paddr) {
          durTrimmedPresent[i] = true;
          durTrimmedPaddr[i] = cache[i].paddr;
          durTrimmedAtSeq[i] = reqSeq;
        }
      } else if (!cache[i].present) {
        if (durTrimmedPresent[i]) {
          durTrimmedPresent[i] = false;
          durTrimmedPaddr[i] = -1;
          durTrimmedAtSeq[i] = SeqMax(dirtyTailSeq, extLastSeq[i]);
        }
      }
      i = i + 1;
    }
  }

  start state Running {
    entry (p: (cfg: tCfg, dev: BlockDevice)) {
      var i: int;
      cfg = p.cfg;
      dev = p.dev;
      bootEpoch = 0;
      nextTxId = 0;
      nextIoId = 0;
      headerGen = 0;
      inPowerLoss = false;

      durTrimmedPresent = default(seq[bool]);
      durTrimmedPaddr = default(seq[int]);
      durTrimmedAtSeq = default(seq[tSeq]);
      extLastSeq = default(seq[tSeq]);
      i = 0;
      while (i < 2) {
        durTrimmedPresent += (i, false);
        durTrimmedPaddr += (i, -1);
        durTrimmedAtSeq += (i, SeqNull());
        extLastSeq += (i, SeqNull());
        i = i + 1;
      }

      InitVolatileState();
    }

    on eRunOp do (op: (reply: machine, opId: int, req: tOpReq)) {
      var txId: int;
      var ioId: int;
      var paddr: int;
      var ext: tCacheExt;
      var fua: bool;
      var tx: tActiveTx;
      var targetExt: int;
      var wBlk0: bool;
      var wBlk1: bool;
      var touchesUnj: bool;
      var newB0: int;
      var newB1: int;
      var noTargetOldDirty: tSeq;
      var noTargetNewDirty: tSeq;
      var srcExt: int;
      var semB0: int;
      var semB1: int;
      var useDeltaC: bool;

      if (inPowerLoss) {
        send op.reply, eOpDone, (opId = op.opId, ok = false);
        return;
      }

      // Handle OP_POWERLOSS_MOUNT
      if (op.req.kind == OP_POWERLOSS_MOUNT) {
        inPowerLoss = true;
        bootEpoch = bootEpoch + 1;
        pendingCrashReply = op.reply;
        pendingCrashOpId = op.opId;
        send dev, eDevPowerLoss, this;
        return;
      }

      // Handle OP_REMOUNT (clean mount after clean OP_UMOUNT)
      if (op.req.kind == OP_REMOUNT) {
        if (!storeClosed || hasPendingRemount) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        hasPendingRemount = true;
        pendingRemountReply = op.reply;
        pendingRemountOpId = op.opId;
        send dev, eDevReadAll, this;
        return;
      }

      // Handle OP_UMOUNT (#83624: SIGTERM shutdown -> SeaStore::umount -> TM::close -> CBJ::close -> RS::close)
      // @ceph-anchor src/crimson/os/seastore/seastore.cc:863-880,2147
      // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:221-236
      // @ceph-anchor src/crimson/os/seastore/journal/circular_bounded_journal.cc:60-63
      // @ceph-anchor src/crimson/os/seastore/journal/record_submitter.cc:462-475
      if (op.req.kind == OP_UMOUNT) {
        if (storeClosed || storeClosing || hasPendingUmount) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (!cfg.fixUmountDrain) {
          // Upstream bug #83624: SeaStore::Shard::umount() + TransactionManager::close()
          // stop background cleaner ONLY, then call Cache::close() & RecordSubmitter::close()
          // WITHOUT draining in-flight user transactions / write_pipeline / CBJ!
          DoCloseStore(op.reply, op.opId);
          return;
        }
        // Fix: reject new client ops, drain write_pipeline / in-flight IOs to RS_IDLE,
        // flush VWC if present, THEN Cache::close() + RecordSubmitter::close()!
        storeClosing = true;
        hasPendingUmount = true;
        pendingUmountReply = op.reply;
        pendingUmountOpId = op.opId;
        MaybeFinishUmount();
        return;
      }

      if (storeClosing || storeClosed) {
        send op.reply, eOpDone, (opId = op.opId, ok = false);
        return;
      }

      // Handle OP_READ_VERIFY (cold read from RBM disk + live dirty cache overlay)
      if (op.req.kind == OP_READ_VERIFY) {
        hasPendingRead = true;
        pendingReadReply = op.reply;
        pendingReadOpId = op.opId;
        pendingReadExtId = op.req.extId;
        send dev, eDevReadAll, this;
        return;
      }

      // Handle OP_FLUSH
      // @ceph-anchor src/crimson/os/seastore/journal/circular_bounded_journal.h:89-94
      if (op.req.kind == OP_FLUSH) {
        if (!cfg.fixCbjFlush) {
          // BUG #5: CircularBoundedJournal::flush() is literally `// TODO return seastar::now();`!
          announce eSpecFlushDone, true;
          send op.reply, eOpDone, (opId = op.opId, ok = true);
          return;
        }
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = TX_MUTATE, stage = STAGE_WAIT_FLUSH, conflicted = false,
          extId = -1, newPaddr = -1, oldPaddr = -1, isInplaceWrite = false,
          touchesUnjournaled = false, newBlk0 = 0, newBlk1 = 0,
          semBlk0 = 0, semBlk1 = 0, useDeltaClone = false,
          rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
          pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
          pendingHdr = cjsHdr, ioId = -1
        );
        txns[txId] = tx;
        if (numOutstandingJIo > 0 || sizeof(dataIoToTx) > 0 || sizeof(hdrIoToTx) > 0 || sizeof(finalizeOrder) > 0) {
          flushWaiters += (sizeof(flushWaiters), txId);
        } else if (cfg.hasVwc) {
          nextIoId = nextIoId + 1;
          tx.ioId = nextIoId;
          txns[txId] = tx;
          flushIoEpoch[nextIoId] = bootEpoch;
          send dev, eDevFlush, (reply = this, ioId = nextIoId);
        } else {
          announce eSpecFlushDone, true;
          send op.reply, eOpDone, (opId = op.opId, ok = true);
          txns -= (txId);
          MaybeFinishUmount();
        }
        return;
      }

      // Handle OP_CREATE_EXT
      if (op.req.kind == OP_CREATE_EXT) {
        if (cache[op.req.extId].present) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (cfg.hasSecondarySegmented && ShouldBlockIoOnClean()) {
          cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
          MaybeWakeBgCleaner();
          return;
        }
        paddr = AllocPaddr();
        if (paddr < 0) {
          if (cfg.hasSecondarySegmented && HasReclaimableSegment()) {
            if (!cleanerIsRbm) {
              cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
              MaybeWakeBgCleaner();
              return;
            }
            announce eSpecAbort, "Secondary segmented device out of space: make_transaction_manager dropped sms and instantiated RBMCleaner instead of SegmentCleaner";
          }
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        announce eSpecQueueExt, (
          extId = op.req.extId, present = true, blk0 = op.req.val0, blk1 = op.req.val1
        );
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        nextIoId = nextIoId + 1;
        ioId = nextIoId;
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = TX_MUTATE, stage = STAGE_WAIT_OOL, conflicted = false,
          extId = op.req.extId, newPaddr = paddr, oldPaddr = -1,
          isInplaceWrite = false, touchesUnjournaled = false,
          newBlk0 = op.req.val0, newBlk1 = op.req.val1,
          semBlk0 = op.req.val0, semBlk1 = op.req.val1, useDeltaClone = false,
          rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
          pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
          pendingHdr = cjsHdr, ioId = ioId
        );
        txns[txId] = tx;
        dataIoToTx[ioId] = txId;
        dataIoEpoch[ioId] = bootEpoch;
        fua = (!cfg.hasVwc) || cfg.fixNvmeFuaFlush;
        send dev, eDevWriteData, (
          reply = this, ioId = ioId, paddr = paddr,
          writeBlk0 = true, writeBlk1 = true,
          val0 = op.req.val0, val1 = op.req.val1,
          isInplace = false, touchesUnjournaled = false, fua = fua
        );
        return;
      }

      // Handle OP_DELTA_OVERWRITE
      if (op.req.kind == OP_DELTA_OVERWRITE) {
        ext = cache[op.req.extId];
        if (!ext.present) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        newB0 = ext.blk0;
        newB1 = ext.blk1;
        if (op.req.blk == 0 || op.req.blk == 2) { newB0 = op.req.val0; }
        if (op.req.blk == 1 || op.req.blk == 2) { newB1 = op.req.val1; }
        announce eSpecQueueExt, (
          extId = op.req.extId, present = true, blk0 = newB0, blk1 = newB1
        );
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = TX_MUTATE, stage = STAGE_WAIT_JOURNAL, conflicted = false,
          extId = op.req.extId, newPaddr = -1, oldPaddr = ext.paddr,
          isInplaceWrite = false, touchesUnjournaled = false,
          newBlk0 = newB0, newBlk1 = newB1,
          semBlk0 = newB0, semBlk1 = newB1, useDeltaClone = false,
          rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
          pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
          pendingHdr = cjsHdr, ioId = -1
        );
        txns[txId] = tx;
        PrepareAndSubmitJournal(txId);
        return;
      }

      // Handle OP_CLONERANGE (ObjectDataHandler::clone_range via get_edge_handle_policy)
      // @ceph-anchor src/crimson/os/seastore/object_data_handler.h:478-514
      // @ceph-anchor src/crimson/os/seastore/object_data_handler.cc:238-268,1073-1081,1289-1355
      if (op.req.kind == OP_CLONERANGE) {
        srcExt = op.req.val0;
        if (srcExt < 0 || srcExt >= 2 || op.req.extId < 0 || op.req.extId >= 2 ||
            srcExt == op.req.extId || !cache[srcExt].present || !cache[op.req.extId].present) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        ext = cache[op.req.extId];
        semB0 = cache[srcExt].blk0;
        semB1 = cache[srcExt].blk1;
        // Upstream bug: get_edge_handle_policy() omits op_type == OP_CLONERANGE, so when
        // deltaOverwriteEnabled (len <= seastore_data_delta_based_overwrite), it picks
        // DELTA_BASED_PUNCH -> delta_based_overwrite(..., data.bl=nullopt) -> bl.append_zero()!
        useDeltaC = (!cfg.fixCloneRangePolicy) && cfg.deltaOverwriteEnabled;
        if (useDeltaC) {
          announce eSpecQueueExt, (
            extId = op.req.extId, present = true, blk0 = semB0, blk1 = semB1
          );
          nextTxId = nextTxId + 1;
          txId = nextTxId;
          tx = (
            txId = txId, opId = op.opId, reply = op.reply, req = op.req,
            txSrc = TX_MUTATE, stage = STAGE_WAIT_JOURNAL, conflicted = false,
            extId = op.req.extId, newPaddr = -1, oldPaddr = ext.paddr,
            isInplaceWrite = false, touchesUnjournaled = false,
            newBlk0 = 0, newBlk1 = 0,
            semBlk0 = semB0, semBlk1 = semB1, useDeltaClone = true,
            rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
            pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
            pendingHdr = cjsHdr, ioId = -1
          );
          txns[txId] = tx;
          PrepareAndSubmitJournal(txId);
          return;
        }
        if (cfg.hasSecondarySegmented && ShouldBlockIoOnClean()) {
          cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
          MaybeWakeBgCleaner();
          return;
        }
        paddr = AllocPaddr();
        if (paddr < 0) {
          if (cfg.hasSecondarySegmented && HasReclaimableSegment()) {
            if (!cleanerIsRbm) {
              cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
              MaybeWakeBgCleaner();
              return;
            }
            announce eSpecAbort, "Secondary segmented device out of space: make_transaction_manager dropped sms and instantiated RBMCleaner instead of SegmentCleaner";
          }
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        announce eSpecQueueExt, (
          extId = op.req.extId, present = true, blk0 = semB0, blk1 = semB1
        );
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        nextIoId = nextIoId + 1;
        ioId = nextIoId;
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = TX_MUTATE, stage = STAGE_WAIT_OOL, conflicted = false,
          extId = op.req.extId, newPaddr = paddr, oldPaddr = ext.paddr,
          isInplaceWrite = false, touchesUnjournaled = false,
          newBlk0 = semB0, newBlk1 = semB1,
          semBlk0 = semB0, semBlk1 = semB1, useDeltaClone = false,
          rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
          pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
          pendingHdr = cjsHdr, ioId = ioId
        );
        txns[txId] = tx;
        dataIoToTx[ioId] = txId;
        dataIoEpoch[ioId] = bootEpoch;
        fua = (!cfg.hasVwc) || cfg.fixNvmeFuaFlush;
        send dev, eDevWriteData, (
          reply = this, ioId = ioId, paddr = paddr,
          writeBlk0 = true, writeBlk1 = true,
          val0 = semB0, val1 = semB1,
          isInplace = false, touchesUnjournaled = false, fua = fua
        );
        return;
      }

      // Handle OP_WRITE_CLONERANGE: same-tx write(dst) [is_initial_pending()] + clone_range(src -> dst)
      // @ceph-anchor src/crimson/os/seastore/object_data_handler.h:491-501
      // @ceph-anchor src/crimson/os/seastore/object_data_handler.cc:685-711,1082-1086
      if (op.req.kind == OP_WRITE_CLONERANGE) {
        srcExt = op.req.val0;
        if (srcExt < 0 || srcExt >= 2 || op.req.extId < 0 || op.req.extId >= 2 ||
            srcExt == op.req.extId || !cache[srcExt].present) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (cfg.hasSecondarySegmented && ShouldBlockIoOnClean()) {
          cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
          MaybeWakeBgCleaner();
          return;
        }
        paddr = AllocPaddr();
        if (paddr < 0) {
          if (cfg.hasSecondarySegmented && HasReclaimableSegment()) {
            if (!cleanerIsRbm) {
              cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
              MaybeWakeBgCleaner();
              return;
            }
            announce eSpecAbort, "Secondary segmented device out of space: make_transaction_manager dropped sms and instantiated RBMCleaner instead of SegmentCleaner";
          }
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        semB0 = cache[srcExt].blk0;
        semB1 = cache[srcExt].blk1;
        if (!cfg.fixCloneRangePolicy) {
          // Upstream bug (even under default seastore_data_delta_based_overwrite == 0!):
          // edge_mapping.is_initial_pending() returns MERGE_INPLACE -> merge_into_mapping()
          // sees data.bl == std::nullopt -> bl.append_zero() -> zeroes dst!
          newB0 = 0;
          newB1 = 0;
        } else {
          newB0 = semB0;
          newB1 = semB1;
        }
        announce eSpecQueueExt, (
          extId = op.req.extId, present = true, blk0 = semB0, blk1 = semB1
        );
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        nextIoId = nextIoId + 1;
        ioId = nextIoId;
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = TX_MUTATE, stage = STAGE_WAIT_OOL, conflicted = false,
          extId = op.req.extId, newPaddr = paddr, oldPaddr = -1,
          isInplaceWrite = false, touchesUnjournaled = false,
          newBlk0 = newB0, newBlk1 = newB1,
          semBlk0 = semB0, semBlk1 = semB1, useDeltaClone = false,
          rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
          pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
          pendingHdr = cjsHdr, ioId = ioId
        );
        txns[txId] = tx;
        dataIoToTx[ioId] = txId;
        dataIoEpoch[ioId] = bootEpoch;
        fua = (!cfg.hasVwc) || cfg.fixNvmeFuaFlush;
        send dev, eDevWriteData, (
          reply = this, ioId = ioId, paddr = paddr,
          writeBlk0 = true, writeBlk1 = true,
          val0 = newB0, val1 = newB1,
          isInplace = false, touchesUnjournaled = false, fua = fua
        );
        return;
      }

      // Handle OP_REMAP_OVERWRITE
      if (op.req.kind == OP_REMAP_OVERWRITE) {
        ext = cache[op.req.extId];
        if (!ext.present) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (cfg.hasSecondarySegmented && ShouldBlockIoOnClean()) {
          cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
          MaybeWakeBgCleaner();
          return;
        }
        paddr = AllocPaddr();
        if (paddr < 0) {
          if (cfg.hasSecondarySegmented && HasReclaimableSegment()) {
            if (!cleanerIsRbm) {
              cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
              MaybeWakeBgCleaner();
              return;
            }
            announce eSpecAbort, "Secondary segmented device out of space: make_transaction_manager dropped sms and instantiated RBMCleaner instead of SegmentCleaner";
          }
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        newB0 = ext.blk0;
        newB1 = ext.blk1;
        if (op.req.blk == 0 || op.req.blk == 2) { newB0 = op.req.val0; }
        if (op.req.blk == 1 || op.req.blk == 2) { newB1 = op.req.val1; }
        announce eSpecQueueExt, (
          extId = op.req.extId, present = true, blk0 = newB0, blk1 = newB1
        );
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        nextIoId = nextIoId + 1;
        ioId = nextIoId;
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = TX_MUTATE, stage = STAGE_WAIT_OOL, conflicted = false,
          extId = op.req.extId, newPaddr = paddr, oldPaddr = ext.paddr,
          isInplaceWrite = false, touchesUnjournaled = false,
          newBlk0 = newB0, newBlk1 = newB1,
          semBlk0 = newB0, semBlk1 = newB1, useDeltaClone = false,
          rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
          pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
          pendingHdr = cjsHdr, ioId = ioId
        );
        txns[txId] = tx;
        dataIoToTx[ioId] = txId;
        dataIoEpoch[ioId] = bootEpoch;
        fua = (!cfg.hasVwc) || cfg.fixNvmeFuaFlush;
        send dev, eDevWriteData, (
          reply = this, ioId = ioId, paddr = paddr,
          writeBlk0 = true, writeBlk1 = true,
          val0 = newB0, val1 = newB1,
          isInplace = false, touchesUnjournaled = false, fua = fua
        );
        return;
      }

      // Handle OP_DELETE_EXT
      if (op.req.kind == OP_DELETE_EXT) {
        ext = cache[op.req.extId];
        if (!ext.present) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        announce eSpecQueueExt, (
          extId = op.req.extId, present = false, blk0 = 0, blk1 = 0
        );
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = TX_DELETE, stage = STAGE_WAIT_JOURNAL, conflicted = false,
          extId = op.req.extId, newPaddr = -1, oldPaddr = ext.paddr,
          isInplaceWrite = false, touchesUnjournaled = false,
          newBlk0 = 0, newBlk1 = 0,
          semBlk0 = 0, semBlk1 = 0, useDeltaClone = false,
          rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
          pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
          pendingHdr = cjsHdr, ioId = -1
        );
        txns[txId] = tx;
        PrepareAndSubmitJournal(txId);
        return;
      }

      // Handle OP_TRIM_DIRTY
      // @ceph-anchor src/crimson/os/seastore/transaction_manager.cc:1161-1167
      // @ceph-anchor src/crimson/os/seastore/extent_placement_manager.cc:1350-1392
      if (op.req.kind == OP_TRIM_DIRTY) {
        targetExt = op.req.extId;
        if (targetExt < 0) {
          // @ceph-anchor src/crimson/os/seastore/cache.cc:2706-2736:
          // Cache::get_next_dirty_extents always selects the OLDEST dirty_from extent first!
          if (cache[0].present && cache[0].dirty && cache[1].present && cache[1].dirty) {
            if (SeqLe(cache[0].dirtyFrom, cache[1].dirtyFrom)) {
              targetExt = 0;
            } else {
              targetExt = 1;
            }
          } else if (cache[0].present && cache[0].dirty) {
            targetExt = 0;
          } else if (cache[1].present && cache[1].dirty) {
            targetExt = 1;
          }
        }
        if (targetExt < 0 || !cache[targetExt].present || !cache[targetExt].dirty) {
          // Even if no dirty extent remains on targetExt, TRIM_DIRTY may still advance header tail,
          // MUST respect OldestDirtyFrom() of any other dirty extent (@ceph-anchor cache.cc:2044-2055)!
          noTargetOldDirty = OldestDirtyFrom();
          if (noTargetOldDirty.seg == -1) {
            noTargetNewDirty = trimmerHead;
          } else {
            noTargetNewDirty = noTargetOldDirty;
          }
          if (SeqLt(noTargetNewDirty, trimmerDirtyTail)) {
            noTargetNewDirty = trimmerDirtyTail;
          }
          nextTxId = nextTxId + 1;
          txId = nextTxId;
          tx = (
            txId = txId, opId = op.opId, reply = op.reply, req = op.req,
            txSrc = TX_TRIM_DIRTY, stage = STAGE_WAIT_JOURNAL, conflicted = false,
            extId = -1, newPaddr = -1, oldPaddr = -1,
            isInplaceWrite = false, touchesUnjournaled = false,
            newBlk0 = 0, newBlk1 = 0,
            semBlk0 = 0, semBlk1 = 0, useDeltaClone = false,
            rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
            pendingNewDirtyTail = noTargetNewDirty, pendingNewAllocTail = trimmerAllocTail,
            pendingHdr = cjsHdr, ioId = -1
          );
          tx.rec = EmptyRecord();
          tx.rec.txId = txId;
          tx.rec.txSrc = TX_TRIM_DIRTY;
          tx.rec.hasTailDelta = true;
          tx.rec.tailDirty = noTargetNewDirty;
          if (cfg.tailIncludeAlloc) {
            tx.rec.tailAlloc = trimmerAllocTail;
          } else {
            tx.rec.tailAlloc = noTargetNewDirty;
          }
          txns[txId] = tx;
          SubmitJournalRecord(txId);
          return;
        }

        ext = cache[targetExt];
        // @ceph-anchor cache.cc:2753: get_next_dirty_extents() waits on ext->wait_io()
        if (ext.ioWait) {
          send op.reply, eOpDone, (opId = op.opId, ok = false);
          return;
        }
        if (cfg.deltaOverwriteEnabled && ext.isInplaceType) {
          // In-place rewrite path!
          if (cfg.fixInplaceConflictGuard && inplaceIoCount[ext.paddr] > 0) {
            // Serialize inplace rewrites on the same paddr until prior IO finishes
            send op.reply, eOpDone, (opId = op.opId, ok = false);
            return;
          }
          wBlk0 = ext.modBlk0;
          wBlk1 = ext.modBlk1;
          touchesUnj = false;
          // BUG #8b/8c: extent_placement_manager.cc:1384 pushes ex->get_bptr()
          // instead of bp on adjacent merge (or get_modified_region spans unmodified
          // blocks without enforcing awupf)!
          if (!cfg.fixInplaceSafeWrites && (op.req.mergeAdjacent || cfg.allowMultiBlockTear)) {
            if (wBlk0 && !wBlk1) {
              wBlk1 = true;
              touchesUnj = true;
            } else if (!wBlk0 && wBlk1) {
              wBlk0 = true;
              touchesUnj = true;
            }
          }
          nextTxId = nextTxId + 1;
          txId = nextTxId;
          nextIoId = nextIoId + 1;
          ioId = nextIoId;
          tx = (
            txId = txId, opId = op.opId, reply = op.reply, req = op.req,
            txSrc = TX_TRIM_DIRTY, stage = STAGE_WAIT_OOL, conflicted = false,
            extId = targetExt, newPaddr = ext.paddr, oldPaddr = ext.paddr,
            isInplaceWrite = true, touchesUnjournaled = touchesUnj,
            newBlk0 = ext.blk0, newBlk1 = ext.blk1,
            semBlk0 = ext.blk0, semBlk1 = ext.blk1, useDeltaClone = false,
            rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
            pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
            pendingHdr = cjsHdr, ioId = ioId
          );
          txns[txId] = tx;
          dataIoToTx[ioId] = txId;
          dataIoEpoch[ioId] = bootEpoch;
          inplaceIoCount[ext.paddr] = inplaceIoCount[ext.paddr] + 1;
          fua = (!cfg.hasVwc) || cfg.fixNvmeFuaFlush;
          send dev, eDevWriteData, (
            reply = this, ioId = ioId, paddr = ext.paddr,
            writeBlk0 = wBlk0, writeBlk1 = wBlk1,
            val0 = ext.blk0, val1 = ext.blk1,
            isInplace = true, touchesUnjournaled = touchesUnj, fua = fua
          );
          return;
        // Remap rewrite path
        } else {
          if (cfg.hasSecondarySegmented && ShouldBlockIoOnClean()) {
            cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
            MaybeWakeBgCleaner();
            return;
          }
          paddr = AllocPaddr();
          if (paddr < 0) {
            if (cfg.hasSecondarySegmented && HasReclaimableSegment()) {
              if (!cleanerIsRbm) {
                cleanWaiters += (sizeof(cleanWaiters), (reply = op.reply, opId = op.opId, req = op.req));
                MaybeWakeBgCleaner();
                return;
              }
              announce eSpecAbort, "Secondary segmented device out of space: make_transaction_manager dropped sms and instantiated RBMCleaner instead of SegmentCleaner";
            }
            send op.reply, eOpDone, (opId = op.opId, ok = false);
            return;
          }
          nextTxId = nextTxId + 1;
          txId = nextTxId;
          nextIoId = nextIoId + 1;
          ioId = nextIoId;
          tx = (
            txId = txId, opId = op.opId, reply = op.reply, req = op.req,
            txSrc = TX_TRIM_DIRTY, stage = STAGE_WAIT_OOL, conflicted = false,
            extId = targetExt, newPaddr = paddr, oldPaddr = ext.paddr,
            isInplaceWrite = false, touchesUnjournaled = false,
            newBlk0 = ext.blk0, newBlk1 = ext.blk1,
            semBlk0 = ext.blk0, semBlk1 = ext.blk1, useDeltaClone = false,
            rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
            pendingNewDirtyTail = SeqNull(), pendingNewAllocTail = SeqNull(),
            pendingHdr = cjsHdr, ioId = ioId
          );
          txns[txId] = tx;
          dataIoToTx[ioId] = txId;
          dataIoEpoch[ioId] = bootEpoch;
          fua = (!cfg.hasVwc) || cfg.fixNvmeFuaFlush;
          send dev, eDevWriteData, (
            reply = this, ioId = ioId, paddr = paddr,
            writeBlk0 = true, writeBlk1 = true,
            val0 = ext.blk0, val1 = ext.blk1,
            isInplace = false, touchesUnjournaled = false, fua = fua
          );
          return;
        }
      }

      // Handle OP_TRIM_ALLOC
      if (op.req.kind == OP_TRIM_ALLOC) {
        nextTxId = nextTxId + 1;
        txId = nextTxId;
        tx = (
          txId = txId, opId = op.opId, reply = op.reply, req = op.req,
          txSrc = TX_TRIM_ALLOC, stage = STAGE_WAIT_JOURNAL, conflicted = false,
          extId = -1, newPaddr = -1, oldPaddr = -1,
          isInplaceWrite = false, touchesUnjournaled = false,
          newBlk0 = 0, newBlk1 = 0,
          semBlk0 = 0, semBlk1 = 0, useDeltaClone = false,
          rec = EmptyRecord(), jSlot = -1, jStartSeq = SeqNull(),
          pendingNewDirtyTail = trimmerDirtyTail, pendingNewAllocTail = trimmerHead,
          pendingHdr = cjsHdr, ioId = -1
        );
        txns[txId] = tx;
        PrepareAndSubmitJournal(txId);
        return;
      }
    }

    on eDevWriteDataDone do (res: (ioId: int, ok: bool)) {
      var txId: int;
      var tx: tActiveTx;
      var p: int;

      if (!(res.ioId in dataIoToTx)) {
        return;
      }
      if (dataIoEpoch[res.ioId] != bootEpoch) {
        dataIoToTx -= (res.ioId);
        dataIoEpoch -= (res.ioId);
        return;
      }
      txId = dataIoToTx[res.ioId];
      dataIoToTx -= (res.ioId);
      dataIoEpoch -= (res.ioId);

      if (!(txId in txns)) {
        return;
      }
      if (cacheClosed) {
        announce eSpecAbort, "Cache::prepare_record called after Cache::close during SeaStore::umount (#83624)";
        tx = txns[txId];
        send tx.reply, eOpDone, (opId = tx.opId, ok = false);
        txns -= (txId);
        return;
      }
      tx = txns[txId];
      if (tx.isInplaceWrite) {
        p = tx.oldPaddr;
        inplaceIoCount[p] = inplaceIoCount[p] - 1;
        if (inplaceIoCount[p] == 0 && paddrState[p] == PADDR_DEFERRED_FREE) {
          paddrState[p] = PADDR_FREE;
        }
      }

      if (tx.conflicted) {
        if (!tx.isInplaceWrite && tx.newPaddr >= 0) {
          MarkSpaceFree(tx.newPaddr);
        }
        send tx.reply, eOpDone, (opId = tx.opId, ok = false);
        txns -= (txId);
        MaybeWakeDrainWaiters();
        return;
      }

      PrepareAndSubmitJournal(txId);
    }

    on eDevWriteJournalDone do (res: (ioId: int, ok: bool)) {
      var txId: int;
      var headTxId: int;
      if (!(res.ioId in jIoToTx)) {
        return;
      }
      if (jIoEpoch[res.ioId] != bootEpoch) {
        jIoToTx -= (res.ioId);
        jIoEpoch -= (res.ioId);
        return;
      }
      txId = jIoToTx[res.ioId];
      jIoToTx -= (res.ioId);
      jIoEpoch -= (res.ioId);
      numOutstandingJIo = numOutstandingJIo - 1;
      UpdateRsState();

      // Mark journal IO done and drain write_pipeline->finalize in strict submission order
      // @ceph-anchor circular_bounded_journal.cc:127-140 + ordering_handle.h:29-31
      journalDoneSet[txId] = true;
      DrainFinalize();
      MaybeWakeDrainWaiters();
    }

    on eDevWriteHeaderDone do (res: (ioId: int, ok: bool)) {
      var txId: int;
      var tx: tActiveTx;
      if (!(res.ioId in hdrIoToTx)) {
        return;
      }
      if (hdrIoEpoch[res.ioId] != bootEpoch) {
        hdrIoToTx -= (res.ioId);
        hdrIoEpoch -= (res.ioId);
        return;
      }
      txId = hdrIoToTx[res.ioId];
      hdrIoToTx -= (res.ioId);
      hdrIoEpoch -= (res.ioId);

      if (!(txId in txns)) {
        return;
      }
      tx = txns[txId];
      if (cfg.fixHeaderUpdateOrder) {
        // FIX #1: Advance in-memory header & trimmer tails ONLY AFTER
        // write_header() is durable on persistent media!
        trimmerDirtyTail = tx.pendingNewDirtyTail;
        trimmerAllocTail = tx.pendingNewAllocTail;
        cjsHdr = tx.pendingHdr;
      }
      send tx.reply, eOpDone, (opId = tx.opId, ok = true);
      txns -= (txId);
      finalizeInProgress = false;
      DrainFinalize();
      MaybeWakeSpaceWaiters();
      MaybeWakeDrainWaiters();
    }

    on eDevFlushDone do (ioId: int) {
      var ks: seq[int];
      var i: int;
      var k: int;
      var tx: tActiveTx;
      if (!(ioId in flushIoEpoch)) {
        return;
      }
      if (flushIoEpoch[ioId] != bootEpoch) {
        flushIoEpoch -= (ioId);
        return;
      }
      flushIoEpoch -= (ioId);
      if (hasPendingUmount && ioId == pendingUmountFlushIoId) {
        DoCloseStore(pendingUmountReply, pendingUmountOpId);
        return;
      }
      ks = keys(txns);
      i = 0;
      while (i < sizeof(ks)) {
        k = ks[i];
        tx = txns[k];
        if (tx.stage == STAGE_WAIT_FLUSH && tx.ioId == ioId) {
          announce eSpecFlushDone, true;
          send tx.reply, eOpDone, (opId = tx.opId, ok = true);
          txns -= (k);
          MaybeFinishUmount();
          return;
        }
        i = i + 1;
      }
    }

    on eDevSnapshot do (snap: (
      hdrA: tCbjHeader,
      hdrB: tCbjHeader,
      journal: seq[tJRecord],
      extents: seq[tDataExtent]
    )) {
      var ext: tCacheExt;
      var d: tDataExtent;
      var b0: int;
      var b1: int;
      if (hasPendingRemount) {
        hasPendingRemount = false;
        InitVolatileState();
        RunColdReplay(snap.hdrA, snap.hdrB, snap.journal, snap.extents);
        send pendingRemountReply, eOpDone, (opId = pendingRemountOpId, ok = true);
        return;
      }
      if (!hasPendingRead) {
        return;
      }
      hasPendingRead = false;
      ext = cache[pendingReadExtId];
      if (!ext.present) {
        announce eSpecReadResult, (
          extId = pendingReadExtId, present = false, blk0 = 0, blk1 = 0, torn = false
        );
      } else {
        // Cold read from RBM disk (simulating cache eviction after clean/trim)
        // If extent is clean (e.g., evicted after TRIM_DIRTY or freshly committed OOL),
        // read directly from RBM disk[paddr]!
        d = snap.extents[ext.paddr];
        b0 = d.blk0;
        b1 = d.blk1;
        if (ext.dirty) {
          if (ext.modBlk0) { b0 = ext.blk0; }
          if (ext.modBlk1) { b1 = ext.blk1; }
        }
        announce eSpecReadResult, (
          extId = pendingReadExtId,
          present = true,
          blk0 = b0,
          blk1 = b1,
          torn = (d.torn0 || d.torn1)
        );
      }
      send pendingReadReply, eOpDone, (opId = pendingReadOpId, ok = true);
      MaybeFinishUmount();
    }

    // @ceph-anchor src/crimson/os/seastore/async_cleaner.cc:clean_space
    on eBgCleanTick do {
      var i: int;
      var waiters: seq[tCleanWaitOp];
      bgCleanScheduled = false;
      if (inPowerLoss || !cfg.hasSecondarySegmented || cleanerIsRbm) {
        return;
      }
      // Reclaim one closed dead segment on the secondary SEGMENTED device
      i = 0;
      while (i < 4) {
        if (paddrState[i] == PADDR_SEG_CLOSED_DEAD) {
          paddrState[i] = PADDR_FREE;
          break;
        }
        i = i + 1;
      }
      if (sizeof(cleanWaiters) > 0 && !ShouldBlockIoOnClean()) {
        waiters = cleanWaiters;
        cleanWaiters = default(seq[tCleanWaitOp]);
        i = 0;
        while (i < sizeof(waiters)) {
          send this, eRunOp, (
            reply = waiters[i].reply,
            opId = waiters[i].opId,
            req = waiters[i].req
          );
          i = i + 1;
        }
      }
      MaybeWakeBgCleaner();
    }

    on eDevPowerLossDone do (snap: (
      hdrA: tCbjHeader,
      hdrB: tCbjHeader,
      journal: seq[tJRecord],
      extents: seq[tDataExtent]
    )) {
      var ks: seq[int];
      var i: int;
      var tx: tActiveTx;

      // Cancel any in-flight client ops cleanly so Driver does not hang
      ks = keys(txns);
      i = 0;
      while (i < sizeof(ks)) {
        tx = txns[ks[i]];
        send tx.reply, eOpDone, (opId = tx.opId, ok = false);
        i = i + 1;
      }
      i = 0;
      while (i < sizeof(cleanWaiters)) {
        send cleanWaiters[i].reply, eOpDone, (opId = cleanWaiters[i].opId, ok = false);
        i = i + 1;
      }
      if (hasPendingRead) {
        send pendingReadReply, eOpDone, (opId = pendingReadOpId, ok = false);
      }
      if (hasPendingUmount) {
        send pendingUmountReply, eOpDone, (opId = pendingUmountOpId, ok = false);
      }
      if (hasPendingRemount) {
        send pendingRemountReply, eOpDone, (opId = pendingRemountOpId, ok = false);
      }

      InitVolatileState();
      inPowerLoss = false;
      RunColdReplay(snap.hdrA, snap.hdrB, snap.journal, snap.extents);
      send pendingCrashReply, eOpDone, (opId = pendingCrashOpId, ok = true);
    }
  }
}
