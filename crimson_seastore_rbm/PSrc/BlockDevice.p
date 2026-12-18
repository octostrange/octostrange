// Realistic async NVMe BlockDevice machine with powerloss, VWC, reordering, and torn writes
//
// @ceph-anchor src/crimson/os/seastore/random_block_manager/nvme_block_device.cc
// @ceph-anchor src/crimson/os/seastore/random_block_manager/nvme_io_driver.cc
// @ceph-anchor src/crimson/os/seastore/random_block_manager/spdk_nvme_io_driver.cc

type tPendData = (
  reply: machine,
  ioId: int,
  paddr: int,
  writeBlk0: bool,
  writeBlk1: bool,
  val0: int,
  val1: int,
  isInplace: bool,
  touchesUnjournaled: bool,
  fua: bool,
  delaysLeft: int
);

type tPendJournal = (
  reply: machine,
  ioId: int,
  slot: int,
  rec: tJRecord,
  fua: bool
);

type tPendHdr = (
  reply: machine,
  ioId: int,
  hdr: tCbjHeader,
  doubleBuffered: bool,
  fua: bool,
  delaysLeft: int
);

event eDevStep;

fun EmptyRecord(): tJRecord {
  return (
    present = false,
    torn = false,
    magic = 0,
    committedTo = SeqNull(),
    txId = 0,
    txSrc = TX_MUTATE,
    extId = -1,
    paddr = -1,
    isInplaceType = false,
    hasDelta = false,
    deltaBlk = -1,
    deltaVal0 = 0,
    deltaVal1 = 0,
    pversion = 0,
    prevCrc = 0,
    finalCrc = 0,
    hasCreate = false,
    hasRetire = false,
    retirePaddr = -1,
    retireExtId = -1,
    hasTailDelta = false,
    tailDirty = SeqNull(),
    tailAlloc = SeqNull()
  );
}

machine BlockDevice {
  var cfg: tCfg;

  // Persistent NAND media (survives powerloss)
  var diskHdrA: tCbjHeader;
  var diskHdrB: tCbjHeader;
  var diskJournal: seq[tJRecord];   // 8 slots (0..7)
  var diskData: seq[tDataExtent];   // 4 physical extent slots (0..3)

  // Volatile write cache (only populated when cfg.hasVwc && !fua)
  // Models drives with VWC under SPDK or Kernel PI ioctl without FUA/Flush
  var vwcHdr: seq[tPendHdr];
  var vwcJ: seq[tPendJournal];
  var vwcData: seq[tPendData];

  // In-flight async NVMe submission queues (may complete out-of-order)
  var qHdr: seq[tPendHdr];
  var qJ: seq[tPendJournal];
  var qData: seq[tPendData];

  fun ApplyHdrToDisk(h: tCbjHeader, doubleBuffered: bool, tear: bool) {
    var written: tCbjHeader;
    written = h;
    if (tear) {
      written.crcOk = false;
    }
    if (!doubleBuffered) {
      // Single in-place header block at shard_journal_start
      // @ceph-anchor circular_journal_space.cc:219-237
      diskHdrA = written;
    } else {
      // A/B double-buffered header slots alternating by hdrGen % 2
      if ((written.hdrGen % 2) == 0) {
        diskHdrA = written;
      } else {
        diskHdrB = written;
      }
    }
  }

  fun ApplyDataToDisk(d: tPendData, tearUnjournaled: bool) {
    var cur: tDataExtent;
    cur = diskData[d.paddr];
    if (d.writeBlk0) {
      cur.blk0 = d.val0;
      cur.torn0 = false;
    }
    if (d.writeBlk1) {
      cur.blk1 = d.val1;
      cur.torn1 = false;
    }
    if (tearUnjournaled && d.isInplace && d.touchesUnjournaled) {
      // Tear the unmodified block that was erroneously overwritten in-place
      // (either via adjacent merge ex->get_bptr() bug or unmodified gap / > awupf)
      if (d.writeBlk1) {
        cur.torn1 = true;
      } else if (d.writeBlk0) {
        cur.torn0 = true;
      }
    }
    diskData[d.paddr] = cur;
  }

  fun ApplyJournalToDisk(j: tPendJournal, tear: bool) {
    var r: tJRecord;
    r = j.rec;
    if (tear) {
      r.torn = true;
    }
    diskJournal[j.slot] = r;
  }

  // Compute live view of media (disk + VWC overlay) for live reads before powerloss
  fun ReadLiveData(): seq[tDataExtent] {
    var view: seq[tDataExtent];
    var i: int;
    var d: tPendData;
    var cur: tDataExtent;
    view = diskData;
    i = 0;
    while (i < sizeof(vwcData)) {
      d = vwcData[i];
      cur = view[d.paddr];
      if (d.writeBlk0) { cur.blk0 = d.val0; cur.torn0 = false; }
      if (d.writeBlk1) { cur.blk1 = d.val1; cur.torn1 = false; }
      view[d.paddr] = cur;
      i = i + 1;
    }
    return view;
  }

  fun FlushAllVwc() {
    var i: int;
    i = 0;
    while (i < sizeof(vwcData)) {
      ApplyDataToDisk(vwcData[i], false);
      i = i + 1;
    }
    vwcData = default(seq[tPendData]);

    i = 0;
    while (i < sizeof(vwcJ)) {
      ApplyJournalToDisk(vwcJ[i], false);
      i = i + 1;
    }
    vwcJ = default(seq[tPendJournal]);

    i = 0;
    while (i < sizeof(vwcHdr)) {
      ApplyHdrToDisk(vwcHdr[i].hdr, vwcHdr[i].doubleBuffered, false);
      i = i + 1;
    }
    vwcHdr = default(seq[tPendHdr]);
  }

  start state Ready {
    entry (c: tCfg) {
      var i: int;
      cfg = c;
      // Initial mkfs CBJ header: dirty_tail = {0, 0}, alloc_tail = {0, 0}, magic = 42
      diskHdrA = (
        dirtyTail = (seg = 0, off = 0),
        allocTail = (seg = 0, off = 0),
        magic = 42,
        crcOk = true,
        hdrGen = 0
      );
      diskHdrB = (
        dirtyTail = (seg = 0, off = 0),
        allocTail = (seg = 0, off = 0),
        magic = 42,
        crcOk = false, // unused until first B write
        hdrGen = -1
      );

      diskJournal = default(seq[tJRecord]);
      i = 0;
      while (i < 8) {
        diskJournal += (i, EmptyRecord());
        i = i + 1;
      }

      diskData = default(seq[tDataExtent]);
      i = 0;
      while (i < 4) {
        diskData += (i, (blk0 = 0, blk1 = 0, torn0 = false, torn1 = false));
        i = i + 1;
      }

      vwcHdr = default(seq[tPendHdr]);
      vwcJ = default(seq[tPendJournal]);
      vwcData = default(seq[tPendData]);
      qHdr = default(seq[tPendHdr]);
      qJ = default(seq[tPendJournal]);
      qData = default(seq[tPendData]);
    }

    on eDevWriteData do (req: (
      reply: machine, ioId: int, paddr: int,
      writeBlk0: bool, writeBlk1: bool, val0: int, val1: int,
      isInplace: bool, touchesUnjournaled: bool, fua: bool
    )) {
      qData += (sizeof(qData), (
        reply = req.reply, ioId = req.ioId, paddr = req.paddr,
        writeBlk0 = req.writeBlk0, writeBlk1 = req.writeBlk1,
        val0 = req.val0, val1 = req.val1,
        isInplace = req.isInplace, touchesUnjournaled = req.touchesUnjournaled,
        fua = req.fua, delaysLeft = 2
      ));
      send this, eDevStep;
    }

    on eDevWriteJournal do (req: (
      reply: machine, ioId: int, slot: int, rec: tJRecord, fua: bool
    )) {
      qJ += (sizeof(qJ), req);
      send this, eDevStep;
    }

    on eDevWriteHeader do (req: (
      reply: machine, ioId: int, hdr: tCbjHeader, doubleBuffered: bool, fua: bool
    )) {
      qHdr += (sizeof(qHdr), (
        reply = req.reply, ioId = req.ioId, hdr = req.hdr,
        doubleBuffered = req.doubleBuffered, fua = req.fua, delaysLeft = 3
      ));
      send this, eDevStep;
    }

    // Settle one nondeterministically chosen in-flight IO across qData / qJ / qHdr
    on eDevStep do {
      var nD: int;
      var nJ: int;
      var nH: int;
      var total: int;
      var pick: int;
      var d: tPendData;
      var j: tPendJournal;
      var h: tPendHdr;

      nD = sizeof(qData);
      nJ = sizeof(qJ);
      nH = sizeof(qHdr);
      total = nD + nJ + nH;
      if (total == 0) {
        return;
      }

      pick = choose(total);
      if (pick < nD) {
        d = qData[pick];
        if (d.delaysLeft > 0 && $) {
          d.delaysLeft = d.delaysLeft - 1;
          qData[pick] = d;
          send this, eDevStep;
          return;
        }
        qData -= (pick);
        if (cfg.hasVwc && !d.fua) {
          vwcData += (sizeof(vwcData), d);
        } else {
          ApplyDataToDisk(d, false);
        }
        send d.reply, eDevWriteDataDone, (ioId = d.ioId, ok = true);
      } else if (pick < nD + nJ) {
        j = qJ[pick - nD];
        qJ -= (pick - nD);
        if (cfg.hasVwc && !j.fua) {
          vwcJ += (sizeof(vwcJ), j);
        } else {
          ApplyJournalToDisk(j, false);
        }
        send j.reply, eDevWriteJournalDone, (ioId = j.ioId, ok = true);
      } else {
        h = qHdr[pick - nD - nJ];
        if (h.delaysLeft > 0 && $) {
          h.delaysLeft = h.delaysLeft - 1;
          qHdr[pick - nD - nJ] = h;
          send this, eDevStep;
          return;
        }
        qHdr -= (pick - nD - nJ);
        if (cfg.hasVwc && !h.fua) {
          vwcHdr += (sizeof(vwcHdr), h);
        } else {
          ApplyHdrToDisk(h.hdr, h.doubleBuffered, false);
        }
        send h.reply, eDevWriteHeaderDone, (ioId = h.ioId, ok = true);
      }
    }

    on eDevFlush do (req: (reply: machine, ioId: int)) {
      FlushAllVwc();
      send req.reply, eDevFlushDone, req.ioId;
    }

    on eDevReadAll do (reply: machine) {
      send reply, eDevSnapshot, (
        hdrA = diskHdrA,
        hdrB = diskHdrB,
        journal = diskJournal,
        extents = ReadLiveData()
      );
    }

    // Sudden power failure!
    // 1. Any subset of VWC entries may be persisted OR lost (out-of-order writeback!).
    // 2. Any in-flight IO may be dropped, persisted, OR torn on powerloss!
    // 3. Returns ONLY persistent NAND media (diskHdr*, diskJournal, diskData).
    on eDevPowerLoss do (reply: machine) {
      var i: int;
      var d: tPendData;
      var j: tPendJournal;
      var h: tPendHdr;

      // VWC entries: nondeterministically persist or drop each entry
      i = 0;
      while (i < sizeof(vwcData)) {
        if ($) {
          ApplyDataToDisk(vwcData[i], false);
        }
        i = i + 1;
      }
      vwcData = default(seq[tPendData]);

      i = 0;
      while (i < sizeof(vwcJ)) {
        if ($) {
          ApplyJournalToDisk(vwcJ[i], false);
        }
        i = i + 1;
      }
      vwcJ = default(seq[tPendJournal]);

      i = 0;
      while (i < sizeof(vwcHdr)) {
        if ($) {
          ApplyHdrToDisk(vwcHdr[i].hdr, vwcHdr[i].doubleBuffered, false);
        }
        i = i + 1;
      }
      vwcHdr = default(seq[tPendHdr]);

      // In-flight data writes: drop, land cleanly, or tear unjournaled inplace block
      i = 0;
      while (i < sizeof(qData)) {
        d = qData[i];
        if (cfg.allowMultiBlockTear && d.isInplace && d.touchesUnjournaled) {
          if ($) {
            ApplyDataToDisk(d, true); // torn unjournaled block!
          } else if ($) {
            ApplyDataToDisk(d, false);
          }
        } else {
          if ($) {
            ApplyDataToDisk(d, false);
          }
        }
        i = i + 1;
      }
      qData = default(seq[tPendData]);

      // In-flight journal writes: drop, tear, or land cleanly
      i = 0;
      while (i < sizeof(qJ)) {
        j = qJ[i];
        if ($) {
          ApplyJournalToDisk(j, false);
        } else if ($) {
          ApplyJournalToDisk(j, true);
        }
        i = i + 1;
      }
      qJ = default(seq[tPendJournal]);

      // In-flight header writes: drop, tear (single in-place header!), or land cleanly
      i = 0;
      while (i < sizeof(qHdr)) {
        h = qHdr[i];
        if (cfg.allowHeaderTear) {
          if ($) {
            ApplyHdrToDisk(h.hdr, h.doubleBuffered, true); // torn header!
          } else if ($) {
            ApplyHdrToDisk(h.hdr, h.doubleBuffered, false);
          }
        } else {
          if ($) {
            ApplyHdrToDisk(h.hdr, h.doubleBuffered, false);
          }
        }
        i = i + 1;
      }
      qHdr = default(seq[tPendHdr]);

      send reply, eDevPowerLossDone, (
        hdrA = diskHdrA,
        hdrB = diskHdrB,
        journal = diskJournal,
        extents = diskData
      );
    }
  }
}
