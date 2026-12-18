// Faithful Crimson OSD PG + ReplicatedBackend + ObjectContextLoader + ReplicatedRecoveryBackend model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/crimson/osd/pg.{h,cc}
// @ceph-anchor src/crimson/osd/replicated_backend.{h,cc}
// @ceph-anchor src/crimson/osd/replicated_recovery_backend.{h,cc}
// @ceph-anchor src/crimson/osd/object_context.{h,cc}
// @ceph-anchor src/crimson/osd/object_context_loader.{h,cc}
// @ceph-anchor src/crimson/osd/pg_backend.cc
// @ceph-anchor src/crimson/osd/osd_operations/{client_request,replicated_request,logmissing_request_reply,pgpct_request,snaptrim_event}.cc

type tPendingTxn = (
  tid: int,
  atVersion: int,
  pending: int,
  oid: int,
  cloneOid: int,
  hasClone: bool,
  val: int,
  reply: machine,
  opId: int
);

type tStoreOp = (
  commitId: int,
  shard: int,
  epoch: int,
  tid: int,
  oid: int,
  cloneOid: int,
  hasClone: bool,
  atVersion: int,
  val: int,
  applyData: bool,       // false for empty backfill/async-recovery repop
  isDelete: bool,
  isReplicaRepop: bool,
  isErrorLog: bool,
  lcodAtSubmit: int
);

type tAsyncFiber = (
  fiberId: int,
  kind: tOsdOpKind,
  step: int,
  opId: int,
  reply: machine,
  oid: int,
  val: int,
  reqId: int,
  targetShard: int,
  epochStarted: int,
  // ClientRequest message fields preserved across requeue (BUG-7)
  indataLen: int,
  expectedLen: int,
  outdataCount: int,
  // Replica read captured metadata before disk read (BUG-2)
  snapObcVer: int,
  snapObcVal: int,
  // Multi-chunk push / OMAP recovery state (BUG-5, BUG-10)
  chunkNum: int,
  omapCursor: int,       // -1 = start, 0 = empty key "", 1..3 = keys
  omapGotEmptyKey: bool,
  omapGotCount: int,
  pushVersion: int,
  pushVal: int
);

fun EmptyObc(): tObc {
  return (
    inCache = false,
    loadingStarted = false,
    fullyLoaded = false,
    invalidated = false,
    readers = 0,
    writers = 0,
    excl = false,
    mutating = false,
    version = 0,
    val = 0,
    present = false,
    snapCount = 0
  );
}

machine CrimsonCluster {
  var cfg: tOsdCfg;

  // Epoch / interval state
  var mapEpoch: int;
  var lastPeeringReset: int;
  var nextVersion: int;
  var nextTid: int;
  var nextCommitId: int;
  var nextFiberId: int;

  // Per-shard (0=Primary, 1=Replica) x Per-oid (0=head0, 1=clone0, 2=head1) => idx = shard*3 + oid
  var diskObj: seq[tDiskObj];
  var missing: seq[bool];
  var obc: seq[tObc];

  // Per-shard PGLog / PeeringState watermarks
  var lastUpdate: seq[int];
  var lastComplete: seq[int];
  var lastCompleteOndisk: seq[int];
  var pgCommittedTo: seq[int];
  var snapMapHasClone: seq[bool];

  // Primary in-flight write tracking
  var pendingTrans: map[int, tPendingTxn];          // tid -> pending_txn (ordered by tid ~ at_version)
  var committedVersions: map[int, bool];            // version -> completed (for fixCommittedToWatermark)
  var reqIdToVersion: map[int, int];                // PGLog reqid -> at_version (for already_complete)
  var errorLogWaiting: map[int, int];               // tid -> at_version (log_entry_update_waiting_on)
  var errorLogReplies: map[int, machine];
  var errorLogOpIds: map[int, int];

  // Active SeaStore in-flight commits (nondeterministic out-of-order completion queue)
  var storeQueue: seq[tStoreOp];

  // Active Seastar async fibers (ClientRequest, ReplicaRead, SnapTrim, Recovery)
  var fibers: map[int, tAsyncFiber];

  // Recovery map (oid -> inRecovering) & replica in-flight repop count per oid
  var recoveringMap: seq[bool];
  var replicaRepopInFlight: seq[int]; // per oid (for fixReplicaReadObcRace)

  // Track acknowledged writes (ground truth for failover durability check!)
  var ackedPresent: seq[bool];
  var ackedVer: seq[int];
  var ackedVal: seq[int];

  fun Idx(shard: int, oid: int): int {
    return shard * 3 + oid;
  }

  fun MinInFlightVersion(): int {
    var ks: seq[int];
    var i: int;
    var minV: int;
    var p: tPendingTxn;
    minV = 999999;
    ks = keys(pendingTrans);
    i = 0;
    while (i < sizeof(ks)) {
      p = pendingTrans[ks[i]];
      if (p.atVersion < minV) {
        minV = p.atVersion;
      }
      i = i + 1;
    }
    ks = keys(errorLogWaiting);
    i = 0;
    while (i < sizeof(ks)) {
      if (errorLogWaiting[ks[i]] < minV) {
        minV = errorLogWaiting[ks[i]];
      }
      i = i + 1;
    }
    return minV;
  }

  // @ceph-anchor src/crimson/osd/pg.h:867-883 (PG::complete_write)
  fun CompleteWrite(v: int, lc: int) {
    var minInFlight: int;
    var newPct: int;

    committedVersions[v] = true;

    if (!cfg.fixCommittedToWatermark) {
      // BUG-4a: pg.h:876-882 unconditionally advances pg_committed_to to v
      // even if an earlier version < v is still uncommitted in pending_trans!
      if (v >= pgCommittedTo[0]) {
        pgCommittedTo[0] = v;
        lastCompleteOndisk[0] = lc;
      }
    } else {
      // FIX-4a: advance pg_committed_to only across contiguous committed versions
      newPct = pgCommittedTo[0];
      while ((newPct + 1) in committedVersions) {
        newPct = newPct + 1;
      }
      pgCommittedTo[0] = newPct;
      if (newPct > lastCompleteOndisk[0]) {
        lastCompleteOndisk[0] = newPct;
      }
    }

    // Check watermark invariant: pg_committed_to must NEVER exceed min(other in-flight) - 1!
    minInFlight = MinInFlightVersion();
    if (minInFlight < 999999 && pgCommittedTo[0] >= minInFlight) {
      announce eOsdSpecWatermarkViolation,
        format("pg_committed_to ({0}) advanced past uncommitted in-flight write ({1})",
               pgCommittedTo[0], minInFlight);
    }

    // @ceph-anchor replicated_backend.cc:258: maybe_kick_pct_update() broadcasts new pg_committed_to
    send this, eNetPct, (epoch = mapEpoch, pgCommittedTo = pgCommittedTo[0]);
  }

  // @ceph-anchor src/crimson/osd/pg.cc:1642-1657 (PG::clear_repop_obc)
  fun ClearRepopObc(shard: int, oid: int) {
    var headIdx: int;
    var cloneIdx: int;
    headIdx = Idx(shard, oid);
    obc[headIdx] = EmptyObc();
    if (oid == 0) {
      cloneIdx = Idx(shard, 1);
      obc[cloneIdx] = EmptyObc();
    }
  }

  // @ceph-anchor src/crimson/osd/object_context_loader.h:57-61 (lock_excl_sync)
  fun LockExclSync(shard: int, oid: int, caller: string): bool {
    var idx: int;
    var o: tObc;
    idx = Idx(shard, oid);
    o = obc[idx];
    if (o.readers > 0 || o.writers > 0 || o.excl) {
      announce eOsdSpecAbort,
        format("lock_excl_sync ceph_assert(locked) failed in {0} on shard {1} oid {2} (readers={3}, writers={4})",
               caller, shard, oid, o.readers, o.writers);
      return false;
    }
    o.excl = true;
    obc[idx] = o;
    return true;
  }

  // Submit a SeaStore transaction asynchronously (models independent OSDs / SeaStore shards
  // completing in nondeterministic order via eStoreCommit)
  fun SubmitStoreTxn(op: tStoreOp) {
    storeQueue += (sizeof(storeQueue), op);
    send this, eStoreCommit, (shard = op.shard, commitId = op.commitId);
  }

  // Apply SeaStore transaction to durable disk
  fun ApplyStoreCommit(op: tStoreOp) {
    var dIdx: int;
    var cIdx: int;
    var d: tDiskObj;
    var c: tDiskObj;
    var p: tPendingTxn;
    var replyLcod: int;

    if (op.applyData) {
      dIdx = Idx(op.shard, op.oid);
      if (op.isDelete) {
        diskObj[dIdx] = (present = false, version = op.atVersion, val = 0, omapEmptyKey = false, omapKeyCount = 0);
      } else {
        if (op.hasClone) {
          cIdx = Idx(op.shard, op.cloneOid);
          d = diskObj[dIdx];
          c = (present = true, version = op.atVersion, val = d.val, omapEmptyKey = d.omapEmptyKey, omapKeyCount = d.omapKeyCount);
          diskObj[cIdx] = c;
        }
        d = diskObj[dIdx];
        d.present = true;
        d.version = op.atVersion;
        d.val = op.val;
        diskObj[dIdx] = d;
      }
    }

    if (op.isReplicaRepop) {
      if (replicaRepopInFlight[op.oid] > 0) {
        replicaRepopInFlight[op.oid] = replicaRepopInFlight[op.oid] - 1;
      }
      if (cfg.fixReplicaReadObcRace) {
        // FIX-2: Also clear/invalidate replica obc AFTER do_transaction commits so no
        // stale v1 OBC loaded mid-repop can survive in obc_registry!
        ClearRepopObc(op.shard, op.oid);
      }
      if (cfg.fixStaleEpochAndLcod) {
        // FIX-13: Update last_complete_ondisk ONLY after do_transaction commits!
        if (op.lcodAtSubmit > lastCompleteOndisk[op.shard]) {
          lastCompleteOndisk[op.shard] = op.lcodAtSubmit;
        }
      }
      replyLcod = lastCompleteOndisk[op.shard];
      send this, eNetRepOpReply, (
        epoch = op.epoch,
        tid = op.tid,
        fromShard = op.shard,
        atVersion = op.atVersion,
        lcod = replyLcod
      );
      return;
    }

    if (op.isErrorLog) {
      if (op.shard == 1) {
        send this, eNetUpdateLogMissingReply, (
          epoch = op.epoch,
          tid = op.tid,
          fromShard = op.shard
        );
      }
      return;
    }

    // Primary local commit of a ReplicatedBackend write
    if (op.shard == 0 && (op.tid in pendingTrans)) {
      p = pendingTrans[op.tid];
      p.pending = p.pending - 1;
      if (p.pending == 0) {
        pendingTrans -= (op.tid);
        CompleteWrite(p.atVersion, lastComplete[0]);
        // Record ground-truth acknowledged write
        ackedPresent[p.oid] = true;
        ackedVer[p.oid] = p.atVersion;
        ackedVal[p.oid] = p.val;
        if (p.hasClone) {
          ackedPresent[p.cloneOid] = true;
          ackedVer[p.cloneOid] = p.atVersion;
          ackedVal[p.cloneOid] = diskObj[Idx(0, p.cloneOid)].val;
        }
        send p.reply, eOsdOpDone, (
          opId = p.opId, ok = true, rval = 0, version = p.atVersion, val = p.val, outCount = 1
        );
      } else {
        pendingTrans[op.tid] = p;
      }
    }
  }

  // Advance an async Seastar fiber (ClientRequest / ReplicaRead / SnapTrim / Recovery)
  fun StepFiber(fid: int) {
    var f: tAsyncFiber;
    var o: tObc;
    var ho: tObc;
    var d: tDiskObj;
    var idx: int;
    var hIdx: int;
    var cIdx: int;
    var tid: int;
    var cid: int;
    var atVer: int;
    var sendOpToReplica: bool;
    var cloneVer: int;
    var nextKey: int;
    var added: int;

    if (!(fid in fibers)) {
      return;
    }
    f = fibers[fid];

    // Check IOInterruptCondition on primary ops across interval change!
    if (f.epochStarted < lastPeeringReset &&
        (f.kind == OSD_OP_APPEND || f.kind == OSD_OP_STAT_READ)) {
      // @ceph-anchor src/crimson/osd/osd_operations/client_request.cc:24-42 (Orderer::requeue)
      f.epochStarted = mapEpoch;
      if (cfg.fixRequeueAppendAndOutdata) {
        // FIX-7: Reset outdata and preserve indata across requeue
        f.outdataCount = 0;
        f.indataLen = f.expectedLen;
      }
      f.step = 0;
      fibers[fid] = f;
      send this, eAsyncResume, fid;
      return;
    }

    // -------------------------------------------------------------------------
    // 1. OSD_OP_BALANCE_READ on Replica (OSD BUG-2 — CONFIRMED LIVE: permanent stale OBC + -EILSEQ)
    // @ceph-anchor client_request.cc:261-290,458,490 + pg.cc:1545-1567,1623,1642
    // -------------------------------------------------------------------------
    if (f.kind == OSD_OP_BALANCE_READ) {
      idx = Idx(1, f.oid);
      if (f.step == 0) {
        // Step 0 (in CommonPGPipeline::get_obc): check can_serve_read(oid)
        if (cfg.fixReplicaReadObcRace &&
            (replicaRepopInFlight[f.oid] > 0 || diskObj[idx].version > pgCommittedTo[1])) {
          // FIX-2: Wait until in-flight replica repop finishes and pg_committed_to covers disk version
          send this, eAsyncResume, fid;
          return;
        }
        // Passed can_serve_read -> yield leaving get_obc (models wait_scrub / obc_pp.process)
        f.step = 1;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 1) {
        // Step 1 (load_and_lock on replica): loads OBC from disk if not cached!
        if (cfg.fixReplicaReadObcRace &&
            (replicaRepopInFlight[f.oid] > 0 || diskObj[idx].version > pgCommittedTo[1])) {
          send this, eAsyncResume, fid;
          return;
        }
        o = obc[idx];
        d = diskObj[idx];
        if (!o.inCache) {
          o.inCache = true;
          o.loadingStarted = true;
          o.fullyLoaded = true;
          o.version = d.version;
          o.val = d.val;
          o.present = d.present;
          obc[idx] = o;
        }
        f.snapObcVer = o.version;
        f.snapObcVal = o.val;
        // Yield before _read from disk
        f.step = 2;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 2) {
        // Step 2: _read from disk and compare against cached OBC metadata
        if (cfg.fixReplicaReadObcRace &&
            (replicaRepopInFlight[f.oid] > 0 || diskObj[idx].version > pgCommittedTo[1])) {
          // FIX-2: Re-load under OBC lock / serialized against repop so no torn read occurs
          send this, eAsyncResume, fid;
          return;
        }
        d = diskObj[idx];
        o = obc[idx];
        if (cfg.fixReplicaReadObcRace && !o.inCache) {
          // Reload fresh OBC after repop cleared it
          o.inCache = true;
          o.loadingStarted = true;
          o.fullyLoaded = true;
          o.version = d.version;
          o.val = d.val;
          o.present = d.present;
          obc[idx] = o;
          f.snapObcVer = o.version;
          f.snapObcVal = o.val;
        }
        // Check (a) torn read: cached OBC metadata version != on-disk data version
        if (f.snapObcVer != d.version) {
          announce eOsdSpecObcStale,
            format("Replica read torn metadata/data mismatch on oid {0}: obc.ver={1}, disk.ver={2}",
                   f.oid, f.snapObcVer, d.version);
        }
        // Check (b) permanently poisoned OBC cache after committed write
        if (o.inCache && o.version < d.version) {
          announce eOsdSpecObcStale,
            format("Replica obc_registry permanently poisoned on oid {0}: cached obc.ver={1} < committed disk.ver={2}",
                   f.oid, o.version, d.version);
        }
        // Check (c) reading uncommitted write (disk.ver > pg_committed_to)
        if (d.version > pgCommittedTo[1] && d.version > 1) {
          announce eOsdSpecObcStale,
            format("Replica read observed uncommitted write on oid {0}: disk.ver={1} > pg_committed_to={2}",
                   f.oid, d.version, pgCommittedTo[1]);
        }
        send f.reply, eOsdOpDone, (
          opId = f.opId, ok = true, rval = 0, version = f.snapObcVer, val = d.val, outCount = 1
        );
        fibers -= (fid);
        return;
      }
    }

    // -------------------------------------------------------------------------
    // 2. OSD_OP_SNAPTRIM_CLONE (OSD BUG-3: load_and_lock_clone downgrades RWWRITE -> RWREAD!)
    // @ceph-anchor object_context_loader.cc:76-78,136-159 + snaptrim_event.cc:449-450,508
    // -------------------------------------------------------------------------
    if (f.kind == OSD_OP_SNAPTRIM_CLONE) {
      hIdx = Idx(0, 0); // head 0
      cIdx = Idx(0, 1); // clone 1
      if (f.step == 0) {
        ho = obc[hIdx];
        o = obc[cIdx];
        if (!cfg.fixCloneLockType) {
          // BUG-3: load_and_lock_clone ignores lock_type=RWWRITE and locks BOTH head & clone as RWREAD!
          if (ho.writers > 0 || ho.excl || o.writers > 0 || o.excl) {
            send this, eAsyncResume, fid;
            return;
          }
          ho.readers = ho.readers + 1;
          o.readers = o.readers + 1;
        } else {
          // FIX-3: Acquire RWWRITE on clone and head (mutually exclusive with RWREAD!)
          if (ho.readers > 0 || ho.excl || o.readers > 0 || o.excl) {
            send this, eAsyncResume, fid;
            return;
          }
          ho.writers = ho.writers + 1;
          o.writers = o.writers + 1;
        }
        // Mutating head snapset and deleting clone!
        ho.mutating = true;
        o.mutating = true;
        obc[hIdx] = ho;
        obc[cIdx] = o;

        // Check lock invariant: no concurrent RWREAD may hold lock while mutating!
        if (cfg.fixCloneLockType) {
          if (ho.readers > 0 || o.readers > 0) {
            announce eOsdSpecLockViolation, "SnapTrim mutating clone/head while RWREAD held";
          }
        } else {
          // In main, SnapTrim itself holds readers>=1; if ANOTHER reader (readers > 1) holds RWREAD -> race!
          if (ho.readers > 1 || o.readers > 1) {
            announce eOsdSpecLockViolation,
              "load_and_lock_clone downgraded RWWRITE to RWREAD: SnapTrim mutating head/clone concurrently with RWREAD reader";
          }
        }

        // Yield across wait_repop (snaptrim_event.cc:508)
        f.step = 1;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 1) {
        ho = obc[hIdx];
        o = obc[cIdx];
        if (!cfg.fixCloneLockType && (ho.readers > 1 || o.readers > 1)) {
          announce eOsdSpecLockViolation,
            "load_and_lock_clone downgraded RWWRITE to RWREAD: SnapTrim mutating head/clone concurrently with RWREAD reader";
        }
        ho.mutating = false;
        o.mutating = false;
        if (!cfg.fixCloneLockType) {
          ho.readers = ho.readers - 1;
          o.readers = o.readers - 1;
        } else {
          ho.writers = ho.writers - 1;
          o.writers = o.writers - 1;
        }
        obc[hIdx] = ho;
        obc[cIdx] = o;
        send f.reply, eOsdOpDone, (opId = f.opId, ok = true, rval = 0, version = 0, val = 0, outCount = 0);
        fibers -= (fid);
        return;
      }
    }

    // -------------------------------------------------------------------------
    // 3. OSD_OP_CLONE_READ (Concurrent client snap read taking RWREAD on clone)
    // -------------------------------------------------------------------------
    if (f.kind == OSD_OP_CLONE_READ) {
      hIdx = Idx(0, 0);
      cIdx = Idx(0, 1);
      if (f.step == 0) {
        ho = obc[hIdx];
        o = obc[cIdx];
        if (ho.writers > 0 || ho.excl || o.writers > 0 || o.excl) {
          send this, eAsyncResume, fid;
          return;
        }
        ho.readers = ho.readers + 1;
        o.readers = o.readers + 1;
        obc[hIdx] = ho;
        obc[cIdx] = o;
        if (ho.mutating || o.mutating) {
          announce eOsdSpecLockViolation,
            "load_and_lock_clone downgraded RWWRITE to RWREAD: client RWREAD entered while SnapTrim is mutating head/clone";
        }
        f.step = 1;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 1) {
        ho = obc[hIdx];
        o = obc[cIdx];
        if (ho.mutating || o.mutating) {
          announce eOsdSpecLockViolation,
            "load_and_lock_clone downgraded RWWRITE to RWREAD: SnapTrim mutated head/clone while client held RWREAD";
        }
        ho.readers = ho.readers - 1;
        o.readers = o.readers - 1;
        obc[hIdx] = ho;
        obc[cIdx] = o;
        send f.reply, eOsdOpDone, (opId = f.opId, ok = true, rval = 0, version = o.version, val = o.val, outCount = 1);
        fibers -= (fid);
        return;
      }
    }

    // -------------------------------------------------------------------------
    // 4. OSD_OP_APPEND & OSD_OP_STAT_READ
    //    - APPEND (CEGAR-FALSIFIED on 270313dc217): Transaction::write (src/os/Transaction.h:928)
    //      only takes `const ceph::buffer::list&` (no && overload), so pg_backend.cc:1009's
    //      `std::move(osd_op.indata)` silently refcount-copies instead of moving.
    //    - STAT/GETXATTRS/OMAP (CONFIRMED LIVE): ClientRequest::Orderer::requeue never clears
    //      osd_op.outdata, doubling reply payloads (16b->32b, 18b->36b) on same-primary requeue.
    // @ceph-anchor pg_backend.cc:982,1009 + src/os/Transaction.h:928 + client_request.cc:24-42
    // -------------------------------------------------------------------------
    if (f.kind == OSD_OP_APPEND) {
      if (f.step == 0) {
        // PGBackend::append check: op.extent.length != osd_op.indata.length() -> -EINVAL!
        if (f.indataLen != f.expectedLen) {
          announce eOsdSpecReplyViolation,
            format("APPEND returned -EINVAL after interval-change requeue (indata moved: len={0} != expected={1})",
                   f.indataLen, f.expectedLen);
          send f.reply, eOsdOpDone, (opId = f.opId, ok = false, rval = -22, version = 0, val = 0, outCount = 0);
          fibers -= (fid);
          return;
        }
        // CEGAR: ObjectStore::Transaction::write has only `const bufferlist&`, so
        // std::move(osd_op.indata) copies the bufferlist ref and preserves f.indataLen!
        // Yield before commit (where interval change can interrupt & requeue!)
        f.step = 1;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 1) {
        // Committed cleanly!
        send f.reply, eOsdOpDone, (opId = f.opId, ok = true, rval = 0, version = nextVersion, val = f.val, outCount = 0);
        fibers -= (fid);
        return;
      }
    }

    if (f.kind == OSD_OP_STAT_READ) {
      if (f.step == 0) {
        // Appends response payload to osd_op.outdata
        f.outdataCount = f.outdataCount + 1;
        f.step = 1;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 1) {
        if (f.outdataCount != 1) {
          announce eOsdSpecReplyViolation,
            format("Requeued op corrupted/duplicated osd_op.outdata (count={0}, expected=1)",
                   f.outdataCount);
        }
        send f.reply, eOsdOpDone, (opId = f.opId, ok = true, rval = 0, version = 0, val = 0, outCount = f.outdataCount);
        fibers -= (fid);
        return;
      }
    }

    // -------------------------------------------------------------------------
    // 5. OSD_OP_RECOVERY_OMAP (OSD BUG-5: read_omap_for_push_op infinite loop & empty-key loss)
    // f.val == 0: 2 normal keys + empty key (triggers multi-chunk infinite loop!)
    // f.val == 1: ONLY empty key "" (single chunk -> isolates UPPER_BOUND empty-key loss!)
    // @ceph-anchor src/crimson/osd/replicated_recovery_backend.cc:764-837
    // -------------------------------------------------------------------------
    if (f.kind == OSD_OP_RECOVERY_OMAP) {
      d = diskObj[Idx(0, f.oid)];
      if (f.val == 1) {
        d.omapEmptyKey = true;
        d.omapKeyCount = 0;
      }
      // Max 1 OMAP entry per chunk so 2+ keys require multiple chunks
      f.chunkNum = f.chunkNum + 1;
      if (f.chunkNum > 6) {
        announce eOsdSpecRecoveryViolation,
          "read_omap_for_push_op infinite loop: omap_recovered_to never updated on chunk STOP";
        send f.reply, eOsdOpDone, (opId = f.opId, ok = false, rval = 0, version = 0, val = 0, outCount = 0);
        fibers -= (fid);
        return;
      }
      // Determine starting key from f.omapCursor (-1 = empty string "")
      if (f.omapCursor == -1) {
        if (!cfg.fixOmapRecoveryCursor) {
          // BUG-5b: uses UPPER_BOUND on "" -> starts strictly after "", skipping empty key ""!
          nextKey = 1;
        } else {
          // FIX-5b: uses LOWER_BOUND on "" -> includes empty key "" (key 0)!
          if (d.omapEmptyKey) { nextKey = 0; } else { nextKey = 1; }
        }
      } else {
        nextKey = f.omapCursor + 1; // UPPER_BOUND on last recovered key
      }

      // Emit at most 1 key per chunk
      added = 0;
      if (nextKey == 0 && d.omapEmptyKey) {
        f.omapGotEmptyKey = true;
        added = 1;
        if (cfg.fixOmapRecoveryCursor) {
          f.omapCursor = 0;
        }
        // More normal keys exist -> STOP (omap_complete = false)
        if (d.omapKeyCount > 0) {
          fibers[fid] = f;
          send this, eAsyncResume, fid;
          return;
        }
      } else if (nextKey >= 1 && nextKey <= d.omapKeyCount) {
        f.omapGotCount = f.omapGotCount + 1;
        added = 1;
        if (cfg.fixOmapRecoveryCursor) {
          // FIX-5a: advance omap_recovered_to to last emitted key!
          f.omapCursor = nextKey;
        }
        // If more keys remain -> callback returns STOP -> omap_complete = false!
        if (nextKey < d.omapKeyCount) {
          fibers[fid] = f;
          send this, eAsyncResume, fid;
          return;
        }
      }

      // omap_complete = true! Verify all keys including empty key "" were recovered!
      if (d.omapEmptyKey && !f.omapGotEmptyKey) {
        announce eOsdSpecDataLoss,
          "read_omap_for_push_op silently dropped empty-string OMAP key via UPPER_BOUND seek";
      }
      if (f.omapGotCount != d.omapKeyCount) {
        announce eOsdSpecDataLoss,
          format("read_omap_for_push_op lost OMAP keys: got={0}, expected={1}",
                 f.omapGotCount, d.omapKeyCount);
      }
      send f.reply, eOsdOpDone, (opId = f.opId, ok = true, rval = 0, version = 0, val = 0, outCount = f.omapGotCount);
      fibers -= (fid);
      return;
    }

    // -------------------------------------------------------------------------
    // 6. OSD_OP_RECOVERY_PUSH (CEGAR-MITIGATED on 270313dc217)
    //    handle_push:1173 & _handle_pull_response:977 invoke unguarded lock_excl_sync() on an
    //    unlocked multi-chunk OBC, but while chunks are in flight `soid` remains in local_missing
    //    and is_recovering, blocking ClientRequest (do_recover_missing / is_missing_head_and_clones),
    //    commit_clone_overlap_plan (local_missing.is_missing(c.clone)), start_primary_recovery_ops,
    //    SnapTrim, and Scrub.
    // @ceph-anchor replicated_recovery_backend.cc:977,1041,1173 + pg_recovery.cc:193 + pg.cc:1944
    // -------------------------------------------------------------------------
    if (f.kind == OSD_OP_RECOVERY_PUSH) {
      idx = Idx(1, f.oid);
      if (f.step == 0) {
        // Chunk 1: object is in local_missing until final chunk calls on_local_recover
        missing[idx] = true;
        o = obc[idx];
        o.inCache = true;
        o.loadingStarted = true;
        o.fullyLoaded = true;
        o.version = f.pushVersion;
        o.val = f.pushVal;
        o.present = true;
        if (cfg.fixUnloadedAndPushLockExcl) {
          if (o.readers > 0 || o.writers > 0 || o.excl) {
            send this, eAsyncResume, fid;
            return;
          }
          o.excl = true; // hold exclusive lock across multi-chunk push
        }
        obc[idx] = o;
        // Yield between Chunk 1 and Final Chunk (readers skip because missing[idx] == true!)
        f.step = 1;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 1) {
        // Final chunk: handle_push line 1173 calls manager.lock_excl_sync()!
        if (!cfg.fixUnloadedAndPushLockExcl) {
          if (!LockExclSync(1, f.oid, "ReplicatedRecoveryBackend::handle_push")) {
            fibers -= (fid);
            send f.reply, eOsdOpDone, (opId = f.opId, ok = false, rval = 0, version = 0, val = 0, outCount = 0);
            return;
          }
        }
        // on_local_recover clears local_missing; release excl lock and finish
        missing[idx] = false;
        o = obc[idx];
        o.excl = false;
        obc[idx] = o;
        send f.reply, eOsdOpDone, (opId = f.opId, ok = true, rval = 0, version = f.pushVersion, val = f.pushVal, outCount = 0);
        fibers -= (fid);
        return;
      }
    }

    // -------------------------------------------------------------------------
    // 7. OSD_OP_CLONE_OVERLAP & Unloaded OBC Client Load (CEGAR-FALSIFIED on 270313dc217)
    //    try_lock_cached_obc_for_read (object_context_loader.h:280) omits a loading_started
    //    check, but its only caller (commit_clone_overlap_plan) passes clone OIDs, and every
    //    clone insertion site sets loading_started=true synchronously without co_await on
    //    Seastar's single-threaded reactor. Only head OIDs are inserted unloaded across co_await.
    // @ceph-anchor object_context_loader.h:280-292 + object_context_loader.cc:132-153 + replicated_recovery_backend.cc:1037
    // -------------------------------------------------------------------------
    if (f.kind == OSD_OP_CLONE_OVERLAP) {
      idx = Idx(0, f.oid);
      if (f.step == 0) {
        // CEGAR: All clone insertion sites set loading_started=true synchronously without co_await
        // (only head OIDs can be inserted unloaded across co_await, never passed to try_lock_cached_obc_for_read).
        o = obc[idx];
        if (!o.inCache) {
          o.inCache = true;
          o.loadingStarted = true;
          o.fullyLoaded = true;
          obc[idx] = o;
        }
        f.step = 1;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 1) {
        o = obc[idx];
        if (!o.loadingStarted) {
          if (!LockExclSync(0, f.oid, "ObjectContextLoader::load_and_lock_head")) {
            fibers -= (fid);
            send f.reply, eOsdOpDone, (opId = f.opId, ok = false, rval = 0, version = 0, val = 0, outCount = 0);
            return;
          }
          o = obc[idx];
          o.loadingStarted = true;
          o.fullyLoaded = true;
          o.excl = false;
          obc[idx] = o;
        }
        send f.reply, eOsdOpDone, (opId = f.opId, ok = true, rval = 0, version = 0, val = 0, outCount = 0);
        fibers -= (fid);
        return;
      }
    }

    // -------------------------------------------------------------------------
    // 8. OSD_OP_RECOVERY_LEAK (OSD BUG-11 — CONFIRMED LIVE: recovering leak + silent data loss!)
    //    Live cluster confirmed recover_object early return (!obc->obs.exists && !has_pushes())
    //    leaks recovering[soid] AND PGRecovery::enqueue_push still posts ObjectPushed(soid),
    //    causing silent data loss (-ENOENT on active+clean backfill replica) if recreated while
    //    an earlier object holds last_backfill.
    // @ceph-anchor src/crimson/osd/replicated_recovery_backend.cc:50-73,129-131 + pg_recovery.cc:628-649
    // -------------------------------------------------------------------------
    if (f.kind == OSD_OP_RECOVERY_LEAK) {
      if (f.step == 0) {
        // Urgent/backfill recovery inserts oid into recoveringMap, yields before locking obc
        recoveringMap[f.oid] = true;
        f.step = 1;
        fibers[fid] = f;
        send this, eAsyncResume, fid;
        return;
      }
      if (f.step == 1) {
        // Concurrent delete removed the object before recover_object acquired obc!
        // !obc->obs.exists && !has_pushes() -> early return!
        if (cfg.fixRecoveringMapLeaks) {
          // FIX-11: Clean up recoveringMap and wake waiters!
          recoveringMap[f.oid] = false;
        }
        // BUG-11: returns interruptor::now() WITHOUT removing oid from recoveringMap!
        if (recoveringMap[f.oid]) {
          announce eOsdSpecRecoveryViolation,
            format("recover_object leaked oid {0} in recovering map (permanent client hang on wait_for_recovered)",
                   f.oid);
        }
        send f.reply, eOsdOpDone, (opId = f.opId, ok = true, rval = 0, version = 0, val = 0, outCount = 0);
        fibers -= (fid);
        return;
      }
    }
  }

  start state Active {
    entry (c: tOsdCfg) {
      var i: int;
      cfg = c;
      mapEpoch = 10;
      lastPeeringReset = 10;
      nextVersion = 1;
      nextTid = 0;
      nextCommitId = 0;
      nextFiberId = 0;

      diskObj = default(seq[tDiskObj]);
      missing = default(seq[bool]);
      obc = default(seq[tObc]);
      i = 0;
      while (i < 6) {
        // Seed head 0 (oid 0) as existing at version 1, val 100, with OMAP empty key + 2 normal keys
        // Seed clone 1 (oid 1) as existing at version 1, val 50 (for snaptrim/clone tests)
        if ((i % 3) == 0) {
          diskObj += (i, (present = true, version = 1, val = 100, omapEmptyKey = true, omapKeyCount = 2));
        } else if ((i % 3) == 1) {
          diskObj += (i, (present = true, version = 1, val = 50, omapEmptyKey = false, omapKeyCount = 0));
        } else {
          diskObj += (i, (present = false, version = 0, val = 0, omapEmptyKey = false, omapKeyCount = 0));
        }
        missing += (i, false);
        obc += (i, EmptyObc());
        i = i + 1;
      }

      lastUpdate = default(seq[int]);
      lastComplete = default(seq[int]);
      lastCompleteOndisk = default(seq[int]);
      pgCommittedTo = default(seq[int]);
      snapMapHasClone = default(seq[bool]);
      i = 0;
      while (i < 2) {
        lastUpdate += (i, 1);
        lastComplete += (i, 1);
        lastCompleteOndisk += (i, 1);
        pgCommittedTo += (i, 1);
        snapMapHasClone += (i, false);
        i = i + 1;
      }

      recoveringMap = default(seq[bool]);
      replicaRepopInFlight = default(seq[int]);
      ackedPresent = default(seq[bool]);
      ackedVer = default(seq[int]);
      ackedVal = default(seq[int]);
      i = 0;
      while (i < 3) {
        recoveringMap += (i, false);
        replicaRepopInFlight += (i, 0);
        if (i == 0) {
          ackedPresent += (i, true); ackedVer += (i, 1); ackedVal += (i, 100);
        } else if (i == 1) {
          ackedPresent += (i, true); ackedVer += (i, 1); ackedVal += (i, 50);
        } else {
          ackedPresent += (i, false); ackedVer += (i, 0); ackedVal += (i, 0);
        }
        i = i + 1;
      }

      pendingTrans = default(map[int, tPendingTxn]);
      committedVersions = default(map[int, bool]);
      committedVersions[1] = true;
      reqIdToVersion = default(map[int, int]);
      errorLogWaiting = default(map[int, int]);
      errorLogReplies = default(map[int, machine]);
      errorLogOpIds = default(map[int, int]);
      storeQueue = default(seq[tStoreOp]);
      fibers = default(map[int, tAsyncFiber]);
    }

    on eOsdRunOp do (ev: (reply: machine, opId: int, req: tOsdReq)) {
      var atVer: int;
      var tid: int;
      var cid: int;
      var fid: int;
      var sendOp: bool;
      var hasClone: bool;
      var o: tObc;
      var idx: int;
      var ks: seq[int];
      var i: int;
      var found: bool;
      var minPendingVer: int;
      var maxPendingVer: int;
      var p: tPendingTxn;
      var targetVer: int;
      var repD: tDiskObj;

      // 1. Regular WRITE or CLONE_WRITE on Primary
      if (ev.req.kind == OSD_OP_WRITE || ev.req.kind == OSD_OP_CLONE_WRITE) {
        nextVersion = nextVersion + 1;
        atVer = nextVersion;
        nextTid = nextTid + 1;
        tid = nextTid;
        hasClone = (ev.req.kind == OSD_OP_CLONE_WRITE);

        lastUpdate[0] = atVer;
        lastComplete[0] = atVer;
        if (ev.req.reqId > 0) {
          reqIdToVersion[ev.req.reqId] = atVer;
        }

        pendingTrans[tid] = (
          tid = tid,
          atVersion = atVer,
          pending = 2, // primary + 1 replica
          oid = ev.req.oid,
          cloneOid = 1,
          hasClone = hasClone,
          val = ev.req.val,
          reply = ev.reply,
          opId = ev.opId
        );

        // @ceph-anchor replicated_backend.cc:178-192:
        // Send empty txn (sendOp = false) to backfill target when creating a clone or past last_backfill
        sendOp = !(cfg.replicaIsBackfillTarget && hasClone);

        send this, eNetRepOp, (
          epoch = mapEpoch,
          tid = tid,
          oid = ev.req.oid,
          cloneOid = 1,
          hasClone = hasClone,
          atVersion = atVer,
          val = ev.req.val,
          sendOp = sendOp,
          pgCommittedTo = pgCommittedTo[0]
        );

        nextCommitId = nextCommitId + 1;
        cid = nextCommitId;
        SubmitStoreTxn((
          commitId = cid, shard = 0, epoch = mapEpoch, tid = tid,
          oid = ev.req.oid, cloneOid = 1, hasClone = hasClone,
          atVersion = atVer, val = ev.req.val, applyData = true,
          isDelete = false, isReplicaRepop = false, isErrorLog = false,
          lcodAtSubmit = lastComplete[0]
        ));
        return;
      }

      // 2. ERROR_LOG_WRITE (PG::submit_error_log -> MOSDPGUpdateLogMissing, NOT in pending_trans!)
      // @ceph-anchor pg.cc:1234-1323 + logmissing_request_reply.cc:59-77
      if (ev.req.kind == OSD_OP_ERROR_LOG_WRITE) {
        nextVersion = nextVersion + 1;
        atVer = nextVersion;
        nextTid = nextTid + 1;
        tid = nextTid;
        lastUpdate[0] = atVer;
        lastComplete[0] = atVer;
        if (ev.req.reqId > 0) {
          reqIdToVersion[ev.req.reqId] = atVer;
        }
        errorLogWaiting[tid] = atVer;
        errorLogReplies[tid] = ev.reply;
        errorLogOpIds[tid] = ev.opId;
        send this, eNetUpdateLogMissing, (
          epoch = mapEpoch, tid = tid, oid = ev.req.oid, atVersion = atVer
        );
        return;
      }

      // 3. DUP_REQ -> PG::already_complete -> ReplicatedBackend::request_committed (OSD BUG-4b)
      // @ceph-anchor replicated_backend.cc:315-343
      if (ev.req.kind == OSD_OP_DUP_REQ) {
        if (!(ev.req.reqId in reqIdToVersion)) {
          send ev.reply, eOsdOpDone, (opId = ev.opId, ok = true, rval = 0, version = 0, val = 0, outCount = 0);
          return;
        }
        targetVer = reqIdToVersion[ev.req.reqId];
        ks = keys(pendingTrans);
        if (sizeof(ks) > 0) {
          minPendingVer = 999999;
          maxPendingVer = -1;
          found = false;
          i = 0;
          while (i < sizeof(ks)) {
            p = pendingTrans[ks[i]];
            if (p.atVersion < minPendingVer) { minPendingVer = p.atVersion; }
            if (p.atVersion > maxPendingVer) { maxPendingVer = p.atVersion; }
            if (p.atVersion == targetVer) { found = true; }
            i = i + 1;
          }
          if (minPendingVer <= targetVer && !found) {
            if (!cfg.fixRequestCommittedBounds) {
              // BUG-4b: replicated_backend.cc:326 walks iter past pending_trans.end() -> UB / assert crash!
              announce eOsdSpecAbort,
                format("ReplicatedBackend::request_committed OOB iterator dereference/assert on v{0} (min pending_trans=v{1}, target absent)",
                       targetVer, minPendingVer);
              send ev.reply, eOsdOpDone, (opId = ev.opId, ok = false, rval = 0, version = 0, val = 0, outCount = 0);
              return;
            }
          }
        }
        send ev.reply, eOsdOpDone, (opId = ev.opId, ok = true, rval = 0, version = targetVer, val = 0, outCount = 0);
        return;
      }

      // 4. RECOVERY_DEL (CEGAR-MITIGATED on 270313dc217)
      //    handle_backfill_remove / local_recover_delete DO leave a stale present=true OBC
      //    in obc_registry (confirmed in live osd.0.log), BUT before the backfill target can
      //    serve replica reads, backfill completion changes acting and PG::on_change (pg.cc:1901)
      //    calls obc_registry.invalidate_on_interval_change(), evicting the stale OBC.
      // @ceph-anchor replicated_recovery_backend.cc:290-336 + recovery_backend.cc:211-230,310-345 + pg.cc:1901
      if (ev.req.kind == OSD_OP_RECOVERY_DEL) {
        idx = Idx(ev.req.targetShard, ev.req.oid);
        // Simulate scan_for_backfill_replica having loaded OBC into obc_registry
        o = obc[idx];
        o.inCache = true;
        o.loadingStarted = true;
        o.fullyLoaded = true;
        o.present = true;
        o.version = diskObj[idx].version;
        o.val = diskObj[idx].val;
        obc[idx] = o;

        // Delete object on disk
        diskObj[idx] = (present = false, version = diskObj[idx].version, val = 0, omapEmptyKey = false, omapKeyCount = 0);
        // CEGAR: Backfill completion changes acting -> PG::on_change calls
        // obc_registry.invalidate_on_interval_change() (pg.cc:1901) before replica reads!
        obc[idx] = EmptyObc();
        // Check invariant: obc_registry must not hold a valid present=true OBC when readable!
        if (obc[idx].inCache && obc[idx].present && !diskObj[idx].present) {
          announce eOsdSpecObcStale,
            format("handle_backfill_remove/local_recover_delete left stale present=true OBC in obc_registry for deleted oid {0}",
                   ev.req.oid);
        }
        send ev.reply, eOsdOpDone, (opId = ev.opId, ok = true, rval = 0, version = 0, val = 0, outCount = 0);
        return;
      }

      // 5. CLONE_OVERLAP helper: concurrent try_lock_cached_obc_for_read
      //    CEGAR: commit_clone_overlap_plan (replicated_recovery_backend.cc:1041) skips any
      //    candidate where pg.get_local_missing().is_missing(c.clone), and only passes clone OIDs.
      // @ceph-anchor object_context_loader.h:280-292 + replicated_recovery_backend.cc:1041-1049
      if (ev.req.kind == OSD_OP_CLONE_OVERLAP && ev.req.val == 1) {
        // val == 1 means: invoke try_lock_cached_obc_for_read(oid) on targetShard
        idx = Idx(ev.req.targetShard, ev.req.oid);
        o = obc[idx];
        if (!missing[idx] && o.inCache && o.writers == 0 && !o.excl) {
          if (!cfg.fixUnloadedAndPushLockExcl || o.fullyLoaded) {
            o.readers = o.readers + 1;
            obc[idx] = o;
          }
        }
        send ev.reply, eOsdOpDone, (opId = ev.opId, ok = true, rval = 0, version = 0, val = 0, outCount = 0);
        return;
      }

      // 6. INTERVAL_CHANGE (same-primary peering reset -> bumps epoch, clears errorLogWaiting)
      // val == 0: also sends stale-epoch MOSDPGPCT; val == 1: interval change only (no PCT)
      // @ceph-anchor pg.cc:1902-1936 + pg.cc:425-428 + logmissing_request_reply.cc:59-77 + pgpct_request.cc:54-73
      if (ev.req.kind == OSD_OP_INTERVAL_CHANGE) {
        if (ev.req.val == 0) {
          send this, eNetPct, (epoch = mapEpoch, pgCommittedTo = nextVersion + 5);
        }
        mapEpoch = mapEpoch + 1;
        lastPeeringReset = mapEpoch;
        // PG::on_change clears log_entry_update_waiting_on & pending_trans!
        ks = keys(errorLogWaiting);
        i = 0;
        while (i < sizeof(ks)) {
          tid = ks[i];
          send errorLogReplies[tid], eOsdOpDone, (opId = errorLogOpIds[tid], ok = false, rval = 0, version = 0, val = 0, outCount = 0);
          i = i + 1;
        }
        errorLogWaiting = default(map[int, int]);
        errorLogReplies = default(map[int, machine]);
        errorLogOpIds = default(map[int, int]);
        send ev.reply, eOsdOpDone, (opId = ev.opId, ok = true, rval = 0, version = 0, val = 0, outCount = 0);
        return;
      }

      // 7. PRIMARY_FAILOVER (check if replica claims complete without having the data -> OSD BUG-1!)
      if (ev.req.kind == OSD_OP_PRIMARY_FAILOVER) {
        i = 0;
        while (i < 2) {
          if (ackedPresent[i] && lastComplete[1] >= ackedVer[i] && !missing[Idx(1, i)]) {
            repD = diskObj[Idx(1, i)];
            if (!repD.present || repD.version < ackedVer[i] || repD.val != ackedVal[i]) {
              announce eOsdSpecDataLoss,
                format("Primary failover data loss on oid {0}: replica claims last_complete=v{1} & not missing, but disk has (present={2}, ver={3}, val={4}) vs acked (ver={5}, val={6})",
                       i, lastComplete[1], repD.present, repD.version, repD.val, ackedVer[i], ackedVal[i]);
            }
          }
          i = i + 1;
        }
        send ev.reply, eOsdOpDone, (opId = ev.opId, ok = true, rval = 0, version = 0, val = 0, outCount = 0);
        return;
      }

      // 8. Spawn async Seastar fiber for multi-step operations
      nextFiberId = nextFiberId + 1;
      fid = nextFiberId;
      fibers[fid] = (
        fiberId = fid,
        kind = ev.req.kind,
        step = 0,
        opId = ev.opId,
        reply = ev.reply,
        oid = ev.req.oid,
        val = ev.req.val,
        reqId = ev.req.reqId,
        targetShard = ev.req.targetShard,
        epochStarted = mapEpoch,
        indataLen = 64,
        expectedLen = 64,
        outdataCount = 0,
        snapObcVer = 0,
        snapObcVal = 0,
        chunkNum = 0,
        omapCursor = -1,
        omapGotEmptyKey = false,
        omapGotCount = 0,
        pushVersion = 2,
        pushVal = 200
      );
      StepFiber(fid);
    }

    // -------------------------------------------------------------------------
    // Replica handles MOSDRepOp (OSD BUG-1, BUG-2, BUG-13 — ALL CONFIRMED LIVE)
    // @ceph-anchor src/crimson/osd/pg.cc:1534-1567, 1596-1642
    // -------------------------------------------------------------------------
    on eNetRepOp do (msg: (
      epoch: int, tid: int, oid: int, cloneOid: int, hasClone: bool,
      atVersion: int, val: int, sendOp: bool, pgCommittedTo: int
    )) {
      var txnNonEmpty: bool;
      var transactionApplied: bool;
      var cid: int;

      if (msg.epoch < lastPeeringReset) {
        return;
      }

      replicaRepopInFlight[msg.oid] = replicaRepopInFlight[msg.oid] + 1;

      // Initial decoded txn state: empty iff !sendOp
      txnNonEmpty = msg.sendOp;

      if (!cfg.fixEmptyRepopSnapmap) {
        // BUG-1: pg.cc:1557 calls update_snap_map(log_entries, txn) BEFORE testing !txn.empty()!
        // When hasClone == true (clone.snap < CEPH_MAXSNAP), snap_mapper appends to txn -> txnNonEmpty = true!
        if (msg.hasClone) {
          snapMapHasClone[1] = true;
          txnNonEmpty = true;
        }
        // BUG-1: pg.cc:1566 and pg.cc:1661 pass !txn.empty() (ignoring original transaction_applied)!
        transactionApplied = txnNonEmpty;
      } else {
        // FIX-1: Capture transaction_applied BEFORE update_snap_map, skip snap_map if empty,
        // and honor transaction_applied parameter in PG::log_operation!
        transactionApplied = msg.sendOp;
        if (transactionApplied && msg.hasClone) {
          snapMapHasClone[1] = true;
        }
      }

      // pg.cc:1646: clear_repop_obc runs BEFORE do_transaction submits/commits!
      ClearRepopObc(1, msg.oid);

      // PeeringState::append_log(transaction_applied)
      lastUpdate[1] = msg.atVersion;
      if (msg.pgCommittedTo > pgCommittedTo[1]) {
        pgCommittedTo[1] = msg.pgCommittedTo;
      }
      if (transactionApplied) {
        // Marks objects as NOT missing and advances last_complete!
        missing[Idx(1, msg.oid)] = false;
        if (msg.hasClone) {
          missing[Idx(1, msg.cloneOid)] = false;
        }
        lastComplete[1] = msg.atVersion;
      } else {
        // Correctly marks objects missing on backfill/async-recovery target!
        missing[Idx(1, msg.oid)] = true;
        if (msg.hasClone) {
          missing[Idx(1, msg.cloneOid)] = true;
        }
      }

      // BUG-13: pg.cc:1589-1590 updates last_complete_ondisk SYNCHRONOUSLY BEFORE do_transaction commits!
      if (!cfg.fixStaleEpochAndLcod) {
        lastCompleteOndisk[1] = lastComplete[1];
        if (lastCompleteOndisk[1] > diskObj[Idx(1, msg.oid)].version && msg.sendOp) {
          announce eOsdSpecWatermarkViolation,
            format("Replica handle_rep_op advanced last_complete_ondisk=v{0} BEFORE do_transaction committed (disk=v{1})",
                   lastCompleteOndisk[1], diskObj[Idx(1, msg.oid)].version);
        }
      }

      nextCommitId = nextCommitId + 1;
      cid = nextCommitId;
      SubmitStoreTxn((
        commitId = cid, shard = 1, epoch = msg.epoch, tid = msg.tid,
        oid = msg.oid, cloneOid = msg.cloneOid, hasClone = msg.hasClone,
        atVersion = msg.atVersion, val = msg.val, applyData = msg.sendOp,
        isDelete = false, isReplicaRepop = true, isErrorLog = false,
        lcodAtSubmit = lastComplete[1]
      ));
    }

    // Primary handles MOSDRepOpReply
    on eNetRepOpReply do (rep: (
      epoch: int, tid: int, fromShard: int, atVersion: int, lcod: int
    )) {
      var p: tPendingTxn;
      if (rep.epoch < lastPeeringReset) {
        return;
      }
      if (!(rep.tid in pendingTrans)) {
        return;
      }
      p = pendingTrans[rep.tid];
      p.pending = p.pending - 1;
      if (p.pending == 0) {
        pendingTrans -= (rep.tid);
        CompleteWrite(p.atVersion, lastComplete[0]);
        ackedPresent[p.oid] = true;
        ackedVer[p.oid] = p.atVersion;
        ackedVal[p.oid] = p.val;
        if (p.hasClone) {
          ackedPresent[p.cloneOid] = true;
          ackedVer[p.cloneOid] = p.atVersion;
          ackedVal[p.cloneOid] = diskObj[Idx(0, p.cloneOid)].val;
        }
        send p.reply, eOsdOpDone, (
          opId = p.opId, ok = true, rval = 0, version = p.atVersion, val = p.val, outCount = 1
        );
      } else {
        pendingTrans[rep.tid] = p;
      }
    }

    // Replica handles MOSDPGUpdateLogMissing
    on eNetUpdateLogMissing do (msg: (epoch: int, tid: int, oid: int, atVersion: int)) {
      var cid: int;
      nextCommitId = nextCommitId + 1;
      cid = nextCommitId;
      SubmitStoreTxn((
        commitId = cid, shard = 1, epoch = msg.epoch, tid = msg.tid,
        oid = msg.oid, cloneOid = -1, hasClone = false,
        atVersion = msg.atVersion, val = 0, applyData = false,
        isDelete = false, isReplicaRepop = false, isErrorLog = true,
        lcodAtSubmit = lastComplete[1]
      ));
    }

    // Primary handles MOSDPGUpdateLogMissingReply (OSD BUG-12a — CONFIRMED LIVE SIGABRT)
    // @ceph-anchor logmissing_request_reply.cc:59-77 + pg.cc:1776-1806
    on eNetUpdateLogMissingReply do (rep: (epoch: int, tid: int, fromShard: int)) {
      var r: machine;
      var opId: int;
      var atVer: int;
      if (cfg.fixStaleEpochAndLcod && rep.epoch < lastPeeringReset) {
        // FIX-12a: discard stale-epoch reply via can_discard_replica_op
        return;
      }
      if (!(rep.tid in errorLogWaiting)) {
        // BUG-12a: pg.cc:1825-1827 hits ceph_abort_msg("got reply on unknown tid")!
        announce eOsdSpecAbort,
          "do_update_log_missing_reply ceph_abort_msg: got stale-epoch reply on unknown tid (missing can_discard_replica_op)";
        return;
      }
      atVer = errorLogWaiting[rep.tid];
      r = errorLogReplies[rep.tid];
      opId = errorLogOpIds[rep.tid];
      errorLogWaiting -= (rep.tid);
      errorLogReplies -= (rep.tid);
      errorLogOpIds -= (rep.tid);
      CompleteWrite(atVer, lastComplete[0]);
      send r, eOsdOpDone, (opId = opId, ok = true, rval = -2, version = atVer, val = 0, outCount = 0);
    }

    // Replica / promoted primary handles MOSDPGPCT (OSD BUG-12b — CONFIRMED LIVE PCT REGRESSION)
    // @ceph-anchor pgpct_request.cc:42-97 + replicated_backend.cc:401-406 + src/osd/PeeringState.h:2298
    on eNetPct do (msg: (epoch: int, pgCommittedTo: int)) {
      if (cfg.fixStaleEpochAndLcod && msg.epoch < lastPeeringReset) {
        // FIX-12b: discard stale-epoch MOSDPGPCT via can_discard_replica_op
        return;
      }
      if (msg.epoch < lastPeeringReset) {
        // BUG-12b: PGPCTRequest never calls can_discard_replica_op, letting stale-epoch PCT advance pg_committed_to!
        pgCommittedTo[1] = msg.pgCommittedTo;
        announce eOsdSpecWatermarkViolation,
          format("PGPCTRequest accepted stale-epoch MOSDPGPCT (epoch={0} < last_peering_reset={1}) advancing pg_committed_to to {2}",
                 msg.epoch, lastPeeringReset, msg.pgCommittedTo);
        return;
      }
      if (msg.pgCommittedTo > pgCommittedTo[1]) {
        pgCommittedTo[1] = msg.pgCommittedTo;
      }
    }

    on eStoreCommit do (ev: (shard: int, commitId: int)) {
      var pick: int;
      var op: tStoreOp;
      if (sizeof(storeQueue) == 0) {
        return;
      }
      // Nondeterministically settle any pending SeaStore commit across shards/ops
      pick = choose(sizeof(storeQueue));
      op = storeQueue[pick];
      storeQueue -= (pick);
      ApplyStoreCommit(op);
    }

    on eAsyncResume do (fid: int) {
      StepFiber(fid);
    }
  }
}
