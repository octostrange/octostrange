// Classic OSD PrimaryLogPG + ECBackend (RMWPipeline & ECExtentCache) + PeeringState model.
// Audited & synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472.

machine PrimaryOsd {
  var cfg: tCfg;
  var worker: AsyncWorker;
  var shards: seq[ShardReplica]; // 0 = primary-capable local, 1 = primary-capable replica, 2 = non-primary shard

  // Primary object / snap state (oid 0 = head 0, oid 1 = clone head0@snap1)
  var head0Val: int;
  var snap1Val: int;
  var cloneDegraded: bool;

  // PGLog & RepGather pipeline state
  var nextVer: int;
  var projectedLastUpdate: int;
  var infoLastUpdate: int;
  var infoLastComplete: int;
  var pgCommittedTo: int;
  var pgTrimTo: int;
  var logTail: int;
  var nextRepTid: int;

  // RepGather queue & waiting_for_ondisk (#84325, NEW BUG #4)
  var repopQueue: seq[tRepop];
  var waitingForOndisk: set[int]; // versions that have dup waiters queued

  // Dup detection logs (#84324): PG::check_in_progress_op checks projected_log || pg_log
  var projectedLogReqIds: set[int];
  var projectedLogReqVer: map[int, int];
  var pgLogReqIds: set[int];
  var pgLogReqVer: map[int, int];
  // Ground-truth tracker of reqIds already accepted by submit_log_entries (to detect dup bypass!)
  var acceptedLogOnlyReqIds: set[int];

  // ECCommon::RMWPipeline + ECExtentCache state
  var extentCacheWaitingCount: int;  // number of RMW reads parked in ECExtentCache::waiting_ops
  var onWriteQueue: seq[tOnWriteCb]; // callbacks attached via ECExtentCache::add_on_write
  var rmwWaitingCommit: seq[int];    // repTids in ECCommon::RMWPipeline::waiting_commit
  var rmwPendingCommits: map[int, int]; // repTid -> remaining commit acks
  var rmwOpVer: map[int, int];       // repTid -> version
  var rmwOpOid: map[int, int];       // repTid -> oid
  var rmwOpVal: map[int, int];       // repTid -> val
  var rmwOpSkips2: map[int, bool];   // repTid -> skips shard 2
  var nextWriteAllShards: bool;

  // submit_log_entries tracking (log_entry_update_waiting_on)
  var logUpdateWaitingOn: map[int, int]; // repTid -> remaining acks (primary + replicas)
  var logUpdateVer: map[int, int];

  // Fast EC PWLC tracking for non-primary shard 2 (#83363)
  var pwlcShard2: tPwlcRange;
  var shard2DiskLuKnown: int; // tracks shard 2's actual disk last_update before peering

  // PeeringState peer tracking (#82691, #81183/#59995)
  var peerInfoLu: seq[int];          // indexed by shard 0..2
  var peerInfoLc: seq[int];          // indexed by shard 0..2
  var peerInfoLastBackfill: seq[int];// 0 = MIN, 1 = mid, 2 = MAX
  var peerMissingOid0: seq[bool];    // indexed by shard 0..2
  var isActingShard: seq[bool];      // indexed by shard 0..2
  var isBackfillTarget: seq[bool];   // indexed by shard 0..2
  var lastBackfillStarted: int;      // 0 = MIN, 1 = past oid 0, 2 = MAX

  // Degraded snap rollback & async EC read state (#80806, NEW BUG #3, NEW BUG #5)
  var objectsBlockedOnDegradedSnap: set[int]; // head oids blocked on degraded clone
  var waitingForDegradedClone: seq[tDeferredOp];
  var nextAsyncReadId: int;
  var pendingAsyncReadOps: map[int, tDeferredOp];

  // Pending reply tracking for synchronous/peering/verify ops
  var pendingVerifyReply: machine;
  var pendingVerifyOpId: int;
  var verifyWaitingShards: int;
  var verifyActive: bool;
  var verifyPendingQuiesce: bool;
  var lastParkedRmwRepTid: int;

  var pendingOmapReply: machine;
  var pendingOmapOpId: int;
  var pendingOmapGotEmpty: bool;
  var pendingOmapGotNormal: bool;
  var pendingOmapPushWaiting: bool;

  var pendingBalReadReply: map[int, machine];
  var pendingPeerReply: machine;
  var pendingPeerOpId: int;
  var pendingPeerKind: int; // 1 = pwlc, 2 = rewind+getmissing, 3 = fastec_tail_gap, 4 = mtrim
  var pendingPeerEffectiveTail: int;
  var pendingPeerShard1Lu: int;
  var pendingPeerTargetLu: int;
  var pendingPeerRewoundOid0: bool;

  // ==========================================================================
  // Helper functions mirroring Classic OSD C++
  // ==========================================================================

  fun FindRepopIdx(repTid: int): int {
    var i: int;
    i = 0;
    while (i < sizeof(repopQueue)) {
      if (repopQueue[i].repTid == repTid) {
        return i;
      }
      i = i + 1;
    }
    return -1;
  }

  fun MinUncommittedRepopVer(): int {
    var i: int;
    var best: int;
    best = 999999;
    i = 0;
    while (i < sizeof(repopQueue)) {
      if (!repopQueue[i].allCommitted && repopQueue[i].ver < best) {
        best = repopQueue[i].ver;
      }
      i = i + 1;
    }
    return best;
  }

  fun HasUncommittedRepop(): bool {
    var i: int;
    i = 0;
    while (i < sizeof(repopQueue)) {
      if (!repopQueue[i].allCommitted) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  // @ceph-anchor src/osd/PrimaryLogPG.cc:already_complete
  fun AlreadyComplete(v: int): bool {
    var i: int;
    i = 0;
    while (i < sizeof(repopQueue)) {
      if (repopQueue[i].ver > v) {
        return true;
      }
      if (!repopQueue[i].allCommitted) {
        return false;
      }
      i = i + 1;
    }
    return true;
  }

  // @ceph-anchor src/osd/PG.cc:check_in_progress_op
  fun CheckInProgressOp(reqId: int): int {
    // Returns version (> 0) if found in projected_log or pg_log, else 0.
    if (reqId in projectedLogReqIds) {
      return projectedLogReqVer[reqId];
    }
    if (reqId in pgLogReqIds) {
      return pgLogReqVer[reqId];
    }
    return 0;
  }

  // @ceph-anchor src/osd/PrimaryLogPG.cc:should_send_op
  fun ShouldSendOp(shardId: int, oid: int): bool {
    var shouldSend: bool;
    if (shardId == 0) {
      return true;
    }
    // PrimaryLogPG.cc:617-620:
    // hoid <= last_backfill_started || hoid <= peer_info[peer].last_backfill
    // Here oid 0 has position 1; last_backfill/last_backfill_started == 0 means MIN (< oid 0),
    // 1 means >= oid 0, 2 means MAX.
    shouldSend = (lastBackfillStarted >= 1) || (peerInfoLastBackfill[shardId] >= 1);
    announce eSpecShouldSendOp, (
      shardId = shardId,
      shouldSend = shouldSend,
      isBackfillTarget = isBackfillTarget[shardId]
    );
    return shouldSend;
  }

  // @ceph-anchor src/osd/PGBackend.cc:partial_write
  fun UpdatePwlcOnEntry(prevVer: int, ver: int, skipsShard2: bool) {
    if (skipsShard2) {
      if (!pwlcShard2.valid) {
        pwlcShard2 = (valid = true, fromVer = prevVer, toVer = ver);
      } else if (pwlcShard2.fromVer == pwlcShard2.toVer) {
        if (pwlcShard2.fromVer < ver) {
          pwlcShard2 = (valid = true, fromVer = prevVer, toVer = ver);
        }
      } else if (pwlcShard2.toVer == prevVer) {
        pwlcShard2 = (valid = true, fromVer = pwlcShard2.fromVer, toVer = ver);
      }
    } else {
      if (pwlcShard2.valid && pwlcShard2.fromVer < ver) {
        pwlcShard2 = (valid = true, fromVer = ver, toVer = ver);
      }
    }
  }

  // @ceph-anchor src/osd/PeeringState.cc:complete_write
  fun CompleteWriteWatermark(v: int) {
    var hasUncomm: bool;
    var minUncomm: int;
    hasUncomm = HasUncommittedRepop();
    minUncomm = MinUncommittedRepopVer();
    announce eSpecPctAdvance, (
      newPct = v,
      minUncommittedVer = minUncomm,
      hasUncommitted = hasUncomm
    );
    pgCommittedTo = v;
  }

  fun MaybeStartVerifyQuery() {
    if (verifyPendingQuiesce &&
        sizeof(repopQueue) == 0 &&
        extentCacheWaitingCount == 0 &&
        sizeof(onWriteQueue) == 0) {
      verifyPendingQuiesce = false;
      verifyActive = true;
      verifyWaitingShards = 3;
      send shards[0], eShardQueryState, this;
      send shards[1], eShardQueryState, this;
      send shards[2], eShardQueryState, this;
    }
  }

  // @ceph-anchor src/osd/PrimaryLogPG.cc:repop_all_committed
  // @ceph-anchor src/osd/PrimaryLogPG.cc:eval_repop
  fun RepopAllCommitted(repTid: int) {
    var idx: int;
    var r: tRepop;
    var front: tRepop;
    var isFront: bool;

    idx = FindRepopIdx(repTid);
    if (idx < 0) {
      return;
    }
    r = repopQueue[idx];
    r.allCommitted = true;
    repopQueue[idx] = r;

    isFront = (idx == 0);

    // NEW BUG #4: PrimaryLogPG.cc:12280 calls complete_write(repop->v) BEFORE
    // checking repop_queue.front() == repop!
    if (!cfg.fixOutOfOrderPct) {
      CompleteWriteWatermark(r.ver);
    }

    // #84325: PrimaryLogPG.cc:12315-12327 drains waiting_for_ondisk OUTSIDE
    // the repop_queue.front() == repop in-order loop!
    if (!cfg.fixEvalRepopOrder) {
      if (r.ver in waitingForOndisk) {
        announce eSpecEvalRepopDrainOndisk, (repopVer = r.ver, isQueueFront = isFront);
        waitingForOndisk -= (r.ver);
      }
    }

    // PrimaryLogPG.cc:12334-12346: pop committed prefix of repop_queue in order
    if (sizeof(repopQueue) > 0 && repopQueue[0].repTid == repTid) {
      while (sizeof(repopQueue) > 0 && repopQueue[0].allCommitted) {
        front = repopQueue[0];
        repopQueue -= (0);

        // Fix for NEW BUG #4: advance pg_committed_to strictly in repop_queue order
        if (cfg.fixOutOfOrderPct) {
          CompleteWriteWatermark(front.ver);
        }

        // Fix for #84325: drain waiting_for_ondisk strictly in repop_queue order
        if (cfg.fixEvalRepopOrder) {
          if (front.ver in waitingForOndisk) {
            announce eSpecEvalRepopDrainOndisk, (repopVer = front.ver, isQueueFront = true);
            waitingForOndisk -= (front.ver);
          }
        }

        if (!front.isLogOnly && front.oid == 0) {
          announce eSpecCommitAcked, (
            oid = front.oid,
            ver = front.ver,
            val = front.val,
            skipsShard2 = front.skipsShard2
          );
        }
      }
    }

    MaybeStartVerifyQuery();
  }

  // @ceph-anchor src/osd/ECCommon.cc:try_finish_rmw
  fun TryFinishRmw() {
    var tid: int;
    var rem: int;
    while (sizeof(rmwWaitingCommit) > 0) {
      tid = rmwWaitingCommit[0];
      if (!(tid in rmwPendingCommits)) {
        rmwWaitingCommit -= (0);
      } else {
        rem = rmwPendingCommits[tid];
        if (rem != 0) {
          return;
        }
        rmwWaitingCommit -= (0);
        rmwPendingCommits -= (tid);
        RepopAllCommitted(tid);
      }
    }
  }

  // Execute the deferred lambda from PrimaryLogPG::submit_log_entries
  // @ceph-anchor src/osd/PrimaryLogPG.cc:submit_log_entries
  fun RunSubmitLogEntriesCb(cb: tOnWriteCb) {
    var prevLu: int;
    var waitingCnt: int;

    prevLu = infoLastUpdate;
    if (cb.ver > infoLastUpdate) {
      infoLastUpdate = cb.ver;
    }
    infoLastComplete = infoLastUpdate;
    pgLogReqIds += (cb.reqId);
    pgLogReqVer[cb.reqId] = cb.ver;

    // Log-only entry goes to all acting/backfill shards (skipsShard2 = false)
    UpdatePwlcOnEntry(prevLu, cb.ver, false);

    waitingCnt = 1; // local primary BlueStore commit
    // Send MOSDPGUpdateLogMissing to replicas 1 & 2
    send shards[1], eUpdateLogMissing, (
      from = this,
      repTid = cb.repTid,
      ver = cb.ver,
      oid = cb.oid,
      reqId = cb.reqId,
      pgCommittedTo = pgCommittedTo,
      trimTo = pgTrimTo
    );
    waitingCnt = waitingCnt + 1;

    send shards[2], eUpdateLogMissing, (
      from = this,
      repTid = cb.repTid,
      ver = cb.ver,
      oid = cb.oid,
      reqId = cb.reqId,
      pgCommittedTo = pgCommittedTo,
      trimTo = pgTrimTo
    );
    waitingCnt = waitingCnt + 1;

    logUpdateWaitingOn[cb.repTid] = waitingCnt;
    logUpdateVer[cb.repTid] = cb.ver;

    // Local primary BlueStore OnComplete callback (PrimaryLogPG.cc:12587)
    send worker, eWorkerPing, (target = this, kind = 1, arg1 = cb.repTid, arg2 = cb.ver);
  }

  // Dispatch ECSubWrite transactions once ECExtentCache is ready
  // @ceph-anchor src/osd/ECCommon.cc:cache_ready
  fun DispatchEcWrite(repTid: int, ver: int, oid: int, val: int, skipsShard2: bool) {
    var prevLu: int;
    var s: int;
    var shouldSend: bool;
    var skipThis: bool;
    var pendingCnt: int;
    var cb: tOnWriteCb;

    prevLu = infoLastUpdate;
    if (ver > infoLastUpdate) {
      infoLastUpdate = ver;
    }
    infoLastComplete = infoLastUpdate;
    UpdatePwlcOnEntry(prevLu, ver, skipsShard2);

    pendingCnt = 0;
    s = 0;
    while (s < 3) {
      shouldSend = ShouldSendOp(s, oid);
      // ECCommon.cc:1123: skip_transaction for non-primary shard 2 on partial write
      skipThis = (!nextWriteAllShards && shouldSend && skipsShard2 && s == 2);
      if (!skipThis) {
        pendingCnt = pendingCnt + 1;
        if (s == 2 && shouldSend) {
          shard2DiskLuKnown = ver;
        }
        send shards[s], eEcSubWrite, (
          from = this,
          repTid = repTid,
          ver = ver,
          oid = oid,
          val = val,
          pgCommittedTo = pgCommittedTo,
          trimTo = pgTrimTo,
          isEmptyBackfillTxn = !shouldSend,
          skipsShard2 = skipsShard2
        );
      }
      s = s + 1;
    }
    nextWriteAllShards = false;
    rmwPendingCommits[repTid] = pendingCnt;

    // ECCommon.cc:1218-1225 -> ECExtentCache::Op::write_done fires callbacks attached to THIS cache op!
    while (sizeof(onWriteQueue) > 0 && onWriteQueue[0].attachRepTid == repTid) {
      cb = onWriteQueue[0];
      onWriteQueue -= (0);
      RunSubmitLogEntriesCb(cb);
    }
  }

  // Submit a normal or partial EC write (PrimaryLogPG::issue_repop -> ECBackend::submit_transaction)
  // @ceph-anchor src/osd/PrimaryLogPG.cc:issue_repop
  // @ceph-anchor src/osd/ECBackend.cc:submit_transaction
  // @ceph-anchor src/osd/ECCommon.cc:start_rmw
  // @ceph-anchor src/osd/ECExtentCache.cc:cache_maybe_ready
  fun SubmitEcWrite(
    clientId: int,
    oid: int,
    tid: int,
    reqId: int,
    val: int,
    skipsShard2: bool,
    needsRmwRead: bool
  ): int {
    var ver: int;
    var repTid: int;
    var r: tRepop;

    nextVer = nextVer + 1;
    ver = nextVer;
    projectedLastUpdate = ver;
    nextRepTid = nextRepTid + 1;
    repTid = nextRepTid;

    // PrimaryLogPG.cc:12374-12376: issue_repop adds entries to projected_log
    projectedLogReqIds += (reqId);
    projectedLogReqVer[reqId] = ver;
    pgLogReqIds += (reqId);
    pgLogReqVer[reqId] = ver;

    if (oid == 0) {
      head0Val = val;
    }

    announce eSpecClientWriteExec, (
      clientId = clientId,
      oid = oid,
      tid = tid,
      reqId = reqId,
      isDupBypass = false
    );

    r = (
      repTid = repTid,
      ver = ver,
      oid = oid,
      val = val,
      reqId = reqId,
      isLogOnly = false,
      allCommitted = false,
      pendingCommits = 0,
      skipsShard2 = skipsShard2
    );
    repopQueue += (sizeof(repopQueue), r);
    rmwWaitingCommit += (sizeof(rmwWaitingCommit), repTid);
    rmwOpVer[repTid] = ver;
    rmwOpOid[repTid] = oid;
    rmwOpVal[repTid] = val;
    rmwOpSkips2[repTid] = skipsShard2;

    // ECExtentCache.cc:231-257,350: waiting_ops is a strict FIFO per PG ("This cache will never
    // re-order IO"). Any write arriving while an earlier op is waiting in waiting_ops parks behind it!
    if (needsRmwRead || extentCacheWaitingCount > 0) {
      extentCacheWaitingCount = extentCacheWaitingCount + 1;
      lastParkedRmwRepTid = repTid;
      rmwPendingCommits[repTid] = -1; // parked in ECExtentCache::waiting_ops
    } else {
      DispatchEcWrite(repTid, ver, oid, val, skipsShard2);
    }
    return ver;
  }

  // @ceph-anchor src/osd/PrimaryLogPG.cc:record_write_error
  // @ceph-anchor src/osd/PrimaryLogPG.cc:submit_log_entries
  // @ceph-anchor src/osd/ECCommon.cc:call_write_ordered
  // @ceph-anchor src/osd/ECExtentCache.h:add_on_write
  fun SubmitLogOnlyError(
    reply: machine,
    clientId: int,
    oid: int,
    tid: int,
    reqId: int,
    isDupBypass: bool
  ): int {
    var ver: int;
    var repTid: int;
    var r: tRepop;
    var cb: tOnWriteCb;

    nextVer = nextVer + 1;
    ver = nextVer;
    projectedLastUpdate = ver;
    nextRepTid = nextRepTid + 1;
    repTid = nextRepTid;

    announce eSpecClientWriteExec, (
      clientId = clientId,
      oid = oid,
      tid = tid,
      reqId = reqId,
      isDupBypass = isDupBypass
    );

    acceptedLogOnlyReqIds += (reqId);

    // #84324: PrimaryLogPG.cc:12495-12500 omits projected_log.add(entry)!
    if (cfg.fixLogOnlyProjectedLog) {
      projectedLogReqIds += (reqId);
      projectedLogReqVer[reqId] = ver;
    }

    r = (
      repTid = repTid,
      ver = ver,
      oid = oid,
      val = 0,
      reqId = reqId,
      isLogOnly = true,
      allCommitted = false,
      pendingCommits = 0,
      skipsShard2 = false
    );
    repopQueue += (sizeof(repopQueue), r);

    // ECCommon.cc:1334-1337 call_write_ordered
    nextWriteAllShards = true;
    cb = (
      attachRepTid = lastParkedRmwRepTid,
      repTid = repTid,
      ver = ver,
      oid = oid,
      reqId = reqId,
      clientId = clientId,
      tid = tid,
      reply = reply
    );
    if (extentCacheWaitingCount == 0) {
      // ECExtentCache.h:369-370: waiting_ops empty -> execute immediately!
      RunSubmitLogEntriesCb(cb);
    } else {
      // ECExtentCache.h:372: waiting_ops non-empty -> attach to waiting_ops.back()!
      onWriteQueue += (sizeof(onWriteQueue), cb);
    }
    return ver;
  }

  // @ceph-anchor src/osd/PrimaryLogPG.cc:block_write_on_degraded_snap
  fun BlockWriteOnDegradedSnap(defOp: tDeferredOp) {
    // PrimaryLogPG.cc:828: ceph_assert(objects_blocked_on_degraded_snap.count(snap.get_head()) == 0);
    if (defOp.oid in objectsBlockedOnDegradedSnap) {
      announce eSpecOsdAssertCrash,
        format("PrimaryLogPG.cc:828 FAILED ceph_assert(objects_blocked_on_degraded_snap.count(head) == 0) on double-dispatched compound op tid={0}",
          defOp.tid);
      return;
    }
    objectsBlockedOnDegradedSnap += (defOp.oid);
    waitingForDegradedClone += (sizeof(waitingForDegradedClone), defOp);
    announce eSpecRollbackDeferred, (oid = defOp.oid, snapVal = defOp.rollbackSnapVal, tid = defOp.tid);
  }

  // @ceph-anchor src/osd/PrimaryLogPG.cc:execute_ctx
  // @ceph-anchor src/osd/PrimaryLogPG.cc:_rollback_to
  // @ceph-anchor src/osd/PrimaryLogPG.cc:prepare_transaction
  fun ExecuteRollbackOp(defOp: tDeferredOp, fromAsyncReadComplete: bool) {
    var arId: int;
    var ver: int;

    if (cloneDegraded) {
      // _rollback_to sees degraded clone -> block_write_on_degraded_snap + returns -EAGAIN
      BlockWriteOnDegradedSnap(defOp);

      // NEW BUG #3: PrimaryLogPG.cc:4681-4696: for compound [READ, ROLLBACK],
      // pending_async_reads is non-empty when _rollback_to returns -EAGAIN!
      // Main checks `if (result == -EINPROGRESS || pending_async_reads)` BEFORE `if (result == -EAGAIN)`!
      if (defOp.isCompound && !fromAsyncReadComplete && !cfg.fixCompoundReadEagain) {
        nextAsyncReadId = nextAsyncReadId + 1;
        arId = nextAsyncReadId;
        pendingAsyncReadOps[arId] = defOp;
        send worker, eWorkerPing, (target = this, kind = 4, arg1 = arId, arg2 = 0);
      }
      return;
    }

    // Clone is clean -> execute rollback to snap1Val
    ver = SubmitEcWrite(
      defOp.clientId,
      defOp.oid,
      defOp.tid,
      defOp.reqId,
      defOp.rollbackSnapVal,
      false,
      false
    );
    announce eSpecRollbackCompleted, (oid = defOp.oid, snapVal = defOp.rollbackSnapVal, tid = defOp.tid);
  }

  // Drain all RMW reads parked in ECExtentCache::waiting_ops
  fun DrainParkedRmwReads() {
    var i: int;
    var tid: int;
    i = 0;
    while (i < sizeof(rmwWaitingCommit)) {
      tid = rmwWaitingCommit[i];
      if ((tid in rmwPendingCommits) && rmwPendingCommits[tid] == -1) {
        if (extentCacheWaitingCount > 0) {
          extentCacheWaitingCount = extentCacheWaitingCount - 1;
        }
        DispatchEcWrite(tid, rmwOpVer[tid], rmwOpOid[tid], rmwOpVal[tid], rmwOpSkips2[tid]);
      }
      i = i + 1;
    }
    TryFinishRmw();
  }

  // @ceph-anchor src/osd/PeeringState.cc:consider_adjusting_pwlc
  fun ConsiderAdjustingPwlc(lastComplete: int) {
    if (!pwlcShard2.valid) {
      return;
    }
    if (lastComplete > pwlcShard2.toVer) {
      pwlcShard2 = (valid = true, fromVer = lastComplete, toVer = lastComplete);
    } else if (lastComplete < pwlcShard2.toVer) {
      if (cfg.fixPwlcRollbackRange) {
        // Fix for #83363: preserve fromVer when fromVer <= lastComplete < toVer!
        if (lastComplete < pwlcShard2.fromVer) {
          pwlcShard2 = (valid = true, fromVer = lastComplete, toVer = lastComplete);
        } else {
          pwlcShard2 = (valid = true, fromVer = pwlcShard2.fromVer, toVer = lastComplete);
        }
      } else {
        // Main @ 270313dc217 PeeringState.cc:3718-3719: clobbers fromVer = lastComplete!
        pwlcShard2 = (valid = true, fromVer = lastComplete, toVer = lastComplete);
      }
    }
  }

  // Helper: execute a single client/driver op
  fun HandleDriverOp(reply: machine, opId: int, op: tClientOp) {
    var ver: int;
    var dupVer: int;
    var defOp: tDeferredOp;
    var queued: seq[tDeferredOp];
    var i: int;
    var midVer: int;
    var topVer: int;
    var authTail: int;
    var getTail: int;
    var s1Lu: int;
    var effTail: int;

    if (op.kind == OP_FULL_WRITE) {
      // Check objects_blocked_on_degraded_snap (PrimaryLogPG.cc:2451)
      if (op.oid in objectsBlockedOnDegradedSnap) {
        defOp = (
          opId = opId,
          kind = op.kind,
          clientId = op.clientId,
          oid = op.oid,
          tid = op.tid,
          reqId = op.reqId,
          val = op.val,
          isCompound = false,
          rollbackSnapVal = -1,
          reply = reply
        );
        waitingForDegradedClone += (sizeof(waitingForDegradedClone), defOp);
        send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = 0, seenVal = 0);
        return;
      }
      ver = SubmitEcWrite(op.clientId, op.oid, op.tid, op.reqId, op.val, false, false);
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = ver, seenVal = op.val);
      return;
    }

    if (op.kind == OP_PARTIAL_WRITE_SKIP2) {
      if (op.oid in objectsBlockedOnDegradedSnap) {
        defOp = (
          opId = opId,
          kind = op.kind,
          clientId = op.clientId,
          oid = op.oid,
          tid = op.tid,
          reqId = op.reqId,
          val = op.val,
          isCompound = false,
          rollbackSnapVal = -1,
          reply = reply
        );
        waitingForDegradedClone += (sizeof(waitingForDegradedClone), defOp);
        send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = 0, seenVal = 0);
        return;
      }
      ver = SubmitEcWrite(op.clientId, op.oid, op.tid, op.reqId, op.val, true, false);
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = ver, seenVal = op.val);
      return;
    }

    if (op.kind == OP_PARTIAL_RMW_READ) {
      if (op.oid in objectsBlockedOnDegradedSnap) {
        defOp = (
          opId = opId,
          kind = op.kind,
          clientId = op.clientId,
          oid = op.oid,
          tid = op.tid,
          reqId = op.reqId,
          val = op.val,
          isCompound = false,
          rollbackSnapVal = -1,
          reply = reply
        );
        waitingForDegradedClone += (sizeof(waitingForDegradedClone), defOp);
        send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = 0, seenVal = 0);
        return;
      }
      ver = SubmitEcWrite(op.clientId, op.oid, op.tid, op.reqId, op.val, true, true);
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = ver, seenVal = op.val);
      return;
    }

    if (op.kind == OP_FINISH_RMW_READ) {
      DrainParkedRmwReads();
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = 0);
      return;
    }

    if (op.kind == OP_LOG_ONLY_ERROR) {
      if (op.oid in objectsBlockedOnDegradedSnap) {
        defOp = (
          opId = opId,
          kind = op.kind,
          clientId = op.clientId,
          oid = op.oid,
          tid = op.tid,
          reqId = op.reqId,
          val = op.val,
          isCompound = false,
          rollbackSnapVal = -1,
          reply = reply
        );
        waitingForDegradedClone += (sizeof(waitingForDegradedClone), defOp);
        send reply, eDriverOpDone, (opId = opId, ok = true, rval = -17, ver = 0, seenVal = 0);
        return;
      }
      ver = SubmitLogOnlyError(reply, op.clientId, op.oid, op.tid, op.reqId, false);
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = -17, ver = ver, seenVal = 0);
      return;
    }

    if (op.kind == OP_DUP_RESEND) {
      // PrimaryLogPG.cc:2480-2494: check_in_progress_op -> already_complete -> waiting_for_ondisk
      dupVer = CheckInProgressOp(op.reqId);
      if (dupVer > 0) {
        if (AlreadyComplete(dupVer)) {
          send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = dupVer, seenVal = 0);
        } else {
          waitingForOndisk += (dupVer);
          announce eSpecOndiskWaiterAdded, dupVer;
          send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = dupVer, seenVal = 0);
        }
        return;
      }
      // Dup was NOT found in projected_log or pg_log! (#84324!)
      if (op.reqId in acceptedLogOnlyReqIds) {
        // Re-executes the log-only op non-idempotently & out of order!
        ver = SubmitLogOnlyError(reply, op.clientId, op.oid, op.tid, op.reqId, true);
        send reply, eDriverOpDone, (opId = opId, ok = false, rval = -17, ver = ver, seenVal = 0);
      } else {
        send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = 0, seenVal = 0);
      }
      return;
    }

    if (op.kind == OP_CLIENT_READ_HEAD) {
      // #80806: PrimaryLogPG.cc:2420,2451 checks objects_blocked_on_degraded_snap
      // ONLY inside `if (write_ordered)`. Plain reads have write_ordered == false!
      if (cfg.fixDegradedSnapReadOrder && (op.oid in objectsBlockedOnDegradedSnap)) {
        defOp = (
          opId = opId,
          kind = op.kind,
          clientId = op.clientId,
          oid = op.oid,
          tid = op.tid,
          reqId = op.reqId,
          val = -2,
          isCompound = false,
          rollbackSnapVal = -2,
          reply = reply
        );
        waitingForDegradedClone += (sizeof(waitingForDegradedClone), defOp);
        send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = snap1Val);
        return;
      }
      announce eSpecClientReadExec, (
        clientId = op.clientId,
        oid = op.oid,
        tid = op.tid,
        seenVal = head0Val
      );
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = head0Val);
      return;
    }

    if (op.kind == OP_REPLICA_BALANCE_READ) {
      // #83357: send BALANCE_READS directly to EC replica shard 1
      pendingBalReadReply[opId] = reply;
      send shards[1], eReplicaBalanceRead, (from = this, opId = opId, oid = op.oid);
      return;
    }

    if (op.kind == OP_MARK_CLONE_DEGRADED) {
      cloneDegraded = true;
      if (op.val > 0) {
        snap1Val = op.val;
      }
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = 0, seenVal = snap1Val);
      return;
    }

    if (op.kind == OP_SNAP_ROLLBACK || op.kind == OP_COMPOUND_READ_ROLLBACK) {
      defOp = (
        opId = opId,
        kind = op.kind,
        clientId = op.clientId,
        oid = op.oid,
        tid = op.tid,
        reqId = op.reqId,
        val = snap1Val,
        isCompound = (op.kind == OP_COMPOUND_READ_ROLLBACK),
        rollbackSnapVal = snap1Val,
        reply = reply
      );
      // PrimaryLogPG.cc:2451: if already blocked on degraded snap, queue behind existing rollback
      if (op.oid in objectsBlockedOnDegradedSnap) {
        waitingForDegradedClone += (sizeof(waitingForDegradedClone), defOp);
      } else {
        ExecuteRollbackOp(defOp, false);
      }
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = head0Val);
      return;
    }

    if (op.kind == OP_CLONE_PULL_FAIL) {
      // NEW BUG #5: PrimaryLogPG.cc:13498 on_failed_pull calls finish_degraded_object(clone)
      // which erases objects_blocked_on_degraded_snap[head] without requeuing waiting_for_degraded_object!
      if (!cfg.fixFailedPullSnapBlock) {
        if (0 in objectsBlockedOnDegradedSnap) {
          objectsBlockedOnDegradedSnap -= (0);
        }
      } else {
        // Fix: keep head blocked while waiting_for_degraded_object still holds deferred rollback ops
        if (sizeof(waitingForDegradedClone) == 0 && (0 in objectsBlockedOnDegradedSnap)) {
          objectsBlockedOnDegradedSnap -= (0);
        }
      }
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = 0, seenVal = 0);
      return;
    }

    if (op.kind == OP_CLONE_RECOVER_DONE) {
      // PrimaryLogPG::on_global_recover(clone): PrimaryLogPG.cc:566-581
      cloneDegraded = false;
      if (0 in objectsBlockedOnDegradedSnap) {
        objectsBlockedOnDegradedSnap -= (0);
      }
      queued = waitingForDegradedClone;
      waitingForDegradedClone = default(seq[tDeferredOp]);
      i = 0;
      while (i < sizeof(queued)) {
        if (queued[i].kind == OP_SNAP_ROLLBACK || queued[i].kind == OP_COMPOUND_READ_ROLLBACK) {
          ExecuteRollbackOp(queued[i], true);
        } else if (queued[i].kind == OP_CLIENT_READ_HEAD) {
          announce eSpecClientReadExec, (
            clientId = queued[i].clientId,
            oid = queued[i].oid,
            tid = queued[i].tid,
            seenVal = head0Val
          );
        } else if (queued[i].kind == OP_LOG_ONLY_ERROR) {
          SubmitLogOnlyError(
            queued[i].reply,
            queued[i].clientId,
            queued[i].oid,
            queued[i].tid,
            queued[i].reqId,
            false
          );
        } else if (queued[i].kind == OP_PARTIAL_WRITE_SKIP2) {
          SubmitEcWrite(
            queued[i].clientId,
            queued[i].oid,
            queued[i].tid,
            queued[i].reqId,
            queued[i].val,
            true,
            false
          );
        } else if (queued[i].kind == OP_PARTIAL_RMW_READ) {
          SubmitEcWrite(
            queued[i].clientId,
            queued[i].oid,
            queued[i].tid,
            queued[i].reqId,
            queued[i].val,
            true,
            true
          );
        } else {
          SubmitEcWrite(
            queued[i].clientId,
            queued[i].oid,
            queued[i].tid,
            queued[i].reqId,
            queued[i].val,
            false,
            false
          );
        }
        i = i + 1;
      }
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = head0Val);
      return;
    }

    if (op.kind == OP_MTRIM_REPLICA) {
      // NEW BUG #1: Primary has advanced pg_trim_to after partial writes + full write,
      // sends MTrim(trimTo) to non-primary shard 2 whose can_rollback_to lags behind.
      pendingPeerReply = reply;
      pendingPeerOpId = opId;
      pendingPeerKind = 4;
      send shards[2], eReplicaMTrim, (from = this, trimTo = infoLastUpdate);
      return;
    }

    if (op.kind == OP_OMAP_WRITE_EMPTY_KEY) {
      // Write OMAP keys {"", "k1"} on primary-capable shard 0
      announce eSpecOmapWritten, (oid = 0, hasEmptyKey = true, hasNormalKey = true);
      pendingOmapReply = reply;
      pendingOmapOpId = opId;
      pendingOmapPushWaiting = false;
      send shards[0], eShardApplyOmapPush, (from = this, oid = 0, hasEmptyKey = true, hasNormalKey = true);
      return;
    }

    if (op.kind == OP_OMAP_RECOVER_SHARD1) {
      // NEW BUG #2: Fast EC OMAP recovery reads from primary-capable shard 0 starting at ""
      // and pushes recovered OMAP entries to shard 1.
      pendingOmapReply = reply;
      pendingOmapOpId = opId;
      pendingOmapPushWaiting = true;
      send shards[0], eEcSubReadOmap, (
        from = this,
        opId = opId,
        oid = 0,
        startKeyEmpty = true,
        isFirstChunk = true
      );
      return;
    }

    if (op.kind == OP_BACKFILL_REMOVE_AND_WRITE) {
      // #83645: Primary sends MOSDPGBackfillRemove(oid=0, ver=1) to backfill target shard 2
      // (fire-and-forget, PrimaryLogPG.cc:15424-15427), advances last_backfill_started past oid 0,
      // and immediately executes a client write creating oid 0 at new version!
      lastBackfillStarted = 1; // >= oid 0, so should_send_op(shard 2, oid 0) == true
      send shards[2], eReplicaBackfillRemove, (from = this, oid = 0, removeVer = 1);
      // Client write still obeys PrimaryLogPG.cc:2451 objects_blocked_on_degraded_snap!
      if (0 in objectsBlockedOnDegradedSnap) {
        defOp = (
          opId = opId,
          kind = OP_FULL_WRITE,
          clientId = op.clientId,
          oid = 0,
          tid = op.tid,
          reqId = op.reqId,
          val = op.val,
          isCompound = false,
          rollbackSnapVal = -1,
          reply = reply
        );
        waitingForDegradedClone += (sizeof(waitingForDegradedClone), defOp);
        send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = 0, seenVal = 0);
        return;
      }
      ver = SubmitEcWrite(op.clientId, 0, op.tid, op.reqId, op.val, false, false);
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = ver, seenVal = op.val);
      return;
    }

    if (op.kind == OP_PEER_PWLC_ROLLBACK) {
      // #83363: Peering after >= 2 partial writes skipping shard 2 (pwlcShard2 = (v1, v3))
      // where divergent v3 is rolled back to intermediate partial write v2 (v1 < v2 < v3)!
      DrainParkedRmwReads();
      if (!pwlcShard2.valid || pwlcShard2.toVer - pwlcShard2.fromVer < 2) {
        // Need at least 2 partial writes skipping shard 2 so midVer sits strictly inside (fromVer, toVer)
        send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = 0);
        return;
      }
      topVer = pwlcShard2.toVer;
      midVer = pwlcShard2.toVer - 1;

      // Step 1: update_peer_info applies pwlcShard2 to peer_info[2] (PeeringState.cc:453)
      peerInfoLu[2] = topVer;
      // Step 2: proc_master_log rolls back divergent topVer -> midVer (PeeringState.cc:3798)
      ConsiderAdjustingPwlc(midVer);
      infoLastUpdate = midVer;
      infoLastComplete = midVer;
      peerInfoLu[2] = midVer;

      // Step 3: activate() sees peerInfoLu[2] == infoLastUpdate -> sends MInfoRec (PeeringState.cc:3421)
      pendingPeerReply = reply;
      pendingPeerOpId = opId;
      pendingPeerKind = 1;
      send shards[2], eShardMInfoRec, (
        from = this,
        primaryLu = midVer,
        hasPwlc = pwlcShard2.valid,
        pwlcFrom = pwlcShard2.fromVer,
        pwlcTo = pwlcShard2.toVer
      );
      return;
    }

    if (op.kind == OP_PEER_REWIND_GETMISSING) {
      // #82691: auth_log_shard (shard 1) rewound an unrollbackable divergent entry on oid 0,
      // leaving missingOid0 == true. Then GetLog -> proc_master_log -> GetMissing runs!
      DrainParkedRmwReads();
      pendingPeerReply = reply;
      pendingPeerOpId = opId;
      pendingPeerKind = 2;
      pendingPeerTargetLu = infoLastUpdate;
      send shards[1], eShardRewindDivergent, (
        from = this,
        newHead = infoLastUpdate,
        divergentOid = 0,
        divergentVer = infoLastUpdate + 1,
        unrollbackable = true
      );
      return;
    }

    if (op.kind == OP_PEER_FASTEC_TAIL_GAP) {
      // #81183 & #59995: Fast EC peering where:
      //  - auth_log_shard (shard 0) has log_tail = authTail
      //  - get_log_shard (non-primary shard 2) has shorter log_tail = getTail > authTail
      //  - acting shard 1 has peerInfoLu[1] with authTail <= peerInfoLu[1] < getTail!
      DrainParkedRmwReads();
      authTail = infoLastUpdate;
      s1Lu = authTail + 1;
      getTail = authTail + 2;
      effTail = getTail;

      // Step 1: calc_ec_acting (PeeringState.cc:1874-1881)
      if (!cfg.fixFastEcActingBackfill) {
        // Main @ 270313dc217: compares s1Lu >= authTail -> puts shard 1 in acting, NOT backfill_targets!
        isActingShard[1] = true;
        isBackfillTarget[1] = false;
      } else {
        // Fix: compares against effective log tail -> places shard 1 in backfill_targets!
        isActingShard[1] = false;
        isBackfillTarget[1] = true;
      }
      peerInfoLu[1] = s1Lu;

      // Step 2: activate() (PeeringState.cc:3437-3460): pg_log.get_tail() (effTail) > pi.last_update (s1Lu)
      if (effTail > peerInfoLu[1]) {
        peerInfoLastBackfill[1] = 0; // MIN
        peerMissingOid0[1] = false;
        lastBackfillStarted = 0; // MIN
        announce eSpecActivateResetBackfill, (
          shardId = 1,
          isActing = isActingShard[1],
          isBackfillTarget = isBackfillTarget[1]
        );
        pendingPeerReply = reply;
        pendingPeerOpId = opId;
        pendingPeerKind = 3;
        send shards[1], eShardMLogRecResetBackfill, (from = this, primaryLu = infoLastUpdate);
        return;
      }
      send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = 0);
      return;
    }

    if (op.kind == OP_VERIFY_CONSISTENCY) {
      DrainParkedRmwReads();
      pendingVerifyReply = reply;
      pendingVerifyOpId = opId;
      verifyPendingQuiesce = true;
      MaybeStartVerifyQuery();
      return;
    }

    send reply, eDriverOpDone, (opId = opId, ok = true, rval = 0, ver = 0, seenVal = 0);
  }

  // ==========================================================================
  // Main state machine
  // ==========================================================================
  start state Run {
    entry (c: tCfg) {
      cfg = c;
      worker = new AsyncWorker();

      shards = default(seq[ShardReplica]);
      shards += (0, new ShardReplica((cfg = c, shardId = 0, isNonPrimary = false, isBackfillTarget = false, worker = worker)));
      shards += (1, new ShardReplica((cfg = c, shardId = 1, isNonPrimary = false, isBackfillTarget = false, worker = worker)));
      shards += (2, new ShardReplica((cfg = c, shardId = 2, isNonPrimary = true, isBackfillTarget = c.shard2IsBackfillTarget, worker = worker)));

      head0Val = 100;
      snap1Val = 100;
      cloneDegraded = false;

      nextVer = 1;
      projectedLastUpdate = 1;
      infoLastUpdate = 1;
      infoLastComplete = 1;
      pgCommittedTo = 1;
      pgTrimTo = 0;
      logTail = 0;
      nextRepTid = 100;

      repopQueue = default(seq[tRepop]);
      waitingForOndisk = default(set[int]);

      projectedLogReqIds = default(set[int]);
      projectedLogReqVer = default(map[int, int]);
      pgLogReqIds = default(set[int]);
      pgLogReqVer = default(map[int, int]);
      acceptedLogOnlyReqIds = default(set[int]);

      extentCacheWaitingCount = 0;
      onWriteQueue = default(seq[tOnWriteCb]);
      rmwWaitingCommit = default(seq[int]);
      rmwPendingCommits = default(map[int, int]);
      rmwOpVer = default(map[int, int]);
      rmwOpOid = default(map[int, int]);
      rmwOpVal = default(map[int, int]);
      rmwOpSkips2 = default(map[int, bool]);
      nextWriteAllShards = false;

      logUpdateWaitingOn = default(map[int, int]);
      logUpdateVer = default(map[int, int]);

      pwlcShard2 = (valid = false, fromVer = 1, toVer = 1);
      shard2DiskLuKnown = 1;

      peerInfoLu = default(seq[int]);
      peerInfoLu += (0, 1); peerInfoLu += (1, 1); peerInfoLu += (2, 1);
      peerInfoLc = default(seq[int]);
      peerInfoLc += (0, 1); peerInfoLc += (1, 1); peerInfoLc += (2, 1);
      peerInfoLastBackfill = default(seq[int]);
      peerInfoLastBackfill += (0, 2);
      peerInfoLastBackfill += (1, 2);
      if (c.shard2IsBackfillTarget) {
        peerInfoLastBackfill += (2, 0); // MIN
      } else {
        peerInfoLastBackfill += (2, 2); // MAX
      }
      peerMissingOid0 = default(seq[bool]);
      peerMissingOid0 += (0, false); peerMissingOid0 += (1, false); peerMissingOid0 += (2, false);
      isActingShard = default(seq[bool]);
      isActingShard += (0, true); isActingShard += (1, true); isActingShard += (2, !c.shard2IsBackfillTarget);
      isBackfillTarget = default(seq[bool]);
      isBackfillTarget += (0, false); isBackfillTarget += (1, false); isBackfillTarget += (2, c.shard2IsBackfillTarget);
      if (c.shard2IsBackfillTarget) {
        lastBackfillStarted = 0;
      } else {
        lastBackfillStarted = 2;
      }

      objectsBlockedOnDegradedSnap = default(set[int]);
      waitingForDegradedClone = default(seq[tDeferredOp]);
      nextAsyncReadId = 0;
      pendingAsyncReadOps = default(map[int, tDeferredOp]);

      verifyActive = false;
      verifyPendingQuiesce = false;
      lastParkedRmwRepTid = 0;
      verifyWaitingShards = 0;
      pendingOmapPushWaiting = false;
      pendingBalReadReply = default(map[int, machine]);
      pendingPeerKind = 0;
    }

    on eDriverOp do (req: (reply: machine, opId: int, op: tClientOp)) {
      HandleDriverOp(req.reply, req.opId, req.op);
    }

    // ------------------------------------------------------------------------
    // ECBackend::handle_sub_write_reply
    // @ceph-anchor src/osd/ECBackend.cc:handle_sub_write_reply
    // ------------------------------------------------------------------------
    on eEcSubWriteReply do (rep: (shardId: int, repTid: int, ver: int, lastComplete: int)) {
      if (rep.repTid in rmwPendingCommits) {
        if (rmwPendingCommits[rep.repTid] > 0) {
          rmwPendingCommits[rep.repTid] = rmwPendingCommits[rep.repTid] - 1;
        }
        if (rmwPendingCommits[rep.repTid] == 0) {
          TryFinishRmw();
        }
      }
    }

    // ------------------------------------------------------------------------
    // PrimaryLogPG::do_update_log_missing_reply
    // @ceph-anchor src/osd/PrimaryLogPG.cc:do_update_log_missing_reply
    // ------------------------------------------------------------------------
    on eUpdateLogMissingReply do (rep: (shardId: int, repTid: int, ver: int, lastComplete: int)) {
      if (rep.repTid in logUpdateWaitingOn) {
        logUpdateWaitingOn[rep.repTid] = logUpdateWaitingOn[rep.repTid] - 1;
        if (logUpdateWaitingOn[rep.repTid] == 0) {
          logUpdateWaitingOn -= (rep.repTid);
          RepopAllCommitted(rep.repTid);
        }
      }
    }

    // ------------------------------------------------------------------------
    // Async callbacks from AsyncWorker (Finisher OnComplete & async EC reads)
    // ------------------------------------------------------------------------
    on eWorkerPong do (w: (kind: int, arg1: int, arg2: int)) {
      var defOp: tDeferredOp;
      if (w.kind == 1) {
        // Primary local BlueStore commit for submit_log_entries (PrimaryLogPG.cc:12572)
        if (w.arg1 in logUpdateWaitingOn) {
          logUpdateWaitingOn[w.arg1] = logUpdateWaitingOn[w.arg1] - 1;
          if (logUpdateWaitingOn[w.arg1] == 0) {
            logUpdateWaitingOn -= (w.arg1);
            RepopAllCommitted(w.arg1);
          }
        }
      } else if (w.kind == 4) {
        // PrimaryLogPG::OpContext::finish_read (PrimaryLogPG.cc:334) re-enters execute_ctx!
        if (w.arg1 in pendingAsyncReadOps) {
          defOp = pendingAsyncReadOps[w.arg1];
          pendingAsyncReadOps -= (w.arg1);
          ExecuteRollbackOp(defOp, true);
        }
      }
    }

    // ------------------------------------------------------------------------
    // Replica balance read reply (#83357)
    // ------------------------------------------------------------------------
    on eReplicaBalanceReadReply do (rep: (opId: int, ok: bool, val: int)) {
      var rpl: machine;
      if (rep.opId in pendingBalReadReply) {
        rpl = pendingBalReadReply[rep.opId];
        pendingBalReadReply -= (rep.opId);
        send rpl, eDriverOpDone, (opId = rep.opId, ok = rep.ok, rval = 0, ver = 0, seenVal = rep.val);
      }
    }

    // ------------------------------------------------------------------------
    // Fast EC OMAP write / recovery read & push replies (NEW BUG #2)
    // @ceph-anchor src/osd/ECCommon.cc:handle_recovery_read_complete
    // ------------------------------------------------------------------------
    on eEcSubReadOmapReply do (rep: (opId: int, gotEmptyKey: bool, gotNormalKey: bool)) {
      pendingOmapGotEmpty = rep.gotEmptyKey;
      pendingOmapGotNormal = rep.gotNormalKey;
      // Push recovered OMAP entries to shard 1
      send shards[1], eShardApplyOmapPush, (
        from = this,
        oid = 0,
        hasEmptyKey = rep.gotEmptyKey,
        hasNormalKey = rep.gotNormalKey
      );
    }

    on eShardApplyOmapPushAck do (shId: int) {
      if (pendingOmapPushWaiting) {
        pendingOmapPushWaiting = false;
        announce eSpecOmapRecovered, (
          shardId = shId,
          oid = 0,
          hasEmptyKey = pendingOmapGotEmpty,
          hasNormalKey = pendingOmapGotNormal
        );
      }
      send pendingOmapReply, eDriverOpDone, (opId = pendingOmapOpId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = 0);
    }

    // ------------------------------------------------------------------------
    // Peering & MTrim acks
    // ------------------------------------------------------------------------
    on eShardMInfoRecAck do (shId: int) {
      if (pendingPeerKind == 1) {
        pendingPeerKind = 0;
        send pendingPeerReply, eDriverOpDone, (opId = pendingPeerOpId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = 0);
      }
    }

    // @ceph-anchor src/osd/PeeringState.cc:GetLog::react(GotLog)
    // @ceph-anchor src/osd/PeeringState.cc:GetMissing::GetMissing
    on eShardRewindDivergentAck do (ack: (shardId: int, lastUpdate: int, lastComplete: int, missingOid0: bool)) {
      var hadMissing: bool;
      // proc_master_log: saves auth_log_shard's info & missing (PeeringState.cc:3944, 3966)
      peerInfoLu[ack.shardId] = ack.lastUpdate;
      peerInfoLc[ack.shardId] = ack.lastComplete;
      peerMissingOid0[ack.shardId] = ack.missingOid0;

      // Transition to GetMissing (PeeringState.cc:9414-9423):
      if (peerInfoLu[ack.shardId] == peerInfoLc[ack.shardId] &&
          peerInfoLu[ack.shardId] == infoLastUpdate) {
        hadMissing = peerMissingOid0[ack.shardId];
        if (!cfg.fixGetMissingDrop) {
          // Main @ 270313dc217 PeeringState.cc:9421: unconditionally clears peer_missing[*i]!
          peerMissingOid0[ack.shardId] = false;
          announce eSpecGetMissingClear, (
            shardId = ack.shardId,
            hadMissing = hadMissing,
            piLu = peerInfoLu[ack.shardId],
            piLc = peerInfoLc[ack.shardId]
          );
        }
      }
      if (pendingPeerKind == 2) {
        pendingPeerKind = 0;
        send pendingPeerReply, eDriverOpDone, (opId = pendingPeerOpId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = 0);
      }
    }

    on eShardMLogRecResetBackfillAck do (shId: int) {
      if (pendingPeerKind == 3) {
        pendingPeerKind = 0;
        send pendingPeerReply, eDriverOpDone, (opId = pendingPeerOpId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = 0);
      }
    }

    on eReplicaMTrimAck do (shId: int) {
      if (pendingPeerKind == 4) {
        pendingPeerKind = 0;
        send pendingPeerReply, eDriverOpDone, (opId = pendingPeerOpId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = 0);
      }
    }

    on eReplicaBackfillRemoveAck do (shId: int) {
      // Fire-and-forget on PrimaryLogPG (PrimaryLogPG.cc:15425); nothing to block on.
    }

    // ------------------------------------------------------------------------
    // Consistency check replies across all 3 EC shards
    // ------------------------------------------------------------------------
    on eShardQueryStateReply do (st: (
      shardId: int,
      oid0Present: bool,
      oid0Ver: int,
      oid0Val: int,
      oid0OmapEmpty: bool,
      oid0OmapNormal: bool,
      lastUpdate: int,
      lastComplete: int,
      lastBackfill: int,
      missingOid0: bool,
      canRollbackTo: int,
      rollbackTrimmedUncommitted: bool
    )) {
      if (verifyActive) {
        announce eSpecShardConsistencyCheck, (
          shardId = st.shardId,
          isActing = isActingShard[st.shardId],
          isBackfillTarget = isBackfillTarget[st.shardId],
          oid0Present = st.oid0Present,
          oid0Ver = st.oid0Ver,
          oid0Val = st.oid0Val,
          missingOid0 = st.missingOid0,
          lastBackfill = st.lastBackfill
        );
        verifyWaitingShards = verifyWaitingShards - 1;
        if (verifyWaitingShards == 0) {
          verifyActive = false;
          send pendingVerifyReply, eDriverOpDone, (opId = pendingVerifyOpId, ok = true, rval = 0, ver = infoLastUpdate, seenVal = head0Val);
        }
      }
    }
  }
}
