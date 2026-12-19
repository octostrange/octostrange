// EC Shard Replica & Async Finisher/mClock Worker machines.
// Models per-shard BlueStore object/OMAP/PGLog state, mClock immediate vs
// background_recovery scheduling, ReplicaActive::react(MTrim), Stray::react(MInfoRec),
// ECBackend::handle_sub_write / handle_sub_read (OMAP), and PrimaryLogPG replica paths.

machine AsyncWorker {
  start state Run {
    on eWorkerPing do (p: (target: machine, kind: int, arg1: int, arg2: int)) {
      send p.target, eWorkerPong, (kind = p.kind, arg1 = p.arg1, arg2 = p.arg2);
    }
  }
}

machine ShardReplica {
  var cfg: tCfg;
  var shardId: int;           // 0 = primary-capable (co-located with primary), 1 = primary-capable replica, 2 = non-primary shard
  var isNonPrimaryShard: bool;
  var isActing: bool;
  var isBackfillTarget: bool;
  var worker: AsyncWorker;

  // On-disk state for oid 0 (head) and oid 1 (clone)
  var oid0Present: bool;
  var oid0Ver: int;
  var oid0Val: int;
  var oid0OmapEmpty: bool;
  var oid0OmapNormal: bool;

  // PGLog & PeeringState on this shard
  var lastUpdate: int;
  var lastComplete: int;
  var canRollbackTo: int;
  var logTail: int;
  var pgCommittedTo: int;
  var lastBackfill: int;      // 0 = MIN (empty), 1 = mid, 2 = MAX (clean)
  var missingOid0: bool;
  var rollbackTrimmedUncommitted: bool;

  // Tracks which versions have rollback temp objects still present
  var rollbackInfoPresent: set[int];

  // mClock background_recovery queue for MOSDPGBackfillRemove (#83645)
  var mclockRemoveOids: seq[int];
  var mclockRemoveVers: seq[int];
  var mclockRemoveFroms: seq[machine];

  // Pending replica BlueStore commits
  var pendingSubWriteFrom: map[int, machine];
  var pendingSubWriteLc: map[int, int];
  var pendingLogMissFrom: map[int, machine];
  var pendingLogMissLc: map[int, int];

  // Helper: execute MOSDPGBackfillRemove on disk
  // @ceph-anchor src/osd/PrimaryLogPG.cc:do_backfill_remove
  fun ApplyBackfillRemove(from: machine, oid: int, removeVer: int) {
    if (oid == 0) {
      announce eSpecShardBackfillRemoveApplied, (
        shardId = shardId,
        oid = oid,
        removeVer = removeVer,
        diskPresent = oid0Present,
        diskVer = oid0Ver
      );
      if (cfg.fixMclockBackfillRemoveOrder) {
        // Fix: version-guarded remove (or immediate-class ordering guarantees no newer ver)
        if (oid0Present && oid0Ver <= removeVer) {
          oid0Present = false;
          oid0Ver = 0;
          oid0Val = 0;
        }
      } else {
        // Main @ 270313dc217 PrimaryLogPG.cc:5089: unconditionally removes object without checking oi.version!
        oid0Present = false;
        oid0Ver = 0;
        oid0Val = 0;
      }
    }
    send from, eReplicaBackfillRemoveAck, shardId;
  }

  // @ceph-anchor src/osd/PGLog.cc:IndexedLog::trim
  fun DoPgLogTrim(proposedTrimTo: int) {
    if (proposedTrimTo > logTail) {
      // PGLog.cc:64: ceph_assert(s <= can_rollback_to);
      if (proposedTrimTo > canRollbackTo) {
        announce eSpecOsdAssertCrash,
          format("PGLog.cc:64 FAILED ceph_assert(s <= can_rollback_to) on shard {0}: trim_to={1} > crt={2}",
            shardId, proposedTrimTo, canRollbackTo);
        return;
      }
      logTail = proposedTrimTo;
    }
  }

  // @ceph-anchor src/osd/PeeringState.cc:append_log
  fun AdvanceRollForward(targetCrt: int) {
    var v: int;
    if (targetCrt > canRollbackTo) {
      v = canRollbackTo + 1;
      while (v <= targetCrt) {
        if (v in rollbackInfoPresent) {
          rollbackInfoPresent -= (v);
        }
        v = v + 1;
      }
      canRollbackTo = targetCrt;
    }
  }

  start state Active {
    entry (p: (cfg: tCfg, shardId: int, isNonPrimary: bool, isBackfillTarget: bool, worker: AsyncWorker)) {
      cfg = p.cfg;
      shardId = p.shardId;
      isNonPrimaryShard = p.isNonPrimary;
      isBackfillTarget = p.isBackfillTarget;
      isActing = !p.isBackfillTarget;
      worker = p.worker;

      // Initial clean object 0 at version 1, val = 100 (with snap1 clone at val = 100)
      oid0Present = !p.isBackfillTarget;
      if (p.isBackfillTarget) {
        // Backfill target starts with a stale old copy of oid 0 (ver=1, val=50) to be removed by backfill
        oid0Present = true;
        oid0Ver = 1;
        oid0Val = 50;
        lastBackfill = 0; // MIN
      } else {
        oid0Ver = 1;
        oid0Val = 100;
        lastBackfill = 2; // MAX
      }
      oid0OmapEmpty = false;
      oid0OmapNormal = false;

      lastUpdate = 1;
      lastComplete = 1;
      canRollbackTo = 1;
      logTail = 0;
      pgCommittedTo = 1;
      missingOid0 = false;
      rollbackTrimmedUncommitted = false;
      rollbackInfoPresent = default(set[int]);

      mclockRemoveOids = default(seq[int]);
      mclockRemoveVers = default(seq[int]);
      mclockRemoveFroms = default(seq[machine]);

      pendingSubWriteFrom = default(map[int, machine]);
      pendingSubWriteLc = default(map[int, int]);
      pendingLogMissFrom = default(map[int, machine]);
      pendingLogMissLc = default(map[int, int]);
    }

    // ------------------------------------------------------------------------
    // MOSDECSubOpWrite: ECBackend::handle_sub_write + PeeringState::append_log
    // Always scheduled in SchedulerClass::immediate (OpSchedulerItem.h:288)
    // @ceph-anchor src/osd/ECBackend.cc:handle_sub_write
    // @ceph-anchor src/osd/PeeringState.cc:append_log
    // ------------------------------------------------------------------------
    on eEcSubWrite do (m: (
      from: machine,
      repTid: int,
      ver: int,
      oid: int,
      val: int,
      pgCommittedTo: int,
      trimTo: int,
      isEmptyBackfillTxn: bool,
      skipsShard2: bool
    )) {
      var rfTo: int;
      var effectiveTrim: int;

      // Clamp roll_forward_to to current log head (PeeringState.cc:5296-5303)
      rfTo = m.pgCommittedTo;
      if (rfTo > lastUpdate) {
        rfTo = lastUpdate;
      }

      if (!m.isEmptyBackfillTxn) {
        if (m.oid == 0) {
          oid0Present = true;
          oid0Ver = m.ver;
          oid0Val = m.val;
          rollbackInfoPresent += (m.ver);
          announce eSpecShardWriteApplied, (shardId = shardId, oid = m.oid, ver = m.ver);
        }
      }

      if (m.ver > lastUpdate) {
        lastUpdate = m.ver;
      }
      if (!missingOid0) {
        lastComplete = lastUpdate;
      }

      // Roll forward up to rfTo (PeeringState.cc:5348-5354)
      if (!m.isEmptyBackfillTxn && rfTo > canRollbackTo) {
        AdvanceRollForward(rfTo);
      }

      // PeeringState.cc:5379-5385: append_log correctly clamps trim_to to can_rollback_to
      effectiveTrim = m.trimTo;
      if (effectiveTrim > canRollbackTo) {
        effectiveTrim = canRollbackTo;
      }
      DoPgLogTrim(effectiveTrim);

      if (shardId != 0) {
        pgCommittedTo = m.pgCommittedTo;
      }

      pendingSubWriteFrom[m.repTid] = m.from;
      pendingSubWriteLc[m.repTid] = lastComplete;
      // Async BlueStore commit callback
      send worker, eWorkerPing, (target = this, kind = 6, arg1 = m.repTid, arg2 = m.ver);
    }

    // ------------------------------------------------------------------------
    // MOSDPGUpdateLogMissing: PrimaryLogPG::do_update_log_missing
    // @ceph-anchor src/osd/PrimaryLogPG.cc:do_update_log_missing
    // @ceph-anchor src/osd/PeeringState.cc:append_log_entries_update_missing
    // ------------------------------------------------------------------------
    on eUpdateLogMissing do (m: (
      from: machine,
      repTid: int,
      ver: int,
      oid: int,
      reqId: int,
      pgCommittedTo: int,
      trimTo: int
    )) {
      var effectiveTrim: int;

      if (m.ver > lastUpdate) {
        lastUpdate = m.ver;
      }
      if (!missingOid0) {
        lastComplete = lastUpdate;
      }
      if (m.pgCommittedTo > canRollbackTo) {
        // PeeringState.cc:5171-5173
        if (m.pgCommittedTo <= lastUpdate) {
          AdvanceRollForward(m.pgCommittedTo);
        } else {
          AdvanceRollForward(lastUpdate);
        }
      }
      // PeeringState.cc:5188-5195 clamps trim to can_rollback_to
      effectiveTrim = m.trimTo;
      if (effectiveTrim > canRollbackTo) {
        effectiveTrim = canRollbackTo;
      }
      DoPgLogTrim(effectiveTrim);

      pendingLogMissFrom[m.repTid] = m.from;
      pendingLogMissLc[m.repTid] = lastComplete;
      // Async BlueStore commit callback
      send worker, eWorkerPing, (target = this, kind = 7, arg1 = m.repTid, arg2 = m.ver);
    }

    // ------------------------------------------------------------------------
    // MTrim: PeeringState::ReplicaActive::react(const MTrim& trim)
    // NEW BUG #1: PeeringState.cc:8526-8533 clamps local `trim_to`, then passes
    // unclamped `trim.trim_to` to ps->pg_log.trim(trim.trim_to, ps->info) ->
    // PGLog.cc:64 ceph_assert(s <= can_rollback_to)!
    // @ceph-anchor src/osd/PeeringState.cc:ReplicaActive::react(MTrim)
    // ------------------------------------------------------------------------
    on eReplicaMTrim do (m: (from: machine, trimTo: int)) {
      var clampedTrim: int;
      clampedTrim = m.trimTo;
      if (clampedTrim > canRollbackTo) {
        clampedTrim = canRollbackTo;
      }
      if (cfg.fixReplicaMtrimClamp) {
        DoPgLogTrim(clampedTrim);
      } else {
        // Main @ 270313dc217 PeeringState.cc:8533 typo: passes m.trimTo instead of clampedTrim!
        DoPgLogTrim(m.trimTo);
      }
      send m.from, eReplicaMTrimAck, shardId;
    }

    // ------------------------------------------------------------------------
    // MOSDPGBackfillRemove (#83645)
    // Under mClock, PGRecoveryMsg::is_recovery_msg puts this in background_recovery
    // while MOSDECSubOpWrite runs in immediate!
    // @ceph-anchor src/osd/scheduler/OpSchedulerItem.h:PGRecoveryMsg::is_recovery_msg
    // @ceph-anchor src/osd/PrimaryLogPG.cc:do_backfill_remove
    // ------------------------------------------------------------------------
    on eReplicaBackfillRemove do (m: (from: machine, oid: int, removeVer: int)) {
      if (cfg.mclockEnabled && !cfg.fixMclockBackfillRemoveOrder) {
        // Enqueue in mClock background_recovery queue (can be overtaken by immediate eEcSubWrite)
        mclockRemoveOids += (sizeof(mclockRemoveOids), m.oid);
        mclockRemoveVers += (sizeof(mclockRemoveVers), m.removeVer);
        mclockRemoveFroms += (sizeof(mclockRemoveFroms), m.from);
        send worker, eWorkerPing, (target = this, kind = 5, arg1 = 0, arg2 = 0);
      } else {
        // Fix: scheduled in immediate / ordered ahead of subsequent client writes
        ApplyBackfillRemove(m.from, m.oid, m.removeVer);
      }
    }

    // ------------------------------------------------------------------------
    // BALANCE_READS / LOCALIZE_READS directed to EC Replica (#83357)
    // @ceph-anchor src/osd/PrimaryLogPG.cc:do_op_impl
    // @ceph-anchor src/osd/ECCommon.cc:get_all_avail_shards
    // @ceph-anchor src/osd/PrimaryLogPG.h:get_shard_missing
    // ------------------------------------------------------------------------
    on eReplicaBalanceRead do (m: (from: machine, opId: int, oid: int)) {
      if (shardId != 0) {
        if (!cfg.fixEcReplicaBalanceRead) {
          // Main @ 270313dc217 PrimaryLogPG.cc:2216-2232 accepts BALANCE_READS on EC replica!
          // Proceeds to ECBackend::objects_read_async -> ECCommon.cc:191 get_shard_missing(peer)
          // where replica's peer_missing map is empty -> PrimaryLogPG.h:425 ceph_assert(m)!
          announce eSpecOsdAssertCrash,
            format("PrimaryLogPG.h:425 FAILED ceph_assert(m) in get_shard_missing on EC replica shard {0} handling BALANCE_READS",
              shardId);
          send m.from, eReplicaBalanceReadReply, (opId = m.opId, ok = false, val = 0);
          return;
        }
        // Fix: reject non-direct BALANCE_READS/LOCALIZE_READS on EC replica (-EAGAIN / misdirected)
        send m.from, eReplicaBalanceReadReply, (opId = m.opId, ok = false, val = 0);
        return;
      }
      send m.from, eReplicaBalanceReadReply, (opId = m.opId, ok = true, val = oid0Val);
    }

    // ------------------------------------------------------------------------
    // Fast EC OMAP write & recovery read (NEW BUG #2)
    // @ceph-anchor src/osd/ECBackend.cc:handle_sub_read
    // ------------------------------------------------------------------------
    on eShardApplyOmapPush do (m: (from: machine, oid: int, hasEmptyKey: bool, hasNormalKey: bool)) {
      if (m.oid == 0) {
        oid0OmapEmpty = m.hasEmptyKey;
        oid0OmapNormal = m.hasNormalKey;
      }
      send m.from, eShardApplyOmapPushAck, shardId;
    }

    on eEcSubReadOmap do (m: (from: machine, opId: int, oid: int, startKeyEmpty: bool, isFirstChunk: bool)) {
      var gotEmpty: bool;
      var gotNormal: bool;
      gotEmpty = false;
      gotNormal = false;

      if (m.oid == 0) {
        if (m.startKeyEmpty && m.isFirstChunk) {
          if (cfg.fixEcOmapEmptyKeySeek) {
            // Fix: use LOWER_BOUND on first chunk (start_key == "") -> preserves empty key ""
            gotEmpty = oid0OmapEmpty;
          } else {
            // Main @ 270313dc217 ECBackend.cc:675-678: uses UPPER_BOUND on start_key=""!
            // BlueStore::omap_iterate upper_bound("") skips key "" -> silent data loss!
            gotEmpty = false;
          }
          gotNormal = oid0OmapNormal;
        } else {
          gotNormal = oid0OmapNormal;
        }
      }
      send m.from, eEcSubReadOmapReply, (opId = m.opId, gotEmptyKey = gotEmpty, gotNormalKey = gotNormal);
    }

    // ------------------------------------------------------------------------
    // Peering: Stray::react(const MInfoRec& infoevt) (#83363)
    // @ceph-anchor src/osd/PeeringState.cc:Stray::react(MInfoRec)
    // ------------------------------------------------------------------------
    on eShardMInfoRec do (m: (
      from: machine,
      primaryLu: int,
      hasPwlc: bool,
      pwlcFrom: int,
      pwlcTo: int
    )) {
      if (m.primaryLu > lastUpdate) {
        announce eSpecMInfoRecPwlc, (
          shardId = shardId,
          diskLu = lastUpdate,
          infoLu = m.primaryLu,
          hasPwlc = m.hasPwlc,
          pwlcFrom = m.pwlcFrom,
          pwlcTo = m.pwlcTo
        );
        // Apply pwlc if valid (PeeringState.cc:360-376)
        if (m.hasPwlc && lastUpdate >= m.pwlcFrom && m.pwlcTo >= m.primaryLu) {
          if (lastComplete == lastUpdate) {
            lastComplete = m.primaryLu;
          }
          lastUpdate = m.primaryLu;
        }
      }
      send m.from, eShardMInfoRecAck, shardId;
    }

    // ------------------------------------------------------------------------
    // Peering: Stray::react(const MLogRec&) when info.last_backfill == MIN (#81183/#59995)
    // @ceph-anchor src/osd/PeeringState.cc:Stray::react(MLogRec)
    // ------------------------------------------------------------------------
    on eShardMLogRecResetBackfill do (m: (from: machine, primaryLu: int)) {
      // PeeringState.cc:8622-8631: resets shard to empty backfill state
      lastBackfill = 0; // MIN
      lastUpdate = m.primaryLu;
      lastComplete = m.primaryLu;
      missingOid0 = false;
      send m.from, eShardMLogRecResetBackfillAck, shardId;
    }

    // ------------------------------------------------------------------------
    // Peering: PGLog::rewind_divergent_log (#82691)
    // @ceph-anchor src/osd/PGLog.cc:rewind_divergent_log
    // ------------------------------------------------------------------------
    on eShardRewindDivergent do (m: (
      from: machine,
      newHead: int,
      divergentOid: int,
      divergentVer: int,
      unrollbackable: bool
    )) {
      // PGLog.cc:366-384
      if (lastComplete > m.newHead) {
        lastComplete = m.newHead;
      }
      lastUpdate = m.newHead;

      // _merge_divergent_entries: if unrollbackable, object is added to missing
      if (m.unrollbackable && m.divergentOid == 0) {
        missingOid0 = true;
        // Mark disk object as holding divergent stale data (val = 999)
        oid0Val = 999;
        if (cfg.fixGetMissingDrop) {
          // Fix: lower last_complete below first missing entry so last_complete < last_update!
          if (lastComplete >= m.newHead && m.newHead > 0) {
            lastComplete = m.newHead - 1;
          }
        }
        // Main @ 270313dc217 PGLog.cc:386-398: _merge_divergent_entries takes `const pg_info_t&`,
        // leaving lastComplete == lastUpdate == newHead even though missingOid0 == true!
      }
      send m.from, eShardRewindDivergentAck, (
        shardId = shardId,
        lastUpdate = lastUpdate,
        lastComplete = lastComplete,
        missingOid0 = missingOid0
      );
    }

    // ------------------------------------------------------------------------
    // Consistency / state query from Primary
    // ------------------------------------------------------------------------
    on eShardQueryState do (replyTo: machine) {
      send replyTo, eShardQueryStateReply, (
        shardId = shardId,
        oid0Present = oid0Present,
        oid0Ver = oid0Ver,
        oid0Val = oid0Val,
        oid0OmapEmpty = oid0OmapEmpty,
        oid0OmapNormal = oid0OmapNormal,
        lastUpdate = lastUpdate,
        lastComplete = lastComplete,
        lastBackfill = lastBackfill,
        missingOid0 = missingOid0,
        canRollbackTo = canRollbackTo,
        rollbackTrimmedUncommitted = rollbackTrimmedUncommitted
      );
    }

    // ------------------------------------------------------------------------
    // Async callbacks from AsyncWorker (mClock recovery dequeue & BlueStore commits)
    // ------------------------------------------------------------------------
    on eWorkerPong do (w: (kind: int, arg1: int, arg2: int)) {
      var oid: int;
      var remVer: int;
      var remFrom: machine;
      var repFrom: machine;
      var repLc: int;

      if (w.kind == 5) {
        // mClock background_recovery tick for MOSDPGBackfillRemove
        if (sizeof(mclockRemoveOids) > 0) {
          oid = mclockRemoveOids[0];
          remVer = mclockRemoveVers[0];
          remFrom = mclockRemoveFroms[0];
          mclockRemoveOids -= (0);
          mclockRemoveVers -= (0);
          mclockRemoveFroms -= (0);
          ApplyBackfillRemove(remFrom, oid, remVer);
        }
      } else if (w.kind == 6) {
        // BlueStore commit for MOSDECSubOpWrite
        if (w.arg1 in pendingSubWriteFrom) {
          repFrom = pendingSubWriteFrom[w.arg1];
          repLc = pendingSubWriteLc[w.arg1];
          pendingSubWriteFrom -= (w.arg1);
          pendingSubWriteLc -= (w.arg1);
          send repFrom, eEcSubWriteReply, (
            shardId = shardId,
            repTid = w.arg1,
            ver = w.arg2,
            lastComplete = repLc
          );
        }
      } else if (w.kind == 7) {
        // BlueStore commit for MOSDPGUpdateLogMissing
        if (w.arg1 in pendingLogMissFrom) {
          repFrom = pendingLogMissFrom[w.arg1];
          repLc = pendingLogMissLc[w.arg1];
          pendingLogMissFrom -= (w.arg1);
          pendingLogMissLc -= (w.arg1);
          send repFrom, eUpdateLogMissingReply, (
            shardId = shardId,
            repTid = w.arg1,
            ver = w.arg2,
            lastComplete = repLc
          );
        }
      }
    }
  }
}
