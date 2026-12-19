// Formal safety specifications for Classic OSD Fast EC & PrimaryLogPG model.
// Seven independent stateful monitors verified across all Main/Fix/Chaos tests.

// ============================================================================
// 1. EcDataDurableAndConsistent
//    - Every acknowledged write remains durable and consistent on acting shards
//    - Fast EC OMAP recovery never silently drops the empty-string key ""
//    - GetMissing never drops a peer's non-empty missing set
//    - pg_committed_to is monotonic and never advances past an uncommitted write
// ============================================================================
spec EcDataDurableAndConsistent observes
  eSpecCommitAcked,
  eSpecOmapWritten,
  eSpecOmapRecovered,
  eSpecShardConsistencyCheck,
  eSpecPctAdvance,
  eSpecGetMissingClear
{
  var ackedOid0: bool;
  var ackedOid0Ver: int;
  var ackedOid0Val: int;
  var ackedOid0SkipsShard2: bool;
  var omapExpectedEmpty: bool;
  var omapExpectedNormal: bool;
  var maxPctSeen: int;

  start state Monitor {
    entry {
      ackedOid0 = false;
      ackedOid0Ver = 0;
      ackedOid0Val = 0;
      ackedOid0SkipsShard2 = false;
      omapExpectedEmpty = false;
      omapExpectedNormal = false;
      maxPctSeen = 0;
    }

    on eSpecCommitAcked do (ev: (oid: int, ver: int, val: int, skipsShard2: bool)) {
      if (ev.oid == 0 && ev.ver >= ackedOid0Ver) {
        ackedOid0 = true;
        ackedOid0Ver = ev.ver;
        ackedOid0Val = ev.val;
        ackedOid0SkipsShard2 = ev.skipsShard2;
      }
    }

    on eSpecOmapWritten do (ev: (oid: int, hasEmptyKey: bool, hasNormalKey: bool)) {
      if (ev.oid == 0) {
        omapExpectedEmpty = ev.hasEmptyKey;
        omapExpectedNormal = ev.hasNormalKey;
      }
    }

    on eSpecOmapRecovered do (ev: (shardId: int, oid: int, hasEmptyKey: bool, hasNormalKey: bool)) {
      if (ev.oid == 0) {
        if (omapExpectedEmpty) {
          assert ev.hasEmptyKey,
            format("EC OMAP recovery on shard {0} silently dropped empty-string key (UPPER_BOUND seek bug)", ev.shardId);
        }
        if (omapExpectedNormal) {
          assert ev.hasNormalKey,
            format("EC OMAP recovery on shard {0} dropped normal OMAP key", ev.shardId);
        }
      }
    }

    on eSpecShardConsistencyCheck do (ev: (
      shardId: int,
      isActing: bool,
      isBackfillTarget: bool,
      oid0Present: bool,
      oid0Ver: int,
      oid0Val: int,
      missingOid0: bool,
      lastBackfill: int
    )) {
      // Every acting shard that has oid0 within lastBackfill (and is not missing oid0
      // and was not intentionally skipped by a partial write) must retain the acked value.
      if (ackedOid0 && ev.isActing && !ev.missingOid0 && ev.lastBackfill == 2) {
        if (!(ev.shardId == 2 && ackedOid0SkipsShard2)) {
          assert ev.oid0Present && ev.oid0Val == ackedOid0Val,
            format("EC data durability/consistency violated on shard {0}: expected val={1} ver={2}, disk present={3} val={4} ver={5}",
              ev.shardId, ackedOid0Val, ackedOid0Ver, ev.oid0Present, ev.oid0Val, ev.oid0Ver);
        }
      }
    }

    on eSpecPctAdvance do (ev: (newPct: int, minUncommittedVer: int, hasUncommitted: bool)) {
      assert ev.newPct >= maxPctSeen,
        format("pg_committed_to regressed backwards: {0} -> {1}", maxPctSeen, ev.newPct);
      if (ev.hasUncommitted) {
        assert ev.newPct < ev.minUncommittedVer,
          format("pg_committed_to advanced prematurely to {0} while earlier write {1} is still uncommitted",
            ev.newPct, ev.minUncommittedVer);
      }
      maxPctSeen = ev.newPct;
    }

    on eSpecGetMissingClear do (ev: (shardId: int, hadMissing: bool, piLu: int, piLc: int)) {
      assert !ev.hadMissing,
        format("GetMissing dropped non-empty peer_missing for shard {0} (pi.lu={1} pi.lc={2} after divergent rewind)",
          ev.shardId, ev.piLu, ev.piLc);
    }
  }
}

// ============================================================================
// 2. WaitingForOndiskInOrder (#84325)
//    Independently tracks waiting_for_ondisk keys and verifies eval_repop's
//    invariant: waiting_for_ondisk.begin()->first == repop->v.
// ============================================================================
spec WaitingForOndiskInOrder observes
  eSpecOndiskWaiterAdded,
  eSpecEvalRepopDrainOndisk
{
  var waiters: set[int];

  fun MinWaiter(): int {
    var i: int;
    var best: int;
    best = 999999;
    i = 0;
    while (i < sizeof(waiters)) {
      if (waiters[i] < best) {
        best = waiters[i];
      }
      i = i + 1;
    }
    return best;
  }

  start state Monitor {
    entry {
      waiters = default(set[int]);
    }

    on eSpecOndiskWaiterAdded do (ver: int) {
      waiters += (ver);
    }

    on eSpecEvalRepopDrainOndisk do (ev: (repopVer: int, isQueueFront: bool)) {
      var minV: int;
      if (ev.repopVer in waiters) {
        minV = MinWaiter();
        assert minV == ev.repopVer,
          format("PrimaryLogPG::eval_repop assert(waiting_for_ondisk.begin()->first == repop->v) failed: begin={0} repop->v={1}",
            minV, ev.repopVer);
        waiters -= (ev.repopVer);
      }
    }
  }
}

// ============================================================================
// 3. PwlcInvariant (#83363)
//    Verifies Stray::react(MInfoRec) PeeringState.cc:8689-8691:
//    whenever info.last_update > ps->info.last_update on a non-primary shard,
//    pwlc must exist and cover [pwlc.first <= diskLu, pwlc.second == infoLu].
// ============================================================================
spec PwlcInvariant observes
  eSpecMInfoRecPwlc
{
  start state Monitor {
    on eSpecMInfoRecPwlc do (ev: (
      shardId: int,
      diskLu: int,
      infoLu: int,
      hasPwlc: bool,
      pwlcFrom: int,
      pwlcTo: int
    )) {
      if (ev.infoLu > ev.diskLu) {
        assert ev.hasPwlc,
          format("Stray::react(MInfoRec) missing pwlc entry for shard {0} (diskLu={1} infoLu={2})",
            ev.shardId, ev.diskLu, ev.infoLu);
        assert ev.diskLu >= ev.pwlcFrom,
          format("PeeringState::Stray::react(MInfoRec) FAILED ceph_assert(ps->info.last_update >= pwlc.first): shard={0} diskLu={1} pwlc=({2},{3})",
            ev.shardId, ev.diskLu, ev.pwlcFrom, ev.pwlcTo);
        assert ev.pwlcTo == ev.infoLu,
          format("PeeringState::Stray::react(MInfoRec) FAILED ceph_assert(pwlc.second == infoevt.info.last_update): shard={0} pwlcTo={1} infoLu={2}",
            ev.shardId, ev.pwlcTo, ev.infoLu);
      }
    }
  }
}

// ============================================================================
// 4. BackfillTargetValid (#81183 & #59995)
//    Verifies PrimaryLogPG::should_send_op:622 ceph_assert(is_backfill_target(peer))
//    and PeeringState::activate never resets last_backfill=MIN on a non-backfill acting shard.
// ============================================================================
spec BackfillTargetValid observes
  eSpecShouldSendOp,
  eSpecActivateResetBackfill
{
  start state Monitor {
    on eSpecShouldSendOp do (ev: (shardId: int, shouldSend: bool, isBackfillTarget: bool)) {
      if (!ev.shouldSend) {
        assert ev.isBackfillTarget,
          format("PrimaryLogPG::should_send_op FAILED ceph_assert(is_backfill_target(peer)) for acting shard {0}",
            ev.shardId);
      }
    }

    on eSpecActivateResetBackfill do (ev: (shardId: int, isActing: bool, isBackfillTarget: bool)) {
      assert !(ev.isActing && !ev.isBackfillTarget),
        format("PeeringState::activate reset acting shard {0} last_backfill=MIN without adding to backfill_targets",
          ev.shardId);
    }
  }
}

// ============================================================================
// 5. NoStaleBackfillRemove (#83645)
//    Under mClock, a replica must never apply an older MOSDPGBackfillRemove
//    after a newer repop / ECSubWrite has already committed on that object.
// ============================================================================
spec NoStaleBackfillRemove observes
  eSpecShardWriteApplied,
  eSpecShardBackfillRemoveApplied
{
  var highestShard0Ver: int;
  var highestShard1Ver: int;
  var highestShard2Ver: int;

  start state Monitor {
    entry {
      highestShard0Ver = 0;
      highestShard1Ver = 0;
      highestShard2Ver = 0;
    }

    on eSpecShardWriteApplied do (ev: (shardId: int, oid: int, ver: int)) {
      if (ev.oid == 0) {
        if (ev.shardId == 0 && ev.ver > highestShard0Ver) { highestShard0Ver = ev.ver; }
        if (ev.shardId == 1 && ev.ver > highestShard1Ver) { highestShard1Ver = ev.ver; }
        if (ev.shardId == 2 && ev.ver > highestShard2Ver) { highestShard2Ver = ev.ver; }
      }
    }

    on eSpecShardBackfillRemoveApplied do (ev: (
      shardId: int,
      oid: int,
      removeVer: int,
      diskPresent: bool,
      diskVer: int
    )) {
      var hi: int;
      hi = 0;
      if (ev.oid == 0) {
        if (ev.shardId == 0) { hi = highestShard0Ver; }
        if (ev.shardId == 1) { hi = highestShard1Ver; }
        if (ev.shardId == 2) { hi = highestShard2Ver; }
        assert !(ev.diskPresent && ev.diskVer > ev.removeVer),
          format("mClock stale backfill_remove deleted newer committed write on shard {0}: removeVer={1} diskVer={2} hi={3}",
            ev.shardId, ev.removeVer, ev.diskVer, hi);
      }
    }
  }
}

// ============================================================================
// 6. PerObjectOrderPreserved (#84324, #80806, NEW BUG #5)
//    - Duplicate reqid of an in-flight log-only op must not bypass dup detection
//    - Per-client per-object write tid must execute monotonically (no out-of-order op)
//    - A read submitted after a deferred snap rollback must not observe stale pre-rollback data
//    - A write submitted after a deferred snap rollback must not execute ahead of the rollback
// ============================================================================
spec PerObjectOrderPreserved observes
  eSpecRollbackDeferred,
  eSpecRollbackCompleted,
  eSpecClientWriteExec,
  eSpecClientReadExec
{
  var lastWriteTidByClient: map[int, int];
  var rollbackPending: bool;
  var rollbackPendingTid: int;
  var rollbackTargetVal: int;

  start state Monitor {
    entry {
      lastWriteTidByClient = default(map[int, int]);
      rollbackPending = false;
      rollbackPendingTid = 0;
      rollbackTargetVal = 0;
    }

    on eSpecRollbackDeferred do (ev: (oid: int, snapVal: int, tid: int)) {
      if (ev.oid == 0) {
        rollbackPending = true;
        rollbackPendingTid = ev.tid;
        rollbackTargetVal = ev.snapVal;
      }
    }

    on eSpecRollbackCompleted do (ev: (oid: int, snapVal: int, tid: int)) {
      if (ev.oid == 0 && ev.tid == rollbackPendingTid) {
        rollbackPending = false;
      }
    }

    on eSpecClientWriteExec do (ev: (clientId: int, oid: int, tid: int, reqId: int, isDupBypass: bool)) {
      var prevTid: int;
      assert !ev.isDupBypass,
        format("EC log-only op invisible to dup detection (reqId={0} tid={1}) -> re-executed out of order",
          ev.reqId, ev.tid);
      if (ev.oid == 0) {
        if (rollbackPending && ev.tid > rollbackPendingTid) {
          assert false,
            format("Per-object write ordering violated: write tid={0} overtook deferred snap rollback tid={1}",
              ev.tid, rollbackPendingTid);
        }
        if (ev.clientId in lastWriteTidByClient) {
          prevTid = lastWriteTidByClient[ev.clientId];
          assert ev.tid >= prevTid,
            format("PrimaryLogPG::execute_ctx out of order op: client {0} already applied tid={1} > this tid={2}",
              ev.clientId, prevTid, ev.tid);
        }
        lastWriteTidByClient[ev.clientId] = ev.tid;
      }
    }

    on eSpecClientReadExec do (ev: (clientId: int, oid: int, tid: int, seenVal: int)) {
      if (ev.oid == 0 && rollbackPending && ev.tid > rollbackPendingTid) {
        assert false,
          format("Per-object read-after-rollback ordering violated: read tid={0} bypassed deferred snap rollback tid={1} (observed stale val={2} instead of snapVal={3})",
            ev.tid, rollbackPendingTid, ev.seenVal, rollbackTargetVal);
      }
    }
  }
}

// ============================================================================
// 7. NoOsdAssertCrash (#83357, NEW BUG #1, NEW BUG #3, general asserts)
//    Catches direct OSD ceph_assert / ceph_abort crashes.
// ============================================================================
spec NoOsdAssertCrash observes
  eSpecOsdAssertCrash
{
  start state Monitor {
    on eSpecOsdAssertCrash do (msg: string) {
      assert false, format("Classic OSD fatal ceph_assert/abort: {0}", msg);
    }
  }
}
