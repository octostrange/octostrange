/*
 * Per-RADOS-object cls_percolator state machine (atomic per object/PG).
 *
 * Durable RADOS state (persisted across PG peering / primary failover):
 *   - hasLock / lock:  percolator.lock xattr / L:<k> omap slot
 *   - writes:          omap W:<inv_commit_ts> -> tWriteRec
 *   - data:            omap D:<inv_start_ts>  -> value
 *
 * Volatile OSD Concurrency Manager state:
 *   - maxTs:           highest read/prewrite timestamp seen by this PG primary.
 *                      Reset to 0 on PG primary failover unless synced from TSO
 *                      during PeeringState::activate()!
 */
machine OsdShard {
  var cfg: tCfg;
  var objId: int;
  var tso: machine;

  // Durable RADOS per-object state
  var objExists: bool;               // Models RADOS object existence (-ENOENT skips cls_percolator::get!)
  var hasLock: bool;
  var lock: tLock;
  var writes: map[int, tWriteRec];   // commitTs -> tWriteRec
  var valData: map[int, int];        // startTs -> val

  // Volatile OSD Concurrency Manager state (per-PG peering interval)
  var curInterval: int;
  var syncedInterval: int;
  var maxTs: int;
  // Saved osd.A RAM state for A->B->A failover modeling (osd.A stays UP!)
  var savedAMaxTs: int;
  var savedASyncedInterval: int;
  var awaitingSync: bool;

  fun EmptyLock(): tLock {
    return (
      primary = -1,
      startTs = 0,
      minCommitTs = 0,
      useAsync = false,
      secondaries = default(seq[int]),
      val = 0
    );
  }

  fun HasRollbackAt(st: int): bool {
    var rec: tWriteRec;
    if (st in writes) {
      rec = writes[st];
      if (rec.kind == WK_ROLLBACK || rec.overlappedRollback) {
        return true;
      }
    }
    return false;
  }

  fun FindCommitByStartTs(st: int): int {
    var cts: int;
    var rec: tWriteRec;
    foreach (cts in keys(writes)) {
      rec = writes[cts];
      if ((rec.kind == WK_PUT || rec.kind == WK_DELETE) && rec.startTs == st) {
        return cts;
      }
    }
    return 0;
  }

  fun LatestCommitTs(): int {
    var cts: int;
    var best: int;
    var rec: tWriteRec;
    best = 0;
    foreach (cts in keys(writes)) {
      rec = writes[cts];
      if ((rec.kind == WK_PUT || rec.kind == WK_DELETE) && cts > best) {
        best = cts;
      }
    }
    return best;
  }

  fun RecordRollback(st: int) {
    var existing: tWriteRec;
    if (st in writes) {
      existing = writes[st];
      if (existing.kind == WK_PUT || existing.kind == WK_DELETE) {
        if (cfg.bugNoOverlappedRollback) {
          // BUG: naively overwrites committed Write record at commitTs == startTs!
          announce mWriteOverwritten, (obj = objId, commitTs = st, oldStartTs = existing.startTs, newKind = WK_ROLLBACK);
          writes[st] = (kind = WK_ROLLBACK, startTs = st, commitTs = st, val = 0, overlappedRollback = false);
        } else {
          // TiKV fix: preserve committed Write record and set overlappedRollback bit!
          existing.overlappedRollback = true;
          writes[st] = existing;
        }
        return;
      }
    }
    writes[st] = (kind = WK_ROLLBACK, startTs = st, commitTs = st, val = 0, overlappedRollback = false);
  }

  fun ApplyCommitWrite(st: int, cts: int, v: int, isPrim: bool) {
    var hadOverlap: bool;
    var existing: tWriteRec;
    hadOverlap = false;
    if (cts in writes) {
      existing = writes[cts];
      if (existing.kind == WK_ROLLBACK || existing.overlappedRollback) {
        hadOverlap = true;
      }
    }
    writes[cts] = (kind = WK_PUT, startTs = st, commitTs = cts, val = v, overlappedRollback = hadOverlap);
    announce mWriteApplied, (obj = objId, startTs = st, commitTs = cts, val = v, isPrimary = isPrim);
  }

  start state Init {
    entry (init: (cfg: tCfg, objId: int, tso: machine)) {
      cfg = init.cfg;
      objId = init.objId;
      tso = init.tso;
      objExists = !cfg.startObjectsNonExistent;
      hasLock = false;
      lock = EmptyLock();
      writes = default(map[int, tWriteRec]);
      valData = default(map[int, int]);
      curInterval = 1;
      if (cfg.preSyncObjects && objExists) {
        syncedInterval = 1;
      } else {
        syncedInterval = 0;
      }
      maxTs = 0;
      savedAMaxTs = 0;
      savedASyncedInterval = 0;
      awaitingSync = false;
      goto Serving;
    }
  }

  state Serving {

    // Ceph PG primary failover / OSD restart (PeeringState::activate):
    // Durable RADOS state survives, volatile OSD RAM resets and peering interval increments!
    // NOTE (CEGAR refinement): Real Ceph OSD does NOT block RPCs in PeeringState::activate()!
    // Instead, syncedInterval resets to 0 (!= curInterval), forcing 2PC fallback until
    // an explicit post-failover sync_max_ts(expectedInterval = curInterval, freshTs) arrives.
    on ePgFailover do (oid: int) {
      if (oid == objId) {
        curInterval = curInterval + 1;
        maxTs = 0;
        syncedInterval = 0;
      }
    }

    // A -> B failover: osd.A stays UP (retaining stale RAM maxTs & syncedInterval!),
    // while osd.B takes over in interval+1 with empty RAM.
    on ePgAbaLeave do (oid: int) {
      if (oid == objId) {
        savedAMaxTs = maxTs;
        savedASyncedInterval = syncedInterval;
        curInterval = curInterval + 1;
        maxTs = 0;
        syncedInterval = 0;
      }
    }

    // B -> A failover: primary returns to osd.A in interval+1!
    // osd.A STILL holds its stale RAM (savedAMaxTs, savedASyncedInterval)!
    on ePgAbaReturn do (oid: int) {
      if (oid == objId) {
        curInterval = curInterval + 1;
        maxTs = savedAMaxTs;
        syncedInterval = savedASyncedInterval;
      }
    }

    // Explicit client/OSD sync_max_ts RPC (assert_exists + expectedInterval check!)
    on eClientSyncMaxTsReq do (req: (replyTo: machine, obj: int, expectedInterval: int, freshTs: int)) {
      if (!objExists || req.expectedInterval != curInterval) {
        send req.replyTo, eClientSyncMaxTsResp, (status = ST_EPOCH_MISMATCH, obj = objId, interval = curInterval);
        return;
      }
      if (req.freshTs > maxTs) {
        maxTs = req.freshTs;
      }
      syncedInterval = curInterval;
      send req.replyTo, eClientSyncMaxTsResp, (status = ST_OK, obj = objId, interval = curInterval);
    }

    on eSyncMaxTsResp do (ts: int) {
      if (ts > maxTs) {
        maxTs = ts;
      }
      syncedInterval = curInterval;
      awaitingSync = false;
    }

    // GC SafePoint advance: trims old records
    on eGcTick do (safePoint: int) {
      var cts: int;
      var toRemove: seq[int];
      var i: int;
      var latestBelow: int;
      var rec: tWriteRec;
      latestBelow = 0;
      foreach (cts in keys(writes)) {
        rec = writes[cts];
        if ((rec.kind == WK_PUT || rec.kind == WK_DELETE) && cts <= safePoint && cts > latestBelow) {
          latestBelow = cts;
        }
      }
      foreach (cts in keys(writes)) {
        rec = writes[cts];
        if (rec.kind == WK_ROLLBACK) {
          // Sound GC only trims Rollback strictly older than safePoint (no active txn can prewrite <= safePoint).
          // Buggy GC aggressively trims Rollback tombstones at or above safePoint!
          if (cfg.bugGcTrimsActiveRollback || cts < safePoint) {
            toRemove += (sizeof(toRemove), cts);
          }
        } else if (cts < latestBelow) {
          toRemove += (sizeof(toRemove), cts);
        }
      }
      i = 0;
      while (i < sizeof(toRemove)) {
        writes -= (toRemove[i]);
        i = i + 1;
      }
    }

    on eGetReq do (req: (replyTo: machine, txnId: int, obj: int, startTs: int)) {
      var bestTs: int;
      var bestVal: int;
      var cts: int;
      var rec: tWriteRec;
      var lockBlocks: bool;

      // CEGAR refinement (M4): In real Ceph RADOS, an ObjectReadOperation on a
      // non-existent object returns -ENOENT BEFORE cls_percolator::get ever runs!
      // Therefore maxTs is NOT updated on -ENOENT reads.
      if (!objExists) {
        announce mReadResult, (txnId = req.txnId, startTs = req.startTs, obj = objId, val = 0, commitTs = 0);
        send req.replyTo, eGetResp, (status = ST_OK, obj = objId, val = 0, commitTs = 0, lock = EmptyLock());
        return;
      }

      // Update OSD Concurrency Manager max_ts on read (NEVER flips syncedInterval!)
      if (!cfg.bugReadNoUpdateMaxTs && req.startTs > maxTs) {
        maxTs = req.startTs;
      }

      // Check blocking lock
      lockBlocks = false;
      if (hasLock && lock.startTs != req.startTs) {
        if (lock.useAsync) {
          if (lock.minCommitTs <= req.startTs) {
            lockBlocks = true;
          }
        } else {
          if (lock.startTs <= req.startTs) {
            lockBlocks = true;
          }
        }
      }
      if (lockBlocks) {
        send req.replyTo, eGetResp, (status = ST_LOCKED, obj = objId, val = 0, commitTs = 0, lock = lock);
        return;
      }

      bestTs = 0;
      bestVal = 0;
      foreach (cts in keys(writes)) {
        rec = writes[cts];
        if ((rec.kind == WK_PUT || rec.kind == WK_DELETE) && cts <= req.startTs && cts > bestTs) {
          bestTs = cts;
          bestVal = rec.val;
        }
      }
      announce mReadResult, (txnId = req.txnId, startTs = req.startTs, obj = objId, val = bestVal, commitTs = bestTs);
      send req.replyTo, eGetResp, (status = ST_OK, obj = objId, val = bestVal, commitTs = bestTs, lock = EmptyLock());
    }

    on ePrewriteReq do (req: (
      replyTo: machine, txnId: int, obj: int, primary: int, startTs: int, val: int,
      minCommitTs: int, useAsync: bool, secondaries: seq[int], is1pc: bool
    )) {
      var latestCts: int;
      var effMin: int;
      var commitTs1pc: int;
      var doAsync: bool;
      var do1pc: bool;
      var fellBack: bool;

      // Prewrite creates the RADOS object (wop.create(false)) if absent!
      objExists = true;

      // 1. Check Rollback tombstone at startTs (prevents late prewrite after TTL rollback!)
      if (HasRollbackAt(req.startTs)) {
        send req.replyTo, ePrewriteResp, (status = ST_ROLLED_BACK, obj = objId, minCommitTs = 0, commitTs = 0, lock = EmptyLock(), fellBack2pc = false, curInterval = curInterval);
        return;
      }

      // 2. Check already committed (idempotent retry)
      if (FindCommitByStartTs(req.startTs) > 0) {
        send req.replyTo, ePrewriteResp, (status = ST_OK, obj = objId, minCommitTs = req.minCommitTs, commitTs = FindCommitByStartTs(req.startTs), lock = EmptyLock(), fellBack2pc = false, curInterval = curInterval);
        return;
      }

      // 3. Check Write-Write conflict (any committed write with commitTs >= startTs)
      latestCts = LatestCommitTs();
      if (latestCts >= req.startTs) {
        send req.replyTo, ePrewriteResp, (status = ST_CONFLICT, obj = objId, minCommitTs = 0, commitTs = 0, lock = EmptyLock(), fellBack2pc = false, curInterval = curInterval);
        return;
      }

      // 4. Check existing lock
      if (hasLock) {
        if (lock.startTs == req.startTs) {
          // Idempotent prewrite retry
          send req.replyTo, ePrewriteResp, (status = ST_OK, obj = objId, minCommitTs = lock.minCommitTs, commitTs = 0, lock = EmptyLock(), fellBack2pc = false, curInterval = curInterval);
          return;
        }
        send req.replyTo, ePrewriteResp, (status = ST_LOCKED, obj = objId, minCommitTs = 0, commitTs = 0, lock = lock, fellBack2pc = false, curInterval = curInterval);
        return;
      }

      // 5. Evaluate Async Commit / 1PC max_ts synchronization guard!
      doAsync = req.useAsync;
      do1pc = req.is1pc;
      fellBack = false;
      if (doAsync || do1pc) {
        if (cfg.bugFailoverResetsMaxTs) {
          // Completely unguarded (reproduces tcPercBugFailoverResetsMaxTs)
        } else if (cfg.bugNaiveZeroMaxTsGuard) {
          // BUGGY old cls_percolator.cc guard: only checks maxTs == 0!
          // Bypassed by stale reader R_lo (M1), A->B->A stale RAM (M2), 2PC commit (M3), -ENOENT + 2PC (M4)!
          if (maxTs == 0) {
            doAsync = false;
            do1pc = false;
            fellBack = true;
          }
        } else {
          // SOUND FIXED GUARD: require explicit post-interval sync_max_ts(expectedInterval == curInterval)!
          if (syncedInterval != curInterval) {
            doAsync = false;
            do1pc = false;
            fellBack = true;
          }
        }
      }

      // 6. Compute safe min_commit_ts / 1PC commit_ts from OSD max_ts
      effMin = req.startTs + 1;
      if (req.minCommitTs > effMin) {
        effMin = req.minCommitTs;
      }
      if ((doAsync || do1pc) && maxTs + 1 > effMin) {
        effMin = maxTs + 1;
      }
      if ((doAsync || do1pc) && effMin > maxTs) {
        maxTs = effMin;
      }

      // 7. 1PC fast path (single-object transaction commits atomically without leaving a lock!)
      if (do1pc) {
        commitTs1pc = effMin;
        valData[req.startTs] = req.val;
        ApplyCommitWrite(req.startTs, commitTs1pc, req.val, true);
        send req.replyTo, ePrewriteResp, (status = ST_OK, obj = objId, minCommitTs = commitTs1pc, commitTs = commitTs1pc, lock = EmptyLock(), fellBack2pc = false, curInterval = curInterval);
        return;
      }

      // 8. Standard / Async Commit prewrite: install lock + data atomically
      valData[req.startTs] = req.val;
      hasLock = true;
      lock = (
        primary = req.primary,
        startTs = req.startTs,
        minCommitTs = effMin,
        useAsync = doAsync,
        secondaries = req.secondaries,
        val = req.val
      );
      announce mPrewriteInstalled, (startTs = req.startTs, obj = objId, minCommitTs = effMin, useAsync = doAsync);
      send req.replyTo, ePrewriteResp, (status = ST_OK, obj = objId, minCommitTs = effMin, commitTs = 0, lock = EmptyLock(), fellBack2pc = fellBack, curInterval = curInterval);
    }

    on eCommitReq do (req: (replyTo: machine, txnId: int, obj: int, startTs: int, commitTs: int)) {
      var prevCts: int;
      prevCts = FindCommitByStartTs(req.startTs);
      if (prevCts > 0) {
        send req.replyTo, eCommitResp, (status = ST_OK, obj = objId);
        return;
      }
      if (HasRollbackAt(req.startTs)) {
        send req.replyTo, eCommitResp, (status = ST_ROLLED_BACK, obj = objId);
        return;
      }
      if (!hasLock || lock.startTs != req.startTs) {
        send req.replyTo, eCommitResp, (status = ST_ROLLED_BACK, obj = objId);
        return;
      }
      if (req.commitTs > maxTs) {
        maxTs = req.commitTs;
      }
      ApplyCommitWrite(req.startTs, req.commitTs, lock.val, lock.primary == objId);
      hasLock = false;
      lock = EmptyLock();
      send req.replyTo, eCommitResp, (status = ST_OK, obj = objId);
    }

    on eRollbackReq do (req: (replyTo: machine, txnId: int, obj: int, startTs: int)) {
      var prevCts: int;
      prevCts = FindCommitByStartTs(req.startTs);
      if (prevCts > 0) {
        send req.replyTo, eRollbackResp, (status = ST_COMMITTED, obj = objId);
        return;
      }
      if (hasLock && lock.startTs == req.startTs) {
        hasLock = false;
        lock = EmptyLock();
      }
      if (!cfg.bugNoRollbackTombstone) {
        RecordRollback(req.startTs);
      }
      announce mTxnRolledBack, (txnId = req.txnId, startTs = req.startTs, obj = objId);
      send req.replyTo, eRollbackResp, (status = ST_ROLLED_BACK, obj = objId);
    }

    on eCheckTxnStatusReq do (req: (replyTo: machine, primary: int, lockTs: int, callerTs: int, fallback2pc: bool)) {
      var prevCts: int;
      prevCts = FindCommitByStartTs(req.lockTs);
      if (prevCts > 0) {
        send req.replyTo, eCheckTxnStatusResp, (status = ST_COMMITTED, commitTs = prevCts, minCommitTs = 0, secondaries = default(seq[int]));
        return;
      }
      if (HasRollbackAt(req.lockTs)) {
        send req.replyTo, eCheckTxnStatusResp, (status = ST_ROLLED_BACK, commitTs = 0, minCommitTs = 0, secondaries = default(seq[int]));
        return;
      }
      if (hasLock && lock.startTs == req.lockTs) {
        // Async Commit primary lock: MUST inspect all secondaries before deciding rollback vs commit,
        // UNLESS caller already proved via ST_NON_ASYNC_LOCK that a secondary fell back to 2PC (fallback2pc=true)!
        if (lock.useAsync && !req.fallback2pc && !cfg.bugAsyncCommitSkipSecCheck) {
          send req.replyTo, eCheckTxnStatusResp, (status = ST_ASYNC_CHECK, commitTs = 0, minCommitTs = lock.minCommitTs, secondaries = lock.secondaries);
          return;
        }
        // TTL expired on primary lock -> roll back primary!
        hasLock = false;
        lock = EmptyLock();
        if (!cfg.bugNoRollbackTombstone) {
          RecordRollback(req.lockTs);
        }
        announce mTxnRolledBack, (txnId = -1, startTs = req.lockTs, obj = objId);
        send req.replyTo, eCheckTxnStatusResp, (status = ST_ROLLED_BACK, commitTs = 0, minCommitTs = 0, secondaries = default(seq[int]));
        return;
      }
      // Lock missing and not committed -> write rollback tombstone to block any late primary prewrite!
      if (!cfg.bugNoRollbackTombstone) {
        RecordRollback(req.lockTs);
      }
      announce mTxnRolledBack, (txnId = -1, startTs = req.lockTs, obj = objId);
      send req.replyTo, eCheckTxnStatusResp, (status = ST_ROLLED_BACK, commitTs = 0, minCommitTs = 0, secondaries = default(seq[int]));
    }

    on eCheckSecLockReq do (req: (replyTo: machine, obj: int, lockTs: int)) {
      var prevCts: int;
      prevCts = FindCommitByStartTs(req.lockTs);
      if (prevCts > 0) {
        send req.replyTo, eCheckSecLockResp, (status = ST_COMMITTED, obj = objId, minCommitTs = prevCts, commitTs = prevCts);
        return;
      }
      if (hasLock && lock.startTs == req.lockTs) {
        if (!lock.useAsync && !cfg.bugCheckSecIgnoresNonAsync) {
          if (cfg.bugCheckSecRollsBackNonAsync) {
            // BUGGY naive M5 fix: rolling back secondary before checking primary violates Atomicity
            // if the client fell back to 2PC and already committed primary!
            hasLock = false;
            lock = EmptyLock();
            if (!cfg.bugNoRollbackTombstone) {
              RecordRollback(req.lockTs);
            }
            announce mTxnRolledBack, (txnId = -1, startTs = req.lockTs, obj = objId);
            send req.replyTo, eCheckSecLockResp, (status = ST_ROLLED_BACK, obj = objId, minCommitTs = 0, commitTs = 0);
            return;
          }
          // SOUND FIXED M5 protocol: report ST_NON_ASYNC_LOCK WITHOUT rolling back secondary!
          // Resolver re-runs CheckTxnStatus(primary, fallback2pc=true) so primary decides atomically!
          send req.replyTo, eCheckSecLockResp, (status = ST_NON_ASYNC_LOCK, obj = objId, minCommitTs = 0, commitTs = 0);
          return;
        }
        send req.replyTo, eCheckSecLockResp, (status = ST_LOCKED, obj = objId, minCommitTs = lock.minCommitTs, commitTs = 0);
        return;
      }
      // Missing secondary lock -> write rollback tombstone to prevent delayed prewrite from succeeding!
      if (!cfg.bugNoRollbackTombstone) {
        RecordRollback(req.lockTs);
      }
      announce mTxnRolledBack, (txnId = -1, startTs = req.lockTs, obj = objId);
      send req.replyTo, eCheckSecLockResp, (status = ST_ROLLED_BACK, obj = objId, minCommitTs = 0, commitTs = 0);
    }

    on eResolveLockReq do (req: (replyTo: machine, obj: int, lockTs: int, commitTs: int)) {
      var prevCts: int;
      prevCts = FindCommitByStartTs(req.lockTs);
      if (req.commitTs > 0) {
        if (prevCts == 0 && hasLock && lock.startTs == req.lockTs) {
          if (req.commitTs > maxTs) {
            maxTs = req.commitTs;
          }
          ApplyCommitWrite(req.lockTs, req.commitTs, lock.val, lock.primary == objId);
          hasLock = false;
          lock = EmptyLock();
        }
        send req.replyTo, eResolveLockResp, (status = ST_COMMITTED, obj = objId);
      } else {
        if (prevCts == 0) {
          if (hasLock && lock.startTs == req.lockTs) {
            hasLock = false;
            lock = EmptyLock();
          }
          if (!cfg.bugNoRollbackTombstone) {
            RecordRollback(req.lockTs);
          }
        }
        send req.replyTo, eResolveLockResp, (status = ST_ROLLED_BACK, obj = objId);
      }
    }

    on eVerifyFinal do {
      var bestTs: int;
      var bestVal: int;
      var cts: int;
      var rec: tWriteRec;
      bestTs = 0;
      bestVal = 0;
      foreach (cts in keys(writes)) {
        rec = writes[cts];
        if ((rec.kind == WK_PUT || rec.kind == WK_DELETE) && cts > bestTs) {
          bestTs = cts;
          bestVal = rec.val;
        }
      }
      announce mFinalState, (obj = objId, val = bestVal, hasVal = (bestTs > 0), hasLock = hasLock);
    }
  }

  // While syncing max_ts from TSO after PG primary failover (PeeringState::activate),
  // defer incoming RPCs until fresh max_ts arrives!
  state SyncingMaxTs {
    defer eGetReq, ePrewriteReq, eCommitReq, eRollbackReq, eCheckTxnStatusReq, eCheckSecLockReq, eResolveLockReq, eGcTick, eVerifyFinal;
    ignore ePgFailover;

    on eSyncMaxTsResp do (ts: int) {
      if (ts > maxTs) {
        maxTs = ts;
      }
      awaitingSync = false;
      goto Serving;
    }
  }
}
