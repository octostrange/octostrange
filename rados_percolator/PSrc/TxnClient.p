/*
 * Percolator Transaction Client (2PC, TiKV Async Commit, 1PC, Lock Resolution,
 * Crash Recovery, and RGW Multi-Object Workloads).
 */
machine TxnClient {
  var cfg: tCfg;
  var txnId: int;
  var tso: machine;
  var osds: map[int, machine];
  var driver: machine;
  var readKeys: seq[int];
  var writeKeys: seq[int];
  var writeVals: map[int, int];
  var useAsync: bool;
  var use1pc: bool;
  var prewriteSecFirst: bool;
  var allowCrashHere: bool;
  var rgwRole: int; // 0=generic, 1=AddUserToGroup, 2=DeleteGroup

  var startTs: int;
  var commitTs: int;
  var minCommitTs: int;
  var primaryKey: int;
  var secondaries: seq[int];
  var curIdx: int;
  var prewritten: seq[int];
  var readVals: map[int, int];
  var retryLeft: int;

  // Lock resolution state
  var resLock: tLock;
  var resReturnTo: int;          // 1 = ReadPhase, 2 = PrewritePhase
  var resSecList: seq[int];
  var resSecIdx: int;
  var resMaxMinTs: int;
  var resAllLocked: bool;
  var resCommitTs: int;
  var resTargets: seq[int];
  var resTargetIdx: int;
  var resDecidedByCommit: bool;
  var resFallback2pc: bool;
  var fellBack2pc: bool;
  var unsyncedObjs: map[int, int]; // obj -> observed curInterval to sync lazily
  var syncKeys: seq[int];
  var syncIdx: int;

  fun BuildWritePlan() {
    var i: int;
    primaryKey = writeKeys[0];
    secondaries = default(seq[int]);
    i = 1;
    while (i < sizeof(writeKeys)) {
      secondaries += (sizeof(secondaries), writeKeys[i]);
      i = i + 1;
    }
    announce mTxnPlan, (txnId = txnId, startTs = startTs, primary = primaryKey, useAsync = useAsync, wkeys = writeKeys, vals = writeVals);
  }

  fun PrewriteOrderKey(idx: int): int {
    if (prewriteSecFirst && sizeof(writeKeys) > 1) {
      // Prewrite secondary keys BEFORE primary (exposes stale-prewrite vs rollback races!)
      if (idx < sizeof(writeKeys) - 1) {
        return writeKeys[idx + 1];
      }
      return writeKeys[0];
    }
    return writeKeys[idx];
  }

  start state Init {
    entry (init: (
      cfg: tCfg,
      txnId: int,
      tso: machine,
      osds: map[int, machine],
      driver: machine,
      readKeys: seq[int],
      writeKeys: seq[int],
      writeVals: map[int, int],
      useAsync: bool,
      use1pc: bool,
      prewriteSecFirst: bool,
      allowCrashHere: bool,
      rgwRole: int
    )) {
      cfg = init.cfg;
      txnId = init.txnId;
      tso = init.tso;
      osds = init.osds;
      driver = init.driver;
      readKeys = init.readKeys;
      writeKeys = init.writeKeys;
      writeVals = init.writeVals;
      useAsync = init.useAsync;
      use1pc = init.use1pc;
      prewriteSecFirst = init.prewriteSecFirst;
      allowCrashHere = init.allowCrashHere;
      rgwRole = init.rgwRole;
      retryLeft = 2;
      announce mTxnInvoke, txnId;
      goto AllocStartTs;
    }
  }

  state AllocStartTs {
    entry {
      startTs = 0;
      commitTs = 0;
      minCommitTs = 0;
      curIdx = 0;
      prewritten = default(seq[int]);
      readVals = default(map[int, int]);
      fellBack2pc = false;
      unsyncedObjs = default(map[int, int]);
      send tso, eAllocTs, (replyTo = this, tag = 1);
    }

    on eAllocTsResp do (r: (ts: int, tag: int)) {
      startTs = r.ts;
      minCommitTs = startTs + 1;
      announce mTxnStart, (txnId = txnId, startTs = startTs);
      if (sizeof(readKeys) > 0) {
        curIdx = 0;
        goto ReadPhase;
      } else if (sizeof(writeKeys) > 0) {
        BuildWritePlan();
        curIdx = 0;
        goto PrewritePhase;
      } else {
        goto Finish;
      }
    }
  }

  state ReadPhase {
    entry {
      if (curIdx >= sizeof(readKeys)) {
        if (rgwRole == 1) {
          // AddUserToGroup: ONLY adds user if group_obj (obj 0) exists (> 0); aborts cleanly if deleted!
          if (!(0 in readVals) || readVals[0] == 0) {
            goto Finish;
          }
          writeVals[0] = 2;
          writeVals[1] = 1;
        } else if (rgwRole == 2) {
          // DeleteGroup: ONLY deletes group if empty (obj 0 == 1); rejects DeleteConflict if member exists (obj 0 == 2)!
          if (!(0 in readVals) || readVals[0] != 1) {
            goto Finish;
          }
          writeVals[0] = 0;
        }
        if (sizeof(writeKeys) > 0) {
          BuildWritePlan();
          curIdx = 0;
          goto PrewritePhase;
        }
        goto Finish;
      }
      send osds[readKeys[curIdx]], eGetReq, (
        replyTo = this,
        txnId = txnId,
        obj = readKeys[curIdx],
        startTs = startTs
      );
    }

    on eGetResp do (resp: (status: tStatus, obj: int, val: int, commitTs: int, lock: tLock)) {
      if (resp.status == ST_LOCKED) {
        resLock = resp.lock;
        resReturnTo = 1;
        resFallback2pc = false;
        goto ResolveBegin;
      }
      readVals[resp.obj] = resp.val;
      curIdx = curIdx + 1;
      goto ReadPhase;
    }
  }

  state PrewritePhase {
    entry {
      var k: int;
      var do1pc: bool;
      if (curIdx >= sizeof(writeKeys)) {
        // All keys prewritten!
        if (use1pc && !fellBack2pc && sizeof(writeKeys) == 1) {
          if (!cfg.bugAsyncNoMaxCommitTsBound) {
            goto BoundCommitTs;
          }
          announce mTxnAcked, (txnId = txnId, startTs = startTs, commitTs = commitTs, wkeys = writeKeys, vals = writeVals);
          goto Finish;
        }
        if (useAsync && !fellBack2pc) {
          // TiKV Async Commit: ALL prewrites succeeded without fallback -> logically committed at max(minCommitTs)!
          commitTs = minCommitTs;
          announce mTxnCommitIntent, (txnId = txnId, startTs = startTs, commitTs = commitTs, wkeys = writeKeys, vals = writeVals);
          if (!cfg.bugAsyncNoMaxCommitTsBound) {
            goto BoundCommitTs;
          }
          announce mTxnAcked, (txnId = txnId, startTs = startTs, commitTs = commitTs, wkeys = writeKeys, vals = writeVals);
          if (allowCrashHere && $) {
            // Crash AFTER returning Async Commit ack to client, BEFORE async secondary commits!
            goto Finish;
          }
          curIdx = 0;
          goto CommitSecondariesPhase;
        }
        if (allowCrashHere && $) {
          // Crash after prewriting all keys (or after falling back to 2PC!), BEFORE committing primary!
          goto Finish;
        }
        goto AllocCommitTs;
      }

      if (curIdx > 0 && allowCrashHere && $) {
        // Crash mid-prewrite (leaves partial locks!)
        goto Finish;
      }

      k = PrewriteOrderKey(curIdx);
      do1pc = (use1pc && !fellBack2pc && sizeof(writeKeys) == 1);
      send osds[k], ePrewriteReq, (
        replyTo = this,
        txnId = txnId,
        obj = k,
        primary = primaryKey,
        startTs = startTs,
        val = writeVals[k],
        minCommitTs = minCommitTs,
        useAsync = (useAsync && !fellBack2pc),
        secondaries = secondaries,
        is1pc = do1pc
      );
    }

    on ePrewriteResp do (resp: (status: tStatus, obj: int, minCommitTs: int, commitTs: int, lock: tLock, fellBack2pc: bool, curInterval: int)) {
      if (resp.status == ST_LOCKED) {
        resLock = resp.lock;
        resReturnTo = 2;
        resFallback2pc = false;
        goto ResolveBegin;
      }
      if (resp.status == ST_CONFLICT || resp.status == ST_ROLLED_BACK) {
        curIdx = 0;
        goto RollbackPhase;
      }
      if (resp.fellBack2pc) {
        fellBack2pc = true;
        unsyncedObjs[resp.obj] = resp.curInterval;
      }
      if (resp.minCommitTs > minCommitTs) {
        minCommitTs = resp.minCommitTs;
      }
      if (resp.commitTs > 0) {
        commitTs = resp.commitTs;
        announce mTxnCommitIntent, (txnId = txnId, startTs = startTs, commitTs = commitTs, wkeys = writeKeys, vals = writeVals);
      }
      prewritten += (sizeof(prewritten), resp.obj);
      curIdx = curIdx + 1;
      goto PrewritePhase;
    }
  }

  // Models TiKV's max_commit_ts / TSO clock bound check before returning Async Commit or 1PC ack!
  state BoundCommitTs {
    entry {
      send tso, eTsoAdvanceTo, (replyTo = this, minTs = commitTs);
    }

    on eTsoAdvanceToResp do {
      announce mTxnAcked, (txnId = txnId, startTs = startTs, commitTs = commitTs, wkeys = writeKeys, vals = writeVals);
      if (use1pc && sizeof(writeKeys) == 1) {
        goto Finish;
      }
      if (allowCrashHere && $) {
        goto Finish;
      }
      curIdx = 0;
      goto CommitSecondariesPhase;
    }
  }

  state AllocCommitTs {
    entry {
      send tso, eAllocTs, (replyTo = this, tag = 2);
    }

    on eAllocTsResp do (r: (ts: int, tag: int)) {
      commitTs = r.ts;
      goto CommitPrimaryPhase;
    }
  }

  state CommitPrimaryPhase {
    entry {
      send osds[primaryKey], eCommitReq, (
        replyTo = this,
        txnId = txnId,
        obj = primaryKey,
        startTs = startTs,
        commitTs = commitTs
      );
    }

    on eCommitResp do (resp: (status: tStatus, obj: int)) {
      if (resp.status == ST_OK) {
        // Primary committed -> transaction is durably decided COMMITTED!
        announce mTxnCommitIntent, (txnId = txnId, startTs = startTs, commitTs = commitTs, wkeys = writeKeys, vals = writeVals);
        announce mTxnAcked, (txnId = txnId, startTs = startTs, commitTs = commitTs, wkeys = writeKeys, vals = writeVals);
        if (allowCrashHere && $) {
          // Crash AFTER primary commit, BEFORE committing secondaries!
          goto Finish;
        }
        curIdx = 0;
        goto CommitSecondariesPhase;
      }
      // Primary was rolled back (e.g. TTL expired during slow client!)
      curIdx = 0;
      goto RollbackPhase;
    }
  }

  state CommitSecondariesPhase {
    entry {
      var k: int;
      if (useAsync && !fellBack2pc) {
        // Async commit commits primary + all secondaries asynchronously
        if (curIdx >= sizeof(writeKeys)) {
          goto LazySyncMaxTs;
        }
        k = writeKeys[curIdx];
      } else {
        if (curIdx >= sizeof(secondaries)) {
          goto LazySyncMaxTs;
        }
        k = secondaries[curIdx];
      }
      send osds[k], eCommitReq, (
        replyTo = this,
        txnId = txnId,
        obj = k,
        startTs = startTs,
        commitTs = commitTs
      );
    }

    on eCommitResp do (resp: (status: tStatus, obj: int)) {
      curIdx = curIdx + 1;
      goto CommitSecondariesPhase;
    }
  }

  // Lazy post-fallback max_ts sync: allocates fresh TSO AFTER observing curInterval
  // on an existing object and sends eClientSyncMaxTsReq(expectedInterval, freshTs).
  state LazySyncMaxTs {
    entry {
      var k: int;
      syncKeys = default(seq[int]);
      foreach (k in keys(unsyncedObjs)) {
        syncKeys += (sizeof(syncKeys), k);
      }
      syncIdx = 0;
      if (sizeof(syncKeys) == 0) {
        goto Finish;
      }
      send tso, eAllocTs, (replyTo = this, tag = 3);
    }

    on eAllocTsResp do (r: (ts: int, tag: int)) {
      var k: int;
      k = syncKeys[syncIdx];
      send osds[k], eClientSyncMaxTsReq, (
        replyTo = this,
        obj = k,
        expectedInterval = unsyncedObjs[k],
        freshTs = r.ts
      );
    }

    on eClientSyncMaxTsResp do (resp: (status: tStatus, obj: int, interval: int)) {
      syncIdx = syncIdx + 1;
      if (syncIdx >= sizeof(syncKeys)) {
        goto Finish;
      }
      send tso, eAllocTs, (replyTo = this, tag = 3);
    }
  }

  state RollbackPhase {
    entry {
      if (curIdx >= sizeof(prewritten)) {
        if (retryLeft > 0) {
          retryLeft = retryLeft - 1;
          goto AllocStartTs;
        }
        goto Finish;
      }
      send osds[prewritten[curIdx]], eRollbackReq, (
        replyTo = this,
        txnId = txnId,
        obj = prewritten[curIdx],
        startTs = startTs
      );
    }

    on eRollbackResp do (resp: (status: tStatus, obj: int)) {
      curIdx = curIdx + 1;
      goto RollbackPhase;
    }
  }

  // -------------------- Lock Resolution (2PC + TiKV Async Commit Recovery) --------------------
  state ResolveBegin {
    entry {
      resSecList = default(seq[int]);
      resSecIdx = 0;
      resMaxMinTs = resLock.minCommitTs;
      resAllLocked = true;
      resCommitTs = 0;
      resDecidedByCommit = false;
      send osds[resLock.primary], eCheckTxnStatusReq, (
        replyTo = this,
        primary = resLock.primary,
        lockTs = resLock.startTs,
        callerTs = startTs,
        fallback2pc = resFallback2pc
      );
    }

    on eCheckTxnStatusResp do (resp: (status: tStatus, commitTs: int, minCommitTs: int, secondaries: seq[int])) {
      var i: int;
      if (resp.status == ST_COMMITTED) {
        resCommitTs = resp.commitTs;
        resTargets = default(seq[int]);
        if (resReturnTo == 1) {
          resTargets += (0, readKeys[curIdx]);
        } else {
          resTargets += (0, PrewriteOrderKey(curIdx));
        }
        resTargetIdx = 0;
        goto ResolveApply;
      }
      if (resp.status == ST_ROLLED_BACK) {
        resCommitTs = 0;
        resTargets = default(seq[int]);
        if (resReturnTo == 1) {
          resTargets += (0, readKeys[curIdx]);
        } else {
          resTargets += (0, PrewriteOrderKey(curIdx));
        }
        resTargetIdx = 0;
        goto ResolveApply;
      }
      // ST_ASYNC_CHECK: inspect all secondaries of this Async Commit transaction!
      resSecList = resp.secondaries;
      if (resp.minCommitTs > resMaxMinTs) {
        resMaxMinTs = resp.minCommitTs;
      }
      resSecIdx = 0;
      goto ResolveCheckSecondaries;
    }
  }

  state ResolveCheckSecondaries {
    entry {
      var i: int;
      if (resSecIdx >= sizeof(resSecList)) {
        resTargets = default(seq[int]);
        resTargets += (0, resLock.primary);
        i = 0;
        while (i < sizeof(resSecList)) {
          resTargets += (sizeof(resTargets), resSecList[i]);
          i = i + 1;
        }
        if (resAllLocked) {
          if (!resDecidedByCommit) {
            resCommitTs = resMaxMinTs;
          }
        } else {
          resCommitTs = 0;
        }
        resTargetIdx = 0;
        goto ResolveApply;
      }
      send osds[resSecList[resSecIdx]], eCheckSecLockReq, (
        replyTo = this,
        obj = resSecList[resSecIdx],
        lockTs = resLock.startTs
      );
    }

    on eCheckSecLockResp do (resp: (status: tStatus, obj: int, minCommitTs: int, commitTs: int)) {
      if (resp.status == ST_NON_ASYNC_LOCK) {
        // Secondary fell back to 2PC! Do NOT roll back secondary before checking primary —
        // re-run CheckTxnStatus(primary, fallback2pc=true) so primary decides commit vs rollback atomically!
        resFallback2pc = true;
        goto ResolveBegin;
      }
      if (resp.status == ST_COMMITTED) {
        resDecidedByCommit = true;
        resCommitTs = resp.commitTs;
      } else if (resp.status == ST_LOCKED) {
        if (resp.minCommitTs > resMaxMinTs) {
          resMaxMinTs = resp.minCommitTs;
        }
      } else {
        resAllLocked = false;
      }
      resSecIdx = resSecIdx + 1;
      goto ResolveCheckSecondaries;
    }
  }

  state ResolveApply {
    entry {
      if (resTargetIdx >= sizeof(resTargets)) {
        if (resReturnTo == 1) {
          goto ReadPhase;
        } else {
          goto PrewritePhase;
        }
      }
      send osds[resTargets[resTargetIdx]], eResolveLockReq, (
        replyTo = this,
        obj = resTargets[resTargetIdx],
        lockTs = resLock.startTs,
        commitTs = resCommitTs
      );
    }

    on eResolveLockResp do (resp: (status: tStatus, obj: int)) {
      resTargetIdx = resTargetIdx + 1;
      goto ResolveApply;
    }
  }

  state Finish {
    entry {
      send driver, eClientDone, txnId;
    }
  }
}
