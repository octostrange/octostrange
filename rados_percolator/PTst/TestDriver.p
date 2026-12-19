/*
 * Test drivers for Multi-RADOS Percolator (sound baselines + paired buggy variations).
 */

fun BaseCfg(): tCfg {
  return (
    nObjs = 2,
    useAsyncCommit = false,
    use1pc = false,
    allowCrash = false,
    allowFailover = false,
    allowGc = false,
    workload = WL_GENERIC,
    bugNoRollbackTombstone = false,
    bugNoOverlappedRollback = false,
    bugReadNoUpdateMaxTs = false,
    bugFailoverResetsMaxTs = false,
    bugGcTrimsActiveRollback = false,
    bugAsyncCommitSkipSecCheck = false,
    bugAsyncNoMaxCommitTsBound = false,
    bugNaiveZeroMaxTsGuard = false,
    bugCheckSecIgnoresNonAsync = false,
    bugCheckSecRollsBackNonAsync = false,
    startObjectsNonExistent = false,
    preSyncObjects = true
  );
}

fun Seq1(a: int): seq[int] {
  var s: seq[int];
  s += (0, a);
  return s;
}

fun Seq2(a: int, b: int): seq[int] {
  var s: seq[int];
  s += (0, a);
  s += (1, b);
  return s;
}

fun Map1(k: int, v: int): map[int, int] {
  var m: map[int, int];
  m[k] = v;
  return m;
}

fun Map2(k0: int, v0: int, k1: int, v1: int): map[int, int] {
  var m: map[int, int];
  m[k0] = v0;
  m[k1] = v1;
  return m;
}

// Generic multi-client concurrent driver (2PC / Async Commit / 1PC / Crash / Failover / GC)
machine PercDriver {
  var cfg: tCfg;
  var tso: machine;
  var osds: map[int, machine];
  var remaining: int;
  var phase: int;

  start state Setup {
    entry (c: tCfg) {
      var i: int;
      cfg = c;
      announce mWorkloadKind, cfg.workload;
      tso = new Tso();
      i = 0;
      while (i < cfg.nObjs) {
        osds[i] = new OsdShard((cfg = cfg, objId = i, tso = tso));
        i = i + 1;
      }
      phase = 1;

      if (cfg.workload == WL_RGW_CREATE_ROLE) {
        // RGW CreateRole (obj 0 = role_names, obj 1 = roles) under client crashes!
        remaining = 1;
        new TxnClient((
          cfg = cfg, txnId = 1, tso = tso, osds = osds, driver = this,
          readKeys = default(seq[int]), writeKeys = Seq2(0, 1), writeVals = Map2(0, 1, 1, 1),
          useAsync = cfg.useAsyncCommit, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = true, rgwRole = 0
        ));
        goto WaitPhase1;
      }

      if (cfg.workload == WL_RGW_IAM_GROUP) {
        // Seed empty live group: obj 0 = 1 (live empty group), obj 1 = 0 (user not member)
        remaining = 1;
        new TxnClient((
          cfg = cfg, txnId = 0, tso = tso, osds = osds, driver = this,
          readKeys = default(seq[int]), writeKeys = Seq2(0, 1), writeVals = Map2(0, 1, 1, 0),
          useAsync = false, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = false, rgwRole = 0
        ));
        goto WaitSeedRgw;
      }

      if (cfg.workload == WL_RGW_OLH_SUSPENDED) {
        // Seed initial null object: obj 0 (OLH/index) = 1, obj 1 (RADOS null head) = 1
        remaining = 1;
        new TxnClient((
          cfg = cfg, txnId = 0, tso = tso, osds = osds, driver = this,
          readKeys = default(seq[int]), writeKeys = Seq2(0, 1), writeVals = Map2(0, 1, 1, 1),
          useAsync = false, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = false, rgwRole = 0
        ));
        goto WaitSeedRgw;
      }

      // Generic workload: spawn 3 concurrent multi-object read/write transactions
      remaining = 3;
      // Txn 1: writes (0, 1) — optionally prewrites secondary first & crashes to test stale-prewrite/TTL/AsyncCommit recovery!
      new TxnClient((
        cfg = cfg, txnId = 1, tso = tso, osds = osds, driver = this,
        readKeys = default(seq[int]), writeKeys = Seq2(0, 1), writeVals = Map2(0, 11, 1, 11),
        useAsync = cfg.useAsyncCommit, use1pc = false,
        prewriteSecFirst = (cfg.bugNoRollbackTombstone || cfg.bugGcTrimsActiveRollback),
        allowCrashHere = cfg.allowCrash, rgwRole = 0
      ));
      // Txn 2: reads obj 1 and writes (1, 0) (or 1PC on obj 0 when use1pc=true!)
      if (cfg.use1pc) {
        new TxnClient((
          cfg = cfg, txnId = 2, tso = tso, osds = osds, driver = this,
          readKeys = Seq1(1), writeKeys = Seq1(0), writeVals = Map1(0, 22),
          useAsync = false, use1pc = true, prewriteSecFirst = false,
          allowCrashHere = false, rgwRole = 0
        ));
      } else {
        new TxnClient((
          cfg = cfg, txnId = 2, tso = tso, osds = osds, driver = this,
          readKeys = Seq1(1), writeKeys = Seq2(1, 0), writeVals = Map2(1, 22, 0, 22),
          useAsync = cfg.useAsyncCommit, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = false, rgwRole = 0
        ));
      }
      // Txn 3: snapshot reader across (0, 1) (also triggers lock resolution!)
      new TxnClient((
        cfg = cfg, txnId = 3, tso = tso, osds = osds, driver = this,
        readKeys = Seq2(0, 1), writeKeys = default(seq[int]), writeVals = default(map[int, int]),
        useAsync = false, use1pc = false, prewriteSecFirst = false,
        allowCrashHere = false, rgwRole = 0
      ));

      if (cfg.allowFailover) {
        send osds[0], ePgFailover, 0;
        send osds[1], ePgFailover, 1;
      }
      if (cfg.allowGc) {
        send osds[0], eGcTick, 1;
        send osds[1], eGcTick, 1;
      }
      goto WaitPhase1;
    }
  }

  state WaitSeedRgw {
    on eClientDone do (tid: int) {
      remaining = 2;
      if (cfg.workload == WL_RGW_IAM_GROUP) {
        // Race AddUserToGroup [txn 1] vs DeleteGroup [txn 2] (#75001 class!)
        new TxnClient((
          cfg = cfg, txnId = 1, tso = tso, osds = osds, driver = this,
          readKeys = Seq1(0), writeKeys = Seq2(0, 1), writeVals = Map2(0, 2, 1, 1),
          useAsync = cfg.useAsyncCommit, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = cfg.allowCrash, rgwRole = 1
        ));
        new TxnClient((
          cfg = cfg, txnId = 2, tso = tso, osds = osds, driver = this,
          readKeys = Seq1(0), writeKeys = Seq1(0), writeVals = Map1(0, 0),
          useAsync = false, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = false, rgwRole = 2
        ));
      } else if (cfg.workload == WL_RGW_OLH_SUSPENDED) {
        // Race DeleteObject(null) [txn 1 -> (0, 0)] vs suspended PutObject(null v2) [txn 2 -> (2, 2)] (Bug #7 class!)
        new TxnClient((
          cfg = cfg, txnId = 1, tso = tso, osds = osds, driver = this,
          readKeys = default(seq[int]), writeKeys = Seq2(0, 1), writeVals = Map2(0, 0, 1, 0),
          useAsync = cfg.useAsyncCommit, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = cfg.allowCrash, rgwRole = 0
        ));
        new TxnClient((
          cfg = cfg, txnId = 2, tso = tso, osds = osds, driver = this,
          readKeys = default(seq[int]), writeKeys = Seq2(0, 1), writeVals = Map2(0, 2, 1, 2),
          useAsync = cfg.useAsyncCommit, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = false, rgwRole = 0
        ));
      }
      goto WaitPhase1;
    }
  }

  state WaitPhase1 {
    on eClientDone do (tid: int) {
      remaining = remaining - 1;
      if (remaining == 0) {
        // Phase 2: post-settlement linearizability / recovery reader across ALL objects!
        // Ensures any crashed transaction's locks are resolved and ExternalConsistency is checked!
        remaining = 1;
        new TxnClient((
          cfg = cfg, txnId = 99, tso = tso, osds = osds, driver = this,
          readKeys = Seq2(0, 1), writeKeys = default(seq[int]), writeVals = default(map[int, int]),
          useAsync = false, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = false, rgwRole = 0
        ));
        goto WaitFinalRead;
      }
    }
  }

  state WaitFinalRead {
    on eClientDone do (tid: int) {
      var i: int;
      i = 0;
      while (i < cfg.nObjs) {
        send osds[i], eVerifyFinal;
        i = i + 1;
      }
      goto Done;
    }
  }

  state Done {}
}

// Targeted scenario for TiKV Overlapped Rollback (T2 commits at commitTs == T1.startTs,
// then T1's expired primary lock rolls back at T1.startTs!)
machine OverlappedRollbackDriver {
  var cfg: tCfg;
  var tso: machine;
  var osds: map[int, machine];
  var t1Start: int;
  var t2Start: int;

  start state Run {
    entry (c: tCfg) {
      cfg = c;
      tso = new Tso();
      osds[0] = new OsdShard((cfg = cfg, objId = 0, tso = tso));
      osds[1] = new OsdShard((cfg = cfg, objId = 1, tso = tso));
      // 1. T2 allocates startTs=1, prewrites obj 0
      send tso, eAllocTs, (replyTo = this, tag = 1);
    }

    on eAllocTsResp do (r: (ts: int, tag: int)) {
      if (r.tag == 1) {
        t2Start = r.ts; // 1
        // Prewrite T2 on obj 0 (primary=0)
        send osds[0], ePrewriteReq, (
          replyTo = this, txnId = 2, obj = 0, primary = 0, startTs = t2Start,
          val = 77, minCommitTs = t2Start + 1, useAsync = false,
          secondaries = default(seq[int]), is1pc = false
        );
      } else if (r.tag == 2) {
        // T1 allocates startTs=2 (which ALSO becomes T2's commitTs=2 via AsyncCommit/1PC or concurrent TSO!)
        t1Start = r.ts; // 2
        // Commit T2 on obj 0 at commitTs = t1Start (2)! (Happens in TiKV when T2's AsyncCommit min_commit_ts == T1.start_ts, or TSO commit_ts == T1.start_ts before T1 prewrites!)
        send osds[0], eCommitReq, (replyTo = this, txnId = 2, obj = 0, startTs = t2Start, commitTs = t1Start);
      }
    }

    on ePrewriteResp do (resp: (status: tStatus, obj: int, minCommitTs: int, commitTs: int, lock: tLock, fellBack2pc: bool, curInterval: int)) {
      if (resp.obj == 0) {
        send tso, eAllocTs, (replyTo = this, tag = 2);
      } else {
        // Now T1's secondary lock on obj 1 is encountered by a resolver -> CheckTxnStatus on T1's primary (obj 0) at lockTs = t1Start (2)!
        // Obj 0 ALREADY has T2's committed Write at commitTs == 2!
        send osds[0], eCheckTxnStatusReq, (replyTo = this, primary = 0, lockTs = t1Start, callerTs = t1Start + 5, fallback2pc = false);
      }
    }

    on eCommitResp do (resp: (status: tStatus, obj: int)) {
      announce mTxnCommitIntent, (txnId = 2, startTs = t2Start, commitTs = t1Start, wkeys = Seq1(0), vals = Map1(0, 77));
      // T1 had prewritten secondary obj 1 before stalling; primary obj 0 was never prewritten
      send osds[1], ePrewriteReq, (
        replyTo = this, txnId = 1, obj = 1, primary = 0, startTs = t1Start,
        val = 88, minCommitTs = t1Start + 1, useAsync = false,
        secondaries = Seq1(1), is1pc = false
      );
    }

    on eCheckTxnStatusResp do (resp: (status: tStatus, commitTs: int, minCommitTs: int, secondaries: seq[int])) {
      // Now read obj 0 at startTs = 10 -> MUST still observe T2's committed value 77!
      send osds[0], eGetReq, (replyTo = this, txnId = 99, obj = 0, startTs = 10);
    }

    on eGetResp do (resp: (status: tStatus, obj: int, val: int, commitTs: int, lock: tLock)) {
      goto Done;
    }
  }

  state Done {}
}

// Targeted scenario for Ceph PG Primary Failover & Async Commit max_ts Linearizability!
// 1. Reader R1 reads obj 1 at startTs=5 (raising obj 1's maxTs=5 in memory)
// 2. Optionally PG primary failover happens on obj 1 (ePgFailover -> resets volatile maxTs=0 unless synced!)
// 3. Writer W1 starts at startTs=1 (earlier!) and Async-Commits on (obj 0, obj 1):
//    If obj 1 lost maxTs=5 (or R1 never updated maxTs), W1 computes commitTs = 2 <= R1.startTs = 5!
//    W1 retroactively commits BEFORE R1's already-completed read -> violates SnapshotIsolation!
machine AsyncMaxTsDriver {
  var cfg: tCfg;
  var tso: machine;
  var osds: map[int, machine];
  var wStart: int;
  var rStart: int;
  var wMinCts: int;
  var wFellBack: bool;

  start state Step1 {
    entry (c: tCfg) {
      cfg = c;
      tso = new Tso();
      osds[0] = new OsdShard((cfg = cfg, objId = 0, tso = tso));
      osds[1] = new OsdShard((cfg = cfg, objId = 1, tso = tso));
      wFellBack = false;
      // W1 allocates early startTs=1, pauses before prewriting
      send tso, eAllocTs, (replyTo = this, tag = 1);
    }

    on eAllocTsResp do (r: (ts: int, tag: int)) {
      if (r.tag == 1) {
        wStart = r.ts; // 1
        // R1 allocates later startTs=2 (or 3) and reads obj 1 BEFORE W1 prewrites!
        send tso, eAllocTs, (replyTo = this, tag = 2);
      } else if (r.tag == 2) {
        rStart = r.ts; // 2
        // Allocate one more ts so rStart > wStart + 1 (rStart = 3)
        send tso, eAllocTs, (replyTo = this, tag = 3);
      } else if (r.tag == 3) {
        rStart = r.ts; // 3
        send osds[1], eGetReq, (replyTo = this, txnId = 10, obj = 1, startTs = rStart);
      } else if (r.tag == 4) {
        // 2PC fallback allocated fresh commitTs from TSO!
        wMinCts = r.ts;
        announce mTxnCommitIntent, (txnId = 1, startTs = wStart, commitTs = wMinCts, wkeys = Seq2(0, 1), vals = Map2(0, 42, 1, 42));
        assert wMinCts > rStart,
          format("AsyncCommit Linearizability/SI violation: W1(startTs={0}) chose commitTs={1} <= already-completed R1.startTs={2} (retroactive write in reader snapshot)!",
                 wStart, wMinCts, rStart);
        goto Done;
      }
    }

    on eGetResp do (resp: (status: tStatus, obj: int, val: int, commitTs: int, lock: tLock)) {
      if (cfg.allowFailover) {
        send osds[1], ePgFailover, 1;
      }
      // Now W1 (startTs=1) performs Async Commit prewrite on obj 0 and obj 1!
      wMinCts = wStart + 1;
      send osds[0], ePrewriteReq, (
        replyTo = this, txnId = 1, obj = 0, primary = 0, startTs = wStart,
        val = 42, minCommitTs = wMinCts, useAsync = true,
        secondaries = Seq1(1), is1pc = false
      );
    }

    on ePrewriteResp do (resp: (status: tStatus, obj: int, minCommitTs: int, commitTs: int, lock: tLock, fellBack2pc: bool, curInterval: int)) {
      if (resp.fellBack2pc) {
        wFellBack = true;
      }
      if (resp.minCommitTs > wMinCts) {
        wMinCts = resp.minCommitTs;
      }
      if (resp.obj == 0) {
        send osds[1], ePrewriteReq, (
          replyTo = this, txnId = 1, obj = 1, primary = 0, startTs = wStart,
          val = 42, minCommitTs = wMinCts, useAsync = !wFellBack,
          secondaries = Seq1(1), is1pc = false
        );
      } else {
        if (wFellBack) {
          // Safely fell back to 2PC: fetch fresh commitTs from TSO!
          send tso, eAllocTs, (replyTo = this, tag = 4);
          return;
        }
        announce mTxnCommitIntent, (txnId = 1, startTs = wStart, commitTs = wMinCts, wkeys = Seq2(0, 1), vals = Map2(0, 42, 1, 42));
        assert wMinCts > rStart,
          format("AsyncCommit Linearizability/SI violation: W1(startTs={0}) chose commitTs={1} <= already-completed R1.startTs={2} (retroactive write in reader snapshot)!",
                 wStart, wMinCts, rStart);
        goto Done;
      }
    }
  }

  state Done {}
}

// CEGAR-refined Directed MaxTs Driver modeling M1 (OSD restart + stale reader R_lo),
// M2 (A->B->A primary failover retaining stale RAM on osd.A), and M4 (-ENOENT read + 2PC create + 1PC)!
// mode: 1 = M1 restart + stale reader, 2 = M2 A->B->A stale RAM, 4 = M4 -ENOENT read bypass
machine DirectedMaxTsDriver {
  var cfg: tCfg;
  var mode: int;
  var tso: machine;
  var osds: map[int, machine];
  var rLo: int;
  var wStart: int;
  var rHi: int;
  var step: int;

  start state Run {
    entry (init: (cfg: tCfg, mode: int)) {
      cfg = init.cfg;
      mode = init.mode;
      tso = new Tso();
      osds[0] = new OsdShard((cfg = cfg, objId = 0, tso = tso));
      step = 0;
      // Allocate rLo=1, wStart=2, rHi=4
      send tso, eAllocTs, (replyTo = this, tag = 1);
    }

    on eAllocTsResp do (r: (ts: int, tag: int)) {
      if (r.tag == 1) {
        rLo = r.ts; // 1
        send tso, eAllocTs, (replyTo = this, tag = 2);
      } else if (r.tag == 2) {
        wStart = r.ts; // 2
        send tso, eAllocTs, (replyTo = this, tag = 3);
      } else if (r.tag == 3) {
        send tso, eAllocTs, (replyTo = this, tag = 4);
      } else if (r.tag == 4) {
        rHi = r.ts; // 4
        if (mode == 2) {
          // M2: Sync osd.A at rLo (1), then move A->B, let R_hi read on osd.B, then move B->A!
          send osds[0], eClientSyncMaxTsReq, (replyTo = this, obj = 0, expectedInterval = 1, freshTs = rLo);
        } else {
          // M1 / M4: R_hi reads obj 0 at rHi (4)!
          step = 1;
          send osds[0], eGetReq, (replyTo = this, txnId = 10, obj = 0, startTs = rHi);
        }
      } else if (r.tag == 5) {
        // 2PC fallback allocated fresh commitTs > rHi!
        assert r.ts > rHi,
          format("DirectedMaxTs(mode={0}) SI violation: commitTs={1} <= rHi={2}!", mode, r.ts, rHi);
        goto Done;
      }
    }

    on eClientSyncMaxTsResp do (resp: (status: tStatus, obj: int, interval: int)) {
      // M2: leave osd.A -> osd.B, then R_hi reads on osd.B!
      send osds[0], ePgAbaLeave, 0;
      step = 1;
      send osds[0], eGetReq, (replyTo = this, txnId = 10, obj = 0, startTs = rHi);
    }

    on eGetResp do (resp: (status: tStatus, obj: int, val: int, commitTs: int, lock: tLock)) {
      if (step == 1) {
        step = 2;
        if (mode == 1) {
          // M1: Real OSD restart wipes RAM maxTs=0, then stale reader R_lo (1) poisons maxTs=1!
          send osds[0], ePgFailover, 0;
          send osds[0], eGetReq, (replyTo = this, txnId = 11, obj = 0, startTs = rLo);
        } else if (mode == 2) {
          // M2: Primary returns B -> A (restoring osd.A's stale RAM maxTs=1, syncedInterval=1 while curInterval=3!)
          send osds[0], ePgAbaReturn, 0;
          send osds[0], ePrewriteReq, (
            replyTo = this, txnId = 20, obj = 0, primary = 0, startTs = wStart,
            val = 99, minCommitTs = wStart + 1, useAsync = true,
            secondaries = default(seq[int]), is1pc = true
          );
        } else if (mode == 4) {
          // M4: After R_hi saw -ENOENT on obj 0, earlier 2PC creates obj 0 & commits at rLo (1),
          // bumping maxTs=1, then W (wStart=2) attempts 1PC!
          send osds[0], ePrewriteReq, (
            replyTo = this, txnId = 15, obj = 0, primary = 0, startTs = rLo,
            val = 55, minCommitTs = rLo + 1, useAsync = false,
            secondaries = default(seq[int]), is1pc = false
          );
        }
      } else if (step == 2 && mode == 1) {
        // M1: Now stale reader R_lo finished poisoning maxTs=1 -> Writer W (wStart=2) tries 1PC!
        step = 3;
        send osds[0], ePrewriteReq, (
          replyTo = this, txnId = 20, obj = 0, primary = 0, startTs = wStart,
          val = 99, minCommitTs = wStart + 1, useAsync = true,
          secondaries = default(seq[int]), is1pc = true
        );
      }
    }

    on eCommitResp do (resp: (status: tStatus, obj: int)) {
      // M4: sibling 2PC created obj 0 and bumped maxTs=rLo -> now W (wStart=2) attempts 1PC!
      step = 3;
      send osds[0], ePrewriteReq, (
        replyTo = this, txnId = 20, obj = 0, primary = 0, startTs = wStart,
        val = 99, minCommitTs = wStart + 1, useAsync = true,
        secondaries = default(seq[int]), is1pc = true
      );
    }

    on ePrewriteResp do (resp: (status: tStatus, obj: int, minCommitTs: int, commitTs: int, lock: tLock, fellBack2pc: bool, curInterval: int)) {
      if (mode == 4 && step == 2) {
        // Commit the sibling 2PC creation at commitTs = rLo (actually rLo+1? No, use wStart-1 == rLo so < wStart!)
        send osds[0], eCommitReq, (replyTo = this, txnId = 15, obj = 0, startTs = rLo, commitTs = rLo);
        return;
      }
      if (resp.fellBack2pc) {
        // Safely fell back to 2PC -> allocate linearizable commitTs from TSO!
        send tso, eAllocTs, (replyTo = this, tag = 5);
        return;
      }
      // 1PC committed directly at resp.commitTs! Must be strictly > rHi!
      assert resp.commitTs > rHi,
        format("DirectedMaxTs(mode={0}) SI violation: 1PC committed at commitTs={1} <= already-completed R_hi={2}!",
               mode, resp.commitTs, rHi);
      goto Done;
    }
  }

  state Done {}
}

// CEGAR-refined Partial Async Commit Fallback Driver (M5 & M5-Atomicity):
// Primary (obj 0) is synced and prewrites with useAsync=true.
// Secondary (obj 1) had a PG failover after R_hi read it, so obj 1 falls back to 2PC (!useAsync)!
// Races W (either crashing or continuing to 2PC commit!) against a concurrent Recovery Reader R!
machine PartialFallbackDriver {
  var cfg: tCfg;
  var tso: machine;
  var osds: map[int, machine];
  var remaining: int;

  start state Setup {
    entry (c: tCfg) {
      cfg = c;
      tso = new Tso();
      osds[0] = new OsdShard((cfg = cfg, objId = 0, tso = tso));
      osds[1] = new OsdShard((cfg = cfg, objId = 1, tso = tso));
      // Fail over obj 1 so obj 0 stays synced (interval 1) while obj 1 is UNSYNCED (interval 2)!
      send osds[1], ePgFailover, 1;
      remaining = 2;
      // Txn 1 (Writer): tries Async Commit on (0, 1) -> primary 0 succeeds useAsync=true, secondary 1 falls back to 2PC!
      // Optionally crashes before Phase 2 OR races 2PC primary commit against Reader 2!
      new TxnClient((
        cfg = cfg, txnId = 1, tso = tso, osds = osds, driver = this,
        readKeys = default(seq[int]), writeKeys = Seq2(0, 1), writeVals = Map2(0, 42, 1, 42),
        useAsync = true, use1pc = false, prewriteSecFirst = false,
        allowCrashHere = cfg.allowCrash, rgwRole = 0
      ));
      // Txn 2 (Reader/Resolver): reads (0, 1) concurrently and resolves locks!
      new TxnClient((
        cfg = cfg, txnId = 2, tso = tso, osds = osds, driver = this,
        readKeys = Seq2(0, 1), writeKeys = default(seq[int]), writeVals = default(map[int, int]),
        useAsync = false, use1pc = false, prewriteSecFirst = false,
        allowCrashHere = false, rgwRole = 0
      ));
      goto WaitPhase1;
    }
  }

  state WaitPhase1 {
    on eClientDone do (tid: int) {
      remaining = remaining - 1;
      if (remaining == 0) {
        remaining = 1;
        new TxnClient((
          cfg = cfg, txnId = 99, tso = tso, osds = osds, driver = this,
          readKeys = Seq2(0, 1), writeKeys = default(seq[int]), writeVals = default(map[int, int]),
          useAsync = false, use1pc = false, prewriteSecFirst = false,
          allowCrashHere = false, rgwRole = 0
        ));
        goto WaitFinal;
      }
    }
  }

  state WaitFinal {
    on eClientDone do (tid: int) {
      send osds[0], eVerifyFinal;
      send osds[1], eVerifyFinal;
      goto Done;
    }
  }

  state Done {}
}

// ---------------- Test Driver Machines ----------------
machine T_Perc2pcClean {
  start state Init { entry { new PercDriver(BaseCfg()); } }
}
machine T_Perc2pcCrashResolve {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.allowCrash = true; new PercDriver(c); } }
}
machine T_PercAsyncCommitClean {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; new PercDriver(c); } }
}
machine T_PercAsyncCommitCrash {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.allowCrash = true; new PercDriver(c); } }
}
machine T_PercAsyncCommitFailover {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.allowFailover = true; new AsyncMaxTsDriver(c); } }
}
machine T_Perc1pcClean {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.use1pc = true; new PercDriver(c); } }
}
machine T_PercOverlappedRollbackFix {
  start state Init { entry { new OverlappedRollbackDriver(BaseCfg()); } }
}
machine T_PercRgwCreateRoleCrash {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.workload = WL_RGW_CREATE_ROLE; c.allowCrash = true; new PercDriver(c); } }
}
machine T_PercRgwGroupDeleteRace {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.workload = WL_RGW_IAM_GROUP; c.allowCrash = true; new PercDriver(c); } }
}
machine T_PercRgwOlhSuspendedRace {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.workload = WL_RGW_OLH_SUSPENDED; c.allowCrash = true; new PercDriver(c); } }
}

// Buggy protocol variations (demonstrating each classic TiKV / Percolator / Ceph invariant violation!)
machine T_PercBugNoRollbackTombstone {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.bugNoRollbackTombstone = true; new PercDriver(c); } }
}
machine T_PercBugOverlappedRollback {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.bugNoOverlappedRollback = true; new OverlappedRollbackDriver(c); } }
}
machine T_PercBugReadNoMaxTs {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.bugReadNoUpdateMaxTs = true; new AsyncMaxTsDriver(c); } }
}
machine T_PercBugFailoverResetsMaxTs {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.allowFailover = true; c.bugFailoverResetsMaxTs = true; new AsyncMaxTsDriver(c); } }
}
machine T_PercBugGcTrimsRollback {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.allowGc = true; c.bugGcTrimsActiveRollback = true; new PercDriver(c); } }
}
machine T_PercBugAsyncSkipSecCheck {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.allowCrash = true; c.bugAsyncCommitSkipSecCheck = true; new PercDriver(c); } }
}
machine T_PercBugAsyncNoMaxCommitTs {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.bugAsyncNoMaxCommitTsBound = true; new PercDriver(c); } }
}

// CEGAR-refined M1-M5 live bug reproductions & verified fixes
machine T_PercBugRestartStaleReader {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.bugNaiveZeroMaxTsGuard = true; new DirectedMaxTsDriver((cfg = c, mode = 1)); } }
}
machine T_PercBugAbaFailoverStaleRam {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.bugNaiveZeroMaxTsGuard = true; new DirectedMaxTsDriver((cfg = c, mode = 2)); } }
}
machine T_PercBugEnoentReadBypass {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.startObjectsNonExistent = true; c.preSyncObjects = false; c.bugNaiveZeroMaxTsGuard = true; new DirectedMaxTsDriver((cfg = c, mode = 4)); } }
}
machine T_PercBugPartialAsyncFallback {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.allowCrash = true; c.bugCheckSecIgnoresNonAsync = true; new PartialFallbackDriver(c); } }
}
machine T_PercBugBadFallbackRollback {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.allowCrash = false; c.bugCheckSecRollsBackNonAsync = true; new PartialFallbackDriver(c); } }
}
machine T_PercFixedRestartStaleReader {
  start state Init { entry { var c: tCfg; c = BaseCfg(); new DirectedMaxTsDriver((cfg = c, mode = 1)); } }
}
machine T_PercFixedAbaFailoverStaleRam {
  start state Init { entry { var c: tCfg; c = BaseCfg(); new DirectedMaxTsDriver((cfg = c, mode = 2)); } }
}
machine T_PercFixedEnoentReadBypass {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.startObjectsNonExistent = true; c.preSyncObjects = false; new DirectedMaxTsDriver((cfg = c, mode = 4)); } }
}
machine T_PercFixedPartialAsyncFallback {
  start state Init { entry { var c: tCfg; c = BaseCfg(); c.useAsyncCommit = true; c.allowCrash = true; new PartialFallbackDriver(c); } }
}

// ============================================================================
// Unscripted Nondeterministic P Chaos Drivers (choose(...))
// ============================================================================
event ePercChaosTick;

// Concurrent failover / A->B->A peering flap / TSO bump / interval-1 sync injector
machine PercFailoverInjector {
  var osds: map[int, machine];
  var tso: machine;
  var nObjs: int;
  var stepsLeft: int;
  var inAba: map[int, bool];
  var pendingSyncObj: int;

  start state Active {
    entry (p: (osds: map[int, machine], tso: machine, nObjs: int, rounds: int)) {
      var i: int;
      osds = p.osds;
      tso = p.tso;
      nObjs = p.nObjs;
      stepsLeft = p.rounds;
      inAba = default(map[int, bool]);
      i = 0;
      while (i < nObjs) {
        inAba[i] = false;
        i = i + 1;
      }
      pendingSyncObj = -1;
      send this, ePercChaosTick;
    }

    on ePercChaosTick do {
      var act: int;
      var oid: int;
      if (stepsLeft <= 0) {
        goto Done;
      }
      stepsLeft = stepsLeft - 1;
      act = choose(5);
      oid = choose(nObjs);
      if (act == 0) {
        // Real OSD restart / PG primary failover (wipes volatile maxTs & syncedInterval, bumps curInterval)
        inAba[oid] = false;
        send osds[oid], ePgFailover, oid;
        send this, ePercChaosTick;
      } else if (act == 1) {
        // A -> B -> A peering flap: leave osd.A saving stale RAM, or return to osd.A restoring stale RAM!
        if (!inAba[oid]) {
          inAba[oid] = true;
          send osds[oid], ePgAbaLeave, oid;
        } else {
          inAba[oid] = false;
          send osds[oid], ePgAbaReturn, oid;
        }
        send this, ePercChaosTick;
      } else if (act == 2) {
        // Explicit interval-1 sync_max_ts with freshly allocated TSO timestamp (tests epoch mismatch if >1,
        // or sets up osd.A's syncedInterval=1 RAM before a subsequent A->B->A flap!)
        pendingSyncObj = oid;
        send tso, eAllocTs, (replyTo = this, tag = 101);
      } else if (act == 3) {
        // TSO clock bump (creates startTs gaps so stale readers race newer writers!)
        send tso, eAllocTs, (replyTo = this, tag = 102);
      } else {
        // Yield a scheduling step without injecting a fault
        send this, ePercChaosTick;
      }
    }

    on eAllocTsResp do (r: (ts: int, tag: int)) {
      var delta: int;
      if (r.tag == 101) {
        send osds[pendingSyncObj], eClientSyncMaxTsReq, (
          replyTo = this,
          obj = pendingSyncObj,
          expectedInterval = 1,
          freshTs = r.ts
        );
      } else if (r.tag == 102) {
        delta = 1 + choose(4);
        send tso, eTsoAdvanceTo, (replyTo = this, minTs = r.ts + delta);
      }
    }

    on eClientSyncMaxTsResp do (resp: (status: tStatus, obj: int, interval: int)) {
      send this, ePercChaosTick;
    }

    on eTsoAdvanceToResp do {
      send this, ePercChaosTick;
    }
  }

  state Done {
    ignore ePercChaosTick, eAllocTsResp, eClientSyncMaxTsResp, eTsoAdvanceToResp;
  }
}

// Unscripted multi-wave chaos driver mixing 1PC / Async Commit / 2PC, overlapping
// 1..3-key read/write sets, -ENOENT objects, client crashes, lock resolution,
// MVCC GC, staggered causal chains, TSO bumps, and optional concurrent PG failovers.
machine PercChaosDriver {
  var cfg: tCfg;
  var enableFailover: bool;
  var wavesLeft: int;
  var tso: machine;
  var osds: map[int, machine];
  var remaining: int;
  var nextTxnId: int;
  var staggerLeft: int;
  var safeGcPoint: int;

  fun RandPerm3(): seq[int] {
    var p: int;
    var s: seq[int];
    p = choose(6);
    if (p == 0) {
      s += (0, 0); s += (1, 1); s += (2, 2);
    } else if (p == 1) {
      s += (0, 0); s += (1, 2); s += (2, 1);
    } else if (p == 2) {
      s += (0, 1); s += (1, 0); s += (2, 2);
    } else if (p == 3) {
      s += (0, 1); s += (1, 2); s += (2, 0);
    } else if (p == 4) {
      s += (0, 2); s += (1, 0); s += (2, 1);
    } else {
      s += (0, 2); s += (1, 1); s += (2, 0);
    }
    return s;
  }

  fun TakePrefix(src: seq[int], n: int): seq[int] {
    var out: seq[int];
    var i: int;
    i = 0;
    while (i < n && i < sizeof(src)) {
      out += (sizeof(out), src[i]);
      i = i + 1;
    }
    return out;
  }

  fun BuildVals(tid: int, wkeys: seq[int]): map[int, int] {
    var m: map[int, int];
    var i: int;
    var k: int;
    i = 0;
    while (i < sizeof(wkeys)) {
      k = wkeys[i];
      m[k] = tid * 10 + k + 1;
      i = i + 1;
    }
    return m;
  }

  fun SpawnRandomTxn() {
    var kind: int;
    var rPerm: seq[int];
    var wPerm: seq[int];
    var rKeys: seq[int];
    var wKeys: seq[int];
    var wVals: map[int, int];
    var uAsync: bool;
    var u1pc: bool;
    var secFirst: bool;
    var canCrash: bool;
    var nR: int;
    var nW: int;

    nextTxnId = nextTxnId + 1;
    rPerm = RandPerm3();
    wPerm = RandPerm3();
    rKeys = default(seq[int]);
    wKeys = default(seq[int]);
    uAsync = false;
    u1pc = false;
    secFirst = false;
    canCrash = false;

    kind = choose(6);
    if (kind == 0) {
      // Point / multi-key snapshot reader (exercises -ENOENT, stale readers, lock resolution)
      nR = 1 + choose(3);
      rKeys = TakePrefix(rPerm, nR);
    } else if (kind == 1) {
      // 1PC single-key write (with optional point read; may fall back to 2PC if unsynced!)
      if ($) {
        rKeys = TakePrefix(rPerm, 1);
      }
      wKeys = TakePrefix(wPerm, 1);
      u1pc = true;
      canCrash = $;
    } else if (kind == 2) {
      // 2PC multi-key write (1..3 keys, optional prewrite-secondary-first & crashes)
      nR = choose(3);
      nW = 1 + choose(3);
      rKeys = TakePrefix(rPerm, nR);
      wKeys = TakePrefix(wPerm, nW);
      secFirst = $;
      canCrash = $;
    } else if (kind == 3) {
      // Async Commit multi-key write (2..3 keys; triggers partial 2PC fallback on unsynced secondaries!)
      nR = choose(3);
      nW = 2 + choose(2);
      rKeys = TakePrefix(rPerm, nR);
      wKeys = TakePrefix(wPerm, nW);
      uAsync = true;
      secFirst = $;
      canCrash = $;
    } else if (kind == 4) {
      // Read-Modify-Write across overlapping keys (2PC or Async Commit)
      nR = 1 + choose(2);
      nW = 2 + choose(2);
      rKeys = TakePrefix(rPerm, nR);
      wKeys = TakePrefix(wPerm, nW);
      uAsync = $;
      secFirst = $;
      canCrash = $;
    } else {
      // Mixed Async/1PC contention writer (1..2 keys)
      nW = 1 + choose(2);
      wKeys = TakePrefix(wPerm, nW);
      uAsync = $;
      u1pc = $;
      secFirst = $;
      canCrash = $;
    }

    wVals = BuildVals(nextTxnId, wKeys);
    remaining = remaining + 1;
    new TxnClient((
      cfg = cfg,
      txnId = nextTxnId,
      tso = tso,
      osds = osds,
      driver = this,
      readKeys = rKeys,
      writeKeys = wKeys,
      writeVals = wVals,
      useAsync = uAsync,
      use1pc = u1pc,
      prewriteSecFirst = secFirst,
      allowCrashHere = canCrash,
      rgwRole = 0
    ));
  }

  fun LaunchWave() {
    var nTxns: int;
    var i: int;
    var gcObj: int;

    remaining = 0;
    staggerLeft = choose(2); // 0..1 staggered causal follow-up txn when a wave txn completes
    nTxns = 2 + choose(2);   // 2..3 concurrent txns per wave
    i = 0;
    while (i < nTxns) {
      SpawnRandomTxn();
      i = i + 1;
    }
    // Optional concurrent safe GC tick at previously established safePoint
    if ($) {
      gcObj = choose(cfg.nObjs);
      send osds[gcObj], eGcTick, safeGcPoint;
    }
    // Optional concurrent failover / A->B->A / TSO-bump injector
    if (enableFailover) {
      new PercFailoverInjector((
        osds = osds,
        tso = tso,
        nObjs = cfg.nObjs,
        rounds = 2 + choose(3)
      ));
    }
  }

  start state Setup {
    entry (p: (cfg: tCfg, enableFailover: bool, waves: int)) {
      var i: int;
      cfg = p.cfg;
      enableFailover = p.enableFailover;
      wavesLeft = p.waves;
      nextTxnId = 0;
      safeGcPoint = 1;
      announce mWorkloadKind, cfg.workload;
      tso = new Tso();
      i = 0;
      while (i < cfg.nObjs) {
        osds[i] = new OsdShard((cfg = cfg, objId = i, tso = tso));
        i = i + 1;
      }
      wavesLeft = wavesLeft - 1;
      LaunchWave();
      goto WaitWave;
    }
  }

  state WaitWave {
    on eClientDone do (tid: int) {
      remaining = remaining - 1;
      if (staggerLeft > 0 && $) {
        // Spawn a follow-up txn strictly AFTER tid finished (exercises ExternalConsistency + overlap!)
        staggerLeft = staggerLeft - 1;
        SpawnRandomTxn();
      }
      if (remaining == 0) {
        // Advance TSO past any crashed Async Commit lock's minCommitTs, then sweep & resolve all locks
        send tso, eAllocTs, (replyTo = this, tag = 201);
        goto PrepSettle;
      }
    }
  }

  state PrepSettle {
    on eAllocTsResp do (r: (ts: int, tag: int)) {
      var i: int;
      if (r.tag == 201) {
        send tso, eTsoAdvanceTo, (replyTo = this, minTs = r.ts + 16);
      } else if (r.tag == 202) {
        // All Wave locks are resolved and zero txns are active -> safe 3-phase MVCC GC!
        safeGcPoint = r.ts;
        i = 0;
        while (i < cfg.nObjs) {
          send osds[i], eGcTick, safeGcPoint;
          i = i + 1;
        }
        wavesLeft = wavesLeft - 1;
        LaunchWave();
        goto WaitWave;
      }
    }

    on eTsoAdvanceToResp do {
      var allKeys: seq[int];
      var i: int;
      allKeys = default(seq[int]);
      i = 0;
      while (i < cfg.nObjs) {
        allKeys += (sizeof(allKeys), i);
        i = i + 1;
      }
      nextTxnId = nextTxnId + 1;
      remaining = 1;
      new TxnClient((
        cfg = cfg,
        txnId = nextTxnId,
        tso = tso,
        osds = osds,
        driver = this,
        readKeys = allKeys,
        writeKeys = default(seq[int]),
        writeVals = default(map[int, int]),
        useAsync = false,
        use1pc = false,
        prewriteSecFirst = false,
        allowCrashHere = false,
        rgwRole = 0
      ));
      goto WaitSettle;
    }
  }

  state WaitSettle {
    on eClientDone do (tid: int) {
      var i: int;
      if (wavesLeft > 0) {
        // Optional inter-wave MVCC GC before launching next wave
        if ($) {
          send tso, eAllocTs, (replyTo = this, tag = 202);
          goto PrepSettle;
        }
        wavesLeft = wavesLeft - 1;
        LaunchWave();
        goto WaitWave;
      }
      i = 0;
      while (i < cfg.nObjs) {
        send osds[i], eVerifyFinal;
        i = i + 1;
      }
      goto Done;
    }
  }

  state Done {}
}

machine T_PercChaosMultiTxn {
  start state Init {
    entry {
      var c: tCfg;
      c = BaseCfg();
      c.nObjs = 3;
      c.useAsyncCommit = true;
      c.use1pc = true;
      c.allowCrash = true;
      c.allowGc = true;
      c.startObjectsNonExistent = $;
      c.preSyncObjects = $;
      new PercChaosDriver((cfg = c, enableFailover = false, waves = 2));
    }
  }
}

machine T_PercChaosFailover {
  start state Init {
    entry {
      var c: tCfg;
      c = BaseCfg();
      c.nObjs = 3;
      c.useAsyncCommit = true;
      c.use1pc = true;
      c.allowCrash = true;
      c.allowFailover = true;
      c.allowGc = true;
      c.startObjectsNonExistent = $;
      c.preSyncObjects = $;
      new PercChaosDriver((cfg = c, enableFailover = true, waves = 2));
    }
  }
}
