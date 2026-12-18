/*
 * Formal Safety Monitors for Multi-RADOS Percolator (inspired by PingCAP's
 * published TLA+ models: Percolator.tla, ConcurrentPercolator.tla,
 * OptimizedCommitTS.tla, plus Ceph RGW multi-object consistency invariants).
 */

// 1. Snapshot Isolation & No Dirty / Phantom / Future Reads
//    (PingCAP Percolator.tla: SnapshotIsolation)
//    Linearization points:
//      - 2PC / 1PC: the exact atomic OSD commit of the primary key (mWriteApplied with isPrimary=true)
//      - TiKV Async Commit: the exact atomic OSD installation of the LAST prewrite lock in wkeys!
spec SnapshotIsolation observes mTxnPlan, mPrewriteInstalled, mWriteApplied, mTxnCommitIntent, mReadResult {
  // committed[obj][commitTs] = val
  var committed: map[int, map[int, int]];
  var plans: map[int, (wkeys: seq[int], vals: map[int, int], useAsync: bool)];
  var asyncPrewritten: map[int, set[int]];
  var asyncMaxMinTs: map[int, int];
  var recorded: set[int];

  fun RecordCommittedTxn(st: int, cts: int) {
    var i: int;
    var k: int;
    var om: map[int, int];
    var pl: (wkeys: seq[int], vals: map[int, int], useAsync: bool);
    if (st in recorded || !(st in plans)) {
      return;
    }
    recorded += (st);
    pl = plans[st];
    i = 0;
    while (i < sizeof(pl.wkeys)) {
      k = pl.wkeys[i];
      if (k in committed) {
        om = committed[k];
      } else {
        om = default(map[int, int]);
      }
      om[cts] = pl.vals[k];
      committed[k] = om;
      i = i + 1;
    }
  }

  start state Watch {
    on mTxnPlan do (p: (txnId: int, startTs: int, primary: int, useAsync: bool, wkeys: seq[int], vals: map[int, int])) {
      plans[p.startTs] = (wkeys = p.wkeys, vals = p.vals, useAsync = p.useAsync);
    }

    on mPrewriteInstalled do (pw: (startTs: int, obj: int, minCommitTs: int, useAsync: bool)) {
      var s: set[int];
      var mx: int;
      if (!pw.useAsync || !(pw.startTs in plans)) {
        return;
      }
      if (pw.startTs in asyncPrewritten) {
        s = asyncPrewritten[pw.startTs];
      }
      s += (pw.obj);
      asyncPrewritten[pw.startTs] = s;
      if (pw.startTs in asyncMaxMinTs) {
        mx = asyncMaxMinTs[pw.startTs];
      } else {
        mx = 0;
      }
      if (pw.minCommitTs > mx) {
        mx = pw.minCommitTs;
      }
      asyncMaxMinTs[pw.startTs] = mx;
      if (sizeof(s) == sizeof(plans[pw.startTs].wkeys)) {
        // Exact TiKV Async Commit linearization point: ALL keys now hold locks!
        RecordCommittedTxn(pw.startTs, mx);
      }
    }

    on mWriteApplied do (w: (obj: int, startTs: int, commitTs: int, val: int, isPrimary: bool)) {
      if (w.isPrimary) {
        RecordCommittedTxn(w.startTs, w.commitTs);
      }
    }

    on mTxnCommitIntent do (c: (txnId: int, startTs: int, commitTs: int, wkeys: seq[int], vals: map[int, int])) {
      var i: int;
      var k: int;
      var om: map[int, int];
      if (c.startTs in recorded) {
        return;
      }
      recorded += (c.startTs);
      i = 0;
      while (i < sizeof(c.wkeys)) {
        k = c.wkeys[i];
        if (k in committed) {
          om = committed[k];
        } else {
          om = default(map[int, int]);
        }
        om[c.commitTs] = c.vals[k];
        committed[k] = om;
        i = i + 1;
      }
    }

    on mReadResult do (r: (txnId: int, startTs: int, obj: int, val: int, commitTs: int)) {
      var bestTs: int;
      var bestVal: int;
      var ts: int;
      bestTs = 0;
      bestVal = 0;
      if (r.obj in committed) {
        foreach (ts in keys(committed[r.obj])) {
          if (ts <= r.startTs && ts > bestTs) {
            bestTs = ts;
            bestVal = committed[r.obj][ts];
          }
        }
      }
      assert r.commitTs <= r.startTs,
        format("SI violation: txn {0} at startTs={1} read future write commitTs={2} on obj={3}",
               r.txnId, r.startTs, r.commitTs, r.obj);
      assert r.commitTs == bestTs && r.val == bestVal,
        format("SI violation: txn {0} at startTs={1} on obj={2} read (ts={3}, val={4}), expected latest committed <= startTs (ts={5}, val={6})",
               r.txnId, r.startTs, r.obj, r.commitTs, r.val, bestTs, bestVal);
    }
  }
}

// 2. Multi-Object Atomicity & No Write After Rollback
//    (PingCAP Percolator.tla: Atomicity / NoSplitDecision)
spec Atomicity observes mTxnCommitIntent, mTxnRolledBack, mWriteApplied {
  var committedTs: map[int, int];   // startTs -> commitTs
  var rolledBack: set[int];         // startTs that had a rollback decision
  var appliedCommit: map[int, int]; // startTs -> commitTs applied to any obj

  start state Watch {
    on mTxnCommitIntent do (c: (txnId: int, startTs: int, commitTs: int, wkeys: seq[int], vals: map[int, int])) {
      assert !(c.startTs in rolledBack),
        format("Atomicity violation: txn startTs={0} committed at {1} AFTER already being rolled back!",
               c.startTs, c.commitTs);
      if (c.startTs in committedTs) {
        assert committedTs[c.startTs] == c.commitTs,
          format("Atomicity violation: txn startTs={0} committed at TWO different commitTs ({1} vs {2})!",
                 c.startTs, committedTs[c.startTs], c.commitTs);
      }
      committedTs[c.startTs] = c.commitTs;
    }

    on mTxnRolledBack do (rb: (txnId: int, startTs: int, obj: int)) {
      assert !(rb.startTs in committedTs),
        format("Atomicity violation: txn startTs={0} rolled back on obj={1} AFTER already committing at commitTs={2}!",
               rb.startTs, rb.obj, committedTs[rb.startTs]);
      assert !(rb.startTs in appliedCommit),
        format("Atomicity violation: txn startTs={0} rolled back on obj={1} AFTER a key already applied commitTs={2}!",
               rb.startTs, rb.obj, appliedCommit[rb.startTs]);
      rolledBack += (rb.startTs);
    }

    on mWriteApplied do (w: (obj: int, startTs: int, commitTs: int, val: int, isPrimary: bool)) {
      assert !(w.startTs in rolledBack),
        format("Atomicity violation: late commit applied on obj={0} for rolled-back txn startTs={1} (commitTs={2})!",
               w.obj, w.startTs, w.commitTs);
      if (w.startTs in appliedCommit) {
        assert appliedCommit[w.startTs] == w.commitTs,
          format("Atomicity violation: txn startTs={0} applied different commitTs across objects ({1} vs {2})!",
                 w.startTs, appliedCommit[w.startTs], w.commitTs);
      }
      appliedCommit[w.startTs] = w.commitTs;
    }
  }
}

// 3. First-Committer-Wins (Write-Write Conflict Freedom under SI)
spec WriteWriteConflictFreedom observes mTxnCommitIntent {
  // per-object history of committed intervals (startTs, commitTs)
  var history: map[int, seq[(startTs: int, commitTs: int)]];

  start state Watch {
    on mTxnCommitIntent do (c: (txnId: int, startTs: int, commitTs: int, wkeys: seq[int], vals: map[int, int])) {
      var i: int;
      var j: int;
      var k: int;
      var lst: seq[(startTs: int, commitTs: int)];
      var prev: (startTs: int, commitTs: int);
      i = 0;
      while (i < sizeof(c.wkeys)) {
        k = c.wkeys[i];
        if (k in history) {
          lst = history[k];
        } else {
          lst = default(seq[(startTs: int, commitTs: int)]);
        }
        j = 0;
        while (j < sizeof(lst)) {
          prev = lst[j];
          if (prev.startTs != c.startTs) {
            assert !(prev.startTs < c.commitTs && c.startTs < prev.commitTs),
              format("Write-Write conflict violation on obj={0}: overlapping committed txns [{1},{2}] and [{3},{4}]!",
                     k, prev.startTs, prev.commitTs, c.startTs, c.commitTs);
          }
          j = j + 1;
        }
        lst += (sizeof(lst), (startTs = c.startTs, commitTs = c.commitTs));
        history[k] = lst;
        i = i + 1;
      }
    }
  }
}

// 4. External Consistency / Linearizability
//    (PingCAP OptimizedCommitTS.tla / TiKV Async Commit Linearizability:
//     if T1 finishes/acknowledges BEFORE T2 is invoked, then T2.startTs >= T1.commitTs,
//     so T2 is strictly guaranteed to observe T1's committed writes under Snapshot Isolation!)
spec ExternalConsistency observes mTxnInvoke, mTxnStart, mTxnAcked {
  var maxAckedCommitTs: int;
  var maxAckedTxn: int;
  var requiredMinStart: map[int, int]; // txnId -> maxAckedCommitTs at the moment txnId was invoked
  var requiredPrevTxn: map[int, int];

  start state Watch {
    entry {
      maxAckedCommitTs = 0;
      maxAckedTxn = -1;
      requiredMinStart = default(map[int, int]);
      requiredPrevTxn = default(map[int, int]);
    }

    on mTxnInvoke do (tid: int) {
      requiredMinStart[tid] = maxAckedCommitTs;
      requiredPrevTxn[tid] = maxAckedTxn;
    }

    on mTxnAcked do (a: (txnId: int, startTs: int, commitTs: int, wkeys: seq[int], vals: map[int, int])) {
      if (a.commitTs > maxAckedCommitTs) {
        maxAckedCommitTs = a.commitTs;
        maxAckedTxn = a.txnId;
      }
    }

    on mTxnStart do (s: (txnId: int, startTs: int)) {
      if (s.txnId in requiredMinStart) {
        assert s.startTs >= requiredMinStart[s.txnId],
          format("ExternalConsistency violation: txn {0} invoked AFTER txn {1} acked, but startTs={2} < prior commitTs={3}!",
                 s.txnId, requiredPrevTxn[s.txnId], s.startTs, requiredMinStart[s.txnId]);
      }
    }
  }
}

// 5. No Lost Committed Write (TiKV Overlapped Rollback safety)
spec NoLostCommittedWrite observes mWriteOverwritten {
  start state Watch {
    on mWriteOverwritten do (w: (obj: int, commitTs: int, oldStartTs: int, newKind: tWriteKind)) {
      assert false,
        format("OverlappedRollback violation: obj={0} committed write at commitTs={1} (startTs={2}) was clobbered by {3}!",
               w.obj, w.commitTs, w.oldStartTs, w.newKind);
    }
  }
}

// 6. Ceph RGW Multi-Object Consistency Invariants over Percolator:
//    - WL_RGW_CREATE_ROLE: obj 0 = role_names, obj 1 = roles; after settlement/recovery,
//      either BOTH exist or NEITHER exists
//    - WL_RGW_IAM_GROUP: obj 0 = group_obj, obj 1 = user_obj; a deleted group never has a dangling member
//    - WL_RGW_OLH_SUSPENDED: obj 0 = OLH/index, obj 1 = RADOS null head; both always agree
spec RgwMultiObjSafety observes mWorkloadKind, mFinalState {
  var wl: tWorkload;
  var vals: map[int, int];
  var present: map[int, bool];

  start state Watch {
    entry {
      wl = WL_GENERIC;
    }

    on mWorkloadKind do (w: tWorkload) {
      wl = w;
    }

    on mFinalState do (f: (obj: int, val: int, hasVal: bool, hasLock: bool)) {
      assert !f.hasLock,
        format("RgwMultiObjSafety: unresolved lock left on obj={0} after recovery!", f.obj);
      vals[f.obj] = f.val;
      present[f.obj] = f.hasVal;
      if (0 in present && 1 in present) {
        if (wl == WL_RGW_CREATE_ROLE) {
          assert present[0] == present[1],
            format("Orphaned Role Name: role_names present={0} != roles present={1}!",
                   present[0], present[1]);
        }
        if (wl == WL_RGW_IAM_GROUP) {
          // obj 0 = group_obj (0=deleted, 1=empty live group, 2=group with member),
          // obj 1 = user_obj (0=not member, 1=member of group).
          // A deleted group MUST NEVER have a dangling member!
          if (!present[0] || vals[0] == 0) {
            assert !present[1] || vals[1] == 0,
              format("IAM Group Race (#75001): group deleted (obj0={0}) yet user still member (obj1={1})!",
                     vals[0], vals[1]);
          }
        }
        if (wl == WL_RGW_OLH_SUSPENDED) {
          // obj 0 = OLH / bucket index pointer (0=deleted, 1=old null, 2=fresh null),
          // obj 1 = RADOS null head payload (0=deleted, 1=old null, 2=fresh null).
          // OLH/index and head payload MUST ALWAYS agree (eliminates live Bug #6a & Bug #7!).
          assert vals[0] == vals[1],
            format("OLH/Head Divergence (Bug #7): OLH/index points to {0} while RADOS head has {1}!",
                   vals[0], vals[1]);
        }
      }
    }
  }
}
