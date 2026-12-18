// @ceph-anchor src/osd/PeeringState.cc:PeeringState::activate
// @ceph-anchor src/rgw/driver/rados/role.cc:write
/*
 * Multi-RADOS Object Transactions via Percolator (TiKV-inspired cls_percolator
 * design + invariants drawn from PingCAP's published TLA+ models:
 * Percolator.tla, ConcurrentPercolator.tla, OptimizedCommitTS.tla).
 *
 * Models:
 *   - Per-RADOS-object atomic cls_percolator state: Lock, WriteLog, DataMap
 *   - Mon/Mgr Timestamp Oracle (TSO) allocating monotonic start_ts / commit_ts
 *   - Classic 2PC Percolator with Lock TTL expiry, CheckTxnStatus, ResolveLock
 *   - TiKV Async Commit (min_commit_ts, OSD Concurrency Manager max_ts,
 *     secondary-lock recovery on crash)
 *   - TiKV 1PC fast path (single-object atomic commit without lock)
 *   - Ceph-specific PG primary failover (PeeringState::activate) resetting
 *     in-memory OSD max_ts unless refreshed from TSO
 *   - GC SafePoint trimming old Write/Rollback records
 *   - RGW multi-object workloads (CreateRole across role_names + roles;
 *     AddUserToGroup vs DeleteGroup; OLH + null head updates)
 */

enum tWriteKind {
  WK_NONE,
  WK_PUT,
  WK_DELETE,
  WK_ROLLBACK
}

enum tStatus {
  ST_OK,
  ST_LOCKED,
  ST_CONFLICT,
  ST_ROLLED_BACK,
  ST_COMMITTED,
  ST_ASYNC_CHECK,
  ST_NOT_FOUND,
  ST_NON_ASYNC_LOCK,
  ST_EPOCH_MISMATCH
}

enum tWorkload {
  WL_GENERIC,
  WL_RGW_CREATE_ROLE,
  WL_RGW_IAM_GROUP,
  WL_RGW_OLH_SUSPENDED
}

type tLock = (
  primary: int,
  startTs: int,
  minCommitTs: int,
  useAsync: bool,
  secondaries: seq[int],
  val: int
);

type tWriteRec = (
  kind: tWriteKind,
  startTs: int,
  commitTs: int,
  val: int,
  overlappedRollback: bool
);

type tCfg = (
  nObjs: int,
  useAsyncCommit: bool,
  use1pc: bool,
  allowCrash: bool,
  allowFailover: bool,
  allowGc: bool,
  workload: tWorkload,
  // Bug toggles (false = sound protocol; true = known Percolator / TiKV / Ceph bug)
  bugNoRollbackTombstone: bool,       // TTL rollback deletes lock without Rollback record
  bugNoOverlappedRollback: bool,      // Rollback overwrites committed Write at commit_ts == start_ts
  bugReadNoUpdateMaxTs: bool,         // Async Commit Get skips updating OSD max_ts
  bugFailoverResetsMaxTs: bool,       // Ceph PG primary failover leaves max_ts = 0 (no TSO sync)
  bugGcTrimsActiveRollback: bool,     // GC removes Rollback tombstone while delayed prewrite is in flight
  bugAsyncCommitSkipSecCheck: bool,   // Expired Async Commit primary rolled back without checking secondaries
  bugAsyncNoMaxCommitTsBound: bool,   // Async Commit / 1PC commits beyond TSO clock without 2PC fallback!
  // CEGAR-refined real Ceph OSD state-machine bugs (caught by directed live max_ts tests M1-M5!)
  bugNaiveZeroMaxTsGuard: bool,       // Only checks max_ts == 0 (bypassed by stale reader R_lo, 2PC commit, A->B->A, -ENOENT)
  bugCheckSecIgnoresNonAsync: bool,   // CheckSecondaryLocks returns ST_LOCKED even if secondary lock fell back (!useAsync)
  bugCheckSecRollsBackNonAsync: bool, // Naive M5 fix: CheckSecondaryLocks rolls back !useAsync secondary before checking primary (Atomicity bug!)
  startObjectsNonExistent: bool,      // Objects start absent in RADOS so Get returns -ENOENT without touching max_ts!
  preSyncObjects: bool                // Objects start synced in interval 1 (simulates steady-state before failover)
);

// TSO messages
event eAllocTs: (replyTo: machine, tag: int);
event eAllocTsResp: (ts: int, tag: int);
event eSyncMaxTs: machine;
event eSyncMaxTsResp: int;
event eTsoAdvanceTo: (replyTo: machine, minTs: int);
event eTsoAdvanceToResp;

// OSD cls_percolator RPCs (atomic per RADOS object)
event eGetReq: (replyTo: machine, txnId: int, obj: int, startTs: int);
event eGetResp: (status: tStatus, obj: int, val: int, commitTs: int, lock: tLock);

event ePrewriteReq: (
  replyTo: machine,
  txnId: int,
  obj: int,
  primary: int,
  startTs: int,
  val: int,
  minCommitTs: int,
  useAsync: bool,
  secondaries: seq[int],
  is1pc: bool
);
event ePrewriteResp: (status: tStatus, obj: int, minCommitTs: int, commitTs: int, lock: tLock, fellBack2pc: bool, curInterval: int);

event eClientSyncMaxTsReq: (replyTo: machine, obj: int, expectedInterval: int, freshTs: int);
event eClientSyncMaxTsResp: (status: tStatus, obj: int, interval: int);

event eCommitReq: (replyTo: machine, txnId: int, obj: int, startTs: int, commitTs: int);
event eCommitResp: (status: tStatus, obj: int);

event eRollbackReq: (replyTo: machine, txnId: int, obj: int, startTs: int);
event eRollbackResp: (status: tStatus, obj: int);

event eCheckTxnStatusReq: (replyTo: machine, primary: int, lockTs: int, callerTs: int, fallback2pc: bool);
event eCheckTxnStatusResp: (status: tStatus, commitTs: int, minCommitTs: int, secondaries: seq[int]);

event eCheckSecLockReq: (replyTo: machine, obj: int, lockTs: int);
event eCheckSecLockResp: (status: tStatus, obj: int, minCommitTs: int, commitTs: int);

event eResolveLockReq: (replyTo: machine, obj: int, lockTs: int, commitTs: int);
event eResolveLockResp: (status: tStatus, obj: int);

// Environment events
event ePgFailover: int;       // Ceph PG primary failover / restart on obj (wipes RAM maxTs, bumps interval)
event ePgAbaLeave: int;       // A -> B: saves osd.A's RAM (interval, maxTs) and moves primary to osd.B (interval+1)
event ePgAbaReturn: int;      // B -> A: moves primary back to osd.A (interval+1) restoring osd.A's stale RAM!
event eGcTick: int;           // GC safe_point advance
event eClientDone: int;
event eVerifyFinal;

// Monitor observation events (TLA+ safety invariants)
event mTxnInvoke: int;
event mTxnStart: (txnId: int, startTs: int);
event mTxnPlan: (txnId: int, startTs: int, primary: int, useAsync: bool, wkeys: seq[int], vals: map[int, int]);
event mPrewriteInstalled: (startTs: int, obj: int, minCommitTs: int, useAsync: bool);
event mTxnCommitIntent: (txnId: int, startTs: int, commitTs: int, wkeys: seq[int], vals: map[int, int]);
event mTxnAcked: (txnId: int, startTs: int, commitTs: int, wkeys: seq[int], vals: map[int, int]);
event mTxnRolledBack: (txnId: int, startTs: int, obj: int);
event mWriteApplied: (obj: int, startTs: int, commitTs: int, val: int, isPrimary: bool);
event mWriteOverwritten: (obj: int, commitTs: int, oldStartTs: int, newKind: tWriteKind);
event mReadResult: (txnId: int, startTs: int, obj: int, val: int, commitTs: int);
event mFinalState: (obj: int, val: int, hasVal: bool, hasLock: bool);
event mWorkloadKind: tWorkload;
