module PercSystem = { Tso, OsdShard, TxnClient, PercDriver, OverlappedRollbackDriver, AsyncMaxTsDriver, DirectedMaxTsDriver, PartialFallbackDriver, PercFailoverInjector, PercChaosDriver };

// Sound protocol baselines (all 6 TLA+ & Ceph RGW invariants hold!)
test tcPerc2pcClean [main=T_Perc2pcClean]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_Perc2pcClean });

test tcPerc2pcCrashResolve [main=T_Perc2pcCrashResolve]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_Perc2pcCrashResolve });

test tcPercAsyncCommitClean [main=T_PercAsyncCommitClean]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercAsyncCommitClean });

test tcPercAsyncCommitCrash [main=T_PercAsyncCommitCrash]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercAsyncCommitCrash });

test tcPercAsyncCommitFailover [main=T_PercAsyncCommitFailover]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercAsyncCommitFailover });

test tcPerc1pcClean [main=T_Perc1pcClean]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_Perc1pcClean });

test tcPercOverlappedRollbackFix [main=T_PercOverlappedRollbackFix]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercOverlappedRollbackFix });

test tcPercRgwCreateRoleCrash [main=T_PercRgwCreateRoleCrash]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite, RgwMultiObjSafety
  in (union PercSystem, { T_PercRgwCreateRoleCrash });

test tcPercRgwGroupDeleteRace [main=T_PercRgwGroupDeleteRace]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite, RgwMultiObjSafety
  in (union PercSystem, { T_PercRgwGroupDeleteRace });

test tcPercRgwOlhSuspendedRace [main=T_PercRgwOlhSuspendedRace]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite, RgwMultiObjSafety
  in (union PercSystem, { T_PercRgwOlhSuspendedRace });

// Buggy variations (verifying monitors catch every classic Percolator / TiKV / Ceph failover defect!)
test tcPercBugNoRollbackTombstone [main=T_PercBugNoRollbackTombstone]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugNoRollbackTombstone });

test tcPercBugOverlappedRollback [main=T_PercBugOverlappedRollback]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugOverlappedRollback });

test tcPercBugReadNoMaxTs [main=T_PercBugReadNoMaxTs]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugReadNoMaxTs });

test tcPercBugFailoverResetsMaxTs [main=T_PercBugFailoverResetsMaxTs]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugFailoverResetsMaxTs });

test tcPercBugGcTrimsRollback [main=T_PercBugGcTrimsRollback]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugGcTrimsRollback });

test tcPercBugAsyncSkipSecCheck [main=T_PercBugAsyncSkipSecCheck]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugAsyncSkipSecCheck });

test tcPercBugAsyncNoMaxCommitTs [main=T_PercBugAsyncNoMaxCommitTs]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugAsyncNoMaxCommitTs });

// CEGAR-refined real Ceph OSD max_ts & partial Async Commit fallback tests (M1-M5 + Atomicity!)
test tcPercBugRestartStaleReader [main=T_PercBugRestartStaleReader]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugRestartStaleReader });

test tcPercBugAbaFailoverStaleRam [main=T_PercBugAbaFailoverStaleRam]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugAbaFailoverStaleRam });

test tcPercBugEnoentReadBypass [main=T_PercBugEnoentReadBypass]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugEnoentReadBypass });

test tcPercBugPartialAsyncFallback [main=T_PercBugPartialAsyncFallback]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugPartialAsyncFallback });

test tcPercBugBadFallbackRollback [main=T_PercBugBadFallbackRollback]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercBugBadFallbackRollback });

test tcPercFixedRestartStaleReader [main=T_PercFixedRestartStaleReader]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercFixedRestartStaleReader });

test tcPercFixedAbaFailoverStaleRam [main=T_PercFixedAbaFailoverStaleRam]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercFixedAbaFailoverStaleRam });

test tcPercFixedEnoentReadBypass [main=T_PercFixedEnoentReadBypass]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercFixedEnoentReadBypass });

test tcPercFixedPartialAsyncFallback [main=T_PercFixedPartialAsyncFallback]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercFixedPartialAsyncFallback });

// Unscripted nondeterministic chaos suites (AllFixed sound configuration)
test tcPercChaosMultiTxn [main=T_PercChaosMultiTxn]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercChaosMultiTxn });

test tcPercChaosFailover [main=T_PercChaosFailover]:
  assert SnapshotIsolation, Atomicity, WriteWriteConflictFreedom, ExternalConsistency, NoLostCommittedWrite
  in (union PercSystem, { T_PercChaosFailover });
