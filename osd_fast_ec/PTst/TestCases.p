// Test case declarations for Classic OSD Fast EC & PrimaryLogPG model.
// Every test name is strictly non-prefix of every other test name.

module System = {
  PrimaryOsd,
  ShardReplica,
  AsyncWorker,
  ScriptDriver,
  EcChaosPeeringDriver,
  EcChaosMclockRollbackDriver
};

// 1. #84325: eval_repop waiting_for_ondisk out-of-order assert
test tcEvalRepopOrderMain [main=TestEvalRepopOrderMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEvalRepopOrderMain });
test tcEvalRepopOrderFix [main=TestEvalRepopOrderFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEvalRepopOrderFix });

// 2. #84324: EC log-only writes invisible to dup detection
test tcLogOnlyDupDetectMain [main=TestLogOnlyDupDetectMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestLogOnlyDupDetectMain });
test tcLogOnlyDupDetectFix [main=TestLogOnlyDupDetectFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestLogOnlyDupDetectFix });

// 3. #83363: pwlc rollback range leaves shard uncovered
test tcPwlcRollbackGapMain [main=TestPwlcRollbackGapMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestPwlcRollbackGapMain });
test tcPwlcRollbackGapFix [main=TestPwlcRollbackGapFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestPwlcRollbackGapFix });

// 4. #83357: EC replica BALANCE_READS asserts ceph_assert(m) in PrimaryLogPG.h:425
test tcEcReplicaBalanceReadMain [main=TestEcReplicaBalanceReadMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcReplicaBalanceReadMain });
test tcEcReplicaBalanceReadFix [main=TestEcReplicaBalanceReadFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcReplicaBalanceReadFix });

// 5. #82691: EC peer missing set dropped in GetMissing after auth-log peer rewinds divergent entries
test tcGetMissingDropMain [main=TestGetMissingDropMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestGetMissingDropMain });
test tcGetMissingDropFix [main=TestGetMissingDropFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestGetMissingDropFix });

// 6. #81183 & #59995: FastEC peering resets acting shard to empty without backfilling
test tcFastEcEmptyActingMain [main=TestFastEcEmptyActingMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestFastEcEmptyActingMain });
test tcFastEcEmptyActingFix [main=TestFastEcEmptyActingFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestFastEcEmptyActingFix });

// 7. #83645: mClock replica applies backfill_remove after later repop
test tcMclockBackfillRemoveMain [main=TestMclockBackfillRemoveMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestMclockBackfillRemoveMain });
test tcMclockBackfillRemoveFix [main=TestMclockBackfillRemoveFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestMclockBackfillRemoveFix });

// 8. #80806: snap rollback deferred on degraded clone breaks per-object op ordering
test tcDegradedCloneRollbackMain [main=TestDegradedCloneRollbackMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestDegradedCloneRollbackMain });
test tcDegradedCloneRollbackFix [main=TestDegradedCloneRollbackFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestDegradedCloneRollbackFix });

// 9. NEW BUG #1: ReplicaActive::react(MTrim) passes unclamped trim.trim_to -> PGLog.cc:64 crash
test tcEcReplicaMtrimCrashMain [main=TestEcReplicaMtrimCrashMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcReplicaMtrimCrashMain });
test tcEcReplicaMtrimCrashFix [main=TestEcReplicaMtrimCrashFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcReplicaMtrimCrashFix });

// 10. NEW BUG #2: ECBackend::handle_sub_read UPPER_BOUND("") silently drops empty OMAP key
test tcEcOmapEmptyKeyDropMain [main=TestEcOmapEmptyKeyDropMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcOmapEmptyKeyDropMain });
test tcEcOmapEmptyKeyDropFix [main=TestEcOmapEmptyKeyDropFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcOmapEmptyKeyDropFix });

// 11. NEW BUG #3: execute_ctx pending_async_reads before -EAGAIN crashes compound [READ, ROLLBACK]
test tcEcCompoundReadRollbackMain [main=TestEcCompoundReadRollbackMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcCompoundReadRollbackMain });
test tcEcCompoundReadRollbackFix [main=TestEcCompoundReadRollbackFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcCompoundReadRollbackFix });

// 12. NEW BUG #4: repop_all_committed calls complete_write out of order -> pg_committed_to violation
test tcOutOfOrderPctMain [main=TestOutOfOrderPctMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestOutOfOrderPctMain });
test tcOutOfOrderPctFix [main=TestOutOfOrderPctFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestOutOfOrderPctFix });

// 13. NEW BUG #5: on_failed_pull erases objects_blocked_on_degraded_snap while rollback waits
test tcFailedPullUnblockSnapMain [main=TestFailedPullUnblockSnapMain]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestFailedPullUnblockSnapMain });
test tcFailedPullUnblockSnapFix [main=TestFailedPullUnblockSnapFix]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestFailedPullUnblockSnapFix });

// 14. Combined AllFixed stress scenario
test tcEcAllFixedCombinedStress [main=TestEcAllFixedCombinedStress]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcAllFixedCombinedStress });

// 15-16. Unscripted choose(...) P chaos suites (AllFixed)
test tcEcChaosPartialWritePeering [main=TestEcChaosPartialWritePeering]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcChaosPartialWritePeering });
test tcEcChaosMclockBackfillRollback [main=TestEcChaosMclockBackfillRollback]:
  assert EcDataDurableAndConsistent, WaitingForOndiskInOrder, PwlcInvariant, BackfillTargetValid, NoStaleBackfillRemove, PerObjectOrderPreserved, NoOsdAssertCrash
  in (union System, { TestEcChaosMclockBackfillRollback });
