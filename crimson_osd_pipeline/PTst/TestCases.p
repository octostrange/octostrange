// Test cases for Crimson OSD pipeline, OBC locking, replication, and recovery model
// Every test name is strictly non-prefix of every other test name.

module System = { CrimsonCluster, OsdDriver, OsdChaosDriver };

test tcOsdEmptyRepopCloneMain [main=TestOsdEmptyRepopCloneMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdEmptyRepopCloneMain });
test tcOsdEmptyRepopCloneFix [main=TestOsdEmptyRepopCloneFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdEmptyRepopCloneFix });

test tcOsdReplicaReadMain [main=TestOsdReplicaReadMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdReplicaReadMain });
test tcOsdReplicaReadFix [main=TestOsdReplicaReadFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdReplicaReadFix });

test tcOsdCloneLockMain [main=TestOsdCloneLockMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdCloneLockMain });
test tcOsdCloneLockFix [main=TestOsdCloneLockFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdCloneLockFix });

test tcOsdCommittedToMain [main=TestOsdCommittedToMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdCommittedToMain });
test tcOsdCommittedToFix [main=TestOsdCommittedToFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdCommittedToFix });

test tcOsdReqCommittedMain [main=TestOsdReqCommittedMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdReqCommittedMain });
test tcOsdReqCommittedFix [main=TestOsdReqCommittedFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdReqCommittedFix });

test tcOsdOmapRecovMain [main=TestOsdOmapRecovMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdOmapRecovMain });
test tcOsdOmapRecovFix [main=TestOsdOmapRecovFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdOmapRecovFix });

test tcOsdOmapEmptyKeyMain [main=TestOsdOmapEmptyKeyMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdOmapEmptyKeyMain });
test tcOsdOmapEmptyKeyFix [main=TestOsdOmapEmptyKeyFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdOmapEmptyKeyFix });

test tcOsdRequeueAppendMain [main=TestOsdRequeueAppendMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdRequeueAppendMain });
test tcOsdRequeueAppendFix [main=TestOsdRequeueAppendFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdRequeueAppendFix });

test tcOsdRequeueOutdataMain [main=TestOsdRequeueOutdataMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdRequeueOutdataMain });
test tcOsdRequeueOutdataFix [main=TestOsdRequeueOutdataFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdRequeueOutdataFix });

test tcOsdUnloadedLockMain [main=TestOsdUnloadedLockMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdUnloadedLockMain });
test tcOsdUnloadedLockFix [main=TestOsdUnloadedLockFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdUnloadedLockFix });

test tcOsdPushLockMain [main=TestOsdPushLockMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdPushLockMain });
test tcOsdPushLockFix [main=TestOsdPushLockFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdPushLockFix });

test tcOsdRecovDelObcMain [main=TestOsdRecovDelObcMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdRecovDelObcMain });
test tcOsdRecovDelObcFix [main=TestOsdRecovDelObcFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdRecovDelObcFix });

test tcOsdRecovLeakMain [main=TestOsdRecovLeakMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdRecovLeakMain });
test tcOsdRecovLeakFix [main=TestOsdRecovLeakFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdRecovLeakFix });

test tcOsdStaleLogMissMain [main=TestOsdStaleLogMissMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdStaleLogMissMain });
test tcOsdStaleLogMissFix [main=TestOsdStaleLogMissFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdStaleLogMissFix });

test tcOsdStalePctMain [main=TestOsdStalePctMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdStalePctMain });
test tcOsdStalePctFix [main=TestOsdStalePctFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdStalePctFix });

test tcOsdPrematureLcodMain [main=TestOsdPrematureLcodMain]:
  assert CrimsonOsdSafety in (union System, { TestOsdPrematureLcodMain });
test tcOsdPrematureLcodFix [main=TestOsdPrematureLcodFix]:
  assert CrimsonOsdSafety in (union System, { TestOsdPrematureLcodFix });

test tcOsdAllFixedStress [main=TestOsdAllFixedStress]:
  assert CrimsonOsdSafety in (union System, { TestOsdAllFixedStress });

// Historical replay counterexamples (#72342, #70501)
test tcOsdT_72342_Post [main=TestOsdT_72342_Post]:
  assert CrimsonOsdSafety in (union System, { TestOsdT_72342_Post });
test tcOsdT_72342_Fix [main=TestOsdT_72342_Fix]:
  assert CrimsonOsdSafety in (union System, { TestOsdT_72342_Fix });

test tcOsdT_70501_Post [main=TestOsdT_70501_Post]:
  assert CrimsonOsdSafety in (union System, { TestOsdT_70501_Post });
test tcOsdT_70501_Fix [main=TestOsdT_70501_Fix]:
  assert CrimsonOsdSafety in (union System, { TestOsdT_70501_Fix });

// Unscripted choose(...) chaos suites (AllFixed)
test tcOsdChaosClientRecovery [main=TestOsdChaosClientRecovery]:
  assert CrimsonOsdSafety in (union System, { TestOsdChaosClientRecovery });
test tcOsdChaosPeeringBackfill [main=TestOsdChaosPeeringBackfill]:
  assert CrimsonOsdSafety in (union System, { TestOsdChaosPeeringBackfill });
