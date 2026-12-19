// Test cases for CephFS Multi-Rank MDS (MDCache / Locker / Migrator / Server / up:rejoin)
// Every test name is strictly non-prefix of every other test name.

module System = {
  MdsCluster,
  MdsOpWorker,
  MdsBusWorker,
  MdsDriver,
  MdsChaosExportLockDriver,
  MdsChaosRenameRejoinDriver
};

test tcMdsExportCapIdZeroMain [main=TestMdsExportCapIdZeroMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsExportCapIdZeroMain });
test tcMdsExportCapIdZeroFix [main=TestMdsExportCapIdZeroFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsExportCapIdZeroFix });

test tcMdsImportAbortSnapEvalMain [main=TestMdsImportAbortSnapEvalMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsImportAbortSnapEvalMain });
test tcMdsImportAbortSnapEvalFix [main=TestMdsImportAbortSnapEvalFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsImportAbortSnapEvalFix });

test tcMdsFragFinishPinRefMain [main=TestMdsFragFinishPinRefMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsFragFinishPinRefMain });
test tcMdsFragFinishPinRefFix [main=TestMdsFragFinishPinRefFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsFragFinishPinRefFix });

test tcMdsFragRollbackProjVerMain [main=TestMdsFragRollbackProjVerMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsFragRollbackProjVerMain });
test tcMdsFragRollbackProjVerFix [main=TestMdsFragRollbackProjVerFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsFragRollbackProjVerFix });

test tcMdsSubtreeMapReplayMain [main=TestMdsSubtreeMapReplayMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsSubtreeMapReplayMain });
test tcMdsSubtreeMapReplayFix [main=TestMdsSubtreeMapReplayFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsSubtreeMapReplayFix });

test tcMdsFileLockRejoiningMain [main=TestMdsFileLockRejoiningMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsFileLockRejoiningMain });
test tcMdsFileLockRejoiningFix [main=TestMdsFileLockRejoiningFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsFileLockRejoiningFix });

test tcMdsLockCacheMigrateMain [main=TestMdsLockCacheMigrateMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsLockCacheMigrateMain });
test tcMdsLockCacheMigrateFix [main=TestMdsLockCacheMigrateFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsLockCacheMigrateFix });

test tcMdsGetSessionInstMain [main=TestMdsGetSessionInstMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsGetSessionInstMain });
test tcMdsGetSessionInstFix [main=TestMdsGetSessionInstFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsGetSessionInstFix });

test tcMdsRenameRollbackRefMain [main=TestMdsRenameRollbackRefMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRenameRollbackRefMain });
test tcMdsRenameRollbackRefFix [main=TestMdsRenameRollbackRefFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRenameRollbackRefFix });

test tcMdsUnlinkStrayFirstMain [main=TestMdsUnlinkStrayFirstMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsUnlinkStrayFirstMain });
test tcMdsUnlinkStrayFirstFix [main=TestMdsUnlinkStrayFirstFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsUnlinkStrayFirstFix });

test tcMdsRejoinFetchCompleteMain [main=TestMdsRejoinFetchCompleteMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRejoinFetchCompleteMain });
test tcMdsRejoinFetchCompleteFix [main=TestMdsRejoinFetchCompleteFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRejoinFetchCompleteFix });

test tcMdsRejoinWeakOrderPreFix [main=TestMdsRejoinWeakOrderPreFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRejoinWeakOrderPreFix });
test tcMdsRejoinWeakOrderMain [main=TestMdsRejoinWeakOrderMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRejoinWeakOrderMain });

test tcMdsOpenInoLoopMain [main=TestMdsOpenInoLoopMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsOpenInoLoopMain });
test tcMdsOpenInoLoopFix [main=TestMdsOpenInoLoopFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsOpenInoLoopFix });

test tcMdsDiscoverSelfMain [main=TestMdsDiscoverSelfMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsDiscoverSelfMain });
test tcMdsDiscoverSelfFix [main=TestMdsDiscoverSelfFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsDiscoverSelfFix });

test tcMdsRejoinAuthUndefMain [main=TestMdsRejoinAuthUndefMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRejoinAuthUndefMain });
test tcMdsRejoinAuthUndefFix [main=TestMdsRejoinAuthUndefFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRejoinAuthUndefFix });

test tcMdsImportLogStartAbortMain [main=TestMdsImportLogStartAbortMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsImportLogStartAbortMain });
test tcMdsImportLogStartAbortFix [main=TestMdsImportLogStartAbortFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsImportLogStartAbortFix });

test tcMdsConcForceOpenSessMain [main=TestMdsConcForceOpenSessMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsConcForceOpenSessMain });
test tcMdsConcForceOpenSessFix [main=TestMdsConcForceOpenSessFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsConcForceOpenSessFix });

test tcMdsStaleExportCancelMain [main=TestMdsStaleExportCancelMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsStaleExportCancelMain });
test tcMdsStaleExportCancelFix [main=TestMdsStaleExportCancelFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsStaleExportCancelFix });

test tcMdsRejoinWeakNullInodeMain [main=TestMdsRejoinWeakNullInodeMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRejoinWeakNullInodeMain });
test tcMdsRejoinWeakNullInodeFix [main=TestMdsRejoinWeakNullInodeFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsRejoinWeakNullInodeFix });

test tcMdsExportCapsRaceMain [main=TestMdsExportCapsRaceMain]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsExportCapsRaceMain });
test tcMdsExportCapsRaceFix [main=TestMdsExportCapsRaceFix]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsExportCapsRaceFix });

test tcMdsAllFixedStress [main=TestMdsAllFixedStress]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsAllFixedStress });

test tcMdsChaosExportLockFailover [main=TestMdsChaosExportLockFailover]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsChaosExportLockFailover });

test tcMdsChaosRenameRejoin [main=TestMdsChaosRenameRejoin]:
  assert NoSplitBrainAuth, ClientCapsValid, DirfragVersionMatches, RefCountsBalanced, StrayFirstValid, LockStateValid, NoMdsAssertCrash in (union System, { TestMdsChaosRenameRejoin });
