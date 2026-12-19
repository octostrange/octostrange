// Test cases for Crimson SeaStore RBM + CBJ powerloss & concurrency model
// Every test name is strictly non-prefix of every other test name.

module System = { BlockDevice, SeaStoreRbm, Driver, SeqFiber, FiberDriver, RbmChaosDriver, RbmShutdownCloneChaosDriver };
module CacheSystem = { CacheLifecycle, CacheOpActor, CacheDriver, CacheSeqFiber, CacheFiberDriver, CacheChaosDriver };

test tcRbmHdrOrderMain [main=TestRbmHdrOrderMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmHdrOrderMain });
test tcRbmHdrOrderFix [main=TestRbmHdrOrderFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmHdrOrderFix });

test tcRbmHdrTearMain [main=TestRbmHdrTearMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmHdrTearMain });
test tcRbmHdrTearFix [main=TestRbmHdrTearFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmHdrTearFix });

test tcRbmMutateStaleTailMain [main=TestRbmMutateStaleTailMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmMutateStaleTailMain });
test tcRbmMutateStaleTailFix [main=TestRbmMutateStaleTailFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmMutateStaleTailFix });

test tcRbmFlushNoopMain [main=TestRbmFlushNoopMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmFlushNoopMain });
test tcRbmFlushNoopFix [main=TestRbmFlushNoopFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmFlushNoopFix });

test tcRbmAllocTailWrapMain [main=TestRbmAllocTailWrapMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmAllocTailWrapMain });
test tcRbmAllocTailWrapFix [main=TestRbmAllocTailWrapFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmAllocTailWrapFix });

test tcRbmVwcReorderMain [main=TestRbmVwcReorderMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmVwcReorderMain });
test tcRbmVwcReorderFix [main=TestRbmVwcReorderFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmVwcReorderFix });

test tcRbmInplaceDelRaceMain [main=TestRbmInplaceDelRaceMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmInplaceDelRaceMain });
test tcRbmInplaceDelRaceFix [main=TestRbmInplaceDelRaceFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmInplaceDelRaceFix });

test tcRbmInplaceMutRaceMain [main=TestRbmInplaceMutRaceMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmInplaceMutRaceMain });
test tcRbmInplaceMutRaceFix [main=TestRbmInplaceMutRaceFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmInplaceMutRaceFix });

test tcRbmInplaceTearMain [main=TestRbmInplaceTearMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmInplaceTearMain });
test tcRbmInplaceTearFix [main=TestRbmInplaceTearFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmInplaceTearFix });

test tcRbmAllFixedStress [main=TestRbmAllFixedStress]:
  assert SeastoreRbmSafety in (union System, { TestRbmAllFixedStress });

// Historical #75598: make_transaction_manager drops secondary SEGMENTED sms -> RBMCleaner OOS abort
test tcRbmT_75598_Post [main=TestRbmT_75598_Post]:
  assert SeastoreRbmSafety in (union System, { TestRbmT_75598_Post });
test tcRbmT_75598_Fix [main=TestRbmT_75598_Fix]:
  assert SeastoreRbmSafety in (union System, { TestRbmT_75598_Fix });

// Discovered via chaos: pipelined post-roll (seg, off>0) rejected on replay when tail==(seg, off>0)
test tcRbmPostRollTailMain [main=TestRbmPostRollTailMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmPostRollTailMain });
test tcRbmPostRollTailFix [main=TestRbmPostRollTailFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmPostRollTailFix });

// Unscripted choose(...) Chaos Tests (AllFixed)
test tcRbmChaosPowerloss [main=TestRbmChaosPowerloss]:
  assert SeastoreRbmSafety in (union System, { TestRbmChaosPowerloss });
test tcRbmChaosInplaceDelta [main=TestRbmChaosInplaceDelta]:
  assert SeastoreRbmSafety in (union System, { TestRbmChaosInplaceDelta });
test tcRbmChaosShutdownClone [main=TestRbmChaosShutdownClone]:
  assert SeastoreRbmSafety in (union System, { TestRbmChaosShutdownClone });

// #83624: SIGTERM umount -> RecordSubmitter::close() ceph_assert(state == IDLE) (+ RBM-BUG-4 flush no-op)
test tcRbmUmountIdleMain [main=TestRbmUmountIdleMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmUmountIdleMain });
test tcRbmUmountIdleFix [main=TestRbmUmountIdleFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmUmountIdleFix });
test tcRbmFlushUmountMain [main=TestRbmFlushUmountMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmFlushUmountMain });
test tcRbmFlushUmountFix [main=TestRbmFlushUmountFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmFlushUmountFix });

// NEW Bug #1a & #1b (from #71268 replacement audit): ObjectDataHandler::get_edge_handle_policy() omits OP_CLONERANGE -> silent zero corruption!
test tcRbmCloneDeltaZeroMain [main=TestRbmCloneDeltaZeroMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmCloneDeltaZeroMain });
test tcRbmCloneDeltaZeroFix [main=TestRbmCloneDeltaZeroFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmCloneDeltaZeroFix });
test tcRbmClonePendZeroMain [main=TestRbmClonePendZeroMain]:
  assert SeastoreRbmSafety in (union System, { TestRbmClonePendZeroMain });
test tcRbmClonePendZeroFix [main=TestRbmClonePendZeroFix]:
  assert SeastoreRbmSafety in (union System, { TestRbmClonePendZeroFix });

// Cache / LinkedTree / laddr_index / ExtentCommitter lifecycle tests (#84577, #84539, #82533, NEW Bugs #2/#3/#4)
test tcCacheOmapInvalidMain [main=TestCacheOmapInvalidMain]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheOmapInvalidMain });
test tcCacheOmapInvalidFix [main=TestCacheOmapInvalidFix]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheOmapInvalidFix });
test tcCacheOmapUafMain [main=TestCacheOmapUafMain]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheOmapUafMain });
test tcCacheOmapUafFix [main=TestCacheOmapUafFix]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheOmapUafFix });
test tcCacheLaddrReplayMain [main=TestCacheLaddrReplayMain]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheLaddrReplayMain });
test tcCacheLaddrReplayFix [main=TestCacheLaddrReplayFix]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheLaddrReplayFix });
test tcCacheLaddrRelocMain [main=TestCacheLaddrRelocMain]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheLaddrRelocMain });
test tcCacheLaddrRelocFix [main=TestCacheLaddrRelocFix]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheLaddrRelocFix });
test tcCacheLogExistMutMain [main=TestCacheLogExistMutMain]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheLogExistMutMain });
test tcCacheLogExistMutFix [main=TestCacheLogExistMutFix]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheLogExistMutFix });
test tcCachePromoteCleanMain [main=TestCachePromoteCleanMain]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCachePromoteCleanMain });
test tcCachePromoteCleanFix [main=TestCachePromoteCleanFix]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCachePromoteCleanFix });
test tcCacheDemoteCleanMain [main=TestCacheDemoteCleanMain]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheDemoteCleanMain });
test tcCacheDemoteCleanFix [main=TestCacheDemoteCleanFix]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheDemoteCleanFix });
test tcCacheChaosLifecycle [main=TestCacheChaosLifecycle]:
  assert SeastoreCacheSafety in (union CacheSystem, { TestCacheChaosLifecycle });
