// Test cases for Crimson SeaStore RBM + CBJ powerloss & concurrency model
// Every test name is strictly non-prefix of every other test name.

module System = { BlockDevice, SeaStoreRbm, Driver, SeqFiber, FiberDriver, RbmChaosDriver };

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
