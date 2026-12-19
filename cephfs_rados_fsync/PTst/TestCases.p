// Test cases for CephFS "RADOS fsync" (PR #70356)
// Every test name is non-prefix of every other test name.

module System = { RadosOsds, Mds, Client, DirectWriteWorker, Driver, MdsAsyncCommitter, RfChaosDriver };

test tcRfOffByOnePr70356 [main=TestRfOffByOnePr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfOffByOnePr70356 });
test tcRfOffByOneFix [main=TestRfOffByOneFix]:
  assert RadosFsyncInvariants in (union System, { TestRfOffByOneFix });

test tcRfOcMergePr70356 [main=TestRfOcMergePr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfOcMergePr70356 });
test tcRfOcMergeFix [main=TestRfOcMergeFix]:
  assert RadosFsyncInvariants in (union System, { TestRfOcMergeFix });

test tcRfOcSplitPr70356 [main=TestRfOcSplitPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfOcSplitPr70356 });
test tcRfOcSplitFix [main=TestRfOcSplitFix]:
  assert RadosFsyncInvariants in (union System, { TestRfOcSplitFix });

test tcRfOooWritePr70356 [main=TestRfOooWritePr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfOooWritePr70356 });
test tcRfOooWriteFix [main=TestRfOooWriteFix]:
  assert RadosFsyncInvariants in (union System, { TestRfOooWriteFix });

test tcRfLockerCattrPr70356 [main=TestRfLockerCattrPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfLockerCattrPr70356 });
test tcRfLockerCattrFix [main=TestRfLockerCattrFix]:
  assert RadosFsyncInvariants in (union System, { TestRfLockerCattrFix });

test tcRfAuthFlushPr70356 [main=TestRfAuthFlushPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfAuthFlushPr70356 });
test tcRfAuthFlushFix [main=TestRfAuthFlushFix]:
  assert RadosFsyncInvariants in (union System, { TestRfAuthFlushFix });

test tcRfCleanFlushPr70356 [main=TestRfCleanFlushPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfCleanFlushPr70356 });
test tcRfCleanFlushFix [main=TestRfCleanFlushFix]:
  assert RadosFsyncInvariants in (union System, { TestRfCleanFlushFix });

test tcRfConfCrashPr70356 [main=TestRfConfCrashPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfConfCrashPr70356 });
test tcRfConfCrashFix [main=TestRfConfCrashFix]:
  assert RadosFsyncInvariants in (union System, { TestRfConfCrashFix });

test tcRfMixedMdsPr70356 [main=TestRfMixedMdsPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfMixedMdsPr70356 });
test tcRfMixedMdsFix [main=TestRfMixedMdsFix]:
  assert RadosFsyncInvariants in (union System, { TestRfMixedMdsFix });

test tcRfNoRadosBgFlushPr70356 [main=TestRfNoRadosBgFlushPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfNoRadosBgFlushPr70356 });
test tcRfNoRadosBgFlushFix [main=TestRfNoRadosBgFlushFix]:
  assert RadosFsyncInvariants in (union System, { TestRfNoRadosBgFlushFix });

test tcRfConfFlipPr70356 [main=TestRfConfFlipPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfConfFlipPr70356 });
test tcRfConfFlipFix [main=TestRfConfFlipFix]:
  assert RadosFsyncInvariants in (union System, { TestRfConfFlipFix });

test tcRfFullPr70356 [main=TestRfFullPr70356]:
  assert RadosFsyncInvariants in (union System, { TestRfFullPr70356 });
test tcRfAllFixedStress [main=TestRfAllFixedStress]:
  assert RadosFsyncInvariants in (union System, { TestRfAllFixedStress });

// Unscripted nondeterministic chaos suites (AllFixed configuration)
test tcRfChaosClientCrash [main=TestRfChaosClientCrash]:
  assert RadosFsyncInvariants in (union System, { TestRfChaosClientCrash });
test tcRfChaosMultiMds [main=TestRfChaosMultiMds]:
  assert RadosFsyncInvariants in (union System, { TestRfChaosMultiMds });
