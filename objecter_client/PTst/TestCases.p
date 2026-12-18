// Test cases for Ceph RADOS Objecter client model
// Every test name is strictly non-prefix of every other test name.

module System = { ObjecterCluster, ObjWorker, ObjDriver, ObjChaosDriver };

test tcObjFinishMapCheckRaceMain [main=TestObjFinishMapCheckRaceMain]:
  assert ObjecterSafety in (union System, { TestObjFinishMapCheckRaceMain });
test tcObjFinishMapCheckRaceFix [main=TestObjFinishMapCheckRaceFix]:
  assert ObjecterSafety in (union System, { TestObjFinishMapCheckRaceFix });

test tcObjInflightUnderflowMain [main=TestObjInflightUnderflowMain]:
  assert ObjecterSafety in (union System, { TestObjInflightUnderflowMain });
test tcObjInflightUnderflowFix [main=TestObjInflightUnderflowFix]:
  assert ObjecterSafety in (union System, { TestObjInflightUnderflowFix });

test tcObjSubsysCancelCrashMain [main=TestObjSubsysCancelCrashMain]:
  assert ObjecterSafety in (union System, { TestObjSubsysCancelCrashMain });
test tcObjSubsysCancelCrashFix [main=TestObjSubsysCancelCrashFix]:
  assert ObjecterSafety in (union System, { TestObjSubsysCancelCrashFix });

test tcObjSplitAssembleRaceMain [main=TestObjSplitAssembleRaceMain]:
  assert ObjecterSafety in (union System, { TestObjSplitAssembleRaceMain });
test tcObjSplitAssembleRaceFix [main=TestObjSplitAssembleRaceFix]:
  assert ObjecterSafety in (union System, { TestObjSplitAssembleRaceFix });

test tcObjSplitCreateRelockMain [main=TestObjSplitCreateRelockMain]:
  assert ObjecterSafety in (union System, { TestObjSplitCreateRelockMain });
test tcObjSplitCreateRelockFix [main=TestObjSplitCreateRelockFix]:
  assert ObjecterSafety in (union System, { TestObjSplitCreateRelockFix });

test tcObjMultiEpochLingerMain [main=TestObjMultiEpochLingerMain]:
  assert ObjecterSafety in (union System, { TestObjMultiEpochLingerMain });
test tcObjMultiEpochLingerFix [main=TestObjMultiEpochLingerFix]:
  assert ObjecterSafety in (union System, { TestObjMultiEpochLingerFix });

test tcObjLingerEioNullMain [main=TestObjLingerEioNullMain]:
  assert ObjecterSafety in (union System, { TestObjLingerEioNullMain });
test tcObjLingerEioNullFix [main=TestObjLingerEioNullFix]:
  assert ObjecterSafety in (union System, { TestObjLingerEioNullFix });

test tcObjPoolEioMapCheckMain [main=TestObjPoolEioMapCheckMain]:
  assert ObjecterSafety in (union System, { TestObjPoolEioMapCheckMain });
test tcObjPoolEioMapCheckFix [main=TestObjPoolEioMapCheckFix]:
  assert ObjecterSafety in (union System, { TestObjPoolEioMapCheckFix });

test tcObjBackoffBypassPauseMain [main=TestObjBackoffBypassPauseMain]:
  assert ObjecterSafety in (union System, { TestObjBackoffBypassPauseMain });
test tcObjBackoffBypassPauseFix [main=TestObjBackoffBypassPauseFix]:
  assert ObjecterSafety in (union System, { TestObjBackoffBypassPauseFix });

test tcObjBackoffPrioInvertMain [main=TestObjBackoffPrioInvertMain]:
  assert ObjecterSafety in (union System, { TestObjBackoffPrioInvertMain });
test tcObjBackoffPrioInvertFix [main=TestObjBackoffPrioInvertFix]:
  assert ObjecterSafety in (union System, { TestObjBackoffPrioInvertFix });

test tcObjLingerReconnectMain [main=TestObjLingerReconnectMain]:
  assert ObjecterSafety in (union System, { TestObjLingerReconnectMain });
test tcObjLingerReconnectFix [main=TestObjLingerReconnectFix]:
  assert ObjecterSafety in (union System, { TestObjLingerReconnectFix });

test tcObjMigrationRelockMain [main=TestObjMigrationRelockMain]:
  assert ObjecterSafety in (union System, { TestObjMigrationRelockMain });
test tcObjMigrationRelockFix [main=TestObjMigrationRelockFix]:
  assert ObjecterSafety in (union System, { TestObjMigrationRelockFix });

test tcObjTimerRawPtrUafMain [main=TestObjTimerRawPtrUafMain]:
  assert ObjecterSafety in (union System, { TestObjTimerRawPtrUafMain });
test tcObjTimerRawPtrUafFix [main=TestObjTimerRawPtrUafFix]:
  assert ObjecterSafety in (union System, { TestObjTimerRawPtrUafFix });

test tcObjAsioCancelSuccessMain [main=TestObjAsioCancelSuccessMain]:
  assert ObjecterSafety in (union System, { TestObjAsioCancelSuccessMain });
test tcObjAsioCancelSuccessFix [main=TestObjAsioCancelSuccessFix]:
  assert ObjecterSafety in (union System, { TestObjAsioCancelSuccessFix });

test tcObjAllFixedStress [main=TestObjAllFixedStress]:
  assert ObjecterSafety in (union System, { TestObjAllFixedStress });

test tcObjChaosAllFixed [main=TestObjChaosAllFixed]:
  assert ObjecterSafety in (union System, { TestObjChaosAllFixed });

test tcObjChaosHeavyMap [main=TestObjChaosHeavyMap]:
  assert ObjecterSafety in (union System, { TestObjChaosHeavyMap });

// Historical replay counterexamples (#80754, #81205)
test tcObjT_80754_Post [main=TestObjT_80754_Post]:
  assert ObjecterSafety in (union System, { TestObjT_80754_Post });
test tcObjT_80754_Fix [main=TestObjT_80754_Fix]:
  assert ObjecterSafety in (union System, { TestObjT_80754_Fix });

test tcObjT_81205_Post [main=TestObjT_81205_Post]:
  assert ObjecterSafety in (union System, { TestObjT_81205_Post });
test tcObjT_81205_Fix [main=TestObjT_81205_Fix]:
  assert ObjecterSafety in (union System, { TestObjT_81205_Fix });
