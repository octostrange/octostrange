// Test cases for Ceph librbd + cls_rbd layering & snapshot model
// Every test name is strictly non-prefix of every other test name.

module System = { RbdCluster, RbdWorker, RbdDriver, RbdChaosDriver };

test tcRbdLayerSnapcOrderMain [main=TestRbdLayerSnapcOrderMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerSnapcOrderMain });
test tcRbdLayerSnapcOrderFix [main=TestRbdLayerSnapcOrderFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerSnapcOrderFix });

test tcRbdLayerSnapRmDetachMain [main=TestRbdLayerSnapRmDetachMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerSnapRmDetachMain });
test tcRbdLayerSnapRmDetachFix [main=TestRbdLayerSnapRmDetachFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerSnapRmDetachFix });

test tcRbdLayerRollbackFastDiffMain [main=TestRbdLayerRollbackFastDiffMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerRollbackFastDiffMain });
test tcRbdLayerRollbackFastDiffFix [main=TestRbdLayerRollbackFastDiffFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerRollbackFastDiffFix });

test tcRbdLayerSnapRmVsCreateMain [main=TestRbdLayerSnapRmVsCreateMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerSnapRmVsCreateMain });
test tcRbdLayerSnapRmVsCreateFix [main=TestRbdLayerSnapRmVsCreateFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerSnapRmVsCreateFix });

test tcRbdLayerUnprotectRaceMain [main=TestRbdLayerUnprotectRaceMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerUnprotectRaceMain });
test tcRbdLayerUnprotectRaceFix [main=TestRbdLayerUnprotectRaceFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerUnprotectRaceFix });

test tcRbdLayerSnapObjMapErrMain [main=TestRbdLayerSnapObjMapErrMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerSnapObjMapErrMain });
test tcRbdLayerSnapObjMapErrFix [main=TestRbdLayerSnapObjMapErrFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerSnapObjMapErrFix });

test tcRbdLayerWriteBlockHangMain [main=TestRbdLayerWriteBlockHangMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerWriteBlockHangMain });
test tcRbdLayerWriteBlockHangFix [main=TestRbdLayerWriteBlockHangFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerWriteBlockHangFix });

test tcRbdLayerCorObjMapUafMain [main=TestRbdLayerCorObjMapUafMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerCorObjMapUafMain });
test tcRbdLayerCorObjMapUafFix [main=TestRbdLayerCorObjMapUafFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerCorObjMapUafFix });

test tcRbdLayerDiffVsSnapCreateMain [main=TestRbdLayerDiffVsSnapCreateMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerDiffVsSnapCreateMain });
test tcRbdLayerDiffVsSnapCreateFix [main=TestRbdLayerDiffVsSnapCreateFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerDiffVsSnapCreateFix });

test tcRbdLayerClsRbdGuardsMain [main=TestRbdLayerClsRbdGuardsMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerClsRbdGuardsMain });
test tcRbdLayerClsRbdGuardsFix [main=TestRbdLayerClsRbdGuardsFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerClsRbdGuardsFix });

test tcRbdLayerFlattenShrinkMain [main=TestRbdLayerFlattenShrinkMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerFlattenShrinkMain });
test tcRbdLayerFlattenShrinkFix [main=TestRbdLayerFlattenShrinkFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerFlattenShrinkFix });

test tcRbdLayerRestartFastDiffMain [main=TestRbdLayerRestartFastDiffMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerRestartFastDiffMain });
test tcRbdLayerRestartFastDiffFix [main=TestRbdLayerRestartFastDiffFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerRestartFastDiffFix });

test tcRbdLayerFlattenVsSnapMain [main=TestRbdLayerFlattenVsSnapMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerFlattenVsSnapMain });
test tcRbdLayerFlattenVsSnapFix [main=TestRbdLayerFlattenVsSnapFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerFlattenVsSnapFix });

test tcRbdLayerRemoveMirrorMain [main=TestRbdLayerRemoveMirrorMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerRemoveMirrorMain });
test tcRbdLayerRemoveMirrorFix [main=TestRbdLayerRemoveMirrorFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerRemoveMirrorFix });

test tcRbdLayerDeepCopyCryptoMain [main=TestRbdLayerDeepCopyCryptoMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerDeepCopyCryptoMain });
test tcRbdLayerDeepCopyCryptoFix [main=TestRbdLayerDeepCopyCryptoFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerDeepCopyCryptoFix });

test tcRbdLayerTrashAndCloneMain [main=TestRbdLayerTrashAndCloneMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerTrashAndCloneMain });
test tcRbdLayerTrashAndCloneFix [main=TestRbdLayerTrashAndCloneFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerTrashAndCloneFix });

test tcRbdLayerAllFixedStress [main=TestRbdLayerAllFixedStress]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerAllFixedStress });

test tcRbdLayerChaosSingle [main=TestRbdLayerChaosSingle]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerChaosSingle });

test tcRbdLayerChaosClones [main=TestRbdLayerChaosClones]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerChaosClones });

test tcRbdLayerCopyupEvictMain [main=TestRbdLayerCopyupEvictMain]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerCopyupEvictMain });
test tcRbdLayerCopyupEvictFix [main=TestRbdLayerCopyupEvictFix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerCopyupEvictFix });

test tcRbdLayerT_68998_Post [main=TestRbdLayerT_68998_Post]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerT_68998_Post });
test tcRbdLayerT_68998_Fix [main=TestRbdLayerT_68998_Fix]:
  assert RbdLayeringSafety in (union System, { TestRbdLayerT_68998_Fix });
