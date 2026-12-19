/*
 * Test cases for the RGW OLH & null-version duality model.
 * No test case name may be a prefix of another (p check -tc matches by prefix).
 */

test tcOlhTransDelMain [main=TestOlhTransDelMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhTransDelMain };

test tcOlhTransDelFix [main=TestOlhTransDelFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhTransDelFix };

test tcOlhTransSuspPutMain [main=TestOlhTransSuspPutMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhTransSuspPutMain };

test tcOlhTransSuspPutFix [main=TestOlhTransSuspPutFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhTransSuspPutFix };

test tcOlhCloudDelMain [main=TestOlhCloudDelMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhCloudDelMain };

test tcOlhCloudDelFix [main=TestOlhCloudDelFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhCloudDelFix };

test tcOlhCloudSuspPutMain [main=TestOlhCloudSuspPutMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhCloudSuspPutMain };

test tcOlhCloudSuspPutFix [main=TestOlhCloudSuspPutFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhCloudSuspPutFix };

test tcOlhRestoreDelMain [main=TestOlhRestoreDelMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhRestoreDelMain };

test tcOlhRestoreDelFix [main=TestOlhRestoreDelFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhRestoreDelFix };

test tcOlhExpiryDelMain [main=TestOlhExpiryDelMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhExpiryDelMain };

test tcOlhExpiryDelFix [main=TestOlhExpiryDelFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhExpiryDelFix };

test tcOlhTransVsVerPutMain [main=TestOlhTransVsVerPutMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhTransVsVerPutMain };

test tcOlhTransVsVerPutFix [main=TestOlhTransVsVerPutFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhTransVsVerPutFix };

test tcOlhTransVsVerDelMain [main=TestOlhTransVsVerDelMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhTransVsVerDelMain };

test tcOlhTransVsVerDelFix [main=TestOlhTransVsVerDelFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhTransVsVerDelFix };

test tcOlhCloudVsVerPutMain [main=TestOlhCloudVsVerPutMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhCloudVsVerPutMain };

test tcOlhCloudVsVerPutFix [main=TestOlhCloudVsVerPutFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhCloudVsVerPutFix };

test tcOlhRewriteVsVerPutMain [main=TestOlhRewriteVsVerPutMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhRewriteVsVerPutMain };

test tcOlhRewriteVsVerPutFix [main=TestOlhRewriteVsVerPutFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhRewriteVsVerPutFix };

test tcOlhCopyToVerMain [main=TestOlhCopyToVerMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhCopyToVerMain };

test tcOlhCopyToVerFix [main=TestOlhCopyToVerFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhCopyToVerFix };

test tcOlhAllFixedConcurrent [main=TestOlhAllFixedConcurrent]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhAllFixedConcurrent };

// Bug Scrub cluster: #72118 x #74065, #72101, #72945, #72102

test tcOlhB_72118_TwoCreatesVerMain [main=TestOlhB_72118_TwoCreatesVerMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72118_TwoCreatesVerMain };

test tcOlhB_72118_TwoCreatesVer74065 [main=TestOlhB_72118_TwoCreatesVer74065]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72118_TwoCreatesVer74065 };

test tcOlhB_72118_TwoCreatesVerFix [main=TestOlhB_72118_TwoCreatesVerFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72118_TwoCreatesVerFix };

test tcOlhB_72118_PureOlhSuspMain [main=TestOlhB_72118_PureOlhSuspMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72118_PureOlhSuspMain };

test tcOlhB_72118_PureOlhSuspFix [main=TestOlhB_72118_PureOlhSuspFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72118_PureOlhSuspFix };

test tcOlhB_72101_CopySelfSuspV1Main [main=TestOlhB_72101_CopySelfSuspV1Main]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72101_CopySelfSuspV1Main };

test tcOlhB_72101_CopySelfSuspV1Fix [main=TestOlhB_72101_CopySelfSuspV1Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72101_CopySelfSuspV1Fix };

test tcOlhB_72945_OlhLogDelNullMain [main=TestOlhB_72945_OlhLogDelNullMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72945_OlhLogDelNullMain };

test tcOlhB_72945_OlhLogDelNullFix [main=TestOlhB_72945_OlhLogDelNullFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72945_OlhLogDelNullFix };

test tcOlhB_72102_RelinkPureOlhMain [main=TestOlhB_72102_RelinkPureOlhMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72102_RelinkPureOlhMain };

test tcOlhB_72102_RelinkPureOlhFix [main=TestOlhB_72102_RelinkPureOlhFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhB_72102_RelinkPureOlhFix };

// Historical pre-merge -> post-merge regression replay variations
test tcOlhH_72101_Pre [main=TestOlhH_72101_Pre]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhH_72101_Pre };

test tcOlhH_72101_Post [main=TestOlhH_72101_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhH_72101_Post };

test tcOlhH_58133_Pre [main=TestOlhH_58133_Pre]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhH_58133_Pre };

test tcOlhH_58133_Post [main=TestOlhH_58133_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhH_58133_Post };

test tcOlhH_58133_Fix [main=TestOlhH_58133_Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhH_58133_Fix };

// Held-out closed Redmine tracker replay variations (#83201, #81668, #72667)
test tcOlhT_83201_Pre [main=TestOlhT_83201_Pre]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_83201_Pre };

test tcOlhT_83201_Post [main=TestOlhT_83201_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_83201_Post };

test tcOlhT_83201_Fix [main=TestOlhT_83201_Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_83201_Fix };

test tcOlhT_81668_Pre [main=TestOlhT_81668_Pre]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_81668_Pre };

test tcOlhT_81668_Post [main=TestOlhT_81668_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_81668_Post };

test tcOlhT_81668_Fix [main=TestOlhT_81668_Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_81668_Fix };

test tcOlhT_72667_Post [main=TestOlhT_72667_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_72667_Post };

test tcOlhT_72667_Fix [main=TestOlhT_72667_Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_72667_Fix };

test tcOlhT_75408_Post [main=TestOlhT_75408_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_75408_Post };

test tcOlhT_75408_Fix [main=TestOlhT_75408_Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_75408_Fix };

test tcOlhT_81669_Post [main=TestOlhT_81669_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_81669_Post };

test tcOlhT_81669_Fix [main=TestOlhT_81669_Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_81669_Fix };

test tcOlhT_82181_Post [main=TestOlhT_82181_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_82181_Post };

test tcOlhT_82181_Fix [main=TestOlhT_82181_Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_82181_Fix };

test tcOlhT_83208_Post [main=TestOlhT_83208_Post]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_83208_Post };

test tcOlhT_83208_Fix [main=TestOlhT_83208_Fix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhT_83208_Fix };

// Unscripted nondeterministic P chaos tests (choose(...))
test tcOlhChaosVersioned [main=TestOlhChaosVersioned]:
  assert OlhInvariants in { OlhChaosDriver, Store, Rgw, TestOlhChaosVersioned };

test tcOlhChaosSuspended [main=TestOlhChaosSuspended]:
  assert OlhInvariants in { OlhChaosDriver, Store, Rgw, TestOlhChaosSuspended };

// Chaos-discovered upstream bug: unguarded unconditional writes over pure OLH head
test tcOlhPureOlhUncondPutMain [main=TestOlhPureOlhUncondPutMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhPureOlhUncondPutMain };

test tcOlhPureOlhUncondPutFix [main=TestOlhPureOlhUncondPutFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhPureOlhUncondPutFix };

test tcOlhPureOlhCopySelfMain [main=TestOlhPureOlhCopySelfMain]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhPureOlhCopySelfMain };

test tcOlhPureOlhCopySelfFix [main=TestOlhPureOlhCopySelfFix]:
  assert OlhInvariants in { Driver, Store, Rgw, TestOlhPureOlhCopySelfFix };
