// Test cases for Classic AsyncMessenger v2, Crimson Seastar Messenger v2, and Classic <-> Crimson interop
// Every test name is strictly non-prefix of every other test name.

module System = { MsgrV2Network, MsgrDriver, MsgrChaosDriver };

// Classic AsyncMessenger v2 (9 pairs)
test tcMsgClassicServerCookieMain [main=TestMsgClassicServerCookieMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicServerCookieMain });
test tcMsgClassicServerCookieFix [main=TestMsgClassicServerCookieFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicServerCookieFix });

test tcMsgClassicReuseMetaWipeMain [main=TestMsgClassicReuseMetaWipeMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicReuseMetaWipeMain });
test tcMsgClassicReuseMetaWipeFix [main=TestMsgClassicReuseMetaWipeFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicReuseMetaWipeFix });

test tcMsgClassicCenterAffinityMain [main=TestMsgClassicCenterAffinityMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicCenterAffinityMain });
test tcMsgClassicCenterAffinityFix [main=TestMsgClassicCenterAffinityFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicCenterAffinityFix });

test tcMsgClassicLosslessSeqMain [main=TestMsgClassicLosslessSeqMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicLosslessSeqMain });
test tcMsgClassicLosslessSeqFix [main=TestMsgClassicLosslessSeqFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicLosslessSeqFix });

test tcMsgClassicOldMsgWedgeMain [main=TestMsgClassicOldMsgWedgeMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicOldMsgWedgeMain });
test tcMsgClassicOldMsgWedgeFix [main=TestMsgClassicOldMsgWedgeFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicOldMsgWedgeFix });

test tcMsgClassicKeepaliveLostMain [main=TestMsgClassicKeepaliveLostMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicKeepaliveLostMain });
test tcMsgClassicKeepaliveLostFix [main=TestMsgClassicKeepaliveLostFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicKeepaliveLostFix });

test tcMsgClassicAcceptUnregMain [main=TestMsgClassicAcceptUnregMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicAcceptUnregMain });
test tcMsgClassicAcceptUnregFix [main=TestMsgClassicAcceptUnregFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicAcceptUnregFix });

test tcMsgClassicWriteRaceUafMain [main=TestMsgClassicWriteRaceUafMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicWriteRaceUafMain });
test tcMsgClassicWriteRaceUafFix [main=TestMsgClassicWriteRaceUafFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicWriteRaceUafFix });

test tcMsgClassicAddrDriftMain [main=TestMsgClassicAddrDriftMain]:
  assert MsgrV2Safety in (union System, { TestMsgClassicAddrDriftMain });
test tcMsgClassicAddrDriftFix [main=TestMsgClassicAddrDriftFix]:
  assert MsgrV2Safety in (union System, { TestMsgClassicAddrDriftFix });

// Crimson Messenger v2 & Cross-Core ProtocolV2 <-> IOHandler (7 pairs)
test tcMsgCrimsonShardCleanupMain [main=TestMsgCrimsonShardCleanupMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonShardCleanupMain });
test tcMsgCrimsonShardCleanupFix [main=TestMsgCrimsonShardCleanupFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonShardCleanupFix });

test tcMsgCrimsonProtoConnMain [main=TestMsgCrimsonProtoConnMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonProtoConnMain });
test tcMsgCrimsonProtoConnFix [main=TestMsgCrimsonProtoConnFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonProtoConnFix });

test tcMsgCrimsonSockShutdownMain [main=TestMsgCrimsonSockShutdownMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonSockShutdownMain });
test tcMsgCrimsonSockShutdownFix [main=TestMsgCrimsonSockShutdownFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonSockShutdownFix });

test tcMsgCrimsonMarkDownRaceMain [main=TestMsgCrimsonMarkDownRaceMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonMarkDownRaceMain });
test tcMsgCrimsonMarkDownRaceFix [main=TestMsgCrimsonMarkDownRaceFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonMarkDownRaceFix });

test tcMsgCrimsonStaleFaultMain [main=TestMsgCrimsonStaleFaultMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonStaleFaultMain });
test tcMsgCrimsonStaleFaultFix [main=TestMsgCrimsonStaleFaultFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonStaleFaultFix });

test tcMsgCrimsonReplaceOrderMain [main=TestMsgCrimsonReplaceOrderMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonReplaceOrderMain });
test tcMsgCrimsonReplaceOrderFix [main=TestMsgCrimsonReplaceOrderFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonReplaceOrderFix });

test tcMsgCrimsonCloseDispatchMain [main=TestMsgCrimsonCloseDispatchMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonCloseDispatchMain });
test tcMsgCrimsonCloseDispatchFix [main=TestMsgCrimsonCloseDispatchFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonCloseDispatchFix });

test tcMsgCrimsonLosslessSeqMain [main=TestMsgCrimsonLosslessSeqMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonLosslessSeqMain });
test tcMsgCrimsonLosslessSeqFix [main=TestMsgCrimsonLosslessSeqFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonLosslessSeqFix });

test tcMsgCrimsonServerCookieMain [main=TestMsgCrimsonServerCookieMain]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonServerCookieMain });
test tcMsgCrimsonServerCookieFix [main=TestMsgCrimsonServerCookieFix]:
  assert MsgrV2Safety in (union System, { TestMsgCrimsonServerCookieFix });

// Classic <-> Crimson Interop & Shared Protocol (2 pairs)
test tcMsgInteropLossyCookieMain [main=TestMsgInteropLossyCookieMain]:
  assert MsgrV2Safety in (union System, { TestMsgInteropLossyCookieMain });
test tcMsgInteropLossyCookieFix [main=TestMsgInteropLossyCookieFix]:
  assert MsgrV2Safety in (union System, { TestMsgInteropLossyCookieFix });

test tcMsgSharedStaleCsWaitMain [main=TestMsgSharedStaleCsWaitMain]:
  assert MsgrV2Safety in (union System, { TestMsgSharedStaleCsWaitMain });
test tcMsgSharedStaleCsWaitFix [main=TestMsgSharedStaleCsWaitFix]:
  assert MsgrV2Safety in (union System, { TestMsgSharedStaleCsWaitFix });

// Combined All-Fixed Stress & Unscripted Nondeterministic Chaos
test tcMsgAllFixedStress [main=TestMsgAllFixedStress]:
  assert MsgrV2Safety in (union System, { TestMsgAllFixedStress });

test tcMsgChaosClassic [main=TestMsgChaosClassic]:
  assert MsgrV2Safety in (union System, { TestMsgChaosClassic });

test tcMsgChaosCrimson [main=TestMsgChaosCrimson]:
  assert MsgrV2Safety in (union System, { TestMsgChaosCrimson });

test tcMsgChaosInterop [main=TestMsgChaosInterop]:
  assert MsgrV2Safety in (union System, { TestMsgChaosInterop });

// Historical #55851: Cross-worker reuse_connection() tx_frame_asm.set_is_rev1() race
test tcMsgT_55851_Post [main=TestMsgT_55851_Post]:
  assert MsgrV2Safety in (union System, { TestMsgT_55851_Post });
test tcMsgT_55851_Fix [main=TestMsgT_55851_Fix]:
  assert MsgrV2Safety in (union System, { TestMsgT_55851_Fix });
