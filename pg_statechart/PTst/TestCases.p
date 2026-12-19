module System = { Main, Mon, Osd, Finisher, Pg, Client, Env };

test tcCrash2 [main=TestCrash]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestCrash });
test tcCrash3 [main=TestCrash3]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestCrash3 });
test tcRemap [main=TestRemap]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestRemap });
test tcFull [main=TestFull]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFull });
test tcPreempt [main=TestPreempt]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPreempt });
test tcAsync [main=TestAsync]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestAsync });
test tcCommands [main=TestCommands]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestCommands });
test tcLostSafety [main=TestLost]:
  assert AckedWritesDurable, MapsSettle in (union System, { TestLost });
test tcBfFull [main=TestBfFull]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestBfFull });
test tcBfPreempt [main=TestBfPreempt]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestBfPreempt });
test tcBfCrash [main=TestBfCrash]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestBfCrash });
test tcRecFull [main=TestRecFull]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestRecFull });
test tcRecPreempt [main=TestRecPreempt]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestRecPreempt });
test tcRecCrash [main=TestRecCrash]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestRecCrash });
test tcBf2Full [main=TestBf2Full]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestBf2Full });
test tcBf2Preempt [main=TestBf2Preempt]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestBf2Preempt });
test tcCmdReset [main=TestCmdReset]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestCmdReset });
test tcFixCmdReset [main=TestFixCmdReset]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixCmdReset });
test tcFixCommands [main=TestFixCommands]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixCommands });
test tcRecWaitLocalFull [main=TestRecWaitLocalFull]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestRecWaitLocalFull });
test tcRecWaitRemoteFull [main=TestRecWaitRemoteFull]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestRecWaitRemoteFull });
test tcFixRecWaitLocalFull [main=TestFixRecWaitLocalFull]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixRecWaitLocalFull });
test tcFixRecWaitRemoteFull [main=TestFixRecWaitRemoteFull]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixRecWaitRemoteFull });
test tcBf2StaleGrant [main=TestBf2StaleGrant]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestBf2StaleGrant });
test tcRecSlotLost [main=TestRecSlotLost]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestRecSlotLost });
test tcBfSlotLost [main=TestBfSlotLost]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestBfSlotLost });
test tcFixBf2StaleGrant [main=TestFixBf2StaleGrant]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixBf2StaleGrant });
test tcFixRecSlotLost [main=TestFixRecSlotLost]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixRecSlotLost });
test tcFixBfSlotLost [main=TestFixBfSlotLost]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixBfSlotLost });
test tcFixBf2Chaos [main=TestFixBf2Chaos]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixBf2Chaos });
test tcHalfFixRecSlotLost [main=TestHalfFixRecSlotLost]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestHalfFixRecSlotLost });
test tcHalfFixBfSlotLost [main=TestHalfFixBfSlotLost]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestHalfFixBfSlotLost });
test tcFixRecChaos [main=TestFixRecChaos]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixRecChaos });
test tcDeleteRePriority [main=TestDeleteRePriority]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestDeleteRePriority });
test tcFixDeleteRePriority [main=TestFixDeleteRePriority]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixDeleteRePriority });
test tcMaxPgResume [main=TestMaxPgResume]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestMaxPgResume });
test tcMaxPgBackfillTarget [main=TestMaxPgBackfillTarget]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestMaxPgBackfillTarget });
test tcFixMaxPgBackfillTarget [main=TestFixMaxPgBackfillTarget]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixMaxPgBackfillTarget });
test tcCuts2 [main=TestCuts]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestCuts });
test tcCuts1 [main=TestCuts1]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestCuts1 });
test tcCutPersist2 [main=TestCutPersist2]:
  assert PgGoesActive, WritesComplete, AckedWritesDurable
  in (union System, { TestCutPersist2 });
test tcCutPersist1 [main=TestCutPersist1]:
  assert PgGoesActive, WritesComplete, AckedWritesDurable
  in (union System, { TestCutPersist1 });
test tcMaxPgSingle [main=TestMaxPgSingle]:
  assert AckedWritesDurable, PgGoesActive, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestMaxPgSingle });
test tcFixMaxPgSingle [main=TestFixMaxPgSingle]:
  assert AckedWritesDurable, PgGoesActive, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixMaxPgSingle });
test tcFixMaxPgChurn [main=TestFixMaxPgChurn]:
  assert AckedWritesDurable, PgGoesActive, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestFixMaxPgChurn });

// Historical Redmine OSD peering regressions (from 113-bug Redmine peering census)
test tcPgT_76751_Pre [main=TestPgT_76751_Pre]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_76751_Pre });
test tcPgT_76751_Fix [main=TestPgT_76751_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_76751_Fix });
test tcPgT_71493_Pre [main=TestPgT_71493_Pre]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_71493_Pre });
test tcPgT_71493_Fix [main=TestPgT_71493_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_71493_Fix });
test tcPgT_71010_Pre [main=TestPgT_71010_Pre]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_71010_Pre });
test tcPgT_71010_Fix [main=TestPgT_71010_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_71010_Fix });
test tcPgT_44248_Pre [main=TestPgT_44248_Pre]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_44248_Pre });
test tcPgT_44248_Fix [main=TestPgT_44248_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_44248_Fix });
test tcPgT_41255_Pre [main=TestPgT_41255_Pre]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_41255_Pre });
test tcPgT_41255_Fix [main=TestPgT_41255_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_41255_Fix });

// PG read lease protocol (#54932 historical + live main stale peer_clock_delta bug)
test tcPgT_54932_StaleAckPost [main=TestPgT_54932_StaleAckPost]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, PgLeaseAdvances
  in (union System, { TestPgT_54932_StaleAckPost });
test tcPgT_54932_StaleAckFix [main=TestPgT_54932_StaleAckFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, PgLeaseAdvances
  in (union System, { TestPgT_54932_StaleAckFix });
test tcPgT_54932_WedgePost [main=TestPgT_54932_WedgePost]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, PgLeaseAdvances
  in (union System, { TestPgT_54932_WedgePost });
test tcPgT_54932_WedgeFix [main=TestPgT_54932_WedgeFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, PgLeaseAdvances
  in (union System, { TestPgT_54932_WedgeFix });
test tcPgLeaseStaleDeltaMain [main=TestPgLeaseStaleDeltaMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseStaleDeltaMain });
test tcPgLeaseStaleDeltaFix [main=TestPgLeaseStaleDeltaFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseStaleDeltaFix });

// Newly-discovered live main read-lease bugs (found by unscripted chaos)
test tcPgLeaseSentPingMain [main=TestPgLeaseSentPingMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseSentPingMain });
test tcPgLeaseSentPingFix [main=TestPgLeaseSentPingFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseSentPingFix });
test tcPgLeasePruubClobberMain [main=TestPgLeasePruubClobberMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeasePruubClobberMain });
test tcPgLeasePruubClobberFix [main=TestPgLeasePruubClobberFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeasePruubClobberFix });
test tcPgLeaseBootWaitMain [main=TestPgLeaseBootWaitMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseBootWaitMain });
test tcPgLeaseBootWaitFix [main=TestPgLeaseBootWaitFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseBootWaitFix });
test tcPgLeaseEarlyClearMain [main=TestPgLeaseEarlyClearMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseEarlyClearMain });
test tcPgLeaseEarlyClearFix [main=TestPgLeaseEarlyClearFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseEarlyClearFix });

// Unscripted choose(...) PG read-lease chaos
test tcPgLeaseChaosAllFixed [main=TestPgLeaseChaosAllFixed]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseChaosAllFixed });
test tcPgLeaseChaosMultiInterval [main=TestPgLeaseChaosMultiInterval]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseChaosMultiInterval });

// Mined open Ceph trackers on live main @ 270313dc217 (#84777, #77096, #77753, #84289, #81632)
test tcPgT_84777_Main [main=TestPgT_84777_Main]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_84777_Main });
test tcPgT_84777_Fix [main=TestPgT_84777_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_84777_Fix });
test tcPgT_77096_Main [main=TestPgT_77096_Main]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_77096_Main });
test tcPgT_77096_Fix [main=TestPgT_77096_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_77096_Fix });
test tcPgT_77753_Main [main=TestPgT_77753_Main]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_77753_Main });
test tcPgT_77753_Fix [main=TestPgT_77753_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_77753_Fix });
test tcPgT_84289_Main [main=TestPgT_84289_Main]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgT_84289_Main });
test tcPgT_84289_Fix [main=TestPgT_84289_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgT_84289_Fix });
test tcPgT_81632_Main [main=TestPgT_81632_Main]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_81632_Main });
test tcPgT_81632_Fix [main=TestPgT_81632_Fix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgT_81632_Fix });

// Brand-new live main @ 270313dc217 bugs (silent #44248 regression + pool migration bugs)
test tcPgWaitLocalBfRbrRegrMain [main=TestPgWaitLocalBfRbrRegrMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgWaitLocalBfRbrRegrMain });
test tcPgWaitLocalBfRbrRegrFix [main=TestPgWaitLocalBfRbrRegrFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgWaitLocalBfRbrRegrFix });
test tcPgPmSourceDupDoMain [main=TestPgPmSourceDupDoMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgPmSourceDupDoMain });
test tcPgPmSourceDupDoFix [main=TestPgPmSourceDupDoFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased
  in (union System, { TestPgPmSourceDupDoFix });
test tcPgPmRepStaleGrantMain [main=TestPgPmRepStaleGrantMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmRepStaleGrantMain });
test tcPgPmRepStaleGrantFix [main=TestPgPmRepStaleGrantFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmRepStaleGrantFix });
test tcPgPmTargetStaleGrantMain [main=TestPgPmTargetStaleGrantMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmTargetStaleGrantMain });
test tcPgPmTargetStaleGrantFix [main=TestPgPmTargetStaleGrantFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmTargetStaleGrantFix });
test tcPgPmRetryStopLeakMain [main=TestPgPmRetryStopLeakMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmRetryStopLeakMain });
test tcPgPmRetryStopLeakFix [main=TestPgPmRetryStopLeakFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmRetryStopLeakFix });
test tcPgPmSuspendReqLeakMain [main=TestPgPmSuspendReqLeakMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmSuspendReqLeakMain });
test tcPgPmSuspendReqLeakFix [main=TestPgPmSuspendReqLeakFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmSuspendReqLeakFix });
test tcPgPmOnChangeSpaceLeakMain [main=TestPgPmOnChangeSpaceLeakMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmOnChangeSpaceLeakMain });
test tcPgPmOnChangeSpaceLeakFix [main=TestPgPmOnChangeSpaceLeakFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmOnChangeSpaceLeakFix });
test tcPgPmSuspendQueueLeakMain [main=TestPgPmSuspendQueueLeakMain]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmSuspendQueueLeakMain });
test tcPgPmSuspendQueueLeakFix [main=TestPgPmSuspendQueueLeakFix]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmSuspendQueueLeakFix });

// Unscripted choose(...) pool-migration + peering chaos
test tcPgPmChaosTargetFixed [main=TestPgPmChaosTargetFixed]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmChaosTargetFixed });
test tcPgPmChaosSourceFixed [main=TestPgPmChaosSourceFixed]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, SpaceReleased
  in (union System, { TestPgPmChaosSourceFixed });
test tcPgLeaseChaosZeroInitFixed [main=TestPgLeaseChaosZeroInitFixed]:
  assert AckedWritesDurable, PgGoesActive, PgGoesClean, WritesComplete, MapsSettle, ReservationsReleased, LeaseSafety, ReplicaLeaseSafety, PriorLeaseSafety, PgLeaseAdvances
  in (union System, { TestPgLeaseChaosZeroInitFixed });
