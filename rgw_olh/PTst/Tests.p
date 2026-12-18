/*
 * Test drivers for the RGW OLH & null-version duality model.
 */

fun Req(op: tOp): tReq {
  return (op = op, inSlot = 0, outSlot = 0);
}
fun ReqOut(op: tOp, slot: int): tReq {
  return (op = op, inSlot = 0, outSlot = slot);
}
fun ReqIn(op: tOp, slot: int): tReq {
  return (op = op, inSlot = slot, outSlot = 0);
}

// Initial state helpers
fun InitNoncurrentNull(): tInit {
  return (hasNull = true, hasOlh = true, nullIsCurrent = false, suspended = false, initDeleteMarker = false, initPendingNullDel = false);
}
fun InitSuspendedNull(): tInit {
  return (hasNull = true, hasOlh = true, nullIsCurrent = false, suspended = true, initDeleteMarker = false, initPendingNullDel = false);
}
fun InitCurrentNullOlh(): tInit {
  return (hasNull = true, hasOlh = true, nullIsCurrent = true, suspended = false, initDeleteMarker = false, initPendingNullDel = false);
}
fun InitEmptyVer(): tInit {
  return (hasNull = false, hasOlh = false, nullIsCurrent = false, suspended = false, initDeleteMarker = false, initPendingNullDel = false);
}
fun InitPureOlhSuspDm(): tInit {
  return (hasNull = false, hasOlh = true, nullIsCurrent = false, suspended = true, initDeleteMarker = true, initPendingNullDel = false);
}
fun InitSuspPendingNullDel(): tInit {
  return (hasNull = false, hasOlh = true, nullIsCurrent = false, suspended = true, initDeleteMarker = true, initPendingNullDel = true);
}
fun InitPureOlhV1(): tInit {
  return (hasNull = false, hasOlh = true, nullIsCurrent = false, suspended = false, initDeleteMarker = false, initPendingNullDel = false);
}
fun InitPureOlhSuspV1(): tInit {
  return (hasNull = false, hasOlh = true, nullIsCurrent = false, suspended = true, initDeleteMarker = false, initPendingNullDel = false);
}

// Config helpers
fun CfgOnly(
  transCtx: bool, cloudCtx: bool, restCtx: bool, expCtx: bool,
  transOlh: bool, cloudOlh: bool, restOlh: bool, expOlh: bool,
  rewOlh: bool, copyOlh: bool
): tCfg {
  return (
    transitionCopyNullCtx = transCtx,
    cloudTierCopyNullCtx = cloudCtx,
    restoreCopyNullCtx = restCtx,
    expiryCopyNullCtx = expCtx,
    transitionEraseOlh = transOlh,
    cloudTierEraseOlh = cloudOlh,
    restoreEraseOlh = restOlh,
    expiryEraseOlh = expOlh,
    rewriteEraseOlh = rewOlh,
    copyEraseOlh = copyOlh,
    skipOlhTagOnReset = true,
    olhLinkMayFail = false,
    preserveTailOnOlhFail = false,
    cleanupRefusedInst = true,
    guardPureOlhEmptyTag = true,
    copySelfGuardsSource = true,
    copySelfChecksResolvedObj = true,
    setOlhMisbindsNullVerid = false,
    olhLogChecksVerBeforeDel = true,
    relinkChecksNullExists = true,
    restoreFailPassesZeroEpoch = false,
    olhCancelPinsMtime = true,
    copyErasesOlhNonVersioned = true,
    getStateChecksBiDm = true,
    transitionPropagatesCanceled = true,
    lcMarkerNamesNull = true,
    listNullDmFallback = true,
    listResumeNullNamed = true
  );
}

fun CfgBugScrub(
  preserveTail: bool,
  cleanupRefused: bool,
  guardPureOlh: bool,
  copySelfResolved: bool,
  olhLogVer: bool,
  relinkNull: bool
): tCfg {
  return (
    transitionCopyNullCtx = true,
    cloudTierCopyNullCtx = true,
    restoreCopyNullCtx = true,
    expiryCopyNullCtx = true,
    transitionEraseOlh = true,
    cloudTierEraseOlh = true,
    restoreEraseOlh = true,
    expiryEraseOlh = true,
    rewriteEraseOlh = true,
    copyEraseOlh = true,
    skipOlhTagOnReset = true,
    olhLinkMayFail = false,
    preserveTailOnOlhFail = preserveTail,
    cleanupRefusedInst = cleanupRefused,
    guardPureOlhEmptyTag = guardPureOlh,
    copySelfGuardsSource = true,
    copySelfChecksResolvedObj = copySelfResolved,
    setOlhMisbindsNullVerid = false,
    olhLogChecksVerBeforeDel = olhLogVer,
    relinkChecksNullExists = relinkNull,
    restoreFailPassesZeroEpoch = false,
    olhCancelPinsMtime = true,
    copyErasesOlhNonVersioned = true,
    getStateChecksBiDm = true,
    transitionPropagatesCanceled = true,
    lcMarkerNamesNull = true,
    listNullDmFallback = true,
    listResumeNullNamed = true
  );
}

// --- PR #74094: transition_obj & 3 sibling "null" -> "" ctx-copy bugs ---

machine TestOlhTransDelMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_DEL_NULL)));
      new Driver((cfg = CfgOnly(false, false, false, false, true, true, true, true, true, true), init = InitNoncurrentNull(), script = sc));
    }
  }
}
machine TestOlhTransDelFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_DEL_NULL)));
      new Driver((cfg = FixedAllCfg(), init = InitNoncurrentNull(), script = sc));
    }
  }
}

machine TestOlhTransSuspPutMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_SUSP_PUT)));
      new Driver((cfg = CfgOnly(false, false, false, false, true, true, true, true, true, true), init = InitSuspendedNull(), script = sc));
    }
  }
}
machine TestOlhTransSuspPutFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_SUSP_PUT)));
      new Driver((cfg = FixedAllCfg(), init = InitSuspendedNull(), script = sc));
    }
  }
}

machine TestOlhCloudDelMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_CLOUD_TIER_NULL), Req(O_DEL_NULL)));
      new Driver((cfg = CfgOnly(true, false, false, false, true, true, true, true, true, true), init = InitNoncurrentNull(), script = sc));
    }
  }
}
machine TestOlhCloudDelFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_CLOUD_TIER_NULL), Req(O_DEL_NULL)));
      new Driver((cfg = FixedAllCfg(), init = InitNoncurrentNull(), script = sc));
    }
  }
}

machine TestOlhCloudSuspPutMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_CLOUD_TIER_NULL), Req(O_SUSP_PUT)));
      new Driver((cfg = CfgOnly(true, false, false, false, true, true, true, true, true, true), init = InitSuspendedNull(), script = sc));
    }
  }
}
machine TestOlhCloudSuspPutFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_CLOUD_TIER_NULL), Req(O_SUSP_PUT)));
      new Driver((cfg = FixedAllCfg(), init = InitSuspendedNull(), script = sc));
    }
  }
}

machine TestOlhRestoreDelMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_RESTORE_NULL), Req(O_DEL_NULL)));
      new Driver((cfg = CfgOnly(true, true, false, false, true, true, true, true, true, true), init = InitNoncurrentNull(), script = sc));
    }
  }
}
machine TestOlhRestoreDelFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_RESTORE_NULL), Req(O_DEL_NULL)));
      new Driver((cfg = FixedAllCfg(), init = InitNoncurrentNull(), script = sc));
    }
  }
}

machine TestOlhExpiryDelMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_EXPIRY_NULL), Req(O_DEL_NULL)));
      new Driver((cfg = CfgOnly(true, true, true, false, true, true, true, true, true, true), init = InitNoncurrentNull(), script = sc));
    }
  }
}
machine TestOlhExpiryDelFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_EXPIRY_NULL), Req(O_DEL_NULL)));
      new Driver((cfg = FixedAllCfg(), init = InitNoncurrentNull(), script = sc));
    }
  }
}

// --- PR #74758: stale OLH xattrs on head rewrite & 2 sibling bugs ---

machine TestOlhTransVsVerPutMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_VER_PUT)));
      new Driver((cfg = CfgOnly(true, true, true, true, false, false, false, false, false, false), init = InitCurrentNullOlh(), script = sc));
    }
  }
}
machine TestOlhTransVsVerPutFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_VER_PUT)));
      new Driver((cfg = FixedAllCfg(), init = InitCurrentNullOlh(), script = sc));
    }
  }
}

machine TestOlhTransVsVerDelMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_VER_DEL)));
      new Driver((cfg = CfgOnly(true, true, true, true, false, false, false, false, false, false), init = InitCurrentNullOlh(), script = sc));
    }
  }
}
machine TestOlhTransVsVerDelFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_VER_DEL)));
      new Driver((cfg = FixedAllCfg(), init = InitCurrentNullOlh(), script = sc));
    }
  }
}

machine TestOlhCloudVsVerPutMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_CLOUD_TIER_NULL), Req(O_VER_PUT)));
      new Driver((cfg = CfgOnly(true, true, true, true, true, false, false, false, false, false), init = InitNoncurrentNull(), script = sc));
    }
  }
}
machine TestOlhCloudVsVerPutFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_CLOUD_TIER_NULL), Req(O_VER_PUT)));
      new Driver((cfg = FixedAllCfg(), init = InitNoncurrentNull(), script = sc));
    }
  }
}

machine TestOlhRewriteVsVerPutMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_REWRITE_NULL), Req(O_VER_PUT)));
      new Driver((cfg = CfgOnly(true, true, true, true, true, true, true, true, false, false), init = InitCurrentNullOlh(), script = sc));
    }
  }
}
machine TestOlhRewriteVsVerPutFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_REWRITE_NULL), Req(O_VER_PUT)));
      new Driver((cfg = FixedAllCfg(), init = InitCurrentNullOlh(), script = sc));
    }
  }
}

machine TestOlhCopyToVerMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, One(Req(O_COPY_NULL_TO_VER)));
      new Driver((cfg = CfgOnly(true, true, true, true, true, true, true, true, true, false), init = InitCurrentNullOlh(), script = sc));
    }
  }
}
machine TestOlhCopyToVerFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, One(Req(O_COPY_NULL_TO_VER)));
      new Driver((cfg = FixedAllCfg(), init = InitCurrentNullOlh(), script = sc));
    }
  }
}

// --- Combined 3-way concurrency with all fixes enabled ---

machine TestOlhAllFixedConcurrent {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Three(Req(O_TRANSITION_NULL), Req(O_VER_PUT), Req(O_DEL_NULL)));
      new Driver((cfg = FixedAllCfg(), init = InitNoncurrentNull(), script = sc));
    }
  }
}

// --- Bug Scrub cluster: #72118 x #74065, #72101, #72945, #72102 ---

// 1. #72118 x #74065: two concurrent conditional If-None-Match:* versioned creates
machine TestOlhB_72118_TwoCreatesVerMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_COND_VER_PUT), Req(O_COND_VER_PUT)));
      new Driver((cfg = CfgBugScrub(false, false, true, true, true, true), init = InitEmptyVer(), script = sc));
    }
  }
}
machine TestOlhB_72118_TwoCreatesVer74065 {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_COND_VER_PUT), Req(O_COND_VER_PUT)));
      new Driver((cfg = CfgBugScrub(true, false, true, true, true, true), init = InitEmptyVer(), script = sc));
    }
  }
}
machine TestOlhB_72118_TwoCreatesVerFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_COND_VER_PUT), Req(O_COND_VER_PUT)));
      new Driver((cfg = FixedAllCfg(), init = InitEmptyVer(), script = sc));
    }
  }
}

// 2. #72118: pure OLH head unguarded in versioning-suspended bucket (If-None-Match:* data loss)
machine TestOlhB_72118_PureOlhSuspMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_COND_SUSP_PUT), Req(O_COND_SUSP_PUT)));
      new Driver((cfg = CfgBugScrub(false, true, false, true, true, true), init = InitPureOlhSuspDm(), script = sc));
    }
  }
}
machine TestOlhB_72118_PureOlhSuspFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_COND_SUSP_PUT), Req(O_COND_SUSP_PUT)));
      new Driver((cfg = FixedAllCfg(), init = InitPureOlhSuspDm(), script = sc));
    }
  }
}

// 3. #72101: merged suspended self-copy over non-null current version v1 fails 500
machine TestOlhB_72101_CopySelfSuspV1Main {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, One(Req(O_COPY_SELF_SUSP)));
      new Driver((cfg = CfgBugScrub(false, true, true, false, true, true), init = InitSuspendedNull(), script = sc));
    }
  }
}
machine TestOlhB_72101_CopySelfSuspV1Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, One(Req(O_COPY_SELF_SUSP)));
      new Driver((cfg = FixedAllCfg(), init = InitSuspendedNull(), script = sc));
    }
  }
}

// 4. #72945: execute_olh_log_operations deletes brand-new null head before checking OLH_VER
machine TestOlhB_72945_OlhLogDelNullMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_SUSP_PUT), Req(O_OLH_LOG_DEL_NULL)));
      new Driver((cfg = CfgBugScrub(false, true, true, true, false, true), init = InitSuspPendingNullDel(), script = sc));
    }
  }
}
machine TestOlhB_72945_OlhLogDelNullFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, Two(Req(O_SUSP_PUT), Req(O_OLH_LOG_DEL_NULL)));
      new Driver((cfg = FixedAllCfg(), init = InitSuspPendingNullDel(), script = sc));
    }
  }
}

// 5. #72102: relink over pure OLH head resurrects phantom 0-byte null index entry
machine TestOlhB_72102_RelinkPureOlhMain {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, One(Req(O_RELINK_NULL)));
      new Driver((cfg = CfgBugScrub(false, true, true, true, true, false), init = InitPureOlhV1(), script = sc));
    }
  }
}
machine TestOlhB_72102_RelinkPureOlhFix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      sc += (0, One(Req(O_RELINK_NULL)));
      new Driver((cfg = FixedAllCfg(), init = InitPureOlhV1(), script = sc));
    }
  }
}

// --- Historical pre-merge -> post-merge regression replay variations ---

// H1 (#72101): pre-merge edff2684277 (no id_tag_guard -> 200 OK) vs post-merge 77766ca18e7 (500)
machine TestOlhH_72101_Pre {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = CfgBugScrub(false, true, true, false, true, true);
      c.copySelfGuardsSource = false;
      sc += (0, One(Req(O_COPY_SELF_SUSP)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}
machine TestOlhH_72101_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = CfgBugScrub(false, true, true, false, true, true);
      c.copySelfGuardsSource = true;
      sc += (0, One(Req(O_COPY_SELF_SUSP)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}

// H5 (#58133 -> C1 #72708): set_olh update_olh misbinding log_data_change to null_verid (#81779)
machine TestOlhH_58133_Pre {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.setOlhMisbindsNullVerid = false;
      sc += (0, Two(Req(O_VER_PUT), Req(O_VER_DEL)));
      new Driver((cfg = c, init = InitEmptyVer(), script = sc));
    }
  }
}
machine TestOlhH_58133_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.setOlhMisbindsNullVerid = true;
      sc += (0, Two(Req(O_VER_PUT), Req(O_VER_DEL)));
      new Driver((cfg = c, init = InitEmptyVer(), script = sc));
    }
  }
}
machine TestOlhH_58133_Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.setOlhMisbindsNullVerid = false;
      sc += (0, Two(Req(O_VER_PUT), Req(O_VER_DEL)));
      new Driver((cfg = c, init = InitEmptyVer(), script = sc));
    }
  }
}

// --- Held-out closed Redmine tracker replay variations (#83201, #81668, #72667) ---

// T2 (#83201): PR #59311 failed restore of noncurrent v1 promotes it over current v2 -> fix #73916
machine TestOlhT_83201_Pre {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.restoreFailPassesZeroEpoch = false;
      sc += (0, One(Req(O_VER_PUT)));
      sc += (1, One(Req(O_RESTORE_NONCURR_FAIL)));
      new Driver((cfg = c, init = InitPureOlhV1(), script = sc));
    }
  }
}
machine TestOlhT_83201_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.restoreFailPassesZeroEpoch = true;
      sc += (0, One(Req(O_VER_PUT)));
      sc += (1, One(Req(O_RESTORE_NONCURR_FAIL)));
      new Driver((cfg = c, init = InitPureOlhV1(), script = sc));
    }
  }
}
machine TestOlhT_83201_Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.restoreFailPassesZeroEpoch = false;
      sc += (0, One(Req(O_VER_PUT)));
      sc += (1, One(Req(O_RESTORE_NONCURR_FAIL)));
      new Driver((cfg = c, init = InitPureOlhV1(), script = sc));
    }
  }
}

// T3 (#81668): PR #51700 olh_cancel_modification mutates null version mtime -> fix #72605
machine TestOlhT_81668_Pre {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.olhCancelPinsMtime = true;
      sc += (0, Two(Req(O_OLH_CANCEL_ROLLBACK), Req(O_SUSP_PUT)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}
machine TestOlhT_81668_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.olhCancelPinsMtime = false;
      sc += (0, Two(Req(O_OLH_CANCEL_ROLLBACK), Req(O_SUSP_PUT)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}
machine TestOlhT_81668_Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.olhCancelPinsMtime = true;
      sc += (0, Two(Req(O_OLH_CANCEL_ROLLBACK), Req(O_SUSP_PUT)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}

// T4 (#72667): PR #55486 incomplete OLH erase copies OLH attrs to non-versioned bucket -> fix #65158
machine TestOlhT_72667_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.copyErasesOlhNonVersioned = false;
      sc += (0, One(Req(O_COPY_SUSP_TO_UNVER)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}
machine TestOlhT_72667_Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.copyErasesOlhNonVersioned = true;
      sc += (0, One(Req(O_COPY_SUSP_TO_UNVER)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}

// T20 (#75408): PR #64272 GET/HEAD ?versionId=<dm> returned 404 (is_dm=false) instead of 405 -> fix #73672
machine TestOlhT_75408_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.getStateChecksBiDm = false;
      sc += (0, One(ReqOut(O_VER_DEL, 1)));
      sc += (1, Two(ReqIn(O_GET_VERSION_DM, 1), Req(O_VER_PUT)));
      new Driver((cfg = c, init = InitPureOlhV1(), script = sc));
    }
  }
}
machine TestOlhT_75408_Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.getStateChecksBiDm = true;
      sc += (0, One(ReqOut(O_VER_DEL, 1)));
      sc += (1, Two(ReqIn(O_GET_VERSION_DM, 1), Req(O_VER_PUT)));
      new Driver((cfg = c, init = InitPureOlhV1(), script = sc));
    }
  }
}

// T21 (#81669): PR #25774 copy_obj_data passed nullptr pcanceled so canceled transition_obj returned OK -> fix #72609
machine TestOlhT_81669_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.transitionPropagatesCanceled = false;
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_SUSP_PUT)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}
machine TestOlhT_81669_Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.transitionPropagatesCanceled = true;
      sc += (0, Two(Req(O_TRANSITION_NULL), Req(O_SUSP_PUT)));
      new Driver((cfg = c, init = InitSuspendedNull(), script = sc));
    }
  }
}

// T22 (#82181): PR #13385 LCObjsLister null marker replay & cls_rgw encode_list_index_key null DM skip -> fix #73165
machine TestOlhT_82181_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.lcMarkerNamesNull = false;
      c.listNullDmFallback = false;
      sc += (0, One(Req(O_VER_DEL)));
      sc += (1, One(Req(O_LC_LIST_VERSIONS_PAGED)));
      sc += (2, One(Req(O_SUSP_PUT)));
      sc += (3, One(Req(O_LC_LIST_VERSIONS_PAGED)));
      new Driver((cfg = c, init = InitPureOlhSuspV1(), script = sc));
    }
  }
}
machine TestOlhT_82181_Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.lcMarkerNamesNull = true;
      c.listNullDmFallback = true;
      sc += (0, One(Req(O_VER_DEL)));
      sc += (1, One(Req(O_LC_LIST_VERSIONS_PAGED)));
      sc += (2, One(Req(O_SUSP_PUT)));
      sc += (3, One(Req(O_LC_LIST_VERSIONS_PAGED)));
      new Driver((cfg = c, init = InitPureOlhSuspV1(), script = sc));
    }
  }
}

// T23 (#83208): PR #3526 versioned bucket listing bare-key marker replay after null version -> fix #73935
machine TestOlhT_83208_Post {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.listResumeNullNamed = false;
      sc += (0, One(Req(O_SUSP_PUT)));
      sc += (1, One(Req(O_VER_PUT)));
      sc += (2, One(Req(O_LIST_VERSIONS_PAGED)));
      new Driver((cfg = c, init = InitPureOlhSuspV1(), script = sc));
    }
  }
}
machine TestOlhT_83208_Fix {
  start state S {
    entry {
      var sc: seq[seq[tReq]];
      var c: tCfg;
      c = FixedAllCfg();
      c.listResumeNullNamed = true;
      sc += (0, One(Req(O_SUSP_PUT)));
      sc += (1, One(Req(O_VER_PUT)));
      sc += (2, One(Req(O_LIST_VERSIONS_PAGED)));
      new Driver((cfg = c, init = InitPureOlhSuspV1(), script = sc));
    }
  }
}
