// the code on main
fun Main(): tCfg {
  return (idTagGuard = true, cancelRemovesObjs = true, metaVersionCheck = true,
          historySkipsProcessed = true, abortTakesLock = true, replayAnswersEtag = true,
          copyTakesRefs = true, reshardLogs = true, reshardCheckExisting = true, oldShardsBlocked = true,
          cancelKeepsVer = false, lcTakesLock = false, loserGcsParts = false, gcSparesHead = false,
          deleteGuard = false, copyLoserDropsRefs = false, copySelfGuardsSource = false, copySelfRetries = false,
          ixFailKeepsWrite = false, ixFailReturnsErr = false, loserChecksLiveHead = false,
          mpRecover75026 = false, recoverScansGc = false, markClearChecksHeadWritten = false,
          checkTailTag = false, olhLinkMayFail = false, retryOlderHead = false,
          clockSkew = false, preHeadReadTimeout = false, cancelPreparedMapsTimeout = false,
          dedup72579StaleSrcRetry = false, dedup72579PreGetStateWindow = false, dedupRotatesIdTag = false,
          copySelfPrepopulatesTags = false, delRetryOlderHead = false, delNonAtomicCaller = false,
          condIfNoneMatchEtagFix = false, relinkSetsCategory = true, recoverSendsFilteredHistory = false,
          setAttrsUnloadedMtime = false, gcSkipsUnexpiredInFifo = false,
          completeEnoentReturns500 = false, delCompleteUnloadedManifest = false,
          mpCompleteDropsCond = false, condPre63348MissingBug = false,
          bypassGcUsesRefcount = true, lostRaceSetsMtime = true,
          getPartPreservesObjEtag = true, partLookupUsesTailPool = true, mpTailPool = 0,
          reshardDeletesOldShards = false, guardReshardRetriesEnoent = true,
          suggestGuardsReshard = true, biListUsesTypeOrder = false,
          completeReplayChecksCond = false, recoverRemovesAllParts = false,
          partUpdateChecksMark = false,
          lateCompleteRelinks = false, completionMark = false,
          condLossFails = false, refusedKeepsParts = false, condDelNoKey = false, historyAfterHead = false,
          markVersioned = MV_SKIP(), srcShards = 1, srcOrdered = false, dstShards = 1,
          dstOrdered = false, reshardByIndexName = false, versioning = VER_OFF(), completeMayCrash = false, metaDeleteMayFail = false, ixCompleteMayFail = false,
          lockHeld = true, writersPrompt = true);
}

fun Req(kind: tKind, key: int, src: int, upload: int): tReq {
  return (kind = kind, key = key, src = src, upload = upload, num = 0, etag = 0, list = default(map[int, int]),
          cond = default(tCond));
}
fun Put(key: int): tReq { return Req(R_PUT, key, 0, 0); }
fun Del(key: int): tReq { return Req(R_DELETE, key, 0, 0); }
fun Copy(src: int, dst: int): tReq { return Req(R_COPY, dst, src, 0); }
fun SetTags(key: int): tReq { return Req(R_SET_TAGS, key, 0, 0); }
fun List(): tReq { return Req(R_LIST, 0, 0, 0); }
fun Dedup(src: int, tgt: int): tReq { return Req(R_DEDUP, tgt, src, 0); }
fun Reshard(): tReq { return Req(R_RESHARD, 0, 0, 0); }
fun DelBypassGc(key: int): tReq { return Req(R_DEL_BYPASS_GC, key, 0, 0); }
fun GetPart(key: int, num: int): tReq {
  return (kind = R_GET_PART, key = key, src = 0, upload = 0, num = num, etag = 0,
          list = default(map[int, int]), cond = default(tCond));
}
fun BiList(): tReq { return Req(R_BI_LIST, 0, 0, 0); }
fun AbortMpu(u: int): tReq { return Req(R_ABORT, MPKEY(), 0, u); }
fun LcAbortMpu(u: int): tReq { return Req(R_LC_ABORT, MPKEY(), 0, u); }
// complete upload u with the ETags its parts were first uploaded with
fun Complete(u: int): tReq {
  var l: map[int, int];
  l[1] = PARTETAG(u, 1);
  l[2] = PARTETAG(u, 2);
  return (kind = R_COMPLETE, key = MPKEY(), src = 0, upload = u, num = 0, etag = 0, list = l,
          cond = default(tCond));
}
// complete upload u with part 1's ETag e1 and part 2's e2
fun CompleteList(u: int, e1: int, e2: int): tReq {
  var r: tReq;
  r = Complete(u);
  r.list[1] = e1;
  r.list[2] = e2;
  return r;
}
fun Reupload(u: int, num: int, etag: int): tReq {
  return (kind = R_UPLOAD_PART, key = MPKEY(), src = 0, upload = u, num = num, etag = etag,
          list = default(map[int, int]), cond = default(tCond));
}
// conditions, and requests that carry one
fun IfMatch(etag: int): tCond { return (kind = C_IF_MATCH, etag = etag); }
fun IfMatchAny(): tCond { return (kind = C_IF_MATCH_ANY, etag = 0); }
fun IfNoneMatchAny(): tCond { return (kind = C_IF_NONE_MATCH_ANY, etag = 0); }
fun IfNoneMatch(etag: int): tCond { return (kind = C_IF_NONE_MATCH, etag = etag); }
fun With(r: tReq, c: tCond): tReq {
  r.cond = c;
  return r;
}
enum tScenario {
  SC_PUTS,              // three PutObjects over an existing object
  SC_PUT_VS_COMPLETE,   // a PutObject and a completion over it
  SC_COMPLETES,         // two uploads' completions over it
  SC_SAME_COMPLETES,    // three concurrent completions of one upload
  SC_REUPLOAD,          // a completion, and a re-upload of part 1 (same or other bytes)
  SC_ABORT,             // a completion and an AbortMultipartUpload
  SC_LC_ABORT,          // a completion and lifecycle's abort of the upload
  SC_RETRY,             // a completion, then the client retries it
  SC_THEN_ABORT,        // a completion, then an abort of the upload
  SC_PUT_THEN_RETRY,    // a completion, then a PutObject, then a retry of the completion
  SC_DEL_VS_PUT,        // a DeleteObject and a PutObject on the key
  SC_DELS_AND_PUT,      // two DeleteObjects and a PutObject on the key
  SC_DEL_VS_COMPLETE,   // a DeleteObject and a completion on the key
  SC_COPY_VS_PUT_SRC,   // a copy of key 1 to key 2, and a PutObject over key 1
  SC_COPY_VS_DEL_SRC,   // a copy of key 1 to key 2, and a DeleteObject of key 1
  SC_COPY_VS_PUT_DST,   // a copy of key 1 to key 2 and a PutObject over key 2; then key 1 deleted
  SC_COPY_THEN_DELETES, // a copy of key 1 to key 2; then both keys deleted at once
  SC_COPY_SELF_VS_PUT,  // a copy of key 1 onto itself, and a PutObject over key 1
  SC_COPY_MPU,          // a completion; a copy to key 2 and a PutObject over key 1; key 2 deleted
  SC_CRASH_COPY_RETRY,  // a completion; a copy to key 2; a retry of the completion; key 2 deleted
  SC_PUT_ONE,           // one PutObject over an existing object
  SC_COPY_ONE,          // a copy of key 1 to key 2; then key 1 deleted
  SC_LIST_VS_PUT,       // a PutObject and a bucket listing
  SC_LIST_VS_DEL,       // a DeleteObject and a bucket listing
  SC_LIST_VS_COMPLETE,  // a completion and a bucket listing
  SC_DEDUP_THEN_DELETES, // keys 1 and 2 hold the same bytes: dedup of 2 onto 1; then both deleted
  SC_DEDUP_VS_PUT_TGT,  // dedup of 2 onto 1 and a PutObject over key 2; then key 1 deleted
  SC_DEDUP_VS_DEL_TGT,  // dedup of 2 onto 1 and a DeleteObject of key 2; then key 1 deleted
  SC_DEDUP_VS_PUT_SRC,  // dedup of 2 onto 1 and a PutObject over key 1; then key 2 deleted
  SC_DEDUP_VS_COPY_SELF, // dedup of 2 onto 1 and a copy of key 2 onto itself; then key 1 deleted
  SC_RESHARD_VS_PUTS,   // a reshard, and two PutObjects over key 1
  SC_RESHARD_VS_DEL,    // a reshard, a DeleteObject and a PutObject on key 1
  SC_RESHARD_VS_MPU,    // a reshard, a completion, and a re-upload of part 1
  SC_LIST_PUT_DEL,      // a PutObject, a DeleteObject and a bucket listing
  SC_LIST_NEW_PUT,      // key 1 deleted; then a PutObject of a new object and a bucket listing
  // conditional requests. The ETag named is that of key 1's object
  SC_CREATES,           // key 1 empty: two PutObjects with If-None-Match: *
  SC_CREATE_VS_COMPLETE, // key 1 empty: a PutObject and a completion, both with If-None-Match: *
  SC_IF_MATCH_VS_PUT,   // a PutObject with If-Match, and a PutObject
  SC_MATCH_ANY_VS_MATCH, // a PutObject with If-Match: *, and one with If-Match
  SC_COND_DEL_VS_PUT,   // a DeleteObject with If-Match, and a PutObject
  SC_COND_DEL_VS_MATCH, // a DeleteObject and a PutObject, both with If-Match
  SC_COND_COMPLETE_VS_PUT, // a completion with If-Match, and a PutObject
  SC_COND_DELS,         // two DeleteObjects with If-Match on the same ETag
  // an SDK retry of part 1; a completion refused for part 2's ETag, after
  // part 1's history; then part 1 uploaded again
  SC_INVALID_THEN_REUPLOAD,
  SC_DEL_AFTER_RETRY,   // a completion (request 2), then a retry of it; then request 2's version deleted
  SC_PUT_THEN_ABORT,    // a completion, then a PutObject, then an abort of the upload
  SC_RESHARD_THEN_COMPLETE, // a reshard; then a completion of upload 1
  SC_RESHARD_THEN_ABORT,    // a reshard; then an abort of upload 1
  SC_COPY_SELF_VS_TAG,      // a copy of key 1 onto itself, and a tagging update of key 1
  SC_TAG_VS_PUT,            // a tagging update of key 1, and a PutObject over it
  SC_TAG_THEN_COPY_SELF,    // a tagging update of key 1; then a copy of key 1 onto itself
  // cluster follow-up scenarios (#72098, #74065, #72103, #75026)
  SC_RETRY_VS_TAG,          // a completion, then a retry racing SetTags
  SC_TAG_THEN_RETRY,        // a completion, then SetTags, then a retry
  SC_TAG_THEN_ABORT,        // a completion, then SetTags, then Abort
  SC_COPY_SELF_THEN_RETRY,  // a completion, then Copy(1,1), then a retry
  SC_COPY_SELF_THEN_ABORT,  // a completion, then Copy(1,1), then Abort
  SC_PUT_VS_RETRY,          // a completion, then Put(1) racing a retry
  SC_DEL_VS_RETRY,          // a completion, then Del(1) racing a retry
  SC_COMPLETE_COPY_PUT_VS_RETRY, // a completion, Copy(1,2), Put(1) racing retry, Del(1)
  SC_COMPLETE_REUPLOAD_RETRY,    // a completion, Reupload(1,1,same etag), retry
  SC_COMPLETE_REUPLOAD_RETRY_VS_TAG, // a completion, Reupload(1,1,same etag), retry racing SetTags
  SC_PUT_RETRY,             // a Put(1) then a retry Put(1)
  SC_COMPLETE_VS_TAG,       // a completion racing SetTags on an existing object
  // PR #74317 retry, clock skew, and pre-head timeout scenarios
  SC_PUT_VS_4TAGS,          // a Put(1) racing four SetTags(1) (can exhaust 3 retries)
  SC_IF_MATCH_ONE,          // a conditional Put(1, If-Match) (attempt 1 assumeNoent=false)
  SC_IF_MATCH_VS_TAG,       // a conditional Put(1, If-Match) racing SetTags(1)
  // Bug scrub cluster (#72579, #72101, #72945, #72109, #72102, #72116 x #75026)
  SC_DEDUP_VS_ALL,          // dedup(1,2) racing Put(2), Copy(2,2), and Del(2); then Del(1)+Del(2)
  SC_TAGGED_COPY_SELF_VS_TAG, // object starts with tags=1: concurrent Copy(1,1) + SetTags(1)
  SC_DEL_VS_TAG,            // unconditional Del(1) racing SetTags(1)
  SC_IF_NONE_MATCH_VS_PUT,  // Put(1) with non-* If-None-Match:"<etag>" racing Put(1) and Del(1)
  SC_LIST_DEL_PUTS,         // Del(1), two Put(1)s, and List() so expired IX_DEL relinks over live head
  SC_REUPLOAD_COMPLETE_REUPLOAD_RETRY, // Reupload(1,1), Complete(1) (may crash), Reupload(1,1), Complete(1)
  // Held-out closed Redmine tracker scenarios (T9-T19)
  SC_COPY_BYPASS_GC,        // Put(1); Copy(1,2); DelBypassGc(1); Del(2) (#73348)
  SC_MPU_GET_PART,          // Complete(1); GetPart(1, 1) (#74060, #81780)
  SC_RESHARD_LIST_VS_PUT,   // concurrent Reshard(), Put(1), List() (#82183)
  SC_BI_LIST                // paginated rgw_bi_list_op across Low/Instance/OLH/High (#74207)
}

// Key 1 starts with an object, except in the If-None-Match scenarios, and
// key 2 too in the copy scenarios. Uploads 1 and 2 (to key 1) have parts 1
// and 2 uploaded.
machine Scenario {
  start state Init {
    entry (p: (cfg: tCfg, sc: tScenario)) {
      var script: seq[seq[tReq]];
      var objects: set[int];
      var uploads: set[int];
      var etag: int;
      var twins: bool;
      var initTags: int;
      var ph: seq[tReq];
      objects += (1);
      if (p.sc == SC_PUTS) {
        script += (0, Three(Put(1), Put(1), Put(1)));
      } else if (p.sc == SC_PUT_VS_COMPLETE) {
        uploads += (1);
        script += (0, Two(Put(1), Complete(1)));
      } else if (p.sc == SC_COMPLETES) {
        uploads += (1);
        uploads += (2);
        script += (0, Two(Complete(1), Complete(2)));
      } else if (p.sc == SC_SAME_COMPLETES) {
        uploads += (1);
        script += (0, Three(Complete(1), Complete(1), Complete(1)));
      } else if (p.sc == SC_REUPLOAD) {
        uploads += (1);
        etag = PARTETAG(1, 1);
        if ($) {
          etag = 19;
        }
        script += (0, Two(Complete(1), Reupload(1, 1, etag)));
      } else if (p.sc == SC_ABORT) {
        uploads += (1);
        script += (0, Two(Complete(1), AbortMpu(1)));
      } else if (p.sc == SC_LC_ABORT) {
        uploads += (1);
        script += (0, Two(Complete(1), LcAbortMpu(1)));
      } else if (p.sc == SC_RETRY) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Complete(1)));
      } else if (p.sc == SC_THEN_ABORT) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(AbortMpu(1)));
      } else if (p.sc == SC_PUT_THEN_RETRY) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Put(1)));
        script += (2, One(Complete(1)));
      } else if (p.sc == SC_DEL_VS_PUT) {
        script += (0, Two(Del(1), Put(1)));
      } else if (p.sc == SC_DELS_AND_PUT) {
        script += (0, Three(Del(1), Del(1), Put(1)));
      } else if (p.sc == SC_DEL_VS_COMPLETE) {
        uploads += (1);
        script += (0, Two(Del(1), Complete(1)));
      } else if (p.sc == SC_COPY_VS_PUT_SRC) {
        objects += (2);
        script += (0, Two(Copy(1, 2), Put(1)));
      } else if (p.sc == SC_COPY_VS_DEL_SRC) {
        objects += (2);
        script += (0, Two(Copy(1, 2), Del(1)));
      } else if (p.sc == SC_COPY_VS_PUT_DST) {
        objects += (2);
        script += (0, Two(Copy(1, 2), Put(2)));
        script += (1, One(Del(1)));
      } else if (p.sc == SC_COPY_THEN_DELETES) {
        objects += (2);
        script += (0, One(Copy(1, 2)));
        script += (1, Two(Del(1), Del(2)));
      } else if (p.sc == SC_COPY_SELF_VS_PUT) {
        script += (0, Two(Copy(1, 1), Put(1)));
      } else if (p.sc == SC_COPY_MPU) {
        objects += (2);
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, Two(Copy(1, 2), Put(1)));
        script += (2, One(Del(2)));
      } else if (p.sc == SC_CRASH_COPY_RETRY) {
        objects += (2);
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Copy(1, 2)));
        script += (2, One(Complete(1)));
        script += (3, One(Del(2)));
      } else if (p.sc == SC_PUT_ONE) {
        script += (0, One(Put(1)));
      } else if (p.sc == SC_COPY_ONE) {
        objects += (2);
        script += (0, One(Copy(1, 2)));
        script += (1, One(Del(1)));
      } else if (p.sc == SC_LIST_VS_PUT) {
        script += (0, Two(Put(1), List()));
      } else if (p.sc == SC_LIST_VS_DEL) {
        script += (0, Two(Del(1), List()));
      } else if (p.sc == SC_LIST_VS_COMPLETE) {
        uploads += (1);
        script += (0, Two(Complete(1), List()));
      } else if (p.sc == SC_LIST_PUT_DEL) {
        script += (0, Three(Put(1), Del(1), List()));
      } else if (p.sc == SC_LIST_NEW_PUT) {
        script += (0, One(Del(1)));
        script += (1, Two(Put(1), List()));
      } else if (p.sc == SC_DEL_AFTER_RETRY) {
        // DeleteObject with the version id of request 2's completion: the
        // first request of a script is request 2
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Complete(1)));
        script += (2, One(Del(VKEY(1, 2))));
      } else if (p.sc == SC_PUT_THEN_ABORT) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Put(1)));
        script += (2, One(AbortMpu(1)));
      } else if (p.sc == SC_RESHARD_THEN_COMPLETE) {
        uploads += (1);
        script += (0, One(Reshard()));
        script += (1, One(Complete(1)));
      } else if (p.sc == SC_RESHARD_THEN_ABORT) {
        uploads += (1);
        script += (0, One(Reshard()));
        script += (1, One(AbortMpu(1)));
      } else if (p.sc == SC_COPY_SELF_VS_TAG) {
        script += (0, Two(Copy(1, 1), SetTags(1)));
      } else if (p.sc == SC_TAG_VS_PUT) {
        script += (0, Two(SetTags(1), Put(1)));
      } else if (p.sc == SC_TAG_THEN_COPY_SELF) {
        script += (0, One(SetTags(1)));
        script += (1, One(Copy(1, 1)));
      } else if (p.sc == SC_RESHARD_VS_PUTS) {
        script += (0, Three(Reshard(), Put(1), Put(1)));
      } else if (p.sc == SC_RESHARD_VS_DEL) {
        script += (0, Three(Reshard(), Del(1), Put(1)));
      } else if (p.sc == SC_RESHARD_VS_MPU) {
        uploads += (1);
        script += (0, Three(Reshard(), Complete(1), Reupload(1, 1, PARTETAG(1, 1))));
      } else if (p.sc == SC_CREATES) {
        objects -= (1);
        script += (0, Two(With(Put(1), IfNoneMatchAny()), With(Put(1), IfNoneMatchAny())));
      } else if (p.sc == SC_CREATE_VS_COMPLETE) {
        objects -= (1);
        uploads += (1);
        script += (0, Two(With(Put(1), IfNoneMatchAny()), With(Complete(1), IfNoneMatchAny())));
      } else if (p.sc == SC_IF_MATCH_VS_PUT) {
        script += (0, Two(With(Put(1), IfMatch(OLDWRITER(1))), Put(1)));
      } else if (p.sc == SC_MATCH_ANY_VS_MATCH) {
        script += (0, Two(With(Put(1), IfMatchAny()), With(Put(1), IfMatch(OLDWRITER(1)))));
      } else if (p.sc == SC_COND_DEL_VS_PUT) {
        script += (0, Two(With(Del(1), IfMatch(OLDWRITER(1))), Put(1)));
      } else if (p.sc == SC_COND_DEL_VS_MATCH) {
        script += (0, Two(With(Del(1), IfMatch(OLDWRITER(1))), With(Put(1), IfMatch(OLDWRITER(1)))));
      } else if (p.sc == SC_COND_COMPLETE_VS_PUT) {
        uploads += (1);
        script += (0, Two(With(Complete(1), IfMatch(OLDWRITER(1))), Put(1)));
      } else if (p.sc == SC_COND_DELS) {
        script += (0, Two(With(Del(1), IfMatch(OLDWRITER(1))), With(Del(1), IfMatch(OLDWRITER(1)))));
      } else if (p.sc == SC_INVALID_THEN_REUPLOAD) {
        uploads += (1);
        script += (0, One(Reupload(1, 1, PARTETAG(1, 1))));
        script += (1, One(CompleteList(1, PARTETAG(1, 1), 29)));
        script += (2, One(Reupload(1, 1, PARTETAG(1, 1))));
      } else if (p.sc == SC_RETRY_VS_TAG) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, Two(Complete(1), SetTags(1)));
      } else if (p.sc == SC_TAG_THEN_RETRY) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(SetTags(1)));
        script += (2, One(Complete(1)));
      } else if (p.sc == SC_TAG_THEN_ABORT) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(SetTags(1)));
        script += (2, One(AbortMpu(1)));
      } else if (p.sc == SC_COPY_SELF_THEN_RETRY) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Copy(1, 1)));
        script += (2, One(Complete(1)));
      } else if (p.sc == SC_COPY_SELF_THEN_ABORT) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Copy(1, 1)));
        script += (2, One(AbortMpu(1)));
      } else if (p.sc == SC_PUT_VS_RETRY) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, Two(Put(1), Complete(1)));
      } else if (p.sc == SC_DEL_VS_RETRY) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, Two(Del(1), Complete(1)));
      } else if (p.sc == SC_COMPLETE_COPY_PUT_VS_RETRY) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Copy(1, 2)));
        script += (2, Two(Put(1), Complete(1)));
        script += (3, One(Del(1)));
      } else if (p.sc == SC_COMPLETE_REUPLOAD_RETRY) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Reupload(1, 1, PARTETAG(1, 1))));
        script += (2, One(Complete(1)));
      } else if (p.sc == SC_COMPLETE_REUPLOAD_RETRY_VS_TAG) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(Reupload(1, 1, PARTETAG(1, 1))));
        script += (2, Two(Complete(1), SetTags(1)));
      } else if (p.sc == SC_PUT_RETRY) {
        script += (0, One(Put(1)));
        script += (1, One(Put(1)));
      } else if (p.sc == SC_COMPLETE_VS_TAG) {
        uploads += (1);
        script += (0, Two(Complete(1), SetTags(1)));
      } else if (p.sc == SC_PUT_VS_4TAGS) {
        ph += (0, Put(1));
        ph += (1, SetTags(1));
        ph += (2, SetTags(1));
        ph += (3, SetTags(1));
        ph += (4, SetTags(1));
        script += (0, ph);
      } else if (p.sc == SC_IF_MATCH_ONE) {
        script += (0, One(With(Put(1), IfMatch(OLDWRITER(1)))));
      } else if (p.sc == SC_IF_MATCH_VS_TAG) {
        script += (0, Two(With(Put(1), IfMatch(OLDWRITER(1))), SetTags(1)));
      } else if (p.sc == SC_TAGGED_COPY_SELF_VS_TAG) {
        initTags = 1;
        script += (0, Two(Copy(1, 1), SetTags(1)));
      } else if (p.sc == SC_DEL_VS_TAG) {
        script += (0, Two(Del(1), SetTags(1)));
      } else if (p.sc == SC_IF_NONE_MATCH_VS_PUT) {
        if ($) {
          objects -= (1);
        }
        etag = 999;
        if ($) {
          etag = OLDWRITER(1);
        }
        script += (0, Three(With(Put(1), IfNoneMatch(etag)), Put(1), Del(1)));
      } else if (p.sc == SC_LIST_DEL_PUTS) {
        ph += (0, Del(1));
        ph += (1, Put(1));
        ph += (2, Put(1));
        ph += (3, List());
        script += (0, ph);
      } else if (p.sc == SC_REUPLOAD_COMPLETE_REUPLOAD_RETRY) {
        uploads += (1);
        script += (0, One(Reupload(1, 1, PARTETAG(1, 1))));
        script += (1, One(Complete(1)));
        script += (2, One(Reupload(1, 1, PARTETAG(1, 1))));
        script += (3, One(Complete(1)));
      } else if (p.sc == SC_COPY_BYPASS_GC) {
        objects -= (1);
        script += (0, One(Put(1)));
        script += (1, One(Copy(1, 2)));
        script += (2, One(DelBypassGc(1)));
        script += (3, One(Del(2)));
      } else if (p.sc == SC_MPU_GET_PART) {
        uploads += (1);
        script += (0, One(Complete(1)));
        script += (1, One(GetPart(1, 1)));
      } else if (p.sc == SC_RESHARD_LIST_VS_PUT) {
        script += (0, Three(Reshard(), Put(1), List()));
      } else if (p.sc == SC_BI_LIST) {
        script += (0, One(BiList()));
      } else {
        objects += (2);
        twins = true;
        if (p.sc == SC_DEDUP_THEN_DELETES) {
          script += (0, One(Dedup(1, 2)));
          script += (1, Two(Del(1), Del(2)));
        } else if (p.sc == SC_DEDUP_VS_PUT_TGT) {
          script += (0, Two(Dedup(1, 2), Put(2)));
          script += (1, One(Del(1)));
        } else if (p.sc == SC_DEDUP_VS_DEL_TGT) {
          script += (0, Two(Dedup(1, 2), Del(2)));
          script += (1, One(Del(1)));
        } else if (p.sc == SC_DEDUP_VS_PUT_SRC) {
          script += (0, Two(Dedup(1, 2), Put(1)));
          script += (1, One(Del(2)));
        } else if (p.sc == SC_DEDUP_VS_ALL) {
          ph += (0, Dedup(1, 2));
          ph += (1, Put(2));
          ph += (2, Copy(2, 2));
          ph += (3, Del(2));
          script += (0, ph);
          script += (1, Two(Del(1), Del(2)));
        } else {
          script += (0, Two(Dedup(1, 2), Copy(2, 2)));
          script += (1, One(Del(1)));
        }
      }
      new Driver((cfg = p.cfg, init = (objects = objects, twins = twins, uploads = uploads, initTags = initTags),
                  script = script));
    }
  }
}

// PutObject over PutObject
machine TestPuts { start state Init { entry { new Scenario((cfg = Main(), sc = SC_PUTS)); } } }
machine TestPutsCancelKeepsVer {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestPutsNoIdTagGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.idTagGuard = false; new Scenario((cfg = c, sc = SC_PUTS)); } }
}

// a completion over the key, racing PutObject or another completion
machine TestPutVsComplete { start state Init { entry { new Scenario((cfg = Main(), sc = SC_PUT_VS_COMPLETE)); } } }
machine TestPutVsCompleteLoserGc {
  start state Init { entry { var c: tCfg; c = Main(); c.loserGcsParts = true; new Scenario((cfg = c, sc = SC_PUT_VS_COMPLETE)); } }
}
machine TestPutVsCompleteCancelSkipsRemoveObjs {
  start state Init { entry { var c: tCfg; c = Main(); c.loserGcsParts = true; c.cancelRemovesObjs = false; new Scenario((cfg = c, sc = SC_PUT_VS_COMPLETE)); } }
}
machine TestCompletes { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COMPLETES)); } } }
machine TestCompletesLoserGc {
  start state Init { entry { var c: tCfg; c = Main(); c.loserGcsParts = true; new Scenario((cfg = c, sc = SC_COMPLETES)); } }
}

// one upload completed three times at once
machine TestSameCompletes { start state Init { entry { new Scenario((cfg = Main(), sc = SC_SAME_COMPLETES)); } } }
machine TestSameCompletesLockLapses {
  start state Init { entry { var c: tCfg; c = Main(); c.lockHeld = false; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestSameCompletesReplayNoEtag {
  start state Init { entry { var c: tCfg; c = Main(); c.replayAnswersEtag = false; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}

// a part re-uploaded during the completion
machine TestReupload { start state Init { entry { new Scenario((cfg = Main(), sc = SC_REUPLOAD)); } } }
machine TestReuploadNoMetaVersionCheck {
  start state Init { entry { var c: tCfg; c = Main(); c.metaVersionCheck = false; new Scenario((cfg = c, sc = SC_REUPLOAD)); } }
}
machine TestReuploadHistoryNoSkip {
  start state Init { entry { var c: tCfg; c = Main(); c.historySkipsProcessed = false; new Scenario((cfg = c, sc = SC_REUPLOAD)); } }
}

// an abort during the completion
machine TestAbort { start state Init { entry { new Scenario((cfg = Main(), sc = SC_ABORT)); } } }
machine TestAbortNoLock {
  start state Init { entry { var c: tCfg; c = Main(); c.abortTakesLock = false; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestAbortLockLapses {
  start state Init { entry { var c: tCfg; c = Main(); c.lockHeld = false; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestLcAbort { start state Init { entry { new Scenario((cfg = Main(), sc = SC_LC_ABORT)); } } }
machine TestLcAbortTakesLock {
  start state Init { entry { var c: tCfg; c = Main(); c.lcTakesLock = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}

// a completion that leaves its meta object behind, then a retry or an abort
machine TestCrashThenRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestCrashThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestMetaDeleteFailsThenRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestMetaDeleteFailsThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestCrashThenRetrySparesHead {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.gcSparesHead = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestCrashThenAbortSparesHead {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.gcSparesHead = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestCrashPutThenRetrySparesHead {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.gcSparesHead = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}

// DeleteObject
machine TestDelVsPut { start state Init { entry { new Scenario((cfg = Main(), sc = SC_DEL_VS_PUT)); } } }
machine TestDelVsPutGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.deleteGuard = true; new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestDelsAndPut { start state Init { entry { new Scenario((cfg = Main(), sc = SC_DELS_AND_PUT)); } } }
machine TestDelsAndPutCancelKeepsVer {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; new Scenario((cfg = c, sc = SC_DELS_AND_PUT)); } }
}
machine TestDelVsComplete { start state Init { entry { new Scenario((cfg = Main(), sc = SC_DEL_VS_COMPLETE)); } } }
machine TestDelVsCompleteGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.deleteGuard = true; c.loserGcsParts = true; new Scenario((cfg = c, sc = SC_DEL_VS_COMPLETE)); } }
}

// CopyObject sharing the source's tail
machine TestCopyVsPutSrc { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COPY_VS_PUT_SRC)); } } }
machine TestCopyVsPutSrcNoRefs {
  start state Init { entry { var c: tCfg; c = Main(); c.copyTakesRefs = false; new Scenario((cfg = c, sc = SC_COPY_VS_PUT_SRC)); } }
}
machine TestCopyVsDelSrc { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COPY_VS_DEL_SRC)); } } }
machine TestCopyVsPutDst { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COPY_VS_PUT_DST)); } } }
machine TestCopyVsPutDstDropRefs {
  start state Init { entry { var c: tCfg; c = Main(); c.copyLoserDropsRefs = true; new Scenario((cfg = c, sc = SC_COPY_VS_PUT_DST)); } }
}
machine TestCopyThenDeletes { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COPY_THEN_DELETES)); } } }
machine TestCopySelfVsPut { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COPY_SELF_VS_PUT)); } } }
machine TestCopySelfVsPutGuarded {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; new Scenario((cfg = c, sc = SC_COPY_SELF_VS_PUT)); } }
}
machine TestCopyMpu { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COPY_MPU)); } } }
machine TestCrashCopyRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_CRASH_COPY_RETRY)); } }
}

// an index completion that fails after the head write
machine TestIxFailPut {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_ONE)); } }
}
machine TestIxFailCopy {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COPY_ONE)); } }
}
machine TestIxFailRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestIxKeepsWritePut {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailKeepsWrite = true; new Scenario((cfg = c, sc = SC_PUT_ONE)); } }
}
machine TestIxKeepsWriteCopy {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailKeepsWrite = true; new Scenario((cfg = c, sc = SC_COPY_ONE)); } }
}
machine TestIxKeepsWriteRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailKeepsWrite = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}

// a bucket listing's repair
machine TestListVsPut { start state Init { entry { new Scenario((cfg = Main(), sc = SC_LIST_VS_PUT)); } } }
machine TestListVsDel { start state Init { entry { new Scenario((cfg = Main(), sc = SC_LIST_VS_DEL)); } } }
machine TestListVsComplete { start state Init { entry { new Scenario((cfg = Main(), sc = SC_LIST_VS_COMPLETE)); } } }
machine TestListVsPutSlowWriter {
  start state Init { entry { var c: tCfg; c = Main(); c.writersPrompt = false; new Scenario((cfg = c, sc = SC_LIST_VS_PUT)); } }
}

// dedup of key 2's object onto key 1's, which holds the same bytes
machine TestDedupThenDeletes { start state Init { entry { new Scenario((cfg = Main(), sc = SC_DEDUP_THEN_DELETES)); } } }
machine TestDedupVsPutTgt { start state Init { entry { new Scenario((cfg = Main(), sc = SC_DEDUP_VS_PUT_TGT)); } } }
machine TestDedupVsDelTgt { start state Init { entry { new Scenario((cfg = Main(), sc = SC_DEDUP_VS_DEL_TGT)); } } }
machine TestDedupVsDelTgtGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.deleteGuard = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_DEL_TGT)); } }
}
machine TestDedupVsPutSrc { start state Init { entry { new Scenario((cfg = Main(), sc = SC_DEDUP_VS_PUT_SRC)); } } }
machine TestDedupVsCopySelf { start state Init { entry { new Scenario((cfg = Main(), sc = SC_DEDUP_VS_COPY_SELF)); } } }
machine TestDedupVsCopySelfGuarded {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_COPY_SELF)); } }
}

// a bucket reshard racing writes
machine TestReshardVsPuts { start state Init { entry { new Scenario((cfg = Main(), sc = SC_RESHARD_VS_PUTS)); } } }
machine TestReshardVsDel { start state Init { entry { new Scenario((cfg = Main(), sc = SC_RESHARD_VS_DEL)); } } }
machine TestReshardVsMpu { start state Init { entry { new Scenario((cfg = Main(), sc = SC_RESHARD_VS_MPU)); } } }
machine TestReshardNoLog {
  start state Init { entry { var c: tCfg; c = Main(); c.reshardLogs = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestReshardNoCheckExisting {
  start state Init { entry { var c: tCfg; c = Main(); c.reshardCheckExisting = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestReshardOldShardsOpen {
  start state Init { entry { var c: tCfg; c = Main(); c.oldShardsBlocked = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}

// conditional requests
machine TestCreates { start state Init { entry { new Scenario((cfg = Main(), sc = SC_CREATES)); } } }
machine TestCreateVsComplete { start state Init { entry { new Scenario((cfg = Main(), sc = SC_CREATE_VS_COMPLETE)); } } }
machine TestCreateVsCompleteKeepsParts {
  start state Init { entry { var c: tCfg; c = Main(); c.refusedKeepsParts = true; new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestIfMatchVsPut { start state Init { entry { new Scenario((cfg = Main(), sc = SC_IF_MATCH_VS_PUT)); } } }
machine TestIfMatchVsPutNoIdTagGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.idTagGuard = false; new Scenario((cfg = c, sc = SC_IF_MATCH_VS_PUT)); } }
}
machine TestMatchAnyVsMatch { start state Init { entry { new Scenario((cfg = Main(), sc = SC_MATCH_ANY_VS_MATCH)); } } }
machine TestMatchAnyVsMatchLossFails {
  start state Init { entry { var c: tCfg; c = Main(); c.condLossFails = true; new Scenario((cfg = c, sc = SC_MATCH_ANY_VS_MATCH)); } }
}
machine TestCondDelVsPut { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COND_DEL_VS_PUT)); } } }
machine TestCondDelVsPutGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.deleteGuard = true; new Scenario((cfg = c, sc = SC_COND_DEL_VS_PUT)); } }
}
machine TestCondDelVsMatch { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COND_DEL_VS_MATCH)); } } }
machine TestCondDelVsMatchGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.deleteGuard = true; new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestCondDelVsMatchLossFails {
  start state Init { entry { var c: tCfg; c = Main(); c.deleteGuard = true; c.condLossFails = true; new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestCondCompleteVsPut { start state Init { entry { new Scenario((cfg = Main(), sc = SC_COND_COMPLETE_VS_PUT)); } } }

// the seven fixes proposed upstream (see the README), together: every scenario, and every scenario
// with index completions that may fail
fun Fixed(): tCfg {
  var c: tCfg;
  c = Main();
  c.cancelKeepsVer = true;
  c.lcTakesLock = true;
  c.loserGcsParts = true;
  c.deleteGuard = true;
  c.copyLoserDropsRefs = true;
  c.copySelfGuardsSource = true;
  c.ixFailKeepsWrite = true;
  return c;
}
machine TestFixedPuts {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestFixedPutOne {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_PUT_ONE)); } }
}
machine TestFixedPutVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_PUT_VS_COMPLETE)); } }
}
machine TestFixedCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COMPLETES)); } }
}
machine TestFixedSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestFixedReupload {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_REUPLOAD)); } }
}
machine TestFixedAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestFixedLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestFixedRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestFixedThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestFixedPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestFixedDelVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestFixedDelsAndPut {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_DELS_AND_PUT)); } }
}
machine TestFixedDelVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_DEL_VS_COMPLETE)); } }
}
machine TestFixedCopyOne {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COPY_ONE)); } }
}
machine TestFixedCopyVsPutSrc {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COPY_VS_PUT_SRC)); } }
}
machine TestFixedCopyVsDelSrc {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COPY_VS_DEL_SRC)); } }
}
machine TestFixedCopyVsPutDst {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COPY_VS_PUT_DST)); } }
}
machine TestFixedCopyThenDeletes {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COPY_THEN_DELETES)); } }
}
machine TestFixedCopySelfVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COPY_SELF_VS_PUT)); } }
}
machine TestFixedCopyMpu {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COPY_MPU)); } }
}
machine TestFixedCrashCopyRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_CRASH_COPY_RETRY)); } }
}
machine TestFixedListVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_LIST_VS_PUT)); } }
}
machine TestFixedListVsDel {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_LIST_VS_DEL)); } }
}
machine TestFixedListVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_LIST_VS_COMPLETE)); } }
}
machine TestFixedDedupThenDeletes {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_DEDUP_THEN_DELETES)); } }
}
machine TestFixedDedupVsPutTgt {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_DEDUP_VS_PUT_TGT)); } }
}
machine TestFixedDedupVsDelTgt {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_DEDUP_VS_DEL_TGT)); } }
}
machine TestFixedDedupVsPutSrc {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_DEDUP_VS_PUT_SRC)); } }
}
machine TestFixedDedupVsCopySelf {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_DEDUP_VS_COPY_SELF)); } }
}
machine TestFixedReshardVsPuts {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestFixedReshardVsDel {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestFixedReshardVsMpu {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestFixedIxPuts {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestFixedIxPutOne {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_ONE)); } }
}
machine TestFixedIxPutVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_VS_COMPLETE)); } }
}
machine TestFixedIxCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COMPLETES)); } }
}
machine TestFixedIxSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestFixedIxReupload {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_REUPLOAD)); } }
}
machine TestFixedIxAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestFixedIxLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestFixedIxRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestFixedIxThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestFixedIxPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestFixedIxDelVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestFixedIxDelsAndPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_DELS_AND_PUT)); } }
}
machine TestFixedIxDelVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_VS_COMPLETE)); } }
}
machine TestFixedIxCopyOne {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COPY_ONE)); } }
}
machine TestFixedIxCopyVsPutSrc {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COPY_VS_PUT_SRC)); } }
}
machine TestFixedIxCopyVsDelSrc {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COPY_VS_DEL_SRC)); } }
}
machine TestFixedIxCopyVsPutDst {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COPY_VS_PUT_DST)); } }
}
machine TestFixedIxCopyThenDeletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COPY_THEN_DELETES)); } }
}
machine TestFixedIxCopySelfVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COPY_SELF_VS_PUT)); } }
}
machine TestFixedIxCopyMpu {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COPY_MPU)); } }
}
machine TestFixedIxCrashCopyRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_CRASH_COPY_RETRY)); } }
}
machine TestFixedIxListVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_LIST_VS_PUT)); } }
}
machine TestFixedIxListVsDel {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_LIST_VS_DEL)); } }
}
machine TestFixedIxListVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_LIST_VS_COMPLETE)); } }
}
machine TestFixedIxDedupThenDeletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_DEDUP_THEN_DELETES)); } }
}
machine TestFixedIxDedupVsPutTgt {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_PUT_TGT)); } }
}
machine TestFixedIxDedupVsDelTgt {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_DEL_TGT)); } }
}
machine TestFixedIxDedupVsPutSrc {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_PUT_SRC)); } }
}
machine TestFixedIxDedupVsCopySelf {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_COPY_SELF)); } }
}
machine TestFixedIxReshardVsPuts {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestFixedIxReshardVsDel {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestFixedIxReshardVsMpu {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}

// proposed fixes for findings 3 and 11, with the seven fixes on
machine TestStallListVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; new Scenario((cfg = c, sc = SC_LIST_VS_PUT)); } }
}
machine TestStallListVsDel {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; new Scenario((cfg = c, sc = SC_LIST_VS_DEL)); } }
}
machine TestStallListVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; new Scenario((cfg = c, sc = SC_LIST_VS_COMPLETE)); } }
}
machine TestStallListPutDel {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; new Scenario((cfg = c, sc = SC_LIST_PUT_DEL)); } }
}
machine TestStallListNewPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; new Scenario((cfg = c, sc = SC_LIST_NEW_PUT)); } }
}
machine TestRelinkListVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; c.lateCompleteRelinks = true; new Scenario((cfg = c, sc = SC_LIST_VS_PUT)); } }
}
machine TestRelinkListVsDel {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; c.lateCompleteRelinks = true; new Scenario((cfg = c, sc = SC_LIST_VS_DEL)); } }
}
machine TestRelinkListVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; c.lateCompleteRelinks = true; new Scenario((cfg = c, sc = SC_LIST_VS_COMPLETE)); } }
}
machine TestRelinkListPutDel {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; c.lateCompleteRelinks = true; new Scenario((cfg = c, sc = SC_LIST_PUT_DEL)); } }
}
machine TestRelinkListNewPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; c.lateCompleteRelinks = true; new Scenario((cfg = c, sc = SC_LIST_NEW_PUT)); } }
}
machine TestMarkCrashRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestMarkCrashThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestMarkCrashPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestMarkCrashCrashCopyRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_CRASH_COPY_RETRY)); } }
}
machine TestMarkCrashSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestMarkCrashAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestMarkCrashLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestMarkMetaDelRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestMarkMetaDelThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestMarkMetaDelPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestMarkMetaDelCrashCopyRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_CRASH_COPY_RETRY)); } }
}
machine TestMarkMetaDelSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestMarkMetaDelAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestMarkMetaDelLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestMarkLapseAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.lockHeld = false; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestMarkLapseLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.lockHeld = false; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestMarkLapseSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.lockHeld = false; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestFixedCreates {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_CREATES)); } }
}
machine TestFixedIxCreates {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_CREATES)); } }
}
machine TestFixedCreateVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestFixedIxCreateVsComplete {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestFixedIfMatchVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_IF_MATCH_VS_PUT)); } }
}
machine TestFixedIxIfMatchVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_IF_MATCH_VS_PUT)); } }
}
machine TestFixedMatchAnyVsMatch {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_MATCH_ANY_VS_MATCH)); } }
}
machine TestFixedIxMatchAnyVsMatch {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_MATCH_ANY_VS_MATCH)); } }
}
machine TestFixedCondDelVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COND_DEL_VS_PUT)); } }
}
machine TestFixedIxCondDelVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COND_DEL_VS_PUT)); } }
}
machine TestFixedCondDelVsMatch {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestFixedIxCondDelVsMatch {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestFixedCondCompleteVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); new Scenario((cfg = c, sc = SC_COND_COMPLETE_VS_PUT)); } }
}
machine TestFixedIxCondCompleteVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COND_COMPLETE_VS_PUT)); } }
}
// the seven fixes proposed upstream, and the two for conditional requests
fun FixedCond(): tCfg {
  var c: tCfg;
  c = Fixed();
  c.condLossFails = true;
  c.refusedKeepsParts = true;
  return c;
}
machine TestCondFixedCreates {
  start state Init { entry { var c: tCfg; c = FixedCond(); new Scenario((cfg = c, sc = SC_CREATES)); } }
}
machine TestCondFixedIxCreates {
  start state Init { entry { var c: tCfg; c = FixedCond(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_CREATES)); } }
}
machine TestCondFixedCreateVsComplete {
  start state Init { entry { var c: tCfg; c = FixedCond(); new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestCondFixedIxCreateVsComplete {
  start state Init { entry { var c: tCfg; c = FixedCond(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestCondFixedIfMatchVsPut {
  start state Init { entry { var c: tCfg; c = FixedCond(); new Scenario((cfg = c, sc = SC_IF_MATCH_VS_PUT)); } }
}
machine TestCondFixedIxIfMatchVsPut {
  start state Init { entry { var c: tCfg; c = FixedCond(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_IF_MATCH_VS_PUT)); } }
}
machine TestCondFixedMatchAnyVsMatch {
  start state Init { entry { var c: tCfg; c = FixedCond(); new Scenario((cfg = c, sc = SC_MATCH_ANY_VS_MATCH)); } }
}
machine TestCondFixedIxMatchAnyVsMatch {
  start state Init { entry { var c: tCfg; c = FixedCond(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_MATCH_ANY_VS_MATCH)); } }
}
machine TestCondFixedCondDelVsPut {
  start state Init { entry { var c: tCfg; c = FixedCond(); new Scenario((cfg = c, sc = SC_COND_DEL_VS_PUT)); } }
}
machine TestCondFixedIxCondDelVsPut {
  start state Init { entry { var c: tCfg; c = FixedCond(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COND_DEL_VS_PUT)); } }
}
machine TestCondFixedCondDelVsMatch {
  start state Init { entry { var c: tCfg; c = FixedCond(); new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestCondFixedIxCondDelVsMatch {
  start state Init { entry { var c: tCfg; c = FixedCond(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestCondFixedCondCompleteVsPut {
  start state Init { entry { var c: tCfg; c = FixedCond(); new Scenario((cfg = c, sc = SC_COND_COMPLETE_VS_PUT)); } }
}
machine TestCondFixedIxCondCompleteVsPut {
  start state Init { entry { var c: tCfg; c = FixedCond(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COND_COMPLETE_VS_PUT)); } }
}

// S3 answers (S3Answers): on main, with fixes alone, and with every
// fix: the nine of FixedCond(), the completion record, and the two
// proposed for S3's answers
fun AnsFixed(): tCfg {
  var c: tCfg;
  c = FixedCond();
  c.condDelNoKey = true;
  c.historyAfterHead = true;
  return c;
}
machine TestAnsPuts {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestAnsPutVsComplete {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_PUT_VS_COMPLETE)); } }
}
machine TestAnsCompletes {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COMPLETES)); } }
}
machine TestAnsSameCompletes {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestAnsReupload {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_REUPLOAD)); } }
}
machine TestAnsAbort {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestAnsLcAbort {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestAnsRetry {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestAnsThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestAnsPutThenRetry {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestAnsDelVsPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestAnsDelsAndPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_DELS_AND_PUT)); } }
}
machine TestAnsDelVsComplete {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_DEL_VS_COMPLETE)); } }
}
machine TestAnsCopyVsPutSrc {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COPY_VS_PUT_SRC)); } }
}
machine TestAnsCopyVsDelSrc {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COPY_VS_DEL_SRC)); } }
}
machine TestAnsCopySelfVsPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COPY_SELF_VS_PUT)); } }
}
machine TestAnsCopyMpu {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COPY_MPU)); } }
}
machine TestAnsListVsPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_LIST_VS_PUT)); } }
}
machine TestAnsCreates {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_CREATES)); } }
}
machine TestAnsCreateVsComplete {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestAnsIfMatchVsPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_IF_MATCH_VS_PUT)); } }
}
machine TestAnsMatchAnyVsMatch {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_MATCH_ANY_VS_MATCH)); } }
}
machine TestAnsCondDelVsPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COND_DEL_VS_PUT)); } }
}
machine TestAnsCondDelVsMatch {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestAnsCondCompleteVsPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COND_COMPLETE_VS_PUT)); } }
}
machine TestAnsCondDels {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COND_DELS)); } }
}
machine TestAnsInvalidThenReupload {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_INVALID_THEN_REUPLOAD)); } }
}
machine TestAnsIxFailPut {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_ONE)); } }
}
machine TestAnsIxFailRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestAnsGuardCondDelVsMatch {
  start state Init { entry { var c: tCfg; c = Main(); c.deleteGuard = true; new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestAnsTakesLockLcAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.lcTakesLock = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestAnsLossFailsIfMatchVsPut {
  start state Init { entry { var c: tCfg; c = Main(); c.condLossFails = true; new Scenario((cfg = c, sc = SC_IF_MATCH_VS_PUT)); } }
}
machine TestAnsLossFailsCondCompleteVsPut {
  start state Init { entry { var c: tCfg; c = Main(); c.condLossFails = true; new Scenario((cfg = c, sc = SC_COND_COMPLETE_VS_PUT)); } }
}
machine TestAnsNoKeyCondDels {
  start state Init { entry { var c: tCfg; c = Main(); c.condDelNoKey = true; new Scenario((cfg = c, sc = SC_COND_DELS)); } }
}
machine TestAnsHistoryInvalidThenReupload {
  start state Init { entry { var c: tCfg; c = Main(); c.historyAfterHead = true; new Scenario((cfg = c, sc = SC_INVALID_THEN_REUPLOAD)); } }
}
machine TestAnsFixedPuts {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestAnsFixedPutVsComplete {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_PUT_VS_COMPLETE)); } }
}
machine TestAnsFixedCompletes {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_COMPLETES)); } }
}
machine TestAnsFixedSameCompletes {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestAnsFixedReupload {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_REUPLOAD)); } }
}
machine TestAnsFixedAbort {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestAnsFixedLcAbort {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestAnsFixedRetry {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestAnsFixedThenAbort {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestAnsFixedPutThenRetry {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestAnsFixedDelVsPut {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestAnsFixedDelsAndPut {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_DELS_AND_PUT)); } }
}
machine TestAnsFixedDelVsComplete {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_DEL_VS_COMPLETE)); } }
}
machine TestAnsFixedCopyVsDelSrc {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_COPY_VS_DEL_SRC)); } }
}
machine TestAnsFixedCopyMpu {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_COPY_MPU)); } }
}
machine TestAnsFixedReshardVsMpu {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestAnsFixedCreates {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_CREATES)); } }
}
machine TestAnsFixedCreateVsComplete {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestAnsFixedIfMatchVsPut {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_IF_MATCH_VS_PUT)); } }
}
machine TestAnsFixedMatchAnyVsMatch {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_MATCH_ANY_VS_MATCH)); } }
}
machine TestAnsFixedCondDelVsPut {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_COND_DEL_VS_PUT)); } }
}
machine TestAnsFixedCondDelVsMatch {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_COND_DEL_VS_MATCH)); } }
}
machine TestAnsFixedCondCompleteVsPut {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_COND_COMPLETE_VS_PUT)); } }
}
machine TestAnsFixedCondDels {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_COND_DELS)); } }
}
machine TestAnsFixedInvalidThenReupload {
  start state Init { entry { var c: tCfg; c = AnsFixed(); new Scenario((cfg = c, sc = SC_INVALID_THEN_REUPLOAD)); } }
}
machine TestAnsFixedIxPutVsComplete {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_VS_COMPLETE)); } }
}
machine TestAnsFixedIxCompletes {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COMPLETES)); } }
}
machine TestAnsFixedIxSameCompletes {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestAnsFixedIxReupload {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_REUPLOAD)); } }
}
machine TestAnsFixedIxRetry {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestAnsFixedIxCreateVsComplete {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestAnsFixedIxCondCompleteVsPut {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COND_COMPLETE_VS_PUT)); } }
}
machine TestAnsFixedIxCondDels {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_COND_DELS)); } }
}
machine TestAnsFixedIxInvalidThenReupload {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.ixCompleteMayFail = true; new Scenario((cfg = c, sc = SC_INVALID_THEN_REUPLOAD)); } }
}
machine TestAnsFixedMarkCrashRetry {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestAnsFixedMarkCrashThenAbort {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestAnsFixedMarkCrashInvalidThenReupload {
  start state Init { entry { var c: tCfg; c = AnsFixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_INVALID_THEN_REUPLOAD)); } }
}

// versioned buckets: the completion record (finding 3) with versioning
// enabled (VE) or suspended (VS); the record skipped as in the PR (Pr),
// checked against the current version (Cur), or naming its instance (Inst)
machine TestVEPuts {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestVEDelVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestVERetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVEDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVEPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVSPuts {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestVSDelVsPut {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestVSRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVSDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVSPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestMarkCrashDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestMarkCrashPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestMarkMetaDelDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestMarkMetaDelPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completionMark = true; c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVEPrCrashRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVEPrCrashThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVEPrCrashPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVEPrCrashSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVEPrCrashAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVEPrCrashLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVEPrCrashDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVEPrCrashPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVEPrMetaDelRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVEPrMetaDelThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVEPrMetaDelPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVEPrMetaDelSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVEPrMetaDelAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVEPrMetaDelLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVEPrMetaDelDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVEPrMetaDelPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVECurCrashRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVECurCrashThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVECurCrashPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVECurCrashSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVECurCrashAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVECurCrashLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVECurCrashDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVECurCrashPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVECurMetaDelRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVECurMetaDelThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVECurMetaDelPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVECurMetaDelSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVECurMetaDelAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVECurMetaDelLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVECurMetaDelDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVECurMetaDelPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVEInstCrashRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVEInstCrashThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVEInstCrashPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVEInstCrashSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVEInstCrashAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVEInstCrashLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVEInstCrashDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVEInstCrashPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVEInstMetaDelRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVEInstMetaDelThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVEInstMetaDelPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVEInstMetaDelSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVEInstMetaDelAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVEInstMetaDelLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVEInstMetaDelDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVEInstMetaDelPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_ENABLED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVSPrCrashRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVSPrCrashThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVSPrCrashPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVSPrCrashSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVSPrCrashAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVSPrCrashLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVSPrCrashDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVSPrCrashPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVSPrMetaDelRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVSPrMetaDelThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVSPrMetaDelPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVSPrMetaDelSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVSPrMetaDelAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVSPrMetaDelLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVSPrMetaDelDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVSPrMetaDelPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_SKIP(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVSCurCrashRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVSCurCrashThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVSCurCrashPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVSCurCrashSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVSCurCrashAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVSCurCrashLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVSCurCrashDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVSCurCrashPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVSCurMetaDelRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVSCurMetaDelThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVSCurMetaDelPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVSCurMetaDelSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVSCurMetaDelAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVSCurMetaDelLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVSCurMetaDelDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVSCurMetaDelPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_CURRENT(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVSInstCrashRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVSInstCrashThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVSInstCrashPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVSInstCrashSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVSInstCrashAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVSInstCrashLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVSInstCrashDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVSInstCrashPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.completeMayCrash = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}
machine TestVSInstMetaDelRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestVSInstMetaDelThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestVSInstMetaDelPutThenRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestVSInstMetaDelSameCompletes {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestVSInstMetaDelAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestVSInstMetaDelLcAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_LC_ABORT)); } }
}
machine TestVSInstMetaDelDelAfterRetry {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestVSInstMetaDelPutThenAbort {
  start state Init { entry { var c: tCfg; c = Fixed(); c.versioning = VER_SUSPENDED(); c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.metaDeleteMayFail = true; new Scenario((cfg = c, sc = SC_PUT_THEN_ABORT)); } }
}

// sharding: a reshard between layouts of one or two shards, hashed (H) or
// ordered (O); entries copied by their object's name (Obj) or by their index
// key name (Idx, PR 70053)
machine TestShH1H2ObjVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1H2ObjVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShH1H2ObjVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShH1H2ObjThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1H2ObjThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShH1H2ObjVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1H2ObjVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1H2ObjVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1H2ObjVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1H2IdxVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1H2IdxVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShH1H2IdxVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShH1H2IdxThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1H2IdxThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShH1H2IdxVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1H2IdxVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1H2IdxVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1H2IdxVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2H2ObjVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2H2ObjVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShH2H2ObjVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShH2H2ObjThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2H2ObjThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShH2H2ObjVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2H2ObjVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2H2ObjVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2H2ObjVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2H2IdxVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2H2IdxVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShH2H2IdxVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShH2H2IdxThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2H2IdxThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShH2H2IdxVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2H2IdxVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2H2IdxVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2H2IdxVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2O2ObjVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2O2ObjVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShH2O2ObjVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShH2O2ObjThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2O2ObjThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShH2O2ObjVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2O2ObjVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2O2ObjVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2O2ObjVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2O2IdxVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2O2IdxVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShH2O2IdxVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShH2O2IdxThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2O2IdxThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShH2O2IdxVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2O2IdxVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH2O2IdxVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH2O2IdxVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShO2H2ObjVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShO2H2ObjVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShO2H2ObjVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShO2H2ObjThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShO2H2ObjThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShO2H2ObjVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShO2H2ObjVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShO2H2ObjVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShO2H2ObjVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShO2H2IdxVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShO2H2IdxVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShO2H2IdxVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShO2H2IdxThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShO2H2IdxThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShO2H2IdxVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShO2H2IdxVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShO2H2IdxVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShO2H2IdxVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 2; c.srcOrdered = true; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1O2ObjVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1O2ObjVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShH1O2ObjVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShH1O2ObjThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1O2ObjThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShH1O2ObjVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1O2ObjVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1O2ObjVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1O2ObjVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = false; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1O2IdxVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1O2IdxVsDel {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}
machine TestShH1O2IdxVsMpu {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_MPU)); } }
}
machine TestShH1O2IdxThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1O2IdxThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; new Scenario((cfg = c, sc = SC_RESHARD_THEN_ABORT)); } }
}
machine TestShH1O2IdxVEVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1O2IdxVEThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; c.versioning = VER_ENABLED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1O2IdxVSVsPuts {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestShH1O2IdxVSThenComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = true; c.reshardByIndexName = true; c.versioning = VER_SUSPENDED(); new Scenario((cfg = c, sc = SC_RESHARD_THEN_COMPLETE)); } }
}
machine TestShH1H2ObjVsDelGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.srcShards = 1; c.srcOrdered = false; c.dstShards = 2; c.dstOrdered = false; c.reshardByIndexName = false; c.deleteGuard = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_DEL)); } }
}

// attribute updates: a copy onto itself, and a tagging update (set_attrs), on main
// (Main), with the copy guarded on the head it read (Guard, PR 72101), and with
// the guarded copy retried (Retry, proposed)
machine TestAttrMainVsTag {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COPY_SELF_VS_TAG)); } }
}
machine TestAttrMainTagVsPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_TAG_VS_PUT)); } }
}
machine TestAttrMainTagThenCopy {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_TAG_THEN_COPY_SELF)); } }
}
machine TestAttrMainVsPut {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_COPY_SELF_VS_PUT)); } }
}
machine TestAttrGuardVsTag {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; new Scenario((cfg = c, sc = SC_COPY_SELF_VS_TAG)); } }
}
machine TestAttrGuardTagVsPut {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; new Scenario((cfg = c, sc = SC_TAG_VS_PUT)); } }
}
machine TestAttrGuardTagThenCopy {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; new Scenario((cfg = c, sc = SC_TAG_THEN_COPY_SELF)); } }
}
machine TestAttrGuardVsPut {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; new Scenario((cfg = c, sc = SC_COPY_SELF_VS_PUT)); } }
}
machine TestAttrRetryVsTag {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_COPY_SELF_VS_TAG)); } }
}
machine TestAttrRetryTagVsPut {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_TAG_VS_PUT)); } }
}
machine TestAttrRetryTagThenCopy {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_TAG_THEN_COPY_SELF)); } }
}
machine TestAttrRetryVsPut {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_COPY_SELF_VS_PUT)); } }
}


// =========================================================================
// Cluster follow-up: PR #72098 (aa810a6085c), PR #74065, PR #72103, PR #75026
// =========================================================================

// Group 1: PR #74065 + PR #72098
machine TestC_74065_PutOne {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; new Scenario((cfg = c, sc = SC_PUT_ONE)); } }
}
machine TestC_74065_PutRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; new Scenario((cfg = c, sc = SC_PUT_RETRY)); } }
}
machine TestC_74065_CopyVsPutDst {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.copyLoserDropsRefs = true; new Scenario((cfg = c, sc = SC_COPY_VS_PUT_DST)); } }
}
machine TestC_74065_CopySelfVsTag {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_COPY_SELF_VS_TAG)); } }
}
machine TestC_74065_PutVsComplete {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_PUT_VS_COMPLETE)); } }
}
machine TestC_74065_CompleteVsTag {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_COMPLETE_VS_TAG)); } }
}
machine TestC_74065_OlhFailPut {
  start state Init { entry { var c: tCfg; c = Main(); c.versioning = VER_ENABLED(); c.olhLinkMayFail = true; c.ixFailReturnsErr = true; new Scenario((cfg = c, sc = SC_PUT_ONE)); } }
}
machine TestC_74065_OlhFailCopy {
  start state Init { entry { var c: tCfg; c = Main(); c.versioning = VER_ENABLED(); c.olhLinkMayFail = true; c.ixFailReturnsErr = true; c.copyLoserDropsRefs = true; new Scenario((cfg = c, sc = SC_COPY_ONE)); } }
}

// Group 2: Krunal's edge case & #72098 live-head guard
machine TestC_KrunalNoGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.loserGcsParts = true; c.loserChecksLiveHead = false; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}
machine TestC_KrunalWithGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}
machine TestC_KrunalWithGuardCrash {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}
machine TestC_CopyPutVsRetryGuard {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.copyLoserDropsRefs = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_COMPLETE_COPY_PUT_VS_RETRY)); } }
}

// Group 3: PR #74065 + PR #72103
machine TestC_74065_72103_RawRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.markClearChecksHeadWritten = false; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestC_74065_72103_RawAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.markClearChecksHeadWritten = false; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestC_74065_72103_FixedRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.markClearChecksHeadWritten = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestC_74065_72103_FixedAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.markClearChecksHeadWritten = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestC_74065_72103_RetryVsTag {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.markClearChecksHeadWritten = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}
machine TestC_72103_TagThenRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); new Scenario((cfg = c, sc = SC_TAG_THEN_RETRY)); } }
}
machine TestC_72103_TagThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); new Scenario((cfg = c, sc = SC_TAG_THEN_ABORT)); } }
}
machine TestC_72103_CopySelfThenAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_COPY_SELF_THEN_ABORT)); } }
}
machine TestC_74065_72103_OlhFailRaw {
  start state Init { entry { var c: tCfg; c = Main(); c.versioning = VER_ENABLED(); c.olhLinkMayFail = true; c.ixFailReturnsErr = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.markClearChecksHeadWritten = false; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestC_74065_72103_OlhFailFix {
  start state Init { entry { var c: tCfg; c = Main(); c.versioning = VER_ENABLED(); c.olhLinkMayFail = true; c.ixFailReturnsErr = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.markClearChecksHeadWritten = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}

// Group 4: PR #75026 + #74065 + #72098
machine TestC_75026_CrashRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestC_75026_CrashAbort {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; new Scenario((cfg = c, sc = SC_THEN_ABORT)); } }
}
machine TestC_75026_74065_RawRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.mpRecover75026 = true; c.markClearChecksHeadWritten = false; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestC_75026_74065_FixedRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.mpRecover75026 = true; c.markClearChecksHeadWritten = true; new Scenario((cfg = c, sc = SC_RETRY)); } }
}
machine TestC_75026_TagThenRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; new Scenario((cfg = c, sc = SC_TAG_THEN_RETRY)); } }
}
machine TestC_75026_CopySelfThenRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_COPY_SELF_THEN_RETRY)); } }
}
machine TestC_75026_PutThenRetryNoGcScan {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = false; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestC_75026_PutThenRetryGcScan {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; new Scenario((cfg = c, sc = SC_PUT_THEN_RETRY)); } }
}
machine TestC_75026_PutVsRetryGcScan {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; new Scenario((cfg = c, sc = SC_PUT_VS_RETRY)); } }
}
machine TestC_75026_DelVsRetryGcScan {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; c.deleteGuard = true; new Scenario((cfg = c, sc = SC_DEL_VS_RETRY)); } }
}
machine TestC_75026_ReuploadRetryMain {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; c.historyAfterHead = false; new Scenario((cfg = c, sc = SC_COMPLETE_REUPLOAD_RETRY)); } }
}
machine TestC_75026_ReuploadRetryHistAfter {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; c.historyAfterHead = true; new Scenario((cfg = c, sc = SC_COMPLETE_REUPLOAD_RETRY)); } }
}
machine TestC_75026_RetryVsTag {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.mpRecover75026 = true; c.markClearChecksHeadWritten = true; c.recoverScansGc = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}
machine TestC_75026_LockLapses {
  start state Init { entry { var c: tCfg; c = Main(); c.lockHeld = false; c.mpRecover75026 = true; c.recoverScansGc = true; new Scenario((cfg = c, sc = SC_SAME_COMPLETES)); } }
}
machine TestC_75026_VerOlhFailRaw {
  start state Init { entry { var c: tCfg; c = Main(); c.versioning = VER_ENABLED(); c.olhLinkMayFail = true; c.ixFailReturnsErr = true; c.mpRecover75026 = true; c.markClearChecksHeadWritten = false; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}
machine TestC_75026_VerOlhFailFix {
  start state Init { entry { var c: tCfg; c = Main(); c.versioning = VER_ENABLED(); c.olhLinkMayFail = true; c.ixFailReturnsErr = true; c.mpRecover75026 = true; c.markClearChecksHeadWritten = true; new Scenario((cfg = c, sc = SC_DEL_AFTER_RETRY)); } }
}

// Verify checkTailTag fix & isolated aa810a6085c meta.canceled path
machine TestC_72103_TagThenAbortTailTag {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.checkTailTag = true; new Scenario((cfg = c, sc = SC_TAG_THEN_ABORT)); } }
}
machine TestC_72103_CopySelfAbortTailTag {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.checkTailTag = true; c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_COPY_SELF_THEN_ABORT)); } }
}
machine TestC_75026_TagThenRetryTailTag {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; c.checkTailTag = true; new Scenario((cfg = c, sc = SC_TAG_THEN_RETRY)); } }
}
machine TestC_75026_CopySelfRetryTailTag {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; c.checkTailTag = true; c.copySelfGuardsSource = true; c.copySelfRetries = true; new Scenario((cfg = c, sc = SC_COPY_SELF_THEN_RETRY)); } }
}
machine TestC_75026_RetryVsTagTailTag {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.mpRecover75026 = true; c.markClearChecksHeadWritten = true; c.recoverScansGc = true; c.checkTailTag = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}
machine TestC_KrunalGuardSparesHead {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.gcSparesHead = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}
machine TestC_KrunalNoGuardSparesHead {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.gcSparesHead = true; c.loserGcsParts = true; c.loserChecksLiveHead = false; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}

machine TestC_72103_ReuploadRetryMain {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.completionMark = true; c.markVersioned = MV_INSTANCE(); c.historyAfterHead = false; new Scenario((cfg = c, sc = SC_COMPLETE_REUPLOAD_RETRY)); } }
}

// --- PR #74317: older-head retries, multi-RGW clock skew, and pre-head timeout ---
machine TestR_PutVsTagMain {
  start state Init { entry { var c: tCfg; c = Main(); new Scenario((cfg = c, sc = SC_TAG_VS_PUT)); } }
}
machine TestR_PutVsTag74317 {
  start state Init { entry { var c: tCfg; c = Main(); c.retryOlderHead = true; new Scenario((cfg = c, sc = SC_TAG_VS_PUT)); } }
}
machine TestR_PutVsTag4Exhausted {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.retryOlderHead = true; new Scenario((cfg = c, sc = SC_PUT_VS_4TAGS)); } }
}
machine TestR_PutVsTagClockSkew {
  start state Init { entry { var c: tCfg; c = Main(); c.retryOlderHead = true; c.clockSkew = true; new Scenario((cfg = c, sc = SC_TAG_VS_PUT)); } }
}
machine TestR_PreHeadTimeoutRaw {
  start state Init { entry { var c: tCfg; c = Main(); c.retryOlderHead = true; c.preHeadReadTimeout = true; c.cancelPreparedMapsTimeout = false; new Scenario((cfg = c, sc = SC_IF_MATCH_ONE)); } }
}
machine TestR_PreHeadTimeoutFix {
  start state Init { entry { var c: tCfg; c = Main(); c.retryOlderHead = true; c.preHeadReadTimeout = true; c.cancelPreparedMapsTimeout = true; new Scenario((cfg = c, sc = SC_IF_MATCH_ONE)); } }
}
machine TestR_74317_CondIfMatchVsTag {
  start state Init { entry { var c: tCfg; c = Main(); c.retryOlderHead = true; c.condLossFails = true; new Scenario((cfg = c, sc = SC_IF_MATCH_VS_TAG)); } }
}
machine TestR_74317_MpuRetryNo75026 {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; c.retryOlderHead = true; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}
machine TestR_74317_MpuRetryWith75026 {
  start state Init { entry { var c: tCfg; c = Main(); c.ixCompleteMayFail = true; c.ixFailReturnsErr = true; c.loserGcsParts = true; c.loserChecksLiveHead = true; c.retryOlderHead = true; c.mpRecover75026 = true; c.markClearChecksHeadWritten = true; c.checkTailTag = true; c.recoverScansGc = true; new Scenario((cfg = c, sc = SC_RETRY_VS_TAG)); } }
}

// --- Bug scrub cluster: #72579, #72101, #72945, #72109, #72102, #72116 x #75026 ---
machine TestB_72579_CopySelfPreGet {
  start state Init { entry { var c: tCfg; c = Main(); c.dedup72579PreGetStateWindow = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_COPY_SELF)); } }
}
machine TestB_72579_CopySelfStaleRetry {
  start state Init { entry { var c: tCfg; c = Main(); c.dedup72579StaleSrcRetry = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_COPY_SELF)); } }
}
machine TestB_72579_DedupRotateIdTagFix {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.delRetryOlderHead = true; c.copySelfGuardsSource = true; c.copySelfRetries = true; c.retryOlderHead = true; c.dedupRotatesIdTag = true; new Scenario((cfg = c, sc = SC_DEDUP_VS_ALL)); } }
}
machine TestB_72101_SelfCopyTagsMain {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; c.copySelfRetries = true; c.copySelfPrepopulatesTags = true; new Scenario((cfg = c, sc = SC_TAGGED_COPY_SELF_VS_TAG)); } }
}
machine TestB_72101_SelfCopyTagsFix {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; c.copySelfRetries = true; c.copySelfPrepopulatesTags = false; new Scenario((cfg = c, sc = SC_TAGGED_COPY_SELF_VS_TAG)); } }
}
machine TestB_72945_DelVsTagMain {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.delRetryOlderHead = false; new Scenario((cfg = c, sc = SC_DEL_VS_TAG)); } }
}
machine TestB_72945_DelVsTagFix {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.delRetryOlderHead = true; new Scenario((cfg = c, sc = SC_DEL_VS_TAG)); } }
}
machine TestB_72945_NonAtomicDelVsPut {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.delNonAtomicCaller = true; new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestB_72109_IfNoneMatchEtagMain {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.condLossFails = true; c.refusedKeepsParts = true; c.condIfNoneMatchEtagFix = false; new Scenario((cfg = c, sc = SC_IF_NONE_MATCH_VS_PUT)); } }
}
machine TestB_72109_IfNoneMatchEtagFix {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.condLossFails = true; c.refusedKeepsParts = true; c.condIfNoneMatchEtagFix = true; new Scenario((cfg = c, sc = SC_IF_NONE_MATCH_VS_PUT)); } }
}
machine TestB_72102_RelinkDelCatMain {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; c.lateCompleteRelinks = true; c.relinkSetsCategory = false; new Scenario((cfg = c, sc = SC_LIST_DEL_PUTS)); } }
}
machine TestB_72102_RelinkDelCatFix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.writersPrompt = false; c.lateCompleteRelinks = true; c.relinkSetsCategory = true; new Scenario((cfg = c, sc = SC_LIST_DEL_PUTS)); } }
}
machine TestB_72116_75026_RecoverLeak {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; c.historyAfterHead = true; c.recoverSendsFilteredHistory = false; new Scenario((cfg = c, sc = SC_REUPLOAD_COMPLETE_REUPLOAD_RETRY)); } }
}
machine TestB_72116_75026_RecoverFix {
  start state Init { entry { var c: tCfg; c = Main(); c.completeMayCrash = true; c.mpRecover75026 = true; c.recoverScansGc = true; c.historyAfterHead = true; c.recoverSendsFilteredHistory = true; new Scenario((cfg = c, sc = SC_REUPLOAD_COMPLETE_REUPLOAD_RETRY)); } }
}

// --- Historical pre-merge -> post-merge regression replay variations ---
// H2 (#70051 x #72101): pre-merge (no pre-copied RGW_ATTR_TAGS) vs post-merge (pre-copied stale tags)
machine TestH_70051_Pre {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; c.copySelfRetries = true; c.copySelfPrepopulatesTags = false; new Scenario((cfg = c, sc = SC_TAGGED_COPY_SELF_VS_TAG)); } }
}
machine TestH_70051_Post {
  start state Init { entry { var c: tCfg; c = Main(); c.copySelfGuardsSource = true; c.copySelfRetries = true; c.copySelfPrepopulatesTags = true; new Scenario((cfg = c, sc = SC_TAGGED_COPY_SELF_VS_TAG)); } }
}
// H3 (#63348): pre-merge (no delete ID_TAG guard -> DeleteObject not dropped by SetTags) vs post-merge (deleteGuard without tag retry)
machine TestH_63348_Pre {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = false; c.delRetryOlderHead = false; new Scenario((cfg = c, sc = SC_DEL_VS_TAG)); } }
}
machine TestH_63348_Post {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.delRetryOlderHead = false; new Scenario((cfg = c, sc = SC_DEL_VS_TAG)); } }
}
// H4 (#71588): pre-merge baseline vs post-merge non-* If-None-Match 412/409 bug (#72109)
machine TestH_71588_Pre {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.condLossFails = true; c.refusedKeepsParts = true; c.condIfNoneMatchEtagFix = true; new Scenario((cfg = c, sc = SC_IF_NONE_MATCH_VS_PUT)); } }
}
machine TestH_71588_Post {
  start state Init { entry { var c: tCfg; c = Main(); c.cancelKeepsVer = true; c.deleteGuard = true; c.condLossFails = true; c.refusedKeepsParts = true; c.condIfNoneMatchEtagFix = false; new Scenario((cfg = c, sc = SC_IF_NONE_MATCH_VS_PUT)); } }
}

// --- Held-out closed Redmine tracker replay variations (#81980, #82952) ---
// T5 (#81980): PR #56275 set_obj_attrs passes unloaded state.mtime+1ns -> fix #72993
machine TestT_81980_Pre {
  start state Init { entry { var c: tCfg; c = Main(); c.setAttrsUnloadedMtime = false; new Scenario((cfg = c, sc = SC_TAGGED_COPY_SELF_VS_TAG)); } }
}
machine TestT_81980_Post {
  start state Init { entry { var c: tCfg; c = Main(); c.setAttrsUnloadedMtime = true; new Scenario((cfg = c, sc = SC_TAGGED_COPY_SELF_VS_TAG)); } }
}
machine TestT_81980_Fix {
  start state Init { entry { var c: tCfg; c = Main(); c.setAttrsUnloadedMtime = false; new Scenario((cfg = c, sc = SC_TAGGED_COPY_SELF_VS_TAG)); } }
}
// T7 (#82952): PR #28421 cls_rgw_gc skips unexpired entry and trims FIFO head -> fix #73687
machine TestT_82952_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.gcSkipsUnexpiredInFifo = true; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestT_82952_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.gcSkipsUnexpiredInFifo = false; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
// T9 (#75534): PR #16732 CompleteMultipartUpload maps -ENOENT on missing upload to 500 -> fix #68186
machine TestT_75534_Pre {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completeEnoentReturns500 = false; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestT_75534_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completeEnoentReturns500 = true; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
machine TestT_75534_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.completeEnoentReturns500 = false; new Scenario((cfg = c, sc = SC_ABORT)); } }
}
// T10 (#72517): PR #63348 delete_obj leaves target->manifest null, skipping GC -> fix #64997
machine TestT_72517_Pre {
  start state Init { entry { var c: tCfg; c = Fixed(); c.delCompleteUnloadedManifest = false; new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestT_72517_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.delCompleteUnloadedManifest = true; new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
machine TestT_72517_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.delCompleteUnloadedManifest = false; new Scenario((cfg = c, sc = SC_DEL_VS_PUT)); } }
}
// T11 (#73076): PR #3160 CompleteMultipartUpload drops preconditions before write_meta -> fix #64830
machine TestT_73076_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.condLossFails = true; c.refusedKeepsParts = true; c.mpCompleteDropsCond = true; new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
machine TestT_73076_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.condLossFails = true; c.refusedKeepsParts = true; c.mpCompleteDropsCond = false; new Scenario((cfg = c, sc = SC_CREATE_VS_COMPLETE)); } }
}
// T12 (#68183): PR #3160 conditional PutObject returns 412 on missing object -> fix #63348
machine TestT_68183_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.condLossFails = true; c.refusedKeepsParts = true; c.condIfNoneMatchEtagFix = true; c.condPre63348MissingBug = true; new Scenario((cfg = c, sc = SC_IF_NONE_MATCH_VS_PUT)); } }
}
machine TestT_68183_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.condLossFails = true; c.refusedKeepsParts = true; c.condIfNoneMatchEtagFix = true; c.condPre63348MissingBug = false; new Scenario((cfg = c, sc = SC_IF_NONE_MATCH_VS_PUT)); } }
}
// T13 (#73348): PR #8679 remove_bypass_gc deletes shared tail bypassing cls_refcount -> fix #65772
machine TestT_73348_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.bypassGcUsesRefcount = false; new Scenario((cfg = c, sc = SC_COPY_BYPASS_GC)); } }
}
machine TestT_73348_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.bypassGcUsesRefcount = true; new Scenario((cfg = c, sc = SC_COPY_BYPASS_GC)); } }
}
// T14 (#76729): PR #439 unconditional _do_write_meta lost-race-as-success leaves mtime=0 -> fix #69033
machine TestT_76729_Pre {
  start state Init { entry { var c: tCfg; c = Fixed(); c.lostRaceSetsMtime = true; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestT_76729_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.lostRaceSetsMtime = false; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
machine TestT_76729_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.lostRaceSetsMtime = true; new Scenario((cfg = c, sc = SC_PUTS)); } }
}
// T15 (#74060): PR #50148 GetObject?partNumber overwrites MPU ETag with part ETag -> fix #65194
machine TestT_74060_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.mpTailPool = 1; c.getPartPreservesObjEtag = false; new Scenario((cfg = c, sc = SC_MPU_GET_PART)); } }
}
machine TestT_74060_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.mpTailPool = 1; c.getPartPreservesObjEtag = true; new Scenario((cfg = c, sc = SC_MPU_GET_PART)); } }
}
// T16 (#81780): PR #50148 get_part_obj_state looks up part head in default pool -> fix #72710
machine TestT_81780_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.mpTailPool = 1; c.partLookupUsesTailPool = false; new Scenario((cfg = c, sc = SC_MPU_GET_PART)); } }
}
machine TestT_81780_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.mpTailPool = 1; c.partLookupUsesTailPool = true; new Scenario((cfg = c, sc = SC_MPU_GET_PART)); } }
}
// T17 (#74144): PR #25142 deletes old shards; guard_reshard doesn't retry -ENOENT -> fix #66553
machine TestT_74144_Pre {
  start state Init { entry { var c: tCfg; c = Fixed(); c.reshardDeletesOldShards = false; c.guardReshardRetriesEnoent = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestT_74144_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.reshardDeletesOldShards = true; c.guardReshardRetriesEnoent = false; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
machine TestT_74144_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.reshardDeletesOldShards = true; c.guardReshardRetriesEnoent = true; new Scenario((cfg = c, sc = SC_RESHARD_VS_PUTS)); } }
}
// T18 (#82183): PR #15493 cls_rgw_suggest_changes lacks assert_exists + reshard guard -> fix #59609
machine TestT_82183_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.reshardDeletesOldShards = true; c.guardReshardRetriesEnoent = true; c.suggestGuardsReshard = false; new Scenario((cfg = c, sc = SC_RESHARD_LIST_VS_PUT)); } }
}
machine TestT_82183_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.reshardDeletesOldShards = true; c.guardReshardRetriesEnoent = true; c.suggestGuardsReshard = true; new Scenario((cfg = c, sc = SC_RESHARD_LIST_VS_PUT)); } }
}
// T19 (#74207): PR #42404 rgw_bi_list_op uses bi_entry_gt type order and loops on High plain -> fix #66623
machine TestT_74207_Post {
  start state Init { entry { var c: tCfg; c = Fixed(); c.biListUsesTypeOrder = true; new Scenario((cfg = c, sc = SC_BI_LIST)); } }
}
machine TestT_74207_Fix {
  start state Init { entry { var c: tCfg; c = Fixed(); c.biListUsesTypeOrder = false; new Scenario((cfg = c, sc = SC_BI_LIST)); } }
}

// ============================================================================
// Unscripted Nondeterministic P Chaos Drivers (choose(...))
// ============================================================================

// All existing fixes enabled together
fun AllFixed(): tCfg {
  var c: tCfg;
  c = AnsFixed();
  c.copySelfRetries = true;
  c.loserChecksLiveHead = true;
  c.ixFailReturnsErr = true;
  c.completionMark = true;
  c.markVersioned = MV_INSTANCE();
  c.markClearChecksHeadWritten = true;
  c.checkTailTag = true;
  c.recoverSendsFilteredHistory = true;
  c.retryOlderHead = true;
  c.cancelPreparedMapsTimeout = true;
  c.dedupRotatesIdTag = true;
  c.delRetryOlderHead = true;
  c.condIfNoneMatchEtagFix = true;
  c.relinkSetsCategory = true;
  c.lateCompleteRelinks = true;
  c.reshardDeletesOldShards = true;
  c.guardReshardRetriesEnoent = true;
  c.suggestGuardsReshard = true;
  c.completeReplayChecksCond = true;
  c.recoverRemovesAllParts = true;
  c.partUpdateChecksMark = true;
  return c;
}

machine RgwChaosDriver {
  var cfg: tCfg;
  var mode: int;          // 0 = Core (Put/Del/Copy/SelfCopy/Tags/Cond/List), 1 = MpuReshard
  var store: machine;
  var phasesLeft: int;
  var outstanding: int;
  var nextRid: int;
  var didReshard: bool;
  var phaseHasDedup: bool;
  var hasU2: bool;
  var postCheckDone: bool;
  var recentEtags: seq[int];

  fun PickKey(): int {
    return 1 + choose(2);
  }

  fun PickEtag(): int {
    var k: int;
    if (sizeof(recentEtags) > 0 && $) {
      return recentEtags[choose(sizeof(recentEtags))];
    }
    k = choose(3);
    if (k == 0) { return OLDWRITER(1); }
    else if (k == 1) { return OLDWRITER(2); }
    else { return 77; } // guaranteed non-matching ETag
  }

  fun PickCond(forDel: bool): tCond {
    var k: int;
    if (forDel) {
      k = choose(3);
      if (k == 0) { return default(tCond); }
      else if (k == 1) { return IfMatch(PickEtag()); }
      else { return IfMatchAny(); }
    }
    k = choose(5);
    if (k == 0) { return default(tCond); }
    else if (k == 1) { return IfMatch(PickEtag()); }
    else if (k == 2) { return IfMatchAny(); }
    else if (k == 3) { return IfNoneMatchAny(); }
    else { return IfNoneMatch(PickEtag()); }
  }

  fun PickUpload(): int {
    if (hasU2 && $) {
      return 2;
    }
    return 1;
  }

  fun RandCoreReq(): tReq {
    var k: int;
    var key: int;
    var src: int;
    key = PickKey();
    k = choose(9);
    if (k == 0) {
      return Put(key);
    } else if (k == 1) {
      return With(Put(key), PickCond(false));
    } else if (k == 2) {
      return Del(key);
    } else if (k == 3) {
      return With(Del(key), PickCond(true));
    } else if (k == 4) {
      return Copy(key, key); // Self-Copy
    } else if (k == 5) {
      src = 3 - key;
      return Copy(src, key); // Cross-key Copy
    } else if (k == 6) {
      return SetTags(key);
    } else if (k == 7) {
      if ($) {
        return List();
      }
      return BiList();
    } else {
      return DelBypassGc(key);
    }
  }

  fun RandMpuReshardReq(): tReq {
    var k: int;
    var u: int;
    var key: int;
    var et: int;
    var num: int;
    u = PickUpload();
    key = PickKey();
    k = choose(11);
    if (k == 0) {
      return Complete(u);
    } else if (k == 1) {
      return With(Complete(u), PickCond(false));
    } else if (k == 2) {
      num = 1 + choose(2);
      et = PARTETAG(u, num);
      if ($) {
        et = 19;
      }
      return Reupload(u, num, et);
    } else if (k == 3) {
      return AbortMpu(u);
    } else if (k == 4) {
      return LcAbortMpu(u);
    } else if (k == 5) {
      if (!didReshard) {
        didReshard = true;
        return Reshard();
      }
      return List();
    } else if (k == 6) {
      // src/rgw/driver/rados/rgw_dedup_cluster.cc:626-686: exclusive cls_lock on
      // dedup_shard_token serializes dedup workers on the same MD5 shard.
      if (!phaseHasDedup) {
        phaseHasDedup = true;
        if ($) {
          return Dedup(1, 2);
        }
        return Dedup(2, 1);
      }
      return Copy(1, 2);
    } else if (k == 7) {
      return Put(key);
    } else if (k == 8) {
      if ($) {
        return Del(key);
      }
      return Copy(1, 2);
    } else if (k == 9) {
      if ($) {
        return SetTags(key);
      }
      return Copy(key, key);
    } else {
      return List();
    }
  }

  fun SpawnOne(r: tReq) {
    if (r.kind == R_PUT) {
      if (sizeof(recentEtags) < 6) {
        recentEtags += (sizeof(recentEtags), nextRid);
      }
    } else if (r.kind == R_COMPLETE) {
      if (sizeof(recentEtags) < 6) {
        recentEtags += (sizeof(recentEtags), MPETAG(r.list));
      }
    }
    announce eLaunch, (rid = nextRid, req = r, input = 0);
    new Rgw((cfg = cfg, store = store, driver = this, rid = nextRid, req = r, input = 0));
    nextRid = nextRid + 1;
    outstanding = outstanding + 1;
  }

  fun LaunchNextPhase() {
    var nOps: int;
    var i: int;
    var r: tReq;

    if (phasesLeft > 0) {
      phasesLeft = phasesLeft - 1;
      phaseHasDedup = false;
      nOps = 2 + choose(2); // 2..3 concurrent ops per chaos phase
      i = 0;
      while (i < nOps) {
        if (mode == 0) {
          r = RandCoreReq();
        } else {
          r = RandMpuReshardReq();
        }
        SpawnOne(r);
        i = i + 1;
      }
      return;
    }

    if (mode == 1 && !postCheckDone) {
      postCheckDone = true;
      SpawnOne(GetPart(1, 1 + choose(2)));
      return;
    }

    send store, eQuiesce, this;
  }

  start state Run {
    entry (p: (cfg: tCfg, mode: int)) {
      var objects: set[int];
      var uploads: set[int];
      var twins: bool;
      var initTags: int;
      var initK: int;

      cfg = p.cfg;
      mode = p.mode;
      nextRid = FirstRid();
      phasesLeft = 3 + choose(3); // 3..5 concurrent chaos phases
      didReshard = false;
      postCheckDone = false;
      hasU2 = false;
      twins = false;
      initTags = 0;

      if (mode == 0) {
        initK = choose(4);
        if (initK == 0) {
          objects += (1);
        } else if (initK == 1) {
          objects += (1);
          objects += (2);
        } else if (initK == 2) {
          objects += (2);
        }
        // initK == 3: empty bucket (tests If-None-Match:* creates)
        twins = $;
        initTags = choose(2);
      } else {
        objects += (1);
        if ($) {
          objects += (2);
          twins = $; // enables real Dedup(1, 2) / Dedup(2, 1)
        }
        uploads += (1);
        if ($) {
          uploads += (2);
          hasU2 = true;
        }
        initTags = choose(2);
      }

      store = new Store((cfg = cfg, init = (objects = objects, twins = twins, uploads = uploads, initTags = initTags)));
      LaunchNextPhase();
    }

    on eDone do (d: (rid: int, crashed: bool, out: tOut)) {
      outstanding = outstanding - 1;
      if (outstanding == 0) {
        LaunchNextPhase();
      }
    }

    ignore eQuiesced;
  }
}

machine TestChaosRgwCore {
  start state Init {
    entry {
      var c: tCfg;
      c = AllFixed();
      if ($) {
        c.ixCompleteMayFail = true;
        c.writersPrompt = true;
      } else {
        c.ixCompleteMayFail = false;
        c.writersPrompt = $;
      }
      c.preHeadReadTimeout = $;
      new RgwChaosDriver((cfg = c, mode = 0));
    }
  }
}

machine TestChaosRgwMpuReshard {
  start state Init {
    entry {
      var c: tCfg;
      c = AllFixed();
      c.completeMayCrash = $;
      c.metaDeleteMayFail = $;
      if ($) {
        c.ixCompleteMayFail = true;
        c.writersPrompt = true;
      } else {
        c.ixCompleteMayFail = false;
        c.writersPrompt = $;
      }
      c.mpTailPool = choose(2);
      c.srcShards = 1 + choose(2);
      c.srcOrdered = $;
      c.dstShards = 1 + choose(2);
      c.dstOrdered = $;
      new RgwChaosDriver((cfg = c, mode = 1));
    }
  }
}

// --- Chaos-discovered upstream bug: CompleteMultipartUpload check_previously_completed()
//     bypasses conditional If-Match / If-None-Match preconditions (rgw_op.cc:7949, 8145) ---
machine TestCondCompleteReplayMain {
  start state Init {
    entry {
      var c: tCfg;
      var objects: set[int];
      var uploads: set[int];
      var sc: seq[seq[tReq]];
      c = AllFixed();
      c.completeReplayChecksCond = false;
      objects += (1);
      uploads += (1);
      sc += (0, One(Complete(1)));
      sc += (1, One(With(Complete(1), IfNoneMatchAny())));
      new Driver((cfg = c, init = (objects = objects, twins = false, uploads = uploads, initTags = 0), script = sc));
    }
  }
}

machine TestCondCompleteReplayFix {
  start state Init {
    entry {
      var c: tCfg;
      var objects: set[int];
      var uploads: set[int];
      var sc: seq[seq[tReq]];
      c = AllFixed();
      c.completeReplayChecksCond = true;
      objects += (1);
      uploads += (1);
      sc += (0, One(Complete(1)));
      sc += (1, One(With(Complete(1), IfNoneMatchAny())));
      new Driver((cfg = c, init = (objects = objects, twins = false, uploads = uploads, initTags = 0), script = sc));
    }
  }
}

// --- Chaos-discovered cross-PR bug (#74065 x #72103/#75026 x #72116):
//     completion recovery after #74065 skipped complete_remove_objs orphans committed
//     parts in mpIndex once the key is subsequently overwritten ---
machine TestRecoverMpIndexOrphanMain {
  start state Init {
    entry {
      var c: tCfg;
      var objects: set[int];
      var uploads: set[int];
      var sc: seq[seq[tReq]];
      c = AllFixed();
      c.ixCompleteMayFail = true;
      c.recoverRemovesAllParts = false;
      objects += (1);
      uploads += (1);
      sc += (0, One(Complete(1)));
      sc += (1, One(Complete(1)));
      sc += (2, One(Put(1)));
      new Driver((cfg = c, init = (objects = objects, twins = false, uploads = uploads, initTags = 0), script = sc));
    }
  }
}

machine TestRecoverMpIndexOrphanFix {
  start state Init {
    entry {
      var c: tCfg;
      var objects: set[int];
      var uploads: set[int];
      var sc: seq[seq[tReq]];
      c = AllFixed();
      c.ixCompleteMayFail = true;
      c.recoverRemovesAllParts = true;
      objects += (1);
      uploads += (1);
      sc += (0, One(Complete(1)));
      sc += (1, One(Complete(1)));
      sc += (2, One(Put(1)));
      new Driver((cfg = c, init = (objects = objects, twins = false, uploads = uploads, initTags = 0), script = sc));
    }
  }
}

// --- Chaos-discovered upstream bug (rgw_putobj_processor.cc:620-649, cls_rgw.cc:5121):
//     UploadPart after crashed/failed Complete + Put + GC returns 409 BucketAlreadyExists ---
machine TestPartUpdateAfterCompleteMain {
  start state Init {
    entry {
      var c: tCfg;
      var objects: set[int];
      var uploads: set[int];
      var sc: seq[seq[tReq]];
      c = AllFixed();
      c.completeMayCrash = true;
      c.partUpdateChecksMark = false;
      objects += (1);
      uploads += (1);
      sc += (0, One(Complete(1)));
      sc += (1, One(Put(1)));
      sc += (2, One(Reupload(1, 1, 19)));
      new Driver((cfg = c, init = (objects = objects, twins = false, uploads = uploads, initTags = 0), script = sc));
    }
  }
}

machine TestPartUpdateAfterCompleteFix {
  start state Init {
    entry {
      var c: tCfg;
      var objects: set[int];
      var uploads: set[int];
      var sc: seq[seq[tReq]];
      c = AllFixed();
      c.completeMayCrash = true;
      c.partUpdateChecksMark = true;
      objects += (1);
      uploads += (1);
      sc += (0, One(Complete(1)));
      sc += (1, One(Put(1)));
      sc += (2, One(Reupload(1, 1, 19)));
      new Driver((cfg = c, init = (objects = objects, twins = false, uploads = uploads, initTags = 0), script = sc));
    }
  }
}
