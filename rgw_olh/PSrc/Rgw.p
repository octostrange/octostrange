/*
 * RGW request workers for the OLH & null-version duality model.
 *
 * Explicitly models RGWObjectCtx per-(key, instance) caching:
 *   CTX_EMPTY = 0 (instance == "")
 *   CTX_NULL  = 1 (instance == "null")
 *
 * When a null-version background rewriter reads under CTX_NULL and clears
 * instance to "" without copying the cached state into CTX_EMPTY, write_meta()
 * misses the cache on CTX_EMPTY and re-reads the live head from RADOS,
 * guarding on the current tag instead of the tag it read (PR #74094).
 *
 * When a null-version head rewriter fails to strip RGW_ATTR_OLH_PREFIX from
 * attrs (or when _do_write_meta re-writes RGW_ATTR_OLH_ID_TAG on reset_obj),
 * it writes back stale OLH xattrs over concurrent versioned PUT/DELETE ops
 * (PR #74758).
 */
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::set_olh
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::update_olh
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::apply_olh_log
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::unlink_obj_instance
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::olh_cancel_modification
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::get_obj_state_impl
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::follow_olh
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::copy_obj
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::copy_obj_data
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::transition_obj
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::rewrite_obj
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::restore_obj_from_cloud
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::cls_bucket_list_ordered
// @ceph-anchor src/rgw/driver/rados/rgw_sal_rados.cc:RadosObject::write_cloud_tier
// @ceph-anchor src/rgw/driver/rados/rgw_sal_rados.cc:RadosObject::handle_obj_expiry
// @ceph-anchor src/cls/rgw/cls_rgw.cc:encode_list_index_key
// @ceph-anchor src/rgw/rgw_lc.cc:LCObjsLister

machine Rgw {
  var cfg: tCfg;
  var store: machine;
  var driver: machine;
  var rid: int;
  var req: tReq;
  var input: tOut;

  // Per-request RGWObjectCtx cache keyed by ctxKey (0 = "", 1 = "null")
  var ctx: map[int, tOlhHead];

  start state Work {
    entry (p: (cfg: tCfg, store: machine, driver: machine, rid: int, req: tReq, input: tOut)) {
      cfg = p.cfg;
      store = p.store;
      driver = p.driver;
      rid = p.rid;
      req = p.req;
      input = p.input;

      if (req.op == O_VER_PUT) {
        DoVersionedPut();
      } else if (req.op == O_VER_DEL) {
        DoVersionedDelete();
      } else if (req.op == O_DEL_NULL) {
        DoDeleteNull();
      } else if (req.op == O_SUSP_PUT) {
        DoSuspendedPut();
      } else if (req.op == O_TRANSITION_NULL) {
        DoNullRewrite(
          1, // LUKEWARM storage class
          true, // reads under CTX_NULL, writes under CTX_EMPTY
          cfg.transitionCopyNullCtx,
          cfg.transitionEraseOlh
        );
      } else if (req.op == O_CLOUD_TIER_NULL) {
        DoNullRewrite(
          1, // CLOUD storage class
          true, // reads under CTX_NULL, writes under CTX_EMPTY
          cfg.cloudTierCopyNullCtx,
          cfg.cloudTierEraseOlh
        );
      } else if (req.op == O_RESTORE_NULL) {
        DoNullRewrite(
          2, // RESTORED storage class
          true, // reads under CTX_NULL, writes under CTX_EMPTY
          cfg.restoreCopyNullCtx,
          cfg.restoreEraseOlh
        );
      } else if (req.op == O_EXPIRY_NULL) {
        DoNullRewrite(
          1, // back to CLOUD storage class after temp restore expires
          true, // sets instance="null" -> get_obj_attrs -> clears to ""
          cfg.expiryCopyNullCtx,
          cfg.expiryEraseOlh
        );
      } else if (req.op == O_REWRITE_NULL) {
        // radosgw-admin object rewrite reads and writes under the same key
        DoNullRewrite(
          0, // stays STANDARD, new data obj
          false,
          true,
          cfg.rewriteEraseOlh
        );
      } else if (req.op == O_COPY_NULL_TO_VER) {
        DoCopyNullToVersioned();
      } else if (req.op == O_COND_VER_PUT) {
        DoCondVersionedPut();
      } else if (req.op == O_COND_SUSP_PUT) {
        DoCondSuspendedPut();
      } else if (req.op == O_COPY_SELF_SUSP) {
        DoCopySelfSusp();
      } else if (req.op == O_OLH_LOG_DEL_NULL) {
        DoOlhLogDelNull();
      } else if (req.op == O_RELINK_NULL) {
        DoRelinkNull();
      } else if (req.op == O_RESTORE_NONCURR_FAIL) {
        DoRestoreNoncurrFail();
      } else if (req.op == O_OLH_CANCEL_ROLLBACK) {
        DoOlhCancelRollback();
      } else if (req.op == O_COPY_SUSP_TO_UNVER) {
        DoCopySuspToUnver();
      } else if (req.op == O_GET_VERSION_DM) {
        DoGetVersionDm();
      } else if (req.op == O_LC_LIST_VERSIONS_PAGED) {
        DoListVersionsPaged(cfg.lcMarkerNamesNull);
      } else if (req.op == O_LIST_VERSIONS_PAGED) {
        DoListVersionsPaged(cfg.listResumeNullNamed);
      }
    }
  }

  fun ReadOlhCached(ctxKey: int): tOlhHead {
    var st: tOlhHead;
    if (ctxKey in ctx) {
      return ctx[ctxKey];
    }
    send store, eReadOlh, this;
    receive {
      case eOlhState: (s: tOlhHead) { st = s; }
    }
    ctx[ctxKey] = st;
    return st;
  }

  fun WriteData(dataObj: int) {
    send store, eWriteData, (reply = this, dataObj = dataObj);
    receive {
      case eDataRc: (rc: tRc) { }
    }
  }

  fun DeleteData(dataObj: int) {
    send store, eDeleteData, (reply = this, dataObj = dataObj);
    receive {
      case eDataRc: (rc: tRc) { }
    }
  }

  fun Finish(rc: tRc, inst: int) {
    announce eSpecAnswer, (rid = rid, op = req.op, rc = rc);
    send driver, eDone, (rid = rid, crashed = false, out = (inst = inst, rc = rc));
  }

  // Versioned PutObject: writes data + new instance head, then links into OLH
  fun DoVersionedPut() {
    var dataObj: int;
    var inst: int;
    var wrc: (rc: tRc, headWritten: bool);
    var orc: (rc: tRc, olhVer: int);

    dataObj = 100 + rid;
    inst = rid;
    WriteData(dataObj);

    send store, eWriteInstHead, (
      reply = this,
      rid = rid,
      inst = inst,
      dataObj = dataObj,
      copiedStaleOlh = false
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }

    send store, eSetOlh, (
      reply = this,
      rid = rid,
      targetInst = inst,
      isDeleteMarker = false,
      mayFail = cfg.olhLinkMayFail,
      condNoCurrent = false
    );
    receive {
      case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
    }

    if (orc.rc == OK) {
      // Models RGWRados::set_olh calling update_olh(..., null_verid, log_op):
      // PR #58133 (485020f97b08) added null_verid ahead of log_op, causing
      // set_olh's log_data_change=true to bind to null_verid=true (#81779, fixed in #72708).
      announce eSpecOlhBilog, (
        rid = rid,
        targetInst = inst,
        nullVeridFlag = cfg.setOlhMisbindsNullVerid,
        logOp = true
      );
    }

    // With #74065, if set_olh fails, the instance head stays committed and we do NOT delete dataObj
    Finish(orc.rc, inst);
  }

  // Unversioned DeleteObject on versioned bucket: adds delete marker to OLH
  fun DoVersionedDelete() {
    var orc: (rc: tRc, olhVer: int);
    send store, eSetOlh, (
      reply = this,
      rid = rid,
      targetInst = -1,
      isDeleteMarker = true,
      mayFail = false,
      condNoCurrent = false
    );
    receive {
      case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
    }
    Finish(orc.rc, rid);
  }

  // Explicit DeleteObject(?versionId=null)
  fun DoDeleteNull() {
    var st: tOlhHead;
    var wrc: (rc: tRc, headWritten: bool);
    var orc: (rc: tRc, olhVer: int);

    st = ReadOlhCached(1);
    if (!st.nullDataExists) {
      Finish(OK, 0);
      return;
    }

    send store, eRemoveNullData, (
      reply = this,
      rid = rid,
      guardIdTag = st.nullIdTag
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }
    if (wrc.rc != OK) {
      Finish(OK, 0);
      return;
    }

    // If null was current, unlink it from OLH (falls back to delete marker / no current)
    if (st.isOlh && st.olhTargetInst == 0 && !st.olhDeleteMarker) {
      send store, eUnlinkNullOlh, (reply = this, rid = rid, fallbackInst = -1);
      receive {
        case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
      }
    }
    Finish(OK, 0);
  }

  // PutObject in a versioning-suspended bucket: overwrites null version ("") and updates OLH
  fun DoSuspendedPut() {
    var dataObj: int;
    var st: tOlhHead;
    var wrc: (rc: tRc, headWritten: bool);
    var orc: (rc: tRc, olhVer: int);
    var emptyPending: set[int];
    var useGuard: bool;
    var useGuardTag: int;

    dataObj = 200 + rid;
    WriteData(dataObj);

    // First read current head under CTX_EMPTY (atomic overwrite)
    st = ReadOlhCached(0);

    // Write null head (guarded by ID tag if null version existed; on main, if pure OLH
    // exists with no null data, guard is false because state->obj_tag is empty and
    // manifest is null -> unguarded overwrite leaks concurrent writer's tail!)
    useGuard = st.nullDataExists;
    useGuardTag = st.nullIdTag;
    if (cfg.guardPureOlhUncondWrite && st.present && !st.nullDataExists) {
      useGuard = true;
      useGuardTag = 0;
    }

    send store, eWriteNullHead, (
      reply = this,
      rid = rid,
      op = req.op,
      guarded = useGuard,
      guardIdTag = useGuardTag,
      exclCreate = !st.present,
      newIdTag = 500 + rid,
      newDataObj = dataObj,
      sourceDataObj = dataObj,
      newStorageClass = 0,
      writeStaleOlhAll = false,
      writeStaleOlhTag = st.isOlh && !cfg.skipOlhTagOnReset,
      staleOlhTag = st.olhTag,
      staleOlhVer = st.olhVer,
      staleOlhTarget = st.olhTargetInst,
      staleOlhDm = st.olhDeleteMarker,
      staleOlhPending = emptyPending,
      gcOldDataObj = st.nullDataObj
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }

    if (!wrc.headWritten) {
      DeleteData(dataObj);
      Finish(OK, 0);
      return;
    }

    // Link null version as current in OLH (rgw_rados.cc:3643, 3718: in a
    // versioning-suspended bucket, versioned_op = (versioning_enabled() || is_olh || ...),
    // so set_olh() is only called if the key already has OLH xattrs!)
    if (st.isOlh) {
      send store, eSetOlh, (
        reply = this,
        rid = rid,
        targetInst = 0,
        isDeleteMarker = false,
        mayFail = false,
        condNoCurrent = false
      );
      receive {
        case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
      }
      Finish(orc.rc, 0);
      return;
    }
    Finish(OK, 0);
  }

  // Background head rewriter for the null version:
  // transition_obj, write_cloud_tier, restore_obj_from_cloud, handle_obj_expiry, rewrite_obj
  fun DoNullRewrite(
    newSc: int,
    usesNullKeyOnRead: bool,
    copyNullCtx: bool,
    eraseOlh: bool
  ) {
    var readKey: int;
    var readSt: tOlhHead;
    var writeSt: tOlhHead;
    var newDataObj: int;
    var wrc: (rc: tRc, headWritten: bool);

    readKey = 0;
    if (usesNullKeyOnRead) {
      readKey = 1;
    }

    // Step 1: read the null version's head & attrs
    readSt = ReadOlhCached(readKey);
    if (!readSt.nullDataExists) {
      Finish(ENOENT, 0);
      return;
    }

    // Step 2: write new data / cloud stub (window where concurrent ops interleave!)
    newDataObj = 300 + rid;
    WriteData(newDataObj);

    // Step 3: clear instance "null" -> "" before calling write_meta()
    if (usesNullKeyOnRead && copyNullCtx) {
      // PR #74094 fix: copy cached state from "null" key to "" key
      ctx[0] = ctx[1];
    }

    // Step 4: _do_write_meta() reads state for CTX_EMPTY ("") from obj_ctx!
    // If copyNullCtx == false, CTX_EMPTY is a cache MISS -> re-reads live head from Store!
    writeSt = ReadOlhCached(0);

    // Step 5: execute write_meta(PUT_OBJ_CREATE / reset_obj=true) on ""
    // Note: if writeSt.exists == false (unversioned delete), write_meta does exclCreate
    // which would resurrect a deleted null version if writeSt missed the cache!
    // Even worse: if writeSt.exists == true && !writeSt.nullDataExists (null deleted on
    // an OLH head!), writeSt.nullIdTag == 0 so guard = false -> unguarded write resurrects it!
    send store, eWriteNullHead, (
      reply = this,
      rid = rid,
      op = req.op,
      guarded = writeSt.nullDataExists,
      guardIdTag = writeSt.nullIdTag,
      exclCreate = !writeSt.present,
      newIdTag = 600 + rid,
      newDataObj = newDataObj,
      sourceDataObj = readSt.nullPayloadOrigin,
      newStorageClass = newSc,
      writeStaleOlhAll = readSt.isOlh && !eraseOlh,
      writeStaleOlhTag = writeSt.isOlh && !cfg.skipOlhTagOnReset,
      staleOlhTag = readSt.olhTag,
      staleOlhVer = readSt.olhVer,
      staleOlhTarget = readSt.olhTargetInst,
      staleOlhDm = readSt.olhDeleteMarker,
      staleOlhPending = readSt.olhPending,
      gcOldDataObj = writeSt.nullDataObj
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }

    if (!wrc.headWritten) {
      // Canceled transition/rewrite cleans up the new data object it wrote
      DeleteData(newDataObj);
      if (req.op == O_TRANSITION_NULL && !cfg.transitionPropagatesCanceled) {
        // Bug (#81669 / #25774): copy_obj_data() passed nullptr for pcanceled to
        // AtomicObjectProcessor::complete(), so transition_obj() returned 0 (OK)
        // despite a concurrent overwrite/delete canceling the head write.
        Finish(OK, 0);
        return;
      }
      Finish(ECANCELED, 0);
      return;
    }

    Finish(OK, 0);
  }

  // CopyObject from null version (whose head is also the OLH) to a versioned destination
  fun DoCopyNullToVersioned() {
    var srcSt: tOlhHead;
    var dataObj: int;
    var inst: int;
    var wrc: (rc: tRc, headWritten: bool);
    var orc: (rc: tRc, olhVer: int);

    srcSt = ReadOlhCached(1);
    if (!srcSt.nullDataExists) {
      Finish(ENOENT, 0);
      return;
    }

    dataObj = 400 + rid;
    inst = rid;
    WriteData(dataObj);

    // Without copyEraseOlh, copy_obj() skips erasing OLH attrs when
    // dest_bucket_info.versioning_enabled() is true, copying OLH xattrs onto the instance head!
    send store, eWriteInstHead, (
      reply = this,
      rid = rid,
      inst = inst,
      dataObj = dataObj,
      copiedStaleOlh = srcSt.isOlh && !cfg.copyEraseOlh
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }

    send store, eSetOlh, (
      reply = this,
      rid = rid,
      targetInst = inst,
      isDeleteMarker = false,
      mayFail = false,
      condNoCurrent = false
    );
    receive {
      case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
    }
    Finish(orc.rc, inst);
  }

  // Conditional If-None-Match: * PutObject in a versioned bucket (#72118 x #74065)
  fun DoCondVersionedPut() {
    var st: tOlhHead;
    var dataObj: int;
    var inst: int;
    var wrc: (rc: tRc, headWritten: bool);
    var orc: (rc: tRc, olhVer: int);

    st = ReadOlhCached(0);
    if (HasCurrentVersion(st)) {
      Finish(ERR_PRECONDITION_FAILED, 0);
      return;
    }

    dataObj = 500 + rid;
    inst = rid;
    WriteData(dataObj);

    send store, eWriteInstHead, (
      reply = this,
      rid = rid,
      inst = inst,
      dataObj = dataObj,
      copiedStaleOlh = false
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }

    send store, eSetOlh, (
      reply = this,
      rid = rid,
      targetInst = inst,
      isDeleteMarker = false,
      mayFail = false,
      condNoCurrent = true
    );
    receive {
      case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
    }

    if (orc.rc == ERR_CONDITIONAL_REQUEST_CONFLICT) {
      if (cfg.cleanupRefusedInst) {
        // Clean fix: remove unlinked instance head FIRST, then delete tail data, return 409
        send store, eRemoveInstHead, (reply = this, rid = rid, inst = inst);
        receive {
          case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
        }
        DeleteData(dataObj);
        Finish(ERR_CONDITIONAL_REQUEST_CONFLICT, 0);
        return;
      } else if (cfg.preserveTailOnOlhFail) {
        // #72118 + #74065: preserves tail & unlinked instance head (leaked!), returns 500
        Finish(ERR_INTERNAL_ERROR, inst);
        return;
      } else {
        // Raw #72118 without #74065: deletes tail data while unlinked instance head stays committed!
        DeleteData(dataObj);
        Finish(ERR_CONDITIONAL_REQUEST_CONFLICT, inst);
        return;
      }
    }

    Finish(orc.rc, inst);
  }

  // Conditional If-None-Match: * PutObject in a versioning-suspended bucket (#72118)
  fun DoCondSuspendedPut() {
    var st: tOlhHead;
    var dataObj: int;
    var wrc: (rc: tRc, headWritten: bool);
    var orc: (rc: tRc, olhVer: int);
    var emptyPending: set[int];
    var useGuard: bool;
    var useGuardTag: int;

    st = ReadOlhCached(0);
    if (HasCurrentVersion(st)) {
      Finish(ERR_PRECONDITION_FAILED, 0);
      return;
    }

    dataObj = 600 + rid;
    WriteData(dataObj);

    // #72118 as written (guardPureOlhEmptyTag=false): on pure OLH head (present=true,
    // nullDataExists=false), exclCreate=false and guarded=false -> unguarded overwrite!
    // Fix (guardPureOlhEmptyTag=true): cmpxattr(RGW_ATTR_ID_TAG == "") via guarded=true, guardIdTag=0.
    useGuard = st.nullDataExists;
    useGuardTag = st.nullIdTag;
    if (cfg.guardPureOlhEmptyTag && st.present) {
      useGuard = true;
      useGuardTag = 0;
    }

    send store, eWriteNullHead, (
      reply = this,
      rid = rid,
      op = req.op,
      guarded = useGuard,
      guardIdTag = useGuardTag,
      exclCreate = !st.present,
      newIdTag = 700 + rid,
      newDataObj = dataObj,
      sourceDataObj = dataObj,
      newStorageClass = 0,
      writeStaleOlhAll = false,
      writeStaleOlhTag = st.isOlh && !cfg.skipOlhTagOnReset,
      staleOlhTag = st.olhTag,
      staleOlhVer = st.olhVer,
      staleOlhTarget = st.olhTargetInst,
      staleOlhDm = st.olhDeleteMarker,
      staleOlhPending = emptyPending,
      gcOldDataObj = st.nullDataObj
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }

    if (!wrc.headWritten) {
      DeleteData(dataObj);
      Finish(ERR_CONDITIONAL_REQUEST_CONFLICT, 0);
      return;
    }

    if (st.isOlh) {
      send store, eSetOlh, (
        reply = this,
        rid = rid,
        targetInst = 0,
        isDeleteMarker = false,
        mayFail = false,
        condNoCurrent = true
      );
      receive {
        case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
      }

      if (orc.rc != OK) {
        DeleteData(dataObj);
        Finish(orc.rc, 0);
        return;
      }
    }

    Finish(OK, 0);
  }

  // Self-CopyObject key[""] -> key[""] in versioning-suspended bucket where OLH -> v1 (#72101)
  fun DoCopySelfSusp() {
    var olhSt: tOlhHead;
    var srcInstSt: tInstHead;
    var resolvedInst: int;
    var copyItself: bool;
    var attempts: int;
    var dataObj: int;
    var wrc: (rc: tRc, headWritten: bool);
    var orc: (rc: tRc, olhVer: int);
    var emptyPending: set[int];
    var useGuard: bool;
    var useGuardTag: int;

    olhSt = ReadOlhCached(0);
    if (!HasCurrentVersion(olhSt)) {
      Finish(ENOENT, 0);
      return;
    }

    resolvedInst = 0;
    if (olhSt.isOlh && olhSt.olhTargetInst > 0) {
      resolvedInst = olhSt.olhTargetInst;
      send store, eReadInst, (reply = this, inst = resolvedInst);
      receive {
        case eInstState: (s: tInstHead) { srcInstSt = s; }
      }
      if (!srcInstSt.present) {
        Finish(ENOENT, 0);
        return;
      }
    }

    // Bug (#72101 on main): compares unresolved dest_obj ("") == src_obj ("") -> copy_itself=true.
    // Fix (copySelfChecksResolvedObj=true): compares dest_obj ("") == resolved_src_obj (v1) -> false.
    if (cfg.copySelfChecksResolvedObj) {
      copyItself = (resolvedInst == 0);
    } else {
      copyItself = true;
    }

    if (copyItself && resolvedInst > 0 && cfg.copySelfGuardsSource) {
      // Bug (#72101 on main): guards null head key[""] against v1's idTag -> fails all 3 retries -> 500!
      attempts = 0;
      while (attempts < 3) {
        send store, eWriteNullHead, (
          reply = this,
          rid = rid,
          op = req.op,
          guarded = true,
          guardIdTag = srcInstSt.idTag,
          exclCreate = false,
          newIdTag = 900 + rid,
          newDataObj = srcInstSt.dataObj,
          sourceDataObj = srcInstSt.dataObj,
          newStorageClass = 0,
          writeStaleOlhAll = false,
          writeStaleOlhTag = olhSt.isOlh && !cfg.skipOlhTagOnReset,
          staleOlhTag = olhSt.olhTag,
          staleOlhVer = olhSt.olhVer,
          staleOlhTarget = olhSt.olhTargetInst,
          staleOlhDm = olhSt.olhDeleteMarker,
          staleOlhPending = emptyPending,
          gcOldDataObj = 0
        );
        receive {
          case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
        }
        if (wrc.headWritten) {
          Finish(OK, 0);
          return;
        }
        attempts = attempts + 1;
      }
      Finish(ERR_INTERNAL_ERROR, 0);
      return;
    }

    if (copyItself && resolvedInst > 0 && !cfg.copySelfGuardsSource) {
      // Pre-#72101 (edff2684277): no id_tag_guard on copy_itself, so an uncontended
      // suspended self-copy over v1 wrote the null head and returned 200 OK (though
      // skipping cls_refcount_get on v1's tail).
      send store, eWriteNullHead, (
        reply = this,
        rid = rid,
        op = req.op,
        guarded = false,
        guardIdTag = 0,
        exclCreate = false,
        newIdTag = 900 + rid,
        newDataObj = srcInstSt.dataObj,
        sourceDataObj = srcInstSt.dataObj,
        newStorageClass = 0,
        writeStaleOlhAll = false,
        writeStaleOlhTag = olhSt.isOlh && !cfg.skipOlhTagOnReset,
        staleOlhTag = olhSt.olhTag,
        staleOlhVer = olhSt.olhVer,
        staleOlhTarget = olhSt.olhTargetInst,
        staleOlhDm = olhSt.olhDeleteMarker,
        staleOlhPending = emptyPending,
        gcOldDataObj = olhSt.nullDataObj
      );
      receive {
        case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
      }
      if (!wrc.headWritten) {
        Finish(OK, 0);
        return;
      }
      send store, eSetOlh, (
        reply = this,
        rid = rid,
        targetInst = 0,
        isDeleteMarker = false,
        mayFail = false,
        condNoCurrent = false
      );
      receive {
        case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
      }
      Finish(orc.rc, 0);
      return;
    }

    // Fixed path: copies current version (v1 or null) to null head key[""] with proper null-head guard and OLH link
    dataObj = 800 + rid;
    WriteData(dataObj);

    useGuard = olhSt.nullDataExists;
    useGuardTag = olhSt.nullIdTag;
    if (cfg.guardPureOlhUncondWrite && olhSt.present && !olhSt.nullDataExists) {
      useGuard = true;
      useGuardTag = 0;
    }

    send store, eWriteNullHead, (
      reply = this,
      rid = rid,
      op = req.op,
      guarded = useGuard,
      guardIdTag = useGuardTag,
      exclCreate = !olhSt.present,
      newIdTag = 900 + rid,
      newDataObj = dataObj,
      sourceDataObj = dataObj,
      newStorageClass = 0,
      writeStaleOlhAll = false,
      writeStaleOlhTag = olhSt.isOlh && !cfg.skipOlhTagOnReset,
      staleOlhTag = olhSt.olhTag,
      staleOlhVer = olhSt.olhVer,
      staleOlhTarget = olhSt.olhTargetInst,
      staleOlhDm = olhSt.olhDeleteMarker,
      staleOlhPending = emptyPending,
      gcOldDataObj = olhSt.nullDataObj
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }

    if (!wrc.headWritten) {
      DeleteData(dataObj);
      Finish(ECANCELED, 0);
      return;
    }

    if (olhSt.isOlh) {
      send store, eSetOlh, (
        reply = this,
        rid = rid,
        targetInst = 0,
        isDeleteMarker = false,
        mayFail = false,
        condNoCurrent = false
      );
      receive {
        case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
      }
      Finish(orc.rc, 0);
      return;
    }
    Finish(OK, 0);
  }

  // Async execute_olh_log_operations REMOVE_INSTANCE(null) (#72945)
  fun DoOlhLogDelNull() {
    var logEntry: (hasEntry: bool, logVer: int, targetNullTag: int);
    var wrc: (rc: tRc, headWritten: bool);
    var orc: (rc: tRc, olhVer: int);

    send store, eReadOlhLog, this;
    receive {
      case eOlhLogEntry: (e: (hasEntry: bool, logVer: int, targetNullTag: int)) { logEntry = e; }
    }

    if (!logEntry.hasEntry) {
      Finish(OK, 0);
      return;
    }

    if (cfg.olhLogChecksVerBeforeDel) {
      // Fix (#72945): atomically verify OLH_VER & null ID tag before deleting null head
      send store, eExecOlhLogDelNull, (
        reply = this,
        rid = rid,
        expectedOlhVer = logEntry.logVer,
        expectedNullTag = logEntry.targetNullTag
      );
      receive {
        case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
      }
      Finish(OK, 0);
      return;
    }

    // Bug (#72945): unguarded delete_obj(null) runs BEFORE cmpxattr(OLH_VER)!
    send store, eRemoveNullData, (
      reply = this,
      rid = rid,
      guardIdTag = 0
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }

    send store, eTrimOlhLog, (
      reply = this,
      rid = rid,
      expectedOlhVer = logEntry.logVer
    );
    receive {
      case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
    }

    Finish(OK, 0);
  }

  // Expired pending-op relink_index_entry on key[""] (#72102)
  fun DoRelinkNull() {
    send store, eRelinkNull, (
      reply = this,
      rid = rid,
      checkNullExists = cfg.relinkChecksNullExists
    );
    receive {
      case eDataRc: (rc: tRc) { }
    }
    Finish(OK, 0);
  }

  // Failed cloud restore of noncurrent v1 (#83201: PR #59311 -> fix #73916)
  fun DoRestoreNoncurrFail() {
    var orc: (rc: tRc, olhVer: int);
    // Restore of noncurrent instance v1 fails; rollback calls write_cloud_tier.
    // Bug (#59311): passes uint64_t olh_epoch=0 unconditionally, promoting noncurrent v1 to current!
    // Fix (#73916): passes std::nullopt when versioned_epoch==0, leaving OLH untouched.
    if (cfg.restoreFailPassesZeroEpoch) {
      send store, eBogusPromoteOlh, (reply = this, rid = rid, targetInst = 1);
      receive {
        case eSetOlhRc: (r: (rc: tRc, olhVer: int)) { orc = r; }
      }
    }
    Finish(EIO, 1);
  }

  // olh_cancel_modification() rollback (#81668: PR #51700 -> fix #72605)
  fun DoOlhCancelRollback() {
    var st: tOlhHead;
    var wrc: (rc: tRc, headWritten: bool);
    var attempts: int;

    st = ReadOlhCached(0);
    if (!st.present || !st.isOlh) {
      Finish(OK, 0);
      return;
    }

    if (!cfg.olhCancelPinsMtime) {
      // Bug (#51700): removes pending xattr without pinning mtime2 -> mutates null version mtime
      send store, eCancelOlhPending, (
        reply = this,
        rid = rid,
        pinMtime = false,
        expectNullTag = 0
      );
      receive {
        case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
      }
      Finish(OK, 0);
      return;
    }

    // Fix (#72605): pin mtime2 guarded on RGW_ATTR_ID_TAG, retrying on -ECANCELED
    attempts = 0;
    while (attempts < 4) {
      send store, eCancelOlhPending, (
        reply = this,
        rid = rid,
        pinMtime = true,
        expectNullTag = st.nullIdTag
      );
      receive {
        case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
      }
      if (wrc.rc != ECANCELED) {
        Finish(OK, 0);
        return;
      }
      // Re-stat live head on -ECANCELED to preserve new head's mtime
      send store, eReadOlh, this;
      receive {
        case eOlhState: (fresh: tOlhHead) { st = fresh; }
      }
      attempts = attempts + 1;
    }
    Finish(OK, 0);
  }

  // copy_obj from versioning-suspended bucket to versioning-disabled bucket (#72667: #55486 -> #65158)
  fun DoCopySuspToUnver() {
    var srcSt: tOlhHead;
    var dataObj: int;
    var inst: int;
    var wrc: (rc: tRc, headWritten: bool);

    srcSt = ReadOlhCached(0);
    if (!srcSt.present) {
      Finish(ENOENT, 0);
      return;
    }
    dataObj = 950 + rid;
    inst = 50 + rid;
    WriteData(dataObj);
    send store, eWriteInstHead, (
      reply = this,
      rid = rid,
      inst = inst,
      dataObj = dataObj,
      copiedStaleOlh = srcSt.isOlh && !cfg.copyErasesOlhNonVersioned
    );
    receive {
      case eWriteHeadRc: (r: (rc: tRc, headWritten: bool)) { wrc = r; }
    }
    Finish(OK, inst);
  }

  // GET/HEAD ?versionId=<dm> targeting a delete marker (#75408: PR #64272 -> fix #73672)
  fun DoGetVersionDm() {
    var targetInst: int;
    var instSt: tInstHead;
    var biRes: (found: bool, isDm: bool);
    var isDm: bool;

    targetInst = input.inst;
    // Step 1: get_obj_state_impl() calls raw_obj_stat() on the versioned head object
    send store, eReadInst, (reply = this, inst = targetInst);
    receive {
      case eInstState: (s: tInstHead) { instSt = s; }
    }

    if (instSt.present) {
      announce eSpecGetVersionDm, (
        rid = rid,
        inst = targetInst,
        isDm = false,
        httpStatus = 200
      );
      Finish(OK, targetInst);
      return;
    }

    // raw_obj_stat returned -ENOENT (delete markers have no RADOS head object)
    isDm = false;
    if (cfg.getStateChecksBiDm) {
      // Fix (#73672): get_obj_state_impl() checks bi_get_instance() to detect delete marker
      send store, eBiGetInstance, (reply = this, inst = targetInst);
      receive {
        case eBiInstanceRes: (r: (found: bool, isDm: bool)) { biRes = r; }
      }
      if (biRes.found && biRes.isDm) {
        isDm = true;
      }
    }

    // RGWHandler_REST::read_permissions():
    // - explicit versionId delete marker -> 405 MethodNotAllowed (x-amz-delete-marker: true)
    // - otherwise -> 404 NoSuchKey (x-amz-delete-marker: false)
    if (isDm) {
      announce eSpecGetVersionDm, (
        rid = rid,
        inst = targetInst,
        isDm = true,
        httpStatus = 405
      );
      Finish(OK, targetInst);
    } else {
      announce eSpecGetVersionDm, (
        rid = rid,
        inst = targetInst,
        isDm = false,
        httpStatus = 404
      );
      Finish(ENOENT, targetInst);
    }
  }

  // Paginated versioned bucket listing:
  // - O_LC_LIST_VERSIONS_PAGED (LCObjsLister, #82181: PR #13385 -> #73165)
  // - O_LIST_VERSIONS_PAGED (cls_bucket_list_ordered / list_objects_ordered, #83208: PR #3526 -> #73935)
  fun DoListVersionsPaged(nameNullMarker: bool) {
    var markerKind: tMarkerKind;
    var markerInst: int;
    var page: (entries: seq[tBiEntry], truncated: bool, expectedOrder: seq[int]);
    var enumerated: seq[int];
    var expected: seq[int];
    var pages: int;
    var maxPages: int;
    var done: bool;
    var i: int;
    var lastEntry: tBiEntry;

    markerKind = MK_NONE;
    markerInst = 0;
    pages = 0;
    maxPages = 24;
    done = false;

    while (!done && pages < maxPages) {
      send store, eListVersionsPage, (
        reply = this,
        markerKind = markerKind,
        markerInst = markerInst,
        maxEntries = 1
      );
      receive {
        case eListVersionsRes: (r: (entries: seq[tBiEntry], truncated: bool, expectedOrder: seq[int])) {
          page = r;
        }
      }
      if (pages == 0) {
        expected = page.expectedOrder;
      }
      i = 0;
      while (i < sizeof(page.entries)) {
        enumerated += (sizeof(enumerated), page.entries[i].entryId);
        lastEntry = page.entries[i];
        i = i + 1;
      }

      if (!page.truncated || sizeof(page.entries) == 0) {
        done = true;
      } else {
        // Compute next-page resume marker from lastEntry (pre_obj / dirent)
        if (lastEntry.inst == 0) {
          // Null version or null delete marker has dirent.key.instance == "" with FLAG_VER
          if (nameNullMarker && lastEntry.isVer) {
            // Fix (#73165 / #73935): explicitly name null version "null" so cls_rgw resumes after it
            markerKind = MK_NULL;
            markerInst = 0;
          } else {
            // Bug (#82181 / #83208): copies bare dirent.key (instance=="") as marker -> replays versions!
            markerKind = MK_EMPTY;
            markerInst = 0;
          }
        } else {
          markerKind = MK_INST;
          markerInst = lastEntry.inst;
        }
      }
      pages = pages + 1;
    }

    announce eSpecListVersionsDone, (
      rid = rid,
      op = req.op,
      terminated = done,
      enumerated = enumerated,
      expectedOrder = expected
    );

    Finish(OK, 0);
  }
}
