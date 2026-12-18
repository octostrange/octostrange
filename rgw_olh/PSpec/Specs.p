/*
 * Safety specifications for the RGW OLH & null-version duality model.
 *
 * 1. HeadIntact: no live version's data object is deleted while referenced.
 * 2. NoResurrectedNull: a deleted null version never reappears after a concurrent
 *    transition, cloud tiering, restore, or expiry.
 * 3. NoClobberedNull: a suspended-bucket PUT replacing the null version is never
 *    overwritten by a stale background rewrite.
 * 4. OlhMatchesLatest: a null-version head rewrite never undoes a concurrent
 *    versioned PUT or delete marker (OLH target & delete-marker state stay
 *    consistent with the latest committed OLH update).
 * 5. NoOlhOnInstance: a versioned instance head never carries RGW_ATTR_OLH_* xattrs.
 * 6. NoOrphans: after GC drains at quiesce, no unreferenced data objects or
 *    unlinked refused version heads leak.
 * 7. ValidCondAndCopyStatus: conditional If-None-Match:* creates and
 *    versioning-suspended self-copies never fail with ERR_INTERNAL_ERROR (500),
 *    and at most one concurrent If-None-Match:* create returns OK.
 * 8. NullIndexMatchesData: null bucket index listing always agrees with actual
 *    null-version head data existence (no phantom null index entries, #72102).
 * 9. GetVersionDmStatus: GET/HEAD ?versionId=<dm> targeting a delete marker
 *    returns 405 MethodNotAllowed with is_dm=true (#75408).
 * 10. TransitionReportsCancel: transition_obj never answers OK/TRANSITIONED
 *     when its head write was canceled by a concurrent op (#81669).
 * 11. PagedVersionListExactOnce: paginated versioned LC and general bucket
 *     listings enumerate all versions exact-once in order and terminate
 *     without replaying or skipping versions (#82181, #83208).
 */

spec OlhInvariants observes
  eSpecInit, eSpecNullDeleted, eSpecSuspPutCommitted,
  eSpecOlhUpdated, eSpecOlhClobbered, eSpecNullMtimeClobbered, eSpecNullWritten,
  eSpecInstWritten, eSpecInstDeleted, eSpecInstRefused,
  eSpecNullIdxRelinked, eSpecOlhBilog, eSpecBiDmCreated, eSpecGetVersionDm,
  eSpecListVersionsDone, eSpecDataCreated, eSpecDataDeleted,
  eSpecAnswer, eSpecQuiesce
{
  var aliveData: set[int];
  var deletedData: set[int];
  var nullDataObj: int;
  var nullExists: bool;
  var instData: map[int, int];
  var refusedInsts: set[int];
  var condCreateWinners: int;
  var nullHeadWrittenRids: set[int];
  var dmInsts: set[int];

  // Ground-truth tracking for null-version deletion & overwrite
  var nullWasDeleted: bool;
  var suspPutDataObj: int;
  var nullPayloadOrigin: int; // logical payload origin of current null version

  // Ground-truth latest OLH update from legitimate OLH ops (set_olh / unlink)
  var hasOlhUpdate: bool;
  var latestTarget: int;
  var latestDm: bool;

  start state Watch {
    on eSpecInit do (p: (init: tInit, olh: tOlhHead, dataObjs: set[int])) {
      aliveData = p.dataObjs;
      nullExists = p.olh.nullDataExists;
      nullDataObj = p.olh.nullDataObj;
      nullPayloadOrigin = p.olh.nullDataObj;
      if (p.init.hasOlh && !p.init.nullIsCurrent && !p.init.initDeleteMarker) {
        instData[1] = 2;
      }
      if (p.olh.isOlh) {
        hasOlhUpdate = true;
        latestTarget = p.olh.olhTargetInst;
        latestDm = p.olh.olhDeleteMarker;
      }
    }

    on eSpecDataCreated do (d: int) {
      aliveData += (d);
    }

    on eSpecDataDeleted do (d: int) {
      var inst: int;
      if (d in aliveData) {
        aliveData -= (d);
      }
      deletedData += (d);

      assert !(nullExists && nullDataObj == d),
        format("data object {0} was deleted while null version references it", d);
      foreach (inst in keys(instData)) {
        assert instData[inst] != d,
          format("data object {0} was deleted while version {1} references it", d, inst);
      }
    }

    on eSpecNullDeleted do (rid: int) {
      nullExists = false;
      nullDataObj = 0;
      nullWasDeleted = true;
    }

    on eSpecSuspPutCommitted do (p: (rid: int, dataObj: int)) {
      nullWasDeleted = false;
      suspPutDataObj = p.dataObj;
    }

    on eSpecNullWritten do (p: (rid: int, op: tOp, dataObj: int, sourceDataObj: int, storageClass: int)) {
      assert !(p.dataObj in deletedData),
        format("request {0} ({1}) wrote null head over already deleted data object {2}",
               p.rid, p.op, p.dataObj);

      // A background rewriter must not resurrect a deleted null version or
      // overwrite a suspended-bucket PUT with stale bytes read before the PUT
      if (p.op != O_SUSP_PUT && p.op != O_COND_SUSP_PUT && p.op != O_COPY_SELF_SUSP) {
        assert !nullWasDeleted,
          format("resurrected deleted null version via {0} (request {1})", p.op, p.rid);
        assert suspPutDataObj == 0 || p.sourceDataObj == suspPutDataObj,
          format("overwrote suspended-bucket PUT (data {0}) with stale {1} from data {2} (request {3})",
                 suspPutDataObj, p.op, p.sourceDataObj, p.rid);
      }

      nullExists = true;
      nullDataObj = p.dataObj;
      nullPayloadOrigin = p.sourceDataObj;
      nullHeadWrittenRids += (p.rid);
    }

    on eSpecInstWritten do (p: (rid: int, inst: int, dataObj: int, hasStaleOlh: bool)) {
      assert !(p.dataObj in deletedData),
        format("request {0} wrote instance {1} over already deleted data object {2}",
               p.rid, p.inst, p.dataObj);
      assert !p.hasStaleOlh,
        format("versioned instance {0} head (request {1}) carries stale OLH xattrs", p.inst, p.rid);
      instData[p.inst] = p.dataObj;
    }

    on eSpecInstDeleted do (inst: int) {
      if (inst in instData) {
        instData -= (inst);
      }
      if (inst in refusedInsts) {
        refusedInsts -= (inst);
      }
    }

    on eSpecInstRefused do (p: (rid: int, inst: int)) {
      refusedInsts += (p.inst);
    }

    on eSpecNullIdxRelinked do (p: (rid: int, nullIdxListed: bool, nullDataExists: bool)) {
      assert p.nullIdxListed == p.nullDataExists,
        format("relink resurrected phantom null index entry (request {0}): nullIdxListed={1}, nullDataExists={2}",
               p.rid, p.nullIdxListed, p.nullDataExists);
    }

    on eSpecOlhUpdated do (p: (rid: int, targetInst: int, isDeleteMarker: bool, olhVer: int)) {
      hasOlhUpdate = true;
      latestTarget = p.targetInst;
      latestDm = p.isDeleteMarker;
      if (p.isDeleteMarker) {
        condCreateWinners = 0;
      }
    }

    on eSpecAnswer do (p: (rid: int, op: tOp, rc: tRc)) {
      if (p.op == O_COND_VER_PUT || p.op == O_COND_SUSP_PUT) {
        assert p.rc != ERR_INTERNAL_ERROR,
          format("conditional PUT ({0}, request {1}) returned ERR_INTERNAL_ERROR (500)", p.op, p.rid);
        if (p.rc == OK) {
          condCreateWinners = condCreateWinners + 1;
          assert condCreateWinners <= 1,
            format("multiple If-None-Match:* creates succeeded (request {0})", p.rid);
        }
      }
      if (p.op == O_COPY_SELF_SUSP) {
        assert p.rc != ERR_INTERNAL_ERROR,
          format("versioning-suspended self-copy (request {0}) failed with ERR_INTERNAL_ERROR (500)", p.rid);
      }
      if (p.op == O_TRANSITION_NULL && p.rc == OK) {
        assert p.rid in nullHeadWrittenRids,
          format("transition_obj (request {0}) reported OK/TRANSITIONED despite canceled head write", p.rid);
      }
    }

    on eSpecBiDmCreated do (inst: int) {
      dmInsts += (inst);
    }

    on eSpecGetVersionDm do (p: (rid: int, inst: int, isDm: bool, httpStatus: int)) {
      if (p.inst in dmInsts) {
        assert p.isDm && p.httpStatus == 405,
          format("GET/HEAD ?versionId={0} on delete marker returned HTTP {1} (is_dm={2}) instead of 405 MethodNotAllowed (request {3})",
                 p.inst, p.httpStatus, p.isDm, p.rid);
      }
    }

    on eSpecListVersionsDone do (p: (
      rid: int,
      op: tOp,
      terminated: bool,
      enumerated: seq[int],
      expectedOrder: seq[int]
    )) {
      var seen: set[int];
      var i: int;
      var eid: int;

      i = 0;
      while (i < sizeof(p.enumerated)) {
        eid = p.enumerated[i];
        assert !(eid in seen),
          format("{0} (request {1}) replayed version {2} during paginated listing", p.op, p.rid, eid);
        seen += (eid);
        i = i + 1;
      }

      assert p.terminated,
        format("{0} (request {1}) did not terminate during paginated listing", p.op, p.rid);

      i = 0;
      while (i < sizeof(p.expectedOrder)) {
        eid = p.expectedOrder[i];
        assert eid in seen,
          format("{0} (request {1}) skipped version {2} during paginated listing", p.op, p.rid, eid);
        i = i + 1;
      }

      assert sizeof(p.enumerated) == sizeof(p.expectedOrder),
        format("{0} (request {1}) enumerated {2} entries, expected {3}",
               p.op, p.rid, sizeof(p.enumerated), sizeof(p.expectedOrder));

      i = 0;
      while (i < sizeof(p.expectedOrder)) {
        assert p.enumerated[i] == p.expectedOrder[i],
          format("{0} (request {1}) out-of-order listing at pos {2}: got {3}, expected {4}",
                 p.op, p.rid, i, p.enumerated[i], p.expectedOrder[i]);
        i = i + 1;
      }
    }

    on eSpecOlhBilog do (p: (rid: int, targetInst: int, nullVeridFlag: bool, logOp: bool)) {
      assert !(p.targetInst > 0 && p.nullVeridFlag),
        format("set_olh update_olh misbound log_data_change to null_verid for non-null version {0} (request {1})",
               p.targetInst, p.rid);
    }

    on eSpecNullMtimeClobbered do (rid: int) {
      assert false,
        format("olh_cancel_modification changed null version mtime (request {0})", rid);
    }

    on eSpecOlhClobbered do (p: (
      rid: int, op: tOp, oldTarget: int, oldDm: bool,
      newTarget: int, newDm: bool, oldTag: int, newTag: int
    )) {
      assert false,
        format("stale OLH xattrs written back by {0} (request {1}): target {2}(dm={3}) -> {4}(dm={5})",
               p.op, p.rid, p.oldTarget, p.oldDm, p.newTarget, p.newDm);
    }

    on eSpecQuiesce do (p: (
      olh: tOlhHead,
      insts: map[int, tInstHead],
      liveDataObjs: set[int],
      nullIdxListed: bool
    )) {
      var referenced: set[int];
      var inst: int;
      var d: int;

      // OLH must match the latest legitimate OLH update
      if (hasOlhUpdate) {
        assert p.olh.olhTargetInst == latestTarget && p.olh.olhDeleteMarker == latestDm,
          format("OLH mismatch at quiesce: got target={0}(dm={1}), expected target={2}(dm={3})",
                 p.olh.olhTargetInst, p.olh.olhDeleteMarker, latestTarget, latestDm);
      }

      // If deleted null version without a subsequent suspended PUT, null must stay absent
      if (nullWasDeleted) {
        assert !p.olh.nullDataExists, "deleted null version exists at quiesce";
      }

      // If suspended PUT landed, null head must still hold its payload (not stale old data)
      if (suspPutDataObj > 0) {
        assert p.olh.nullDataExists && nullPayloadOrigin == suspPutDataObj,
          format("suspended PUT data {0} lost at quiesce (origin={1}, data={2}, sc={3})",
                 suspPutDataObj, nullPayloadOrigin, p.olh.nullDataObj, p.olh.nullStorageClass);
      }

      // If OLH points to null version (not a delete marker), null version must exist
      if (p.olh.isOlh && !p.olh.olhDeleteMarker && p.olh.olhTargetInst == 0) {
        assert p.olh.nullDataExists,
          "OLH points to null version at quiesce but null head data does not exist";
      }

      // Null bucket index listing must match actual null-version head data existence (#72102)
      assert p.nullIdxListed == p.olh.nullDataExists,
        format("null bucket index mismatch at quiesce: nullIdxListed={0}, nullDataExists={1}",
               p.nullIdxListed, p.olh.nullDataExists);

      // No unlinked refused instance heads may leak at quiesce (#72118 x #74065)
      foreach (inst in keys(p.insts)) {
        assert !(inst in refusedInsts),
          format("unlinked refused version {0} head leaked at quiesce", inst);
      }

      // NoOrphans: every surviving data object must be referenced by a live version
      if (p.olh.nullDataExists && p.olh.nullDataObj > 0) {
        referenced += (p.olh.nullDataObj);
      }
      foreach (inst in keys(p.insts)) {
        if (p.insts[inst].present && !(inst in refusedInsts) && p.insts[inst].dataObj > 0) {
          referenced += (p.insts[inst].dataObj);
        }
      }
      foreach (d in p.liveDataObjs) {
        assert d in referenced,
          format("data object {0} leaked: nothing references it at quiesce", d);
      }
      foreach (d in referenced) {
        assert d in p.liveDataObjs,
          format("live head references deleted data object {0} at quiesce", d);
      }
    }
  }
}
