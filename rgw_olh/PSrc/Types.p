/*
 * Types, configuration, and events for the RGW OLH & null-version duality model.
 *
 * Models a single key in a versioned or versioning-suspended bucket where the
 * null version's head object is also the OLH object (carrying RGW_ATTR_OLH_*
 * xattrs). Covers PR #74094 (RGWObjectCtx "null" vs "" key mismatch),
 * PR #74758 (stale OLH xattrs written back on head reset), and their sibling
 * callers: write_cloud_tier, restore_obj_from_cloud, handle_obj_expiry,
 * rewrite_obj, and copy_obj.
 */

// Request operations
enum tOp {
  O_VER_PUT,          // Versioned PutObject (writes instance Vn, then set_olh)
  O_VER_DEL,          // Unversioned DeleteObject on versioned bucket (delete marker via set_olh)
  O_DEL_NULL,         // Explicit DeleteObject(?versionId=null)
  O_SUSP_PUT,         // PutObject in versioning-suspended bucket (replaces null version)
  O_TRANSITION_NULL,  // LC RGWRados::transition_obj on null version
  O_CLOUD_TIER_NULL,  // LC RadosObject::write_cloud_tier on null version
  O_RESTORE_NULL,     // RGWRados::restore_obj_from_cloud on null version
  O_EXPIRY_NULL,      // RadosObject::handle_obj_expiry on null version
  O_REWRITE_NULL,     // radosgw-admin RGWRados::rewrite_obj on null version
  O_COPY_NULL_TO_VER, // RGWRados::copy_obj from null OLH head to a new versioned instance
  O_COND_VER_PUT,     // Conditional If-None-Match: * PutObject in versioned bucket (#72118 / #74065)
  O_COND_SUSP_PUT,    // Conditional If-None-Match: * PutObject in suspended bucket (#72118)
  O_COPY_SELF_SUSP,   // Self-CopyObject key[""] -> key[""] in suspended bucket over v1 (#72101)
  O_OLH_LOG_DEL_NULL, // Async execute_olh_log_operations REMOVE_INSTANCE(null) (#72945)
  O_RELINK_NULL,      // Expired pending-op relink_index_entry on key[""] (#72102)
  O_RESTORE_NONCURR_FAIL, // Failed cloud restore of noncurrent v1 (#83201 / #59311 -> #73916)
  O_OLH_CANCEL_ROLLBACK,  // olh_cancel_modification() pending xattr removal (#81668 / #51700 -> #72605)
  O_COPY_SUSP_TO_UNVER,   // copy_obj from suspended bucket to versioning-disabled bucket (#72667 / #55486 -> #65158)
  O_GET_VERSION_DM,       // GET/HEAD ?versionId=<dm> targeting a delete marker (#75408 / #64272 -> #73672)
  O_LC_LIST_VERSIONS_PAGED, // Paginated versioned LC listing via LCObjsLister (#82181 / #13385 -> #73165)
  O_LIST_VERSIONS_PAGED   // Paginated general versioned bucket listing (#83208 / #3526 -> #73935)
}

type tReq = (
  op: tOp,
  inSlot: int,
  outSlot: int
);

type tOut = (
  inst: int,
  rc: tRc
);

fun InSlot(r: tReq): int { return r.inSlot; }
fun OutSlot(r: tReq): int { return r.outSlot; }
fun FirstRid(): int { return 10; }

// Initial state of the key before the scenario runs
type tInit = (
  hasNull: bool,            // null version exists initially
  hasOlh: bool,             // key already has OLH xattrs (e.g. versioning enabled + V1 existed)
  nullIsCurrent: bool,      // whether OLH currently points to null (0) or V1 (1)
  suspended: bool,          // bucket versioning suspended (allows O_SUSP_PUT)
  initDeleteMarker: bool,   // OLH currently points to a delete marker (target=-1, dm=true, no V1)
  initPendingNullDel: bool  // OLH log starts with a pending REMOVE_INSTANCE(null) entry (#72945)
);

// Model configuration: toggles for PR #74094, PR #74758, and Bug Scrub cluster fixes
type tCfg = (
  // PR #74094: copy RGWObjectCtx state from "null" key to "" key before writing
  transitionCopyNullCtx: bool,
  cloudTierCopyNullCtx: bool,
  restoreCopyNullCtx: bool,
  expiryCopyNullCtx: bool,

  // PR #74758: strip all RGW_ATTR_OLH_PREFIX attrs before rewriting head
  transitionEraseOlh: bool,
  cloudTierEraseOlh: bool,
  restoreEraseOlh: bool,
  expiryEraseOlh: bool,
  rewriteEraseOlh: bool,
  copyEraseOlh: bool,

  // PR #74758: _do_write_meta skips op.setxattr(RGW_ATTR_OLH_ID_TAG, ...) when reset_obj=true
  skipOlhTagOnReset: bool,

  // Fault injection: allow set_olh() to fail after instance head is written (#74065)
  olhLinkMayFail: bool,

  // #72118 x #74065: conditional versioned PUT set_olh conflict handling
  preserveTailOnOlhFail: bool,     // #74065: skip tail delete on set_olh failure, returns 500 & leaks head+tail
  cleanupRefusedInst: bool,        // Fix: delete unlinked instance head + tail on 409 conflict

  // #72118: guard pure OLH head with cmpxattr(ID_TAG == "") in suspended bucket
  guardPureOlhEmptyTag: bool,

  // Unconditional pure-OLH write race (rgw_rados.cc:3499-3501, 8048-8061):
  // guard pure OLH head with cmpxattr(ID_TAG == "") for unconditional Put/Copy too
  guardPureOlhUncondWrite: bool,

  // #72101: guard copy_itself on source ID_TAG (introduced by #72101) and check resolved astate->obj (#75156)
  copySelfGuardsSource: bool,
  copySelfChecksResolvedObj: bool,

  // #58133 -> #72708: set_olh() passes log_data_change into update_olh()'s null_verid param
  setOlhMisbindsNullVerid: bool,

  // #72945: verify OLH_VER & null tag before deleting null head in execute_olh_log_operations
  olhLogChecksVerBeforeDel: bool,

  // #72102: check nullDataExists (!nullIdTag.empty()) before relinking null index entry
  relinkChecksNullExists: bool,

  // Held-out closed Redmine tracker replay flags (#83201, #81668, #72667, #75408, #81669, #82181, #83208)
  restoreFailPassesZeroEpoch: bool,   // #59311 bug (#83201): write_cloud_tier(0) promotes noncurrent v1
  olhCancelPinsMtime: bool,           // #51700 bug (#81668): unpinned rmxattr mutates null mtime; #72605 fixes
  copyErasesOlhNonVersioned: bool,    // #55486 incomplete fix (#72667): only erased OLH on suspended dest
  getStateChecksBiDm: bool,           // #75408 (#64272 -> #73672): get_obj_state_impl checks bi_get_instance for DM
  transitionPropagatesCanceled: bool, // #81669 (#25774 -> #72609): copy_obj_data/transition_obj propagates pcanceled
  lcMarkerNamesNull: bool,            // #82181 (#13385 -> #73165): LCObjsLister names null version marker "null"
  listNullDmFallback: bool,           // #82181 (#13385 -> #73165): cls_rgw encode_list_index_key null DM fallback
  listResumeNullNamed: bool           // #83208 (#3526 -> #73935): rgw_list_resume_marker names null version "null"
);

fun MainCfg(): tCfg {
  return (
    transitionCopyNullCtx = false,
    cloudTierCopyNullCtx = false,
    restoreCopyNullCtx = false,
    expiryCopyNullCtx = false,
    transitionEraseOlh = false,
    cloudTierEraseOlh = false,
    restoreEraseOlh = false,
    expiryEraseOlh = false,
    rewriteEraseOlh = false,
    copyEraseOlh = false,
    skipOlhTagOnReset = false,
    olhLinkMayFail = false,
    preserveTailOnOlhFail = false,
    cleanupRefusedInst = false,
    guardPureOlhEmptyTag = false,
    guardPureOlhUncondWrite = false,
    copySelfGuardsSource = true,
    copySelfChecksResolvedObj = false,
    setOlhMisbindsNullVerid = false,
    olhLogChecksVerBeforeDel = false,
    relinkChecksNullExists = false,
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

fun FixedAllCfg(): tCfg {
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
    preserveTailOnOlhFail = false,
    cleanupRefusedInst = true,
    guardPureOlhEmptyTag = true,
    guardPureOlhUncondWrite = true,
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

// Snapshot of the OLH / null-version head object (RADOS object "")
type tOlhHead = (
  present: bool,
  // null version data fields (cleared by remove_rgw_head_obj)
  nullDataExists: bool,
  nullIdTag: int,
  nullDataObj: int,
  nullPayloadOrigin: int, // logical payload origin carried across chained rewrites
  nullStorageClass: int,  // 0 = STANDARD, 1 = LUKEWARM/CLOUD, 2 = RESTORED
  // OLH xattr fields (preserved by remove_rgw_head_obj)
  isOlh: bool,
  olhTag: int,
  olhVer: int,
  olhTargetInst: int,     // 0 = null, >0 = versioned inst, -1 = delete marker / none
  olhDeleteMarker: bool,
  olhPending: set[int]
);

// Snapshot of a versioned instance head object (RADOS object with instance > 0)
type tInstHead = (
  present: bool,
  inst: int,
  idTag: int,
  dataObj: int,
  hasStaleOlhAttrs: bool
);

// Ordered versioned bucket-index entry (cls_rgw decreasing versioned_epoch order)
type tBiEntry = (
  entryId: int,   // >0 = versioned inst/DM, 0 = null object, -1 = null delete marker
  inst: int,      // 0 for null version / null DM, >0 for versioned inst / versioned DM
  isDm: bool,     // FLAG_DELETE_MARKER
  isVer: bool     // FLAG_VER
);

// Marker encoding kinds for cls_rgw encode_list_index_key()
enum tMarkerKind {
  MK_NONE,        // Initial listing (no marker)
  MK_EMPTY,       // (key, instance="") -> bare key sorting BEFORE all versions of key
  MK_NULL,        // (key, instance="null") -> resolves null instance (+ null DM fallback)
  MK_INST         // (key, instance=Vn) -> resolves non-null versioned instance
}

// Helper: does this key currently have a non-delete-marker current version?
fun HasCurrentVersion(st: tOlhHead): bool {
  if (!st.present) {
    return false;
  }
  if (st.isOlh) {
    if (st.olhDeleteMarker || st.olhTargetInst < 0) {
      return false;
    }
    if (st.olhTargetInst == 0) {
      return st.nullDataExists;
    }
    return true;
  }
  return st.nullDataExists;
}

// Store <-> Rgw events
event eReadOlh: machine;
event eOlhState: tOlhHead;

event eReadInst: (reply: machine, inst: int);
event eInstState: tInstHead;

event eReadOlhLog: machine;
event eOlhLogEntry: (hasEntry: bool, logVer: int, targetNullTag: int);

event eWriteData: (reply: machine, dataObj: int);
event eDeleteData: (reply: machine, dataObj: int);
event eDataRc: tRc;

// Atomic head write on the OLH / null-version object ("")
event eWriteNullHead: (
  reply: machine,
  rid: int,
  op: tOp,
  guarded: bool,          // cmpxattr(RGW_ATTR_ID_TAG, guardIdTag)
  guardIdTag: int,
  exclCreate: bool,       // create(excl=true) when caller thinks object does not exist
  newIdTag: int,
  newDataObj: int,
  sourceDataObj: int,     // which version's bytes this write carries (0 for fresh PUT)
  newStorageClass: int,
  // OLH xattr behavior on reset_obj=true:
  writeStaleOlhAll: bool, // caller did NOT erase_olh_attrs() -> overwrites all OLH xattrs
  writeStaleOlhTag: bool, // _do_write_meta wrote stale RGW_ATTR_OLH_ID_TAG despite reset_obj
  staleOlhTag: int,
  staleOlhVer: int,
  staleOlhTarget: int,
  staleOlhDm: bool,
  staleOlhPending: set[int],
  // Whether this write also replaces an older null data object that goes to GC
  gcOldDataObj: int
);
event eWriteHeadRc: (rc: tRc, headWritten: bool);

// Explicit DELETE ?versionId=null (remove_rgw_head_obj keeps OLH xattrs)
event eRemoveNullData: (
  reply: machine,
  rid: int,
  guardIdTag: int
);

// Write a new versioned instance head object (inst > 0)
event eWriteInstHead: (
  reply: machine,
  rid: int,
  inst: int,
  dataObj: int,
  copiedStaleOlh: bool
);

// Remove an unlinked versioned instance head object (cleanup on refused conditional PUT)
event eRemoveInstHead: (
  reply: machine,
  rid: int,
  inst: int
);

// OLH update: link a versioned instance, delete marker, or null version as current
event eSetOlh: (
  reply: machine,
  rid: int,
  targetInst: int,        // 0 = null, >0 = versioned inst, -1 = delete marker
  isDeleteMarker: bool,
  mayFail: bool,
  condNoCurrent: bool     // If-None-Match: * condition (require no current version)
);
event eSetOlhRc: (rc: tRc, olhVer: int);

// Unlink null version from OLH if it was current (after DELETE ?versionId=null)
event eUnlinkNullOlh: (
  reply: machine,
  rid: int,
  fallbackInst: int       // previous version to fall back to (1 or -1)
);

// Async OLH log REMOVE_INSTANCE(null) operations (#72945)
event eTrimOlhLog: (
  reply: machine,
  rid: int,
  expectedOlhVer: int
);
event eExecOlhLogDelNull: (
  reply: machine,
  rid: int,
  expectedOlhVer: int,
  expectedNullTag: int
);

// Expired pending-op relink_index_entry on key[""] (#72102)
event eRelinkNull: (
  reply: machine,
  rid: int,
  checkNullExists: bool
);

// Failed cloud restore erroneously promoting noncurrent version via olh_epoch=0 (#83201)
event eBogusPromoteOlh: (
  reply: machine,
  rid: int,
  targetInst: int
);

// olh_cancel_modification removing pending xattr on key[""] (#81668)
event eCancelOlhPending: (
  reply: machine,
  rid: int,
  pinMtime: bool,
  expectNullTag: int
);

// Bucket index instance lookup (bi_get_instance, #75408)
event eBiGetInstance: (reply: machine, inst: int);
event eBiInstanceRes: (found: bool, isDm: bool);

// Paginated versioned bucket index listing (cls_rgw encode_list_index_key, #82181 / #83208)
event eListVersionsPage: (
  reply: machine,
  markerKind: tMarkerKind,
  markerInst: int,
  maxEntries: int
);
event eListVersionsRes: (
  entries: seq[tBiEntry],
  truncated: bool,
  expectedOrder: seq[int]
);

// Spec observation events
event eSpecInit: (init: tInit, olh: tOlhHead, dataObjs: set[int]);
event eSpecNullDeleted: int;
event eSpecSuspPutCommitted: (rid: int, dataObj: int);
event eSpecOlhUpdated: (rid: int, targetInst: int, isDeleteMarker: bool, olhVer: int);
event eSpecOlhClobbered: (rid: int, op: tOp, oldTarget: int, oldDm: bool, newTarget: int, newDm: bool, oldTag: int, newTag: int);
event eSpecNullMtimeClobbered: int;
event eSpecNullWritten: (rid: int, op: tOp, dataObj: int, sourceDataObj: int, storageClass: int);
event eSpecInstWritten: (rid: int, inst: int, dataObj: int, hasStaleOlh: bool);
event eSpecInstDeleted: int;
event eSpecInstRefused: (rid: int, inst: int);
event eSpecNullIdxRelinked: (rid: int, nullIdxListed: bool, nullDataExists: bool);
event eSpecOlhBilog: (rid: int, targetInst: int, nullVeridFlag: bool, logOp: bool);
event eSpecBiDmCreated: int;
event eSpecGetVersionDm: (rid: int, inst: int, isDm: bool, httpStatus: int);
event eSpecListVersionsDone: (rid: int, op: tOp, terminated: bool, enumerated: seq[int], expectedOrder: seq[int]);
event eSpecDataCreated: int;
event eSpecDataDeleted: int;
event eSpecAnswer: (rid: int, op: tOp, rc: tRc);
event eSpecQuiesce: (
  olh: tOlhHead,
  insts: map[int, tInstHead],
  liveDataObjs: set[int],
  nullIdxListed: bool
);
