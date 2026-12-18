// Types, configuration flags, and events for Ceph librbd + cls_rbd layering & snapshot model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/librbd/ImageCtx.cc:add_snap
// @ceph-anchor src/librbd/ImageCtx.cc:rm_snap
// @ceph-anchor src/librbd/ImageCtx.cc:is_snap_unprotected
// @ceph-anchor src/librbd/ImageCtx.cc:get_image_size
// @ceph-anchor src/librbd/Operations.cc:start_op
// @ceph-anchor src/librbd/Operations.cc:finish_op
// @ceph-anchor src/librbd/ObjectMap.h:aio_update
// @ceph-anchor src/cls/rbd/cls_rbd.cc:set_protection_status
// @ceph-anchor src/cls/rbd/cls_rbd.cc:parent_attach
// @ceph-anchor src/cls/rbd/cls_rbd.cc:parent_detach
// @ceph-anchor src/cls/rbd/cls_rbd.cc:snapshot_add
// @ceph-anchor src/cls/rbd/cls_rbd.cc:snapshot_rename
// @ceph-anchor src/cls/rbd/cls_rbd.cc:snapshot_remove
// @ceph-anchor src/cls/rbd/cls_rbd.cc:snapshot_trash_add
// @ceph-anchor src/cls/rbd/cls_rbd.cc:object_map_snap_add
// @ceph-anchor src/cls/rbd/cls_rbd.cc:object_map_snap_remove
// @ceph-anchor src/cls/rbd/cls_rbd.cc:child_attach
// @ceph-anchor src/cls/rbd/cls_rbd.cc:child_detach
// @ceph-anchor src/cls/rbd/cls_rbd.cc:trash_state_set

enum tObjMapState {
  OM_NONEXISTENT,
  OM_EXISTS,
  OM_PENDING,
  OM_EXISTS_CLEAN
}

enum tDiffState {
  DIFF_HOLE,
  DIFF_DATA,
  DIFF_HOLE_UPDATED,
  DIFF_DATA_UPDATED
}

enum tSnapNsType {
  SNAP_NS_USER,
  SNAP_NS_TRASH,
  SNAP_NS_MIRROR
}

enum tProtStatus {
  PROT_UNPROTECTED,
  PROT_UNPROTECTING,
  PROT_PROTECTED
}

enum tTrashState {
  TRASH_NONE,
  TRASH_NORMAL,
  TRASH_MOVING,
  TRASH_REMOVING,
  TRASH_RESTORING
}

enum tRbdErr {
  RBD_OK,
  RBD_ENOENT,
  RBD_EEXIST,
  RBD_EBUSY,
  RBD_EINVAL,
  RBD_EIO,
  RBD_EDQUOT,
  RBD_ESTALE,
  RBD_ENOTEMPTY,
  RBD_ERESTART,
  RBD_EBADF,
  RBD_EOPNOTSUPP
}

// Operations::Operation enum (Operations.cc m_in_flight_ops serialization keys)
enum tOpEnum {
  OP_NONE,
  OP_FLATTEN,
  OP_RESIZE,
  OP_SNAP_CREATE,
  OP_SNAP_REMOVE,
  OP_SNAP_ROLLBACK,
  OP_SNAP_PROTECT,
  OP_SNAP_UNPROTECT,
  OP_SNAP_RENAME
}

// Action kinds dispatched by test drivers and chaos drivers
enum tRbdActionKind {
  ACT_CREATE_IMAGE,
  ACT_WRITE,
  ACT_DISCARD,
  ACT_COR_READ,
  ACT_SNAP_CREATE,
  ACT_SNAP_REMOVE,
  ACT_SNAP_ROLLBACK,
  ACT_SNAP_PROTECT,
  ACT_SNAP_UNPROTECT,
  ACT_SNAP_TRASH_ADD,
  ACT_SNAP_RENAME,
  ACT_SET_SNAP_LIMIT,
  ACT_CLONE,
  ACT_FLATTEN,
  ACT_RESIZE_SHRINK,
  ACT_RESIZE_GROW,
  ACT_REOPEN,
  ACT_DIFF_ITERATE,
  ACT_REMOVE_IMAGE,
  ACT_TRASH_MOVE,
  ACT_TRASH_RESTORE,
  ACT_TRASH_PURGE,
  ACT_DEEP_COPY,
  ACT_FLUSH_WRAP,
  ACT_VERIFY_ALL,
  ACT_CHECK_OBJ_MAY_NOT_EXIST
}

// Feature & flag bitmasks (int bit flags)
// Features:
//   1 = LAYERING
//   2 = OBJECT_MAP
//   4 = FAST_DIFF
//   8 = DEEP_FLATTEN
//  16 = EXCLUSIVE_LOCK
//  32 = CLONE_CHILD (op feature v2)
//  64 = ENCRYPTED
// 128 = MIRRORING (snapshot mode)
//
// Object-map flags:
//   1 = RBD_FLAG_OBJECT_MAP_INVALID
//   2 = RBD_FLAG_FAST_DIFF_INVALID

// Configuration toggles: false = unmodified upstream ceph/ceph main @ 270313dc217, true = fixed
type tRbdCfg = (
  // Defect 1: ImageCtx::add_snap() push_back ascending snaps -> data_ctx.selfmanaged_snap_set_write_ctx -EINVAL & CopyupRequest rbegin..rend inversion
  fixSnapcOrder: bool,

  // Defect 2: SnapshotRemoveRequest::detach_child() runs before m_child_attached check (3-level chain GP -> P -> GC)
  fixSnapRmDetach: bool,

  // Defect 3: object_map::SnapshotRollbackRequest copies S1 map over HEAD without clearing EXISTS_CLEAN->EXISTS, omits invalid-flag propagation, overwrites HEAD before object rollback
  fixRollbackFastDiff: bool,

  // Defect 4: Operations::m_in_flight_ops allows SNAP_REMOVE || SNAP_CREATE (merges S1 into stale HEAD skipping S2) + SnapshotRemoveRequest misses FAST_DIFF_INVALID check
  fixSnapRmVsCreate: bool,

  // Defect 5: cls_rbd::set_protection_status lacks CAS transition guard + lockless snap_protect/snap_unprotect race vs v1 clone
  fixUnprotectRace: bool,

  // Defect 6: object_map::SnapshotCreateRequest failure before snap_info insertion -> Request::invalidate() -ENOENT skips invalidation & filter_return_code() returns 0; SnapshotRemoveRequest ignores -ENOENT
  fixSnapObjMapErr: bool,

  // Defect 7: WriteBlockImageDispatch permanent deadlock on block_writes() flush error, handle_blocked_writes(r) swallowing r<0, and 32-bit FlushTracker::m_next_flush_tid wraparound hang
  fixWriteBlockHang: bool,

  // Defect 8: ObjectMap::aio_update lacks refcount + CoR CopyupRequest not blocked by WriteBlock -> SnapshotRollbackRequest::apply() frees ObjectMap (UAF) + UpdateRequest mutates in-memory map on error
  fixCorObjMapUaf: bool,

  // Defect 9: object_map::DiffRequest(S1, CEPH_NOSNAP) racing SnapshotCreateRequest(S2) skips S2 and reads HEAD OBJECT_EXISTS_CLEAN
  fixDiffVsSnapCreate: bool,

  // Defect 10: cls_rbd guards: snap_limit==0 bypassed in snapshot_add, snapshot_remove/rename/trash_add check r==-ENOENT instead of r<0, and -ESTALE retry leaks selfmanaged snap ID
  fixClsRbdGuards: bool,

  // Defect 11: FlattenRequest::detach_child() detaches parent while detach_parent() checks !image_ctx.parent (nullptr after shrink-to-0 & reopen) leaving unopenable snapshots
  fixFlattenShrink: bool,

  // Defect 12: AbstractObjectWriteRequest::handle_copyup(-ERESTART) jumps directly to write_object() bypassing pre_write_object_map_update() after CoR marked HEAD OBJECT_EXISTS_CLEAN
  fixRestartFastDiff: bool,

  // Defect 13: FlattenRequest / CoR / TrimRequest bypass WriteBlockImageDispatch and race SnapshotCreateRequest (DEEP_FLATTEN silent zero, detach_child dangling parent, TrimRequest deletes S1 objects)
  fixFlattenVsSnap: bool,

  // Defect 14: RemoveRequest::handle_disable_mirror() sets m_ret_val=-ENOTEMPTY then send_close_image(0) overwrites m_ret_val=0 and removes header with live snapshots/clones
  fixRemoveMirror: bool,

  // Defect 15: deep_copy::ObjectCopyRequest hide_parent uses src->parent instead of dst overlap, SnapshotCopyRequest::send_set_head passes overlap==0 (-EINVAL), CopyupRequest drops CREATE_EXCLUSIVE
  fixDeepCopyCrypto: bool,

  // Defect 16: api::Trash::move calls trash_state_set(NORMAL, MOVING) before checking r<0, Trash::restore leaks stuck RESTORING, CloneRequest v1 collision returns 0
  fixTrashAndClone: bool,

  // Defect 17 (discovered by zero-leakage blinded P modeling of 31ed673a74, live on main):
  // CopyupRequest::remove_from_list() omits it->second == this check while handle_copyup(r < 0) calls complete_requests() twice
  fixCopyupRemoveGuard: bool,

  // Historical replay T44 (tracker #68998, PR #23941 -> fixed PR #61129):
  // ObjectMap::object_may_not_exist() unsoundly treated OBJECT_EXISTS / OBJECT_EXISTS_CLEAN as guaranteed RADOS existence
  fixObjectMayNotExist: bool
);

type tRbdReq = (
  kind: tRbdActionKind,
  imgId: int,           // primary target image ID (1..12)
  poolId: int,          // pool ID (1..2)
  objNo: int,           // object index (0..2) or newSize or snapLimit or dstImgId
  val: int,             // data value, snapName, fromSnap, parentImgId, or features
  aux: int,             // parentSnapId, toSnap, childName, or cloneVersion (1 or 2)
  flagA: bool,          // context-specific: injectErrA / deepFlatten / createExclusive / v1Image / forceMirrorSnap
  flagB: bool,          // context-specific: injectErrB / expectProtected / flattenCopy / failFlush
  flagC: bool           // context-specific: injectEstale / forceFastDiffInvalid / forceObjMapInvalid
);

// Events between Driver, RbdCluster, and RbdWorker threads
event eRbdStartPhase: (reply: machine, reqs: seq[tRbdReq], checkQuiescent: bool);
event eRbdPhaseDone;
event eRbdWorkerStep: int;
event eRbdWorkerContinue;
event eRbdWorkerStop;

// Safety and liveness monitor events
event eRbdSpecDataCorruption: string;
event eRbdSpecFastDiff: string;
event eRbdSpecLayering: string;
event eRbdSpecMemory: string;
event eRbdSpecLiveness: string;
event eRbdSpecMetadata: string;
event eRbdSpecSafety: string;
