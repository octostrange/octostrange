// Types, configuration flags, and events for Ceph librbd ExclusiveLock / Watcher / ImageState / Operations model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/librbd/ManagedLock.cc:send_acquire_lock
// @ceph-anchor src/librbd/ManagedLock.cc:send_reacquire_lock
// @ceph-anchor src/librbd/ExclusiveLock.cc:post_acquire_lock_handler
// @ceph-anchor src/librbd/Watcher.cc:unregister_watch
// @ceph-anchor src/librbd/ImageWatcher.cc:handle_operation_request
// @ceph-anchor src/librbd/ImageState.cc:prepare_lock
// @ceph-anchor src/librbd/ImageState.cc:is_closed
// @ceph-anchor src/librbd/exclusive_lock/PreReleaseRequest.cc:handle_prepare_lock
// @ceph-anchor src/librbd/exclusive_lock/PreAcquireRequest.cc:handle_prepare_lock
// @ceph-anchor src/librbd/image/RefreshRequest.cc:send_v2_open_object_map
// @ceph-anchor src/librbd/image/RefreshRequest.cc:send_v2_open_journal
// @ceph-anchor src/librbd/Operations.cc:handle_remote_request
// @ceph-anchor src/cls/lock/cls_lock.cc:set_cookie
// @ceph-anchor src/osdc/Objecter.cc:_linger_by_cookie

// Error codes (matching POSIX / Ceph negative errno semantics)
enum tRbdErr {
  ERR_OK,
  ERR_EAGAIN,
  ERR_EBUSY,
  ERR_EROFS,
  ERR_EIO,
  ERR_ENOENT,
  ERR_EINVAL,
  ERR_ERESTART,
  ERR_ETIMEDOUT,
  ERR_ECANCELED,
  ERR_ESHUTDOWN,
  ERR_EBLOCKLISTED,
  ERR_ENOTCONN
}

// ManagedLock::State (src/librbd/ManagedLock.h:173-188)
enum tMlState {
  ML_UNINITIALIZED,
  ML_INITIALIZING,
  ML_UNLOCKED,
  ML_LOCKED,
  ML_ACQUIRING,
  ML_POST_ACQUIRING,
  ML_WAITING_FOR_REGISTER,
  ML_WAITING_FOR_LOCK,
  ML_REACQUIRING,
  ML_PRE_RELEASING,
  ML_RELEASING,
  ML_PRE_SHUTTING_DOWN,
  ML_SHUTTING_DOWN,
  ML_SHUTDOWN
}

// ManagedLock::Action (src/librbd/ManagedLock.h:190-196)
enum tMlAction {
  MLA_TRY_LOCK,
  MLA_ACQUIRE_LOCK,
  MLA_REACQUIRE_LOCK,
  MLA_RELEASE_LOCK,
  MLA_SHUT_DOWN
}

// Watcher::WatchState (src/librbd/Watcher.h:69-73)
enum tWatchState {
  WS_IDLE,
  WS_REGISTERING,
  WS_REWATCHING
}

// ImageState::State (src/librbd/ImageState.h)
enum tImgState {
  IS_OPEN,
  IS_REFRESHING,
  IS_SETTING_SNAP,
  IS_PREPARING_LOCK,
  IS_CLOSING,
  IS_CLOSED
}

// ImageState::ActionType
enum tImgAction {
  IA_REFRESH,
  IA_SET_SNAP,
  IA_LOCK,
  IA_CLOSE
}

// Lock wait reason for exact runtime deadlock classification
enum tLockWaitKind {
  LW_NONE,
  LW_OWNER_S,
  LW_OWNER_U,
  LW_IMAGE_S,
  LW_IMAGE_U,
  LW_ML,
  LW_OCI,
  LW_WATCH_S,
  LW_WATCH_U,
  LW_STATE,
  LW_ML_ACTION,
  LW_IMG_ACTION,
  LW_CHILD,
  LW_NOTIFIER_FLUSH,
  LW_DISPATCH_OPS,
  LW_ASYNC_REQS
}

// Test driver actions
enum tRbdActionKind {
  ACT_ACQUIRE_LOCK,          // client calls exclusive_lock->acquire_lock()
  ACT_TRY_LOCK,              // client calls exclusive_lock->try_acquire_lock()
  ACT_RELEASE_LOCK,          // client calls exclusive_lock->release_lock()
  ACT_SHUTDOWN_LOCK,         // client calls exclusive_lock->shut_down()
  ACT_IO_WRITE,              // IO hits exclusive_lock::ImageDispatch::needs_exclusive_lock()
  ACT_FWD_RPC,               // client calls Operations forwarded RPC (fixed request_id)
  ACT_WATCH_ERROR,           // objecter->finish_strand fires WatchCtx::handle_error
  ACT_STALE_WATCH_ERROR,     // delayed finish_strand handle_error with stale watch handle
  ACT_REQUEST_LOCK_NOTIFY,   // peer sends RequestLockPayload to client
  ACT_REFRESH,               // client calls ImageState::refresh()
  ACT_SET_SNAP,              // client calls ImageState::snap_set(snapId)
  ACT_CLOSE,                 // client calls ImageState::close() (CloseRequest)
  ACT_REOPEN,                // reopen closed client cleanly (for multi-phase chaos)
  ACT_DISABLE_FEATURES,      // client runs DisableFeaturesRequest on OSD header
  ACT_OSD_DISABLE_FEAT,      // update OSD header features (e.g. disable EXCLUSIVE_LOCK/OBJMAP/JOURNAL)
  ACT_OSD_ENABLE_FEAT,       // update OSD header features (e.g. dynamically enable EXCLUSIVE_LOCK/OBJMAP/JOURNAL)
  ACT_OSD_REMOVE_HEADER,     // remove header object on OSD (next rewatch fails -ENOENT)
  ACT_EXT_BREAK_LOCK,        // peer runs BreakRequest (flagA = forceBreak, flagB = withoutBlocklist)
  ACT_OWNER_START_OP,        // thread holds owner_lock(shared) -> exclusive_lock->start_op (m_lock)
  ACT_OWNER_UNIQUE_WRITER,   // thread acquires owner_lock(unique) briefly (e.g. set_exclusive_lock_policy)
  ACT_SET_HEADER_DIRTY,      // bump refreshSeq on client (HeaderUpdatePayload)
  ACT_COALESCE_SEQ           // enqueue [ACQUIRE, RELEASE] + ACQUIRE to test append_context FIFO
}

// Configuration toggles: false = upstream Ceph main @ 270313dc217, true = fixed
type tRbdCfg = (
  // Defect 1: ImageWatcher.cc:795-819, 935-963; Operations.cc:323-342, 428-433
  fixRpcCompleteCache: bool,

  // Defect 2: RefreshRequest.cc:1150-1165; PreReleaseRequest.cc:104-160; ExclusiveLock.cc:173-197, 271-279
  fixStateQueueDeadlock: bool,

  // Defect 3: ManagedLock.cc:578-610; ImageWatcher.cc:1056-1072
  fixOwnerIdDeadlock: bool,

  // Defect 4: ExclusiveLock.cc:264-268; SetSnapRequest.cc:112
  fixOwnerLockDeadlock: bool,

  // Defect 5: exclusive_lock/ImageDispatch.cc:241-317; io/Dispatcher.h:222-241
  fixDispatchUaf: bool,

  // Defect 6: ManagedLock.cc:206-233, 625-645; BreakRequest.cc:78-95
  fixRewatchDrop: bool,

  // Defect 7: ManagedLock.cc:602-622; cls_lock.cc:596-607; Objecter.cc:897
  fixCookieReuse: bool,

  // Defect 8: Watcher.cc:160-188, 230-246; RewatchRequest.cc:46-54
  fixUnwatchUaf: bool,

  // Defect 9: PostAcquireRequest.cc:106-136, 331-359; ManagedLock.cc:563-575
  fixPostAcquireRevert: bool,

  // Defect 10: PreReleaseRequest.cc:183-225; ManagedLock.cc:727-732, 789-811; CloseRequest.cc:165-166
  fixPreReleaseCrash: bool,

  // Defect 11: CloseRequest.cc:191-207, 276-289, 325-351; ImageWatcher.cc:153-161; Notifier.cc:49
  fixCloseNotifyUaf: bool,

  // Defect 12: ManagedLock.cc:130-146, 375-392, 482-496; DisableFeaturesRequest.cc:526-539
  fixWaitRegAndCoalesce: bool,

  // Defect 13 (#81663 Assertion 1 + journal/blocked_writes siblings):
  // PreReleaseRequest.cc:116-126,163-168; ImageState.cc:627-641,719-725;
  // RefreshRequest.cc:57,931-977,1037-1077,1458-1471; CloseRequest.cc:165-166
  fixRefreshReopen: bool,

  // Defect 14 (NEW P-chaos discovery): ~PreReleaseRequest() (PreReleaseRequest.cc:51,55-59,357-360)
  // calls ImageState::handle_prepare_lock_complete() synchronously BEFORE async m_on_finish
  // (ManagedLock::handle_pre_release_lock, ManagedLock.cc:698-705) transitions STATE_PRE_RELEASING ->
  // STATE_RELEASING (is_lock_owner() still true!), allowing a queued RefreshRequest to reopen
  // object_map/journal even when prepare_lock() succeeded with r==0 (no CloseRequest racing)!
  fixPreReleaseEarlyUnlock: bool,

  // Defect 15 (NEW sibling): PreAcquireRequest.cc:59-64 ignores -ESHUTDOWN -> PostAcquireRequest
  // races concurrent RefreshRequest ([REFRESH, CLOSE] in ImageState) -> PostAcquireRequest.cc:334,337
  // / RefreshRequest.cc:1222 / CloseRequest.cc:165-166 SIGABRT + Journal UAF
  fixPreAcquireClose: bool,

  // Defect 16 (NEW sibling + P-chaos discovery): DisableFeaturesRequest.cc:66-75,132-155,621 +
  // EnableFeaturesRequest.cc:62-71 async_requests <-> ImageState::prepare_lock circular deadlock
  // with SetSnapRequest/RefreshRequest, plus DisableFeaturesRequest self/circular deadlock calling
  // acquire_lock()/release_lock() while registered in async_requests & holding STATE_PREPARING_LOCK
  fixFeatPrepDeadlock: bool,

  // Initial cluster parameters
  numClients: int,                 // 1 or 2
  initFeatExcl: bool,              // RBD_FEATURE_EXCLUSIVE_LOCK
  initFeatObjMap: bool,            // RBD_FEATURE_OBJECT_MAP
  initFeatJournal: bool,           // RBD_FEATURE_JOURNALING
  c0BlocklistOnBreak: bool,
  c1BlocklistOnBreak: bool,
  c0PolicyAuto: bool,              // true=AutomaticPolicy, false=StandardPolicy
  c1PolicyAuto: bool,
  initForceCookieReuse: bool,
  initOldOsdRejectJournaling: bool,
  chaosMode: bool
);

type tRbdReq = (
  kind: tRbdActionKind,
  cid: int,           // target client (0 or 1)
  argInt: int,        // snapId / featureMask / errCode selector
  flagA: bool,        // context-specific fault or mode flag
  flagB: bool,        // context-specific fault or mode flag
  flagC: bool         // context-specific fault or mode flag
);

// Events between Driver, RbdLockCluster, and RbdWorker
event eRbdStartPhase: (reply: machine, reqs: seq[tRbdReq], checkQuiescent: bool);
event eRbdPhaseDone;
event eWorkerStep: int;
event eWorkerContinue;
event eWorkerStop;

// Safety and liveness monitor events
event eRbdSpecDeadlock: string;
event eRbdSpecLiveness: string;
event eRbdSpecUaf: string;
event eRbdSpecSplitBrain: string;
event eRbdSpecAbort: string;
event eRbdSpecContract: string;
