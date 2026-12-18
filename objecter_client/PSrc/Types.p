// Types, configuration flags, and events for Ceph RADOS Objecter client model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/osdc/Objecter.cc:handle_osd_op_reply
// @ceph-anchor src/osdc/Objecter.cc:handle_osd_map
// @ceph-anchor src/osdc/Objecter.cc:handle_osd_backoff
// @ceph-anchor src/osdc/SplitOp.cc:create
// @ceph-anchor src/msg/async/ProtocolV2.h:out_queue
// @ceph-anchor src/osd/Session.cc:check_backoff
// @ceph-anchor src/common/ceph_timer.h:timer_thread

enum tPoolState {
  POOL_EXIST,
  POOL_DNE,
  POOL_EIO
}

enum tBackoffState {
  BO_NONE,
  BO_NEW,
  BO_ACKED,
  BO_DELETING
}

enum tErrCode {
  ERR_OK,
  ERR_EAGAIN,
  ERR_EIO,
  ERR_POOL_DNE,
  ERR_ENOENT,
  ERR_ENOTCONN,
  ERR_ECANCELED,
  ERR_ETIMEDOUT
}

enum tMsgKind {
  MSG_OSD_OP,
  MSG_BACKOFF_ACK
}

enum tObjActionKind {
  ACT_OP_READ,
  ACT_OP_WRITE,
  ACT_SPLIT_READ,
  ACT_OSD_MAP_UPDATE,
  ACT_SUBSYS_CANCEL,
  ACT_ASIO_CANCEL,
  ACT_OP_CANCEL_WRITES,
  ACT_OP_CANCEL_SPLIT,
  ACT_LINGER_WATCH,
  ACT_LINGER_DISCONNECT,
  ACT_LINGER_CANCEL,
  ACT_TICK,
  ACT_BACKOFF_SEQ,
  ACT_MIGRATION_REDIRECT,
  ACT_SUBMIT_COMMAND,
  ACT_OP_RESUBMIT_TIMED,
  ACT_OP_READ_RWORDERED,
  ACT_OP_WRITE_FULL_TRY
}

// Map update kinds for ACT_OSD_MAP_UPDATE
enum tMapUpdateKind {
  MAP_BUMP_ONLY,          // Incremental epoch bump (replaces osdmap / invalidates raw pi)
  MAP_DELETE_POOL,        // Delete target pool (POOL_EXIST -> POOL_DNE)
  MAP_SET_POOL_EIO,       // Set FLAG_EIO on target pool (POOL_EXIST or POOL_DNE -> POOL_EIO)
  MAP_MULTI_RESEND_EIO,   // Multi-epoch [e+1: primary OSD0->OSD1, e+2: target pool FLAG_EIO]
  MAP_MULTI_RESEND_DNE,   // Multi-epoch [e+1: primary OSD0->OSD1, e+2: target pool POOL_DNE]
  MAP_CLEAR_PAUSEWR,      // Clear CEPH_OSDMAP_PAUSEWR & advance epoch past epoch_barrier
  MAP_RECOVER_HOMELESS,   // Assign acting OSD 0 to previously homeless pool
  MAP_CLOSE_OSD0          // Mark OSD 0 down -> close_session(OSD 0)
}

// Configuration toggles: false = upstream Ceph main @ 270313dc217, true = fixed
type tObjCfg = (
  // Defect 1: Objecter.cc:4309,4376,3815 (handle_osd_op_reply drops rwlock before _finish_op check_latest_map_ops.find)
  fixFinishMapCheckRace: bool,

  // Defect 2: Objecter.cc:2567-2579,2635-2639,4290-4306,4368,2517-2521,3839-3842 (num_in_flight underflow & _finish_unsent_op leak)
  fixInflightAccounting: bool,

  // Defect 3: Objecter.cc:2942-2967,2871-2889 (subsystem_cancel double-unlock EPERM + splitop rwlock deadlock)
  fixSubsystemCancel: bool,

  // Defect 4: SplitOp.cc:77-78,136-137, SplitOp.h:557-559, Objecter.cc:4309,4384-4395 (~ECSplitOp assemble_buffer_read without rwlock)
  fixSplitAssembleCache: bool,

  // Defect 5: SplitOp.cc:1209,1323-1364, Objecter.cc:2498-2524,2553,2763,2832 (raw pi relock, sub_op post-submit UAF, cancel race, redrive timeout)
  fixSplitCreateRelock: bool,

  // Defect 6: Objecter.cc:1234-1254,1323,1528-1536 (multi-epoch handle_osd_map need_resend_linger UAF / ceph_assert(op->session))
  fixMultiEpochLinger: bool,

  // Defect 7: Objecter.cc:988-996,1913-1928,870-874 (_check_linger_pool_eio pool_dne + nullptr info->session in _linger_cancel)
  fixLingerEioNull: bool,

  // Defect 8: Objecter.cc:1784-1813,3815,2772-2773,1477-1483 (_check_op_pool_eio omits _op_cancel_map_check; relock & need_resend ignore POOL_EIO)
  fixPoolEioMapCheck: bool,

  // Defect 9: Objecter.cc:4468-4479,3862 (handle_osd_backoff UNBLOCK ignores op->target.paused)
  fixBackoffCheckPaused: bool,

  // Defect 10: Objecter.cc:4434-4439,3883-3886, ProtocolV2.h:103, Session.cc:80-108 (ACK_BLOCK prio 63 < high-prio MOSDOp 196)
  fixBackoffAckPriority: bool,

  // Defect 11: Objecter.cc:694-712,761-776,866-885,1036-1044,1839-1870,2388 (stale _linger_reconnect clears last_error; failed commit sets registered; cancel omits map check)
  fixLingerReconnect: bool,

  // Defect 12: Objecter.cc:2762-2779,4213-4239 (_op_submit relock misses same-epoch migration watermark -> ceph_assert(found))
  fixMigrationRelock: bool,

  // Defect 13: Objecter.cc:5831-5837,5944-5955, ceph_timer.h:126-135 (CommandOp timeout lambda captures raw CommandOp* across unlocked timer callback)
  fixTimerRawPtr: bool,

  // Defect 14: Objecter.cc:200-202,2711-2718,2894,3056-3096 (op_cancellation positive +125 -> SUCCESS; op_cancel_writes skips homeless_session)
  fixAsioAndHomelessCancel: bool,

  // Historical #80754 (PR #71984 / fix PR #72043): _maybe_arm_op_timeout() on redirect/-EAGAIN tid change
  enableResubmitTimeoutModel: bool,
  fixOpTimeoutResubmit: bool,

  // Historical #81205 (PR #33020 / fix PR #72289): target_should_be_paused() drops CEPH_OSD_FLAG_RWORDERED when full
  fixTargetPausedRwOrdered: bool,

  // Initial cluster state parameters
  initPauseWr: bool,
  initPool1Migrating: bool,
  initPool1Eio: bool,
  initEpochBarrier: int,
  initOsdmapFull: bool
);

type tObjReq = (
  kind: tObjActionKind,
  pool: int,
  hobj: int,
  priority: int,          // 0 = default (63), 196 = high priority
  subsystem: int,
  mapKind: tMapUpdateKind,
  flagA: bool,            // context-specific: forceEagain / failRegEnoent / autoCancelOnErr
  flagB: bool,            // context-specific: forceRelock / asioCancelable / withTimeout
  flagC: bool             // context-specific: withTimeout (for split read) / alsoPool1Eio
);

// Events between Driver, ObjecterCluster, and ObjWorker threads
event eObjStartPhase: (reply: machine, reqs: seq[tObjReq], checkQuiescent: bool);
event eObjPhaseDone;
event eWorkerStep: int;
event eWorkerContinue;
event eWorkerStop;

// Safety and liveness monitor events
event eObjSpecAbort: string;
event eObjSpecDataRace: string;
event eObjSpecAccounting: string;
event eObjSpecSafety: string;
event eObjSpecLiveness: string;
event eObjSpecCallback: string;
