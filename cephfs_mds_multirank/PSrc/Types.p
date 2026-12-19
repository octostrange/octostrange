// Shared types, configuration flags, and protocol events for CephFS Multi-Rank MDS
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

// Spec events observed by PSpec/Specs.p
event eSpecSplitBrainAuth: string;
event eSpecClientCaps: string;
event eSpecDirfragVersion: string;
event eSpecRefCounts: string;
event eSpecStrayFirst: string;
event eSpecLockState: string;
event eSpecMdsAssertCrash: string;

// Authority sentinel constants matching src/mds/mdstypes.h
// CDIR_AUTH_UNKNOWN = -1, CDIR_AUTH_UNDEF = -2
// @ceph-anchor src/mds/mdstypes.h:CDIR_AUTH_UNDEF

enum tRankState {
  RS_ACTIVE,
  RS_FAILED,
  RS_REPLAY,
  RS_RESOLVE,
  RS_REJOIN
}

enum tExportState {
  EX_NONE,
  EX_LOCKING,
  EX_DISCOVERING,
  EX_FREEZING,
  EX_PREPPING,
  EX_WARNING,
  EX_EXPORTING,
  EX_LOGGINGFINISH,
  EX_NOTIFYING,
  EX_CANCELLING
}

enum tImportState {
  IM_NONE,
  IM_DISCOVERING,
  IM_DISCOVERED,
  IM_PREPPING,
  IM_PREPPED,
  IM_LOGGINGSTART,
  IM_ACKING,
  IM_FINISHING,
  IM_ABORTING
}

enum tLockState {
  LS_SYNC,
  LS_LOCK,
  LS_MIX,
  LS_EXCL,
  LS_SYNC_LOCK,
  LS_MIX_LOCK,
  LS_MIX_SYNC,
  LS_SYNC_MIX,
  LS_XLOCK
}

enum tLockAction {
  LA_SYNC,
  LA_LOCK,
  LA_MIX,
  LA_LOCKACK,
  LA_SYNCACK,
  LA_MIXACK
}

enum tSessState {
  SS_CLOSED,
  SS_OPENING,
  SS_OPEN,
  SS_CLOSING,
  SS_STALE
}

enum tJournalKind {
  JK_SUBTREEMAP,
  JK_IMPORT_START,
  JK_IMPORT_FINISH_OK,
  JK_IMPORT_FINISH_ABORT,
  JK_EXPORT,
  JK_FRAG_PREPARE,
  JK_FRAG_COMMIT,
  JK_FRAG_ROLLBACK,
  JK_DIR_MUTATE
}

enum tAsyncKind {
  AK_EXPORT_DISCOVER,
  AK_EXPORT_DISCOVER_ACK,
  AK_EXPORT_PREP,
  AK_EXPORT_PREP_ACK,
  AK_EXPORT_NOTIFY,
  AK_EXPORT_NOTIFY_ACK,
  AK_EXPORT_DIR,
  AK_EXPORT_DIR_ACK,
  AK_EXPORT_FINISH,
  AK_EXPORT_CANCEL,
  AK_IMPORT_LOGGED_START,
  AK_EXPORT_FINISH_LOGGED,
  AK_EXPORT_CAPS,
  AK_EXPORT_CAPS_ACK,
  AK_FILE_LOCK,
  AK_SIMPLE_LOCK,
  AK_FRAG_NOTIFY,
  AK_CLIENT_CAP_EXPORT,
  AK_REJOIN_WEAK,
  AK_REJOIN_STRONG,
  AK_REJOIN_ACK,
  AK_RESOLVE,
  AK_OPEN_INO,
  AK_OPEN_INO_REPLY,
  AK_DISCOVER_REQ,
  AK_RENAME_ROLLBACK_DONE,
  AK_SNAP_SYNC,
  AK_EVAL_WAITER
}

enum tMdsOpKind {
  // Export / Import / Cap Export
  OP_EXPORT_START,
  OP_EXPORT_CANCEL_LOCAL,
  OP_EXPORT_CAPS_SEND,
  OP_EXPORT_REMAINING_CAPS,
  // Dirfrag Split / Merge / Replay
  OP_FRAG_SPLIT_START,
  OP_FRAG_SPLIT_COMMIT,
  OP_FRAG_NOTIFY_REPLICA,
  OP_FRAG_CRASH_ROLLBACK,
  OP_SUBTREEMAP_REPLAY_CHECK,
  // Locks & Lock Cache & Sessions
  OP_LOCK_SEND_MSG,
  OP_LOCK_CACHE_OP,
  OP_SESSION_RECONNECT,
  OP_FORCE_OPEN_SESSION_RACE,
  // Cross-MDS Rename & Unlink Stray
  OP_PEER_RENAME_START,
  OP_PEER_RENAME_ABORT,
  OP_SNAP_CREATE,
  OP_UNLINK_STRAY,
  // Recovery / up:rejoin / open_ino / discover
  OP_RANK_FAIL,
  OP_RANK_RECOVER_REPLAY,
  OP_RANK_RECOVER_RESOLVE,
  OP_RANK_RECOVER_REJOIN,
  OP_REJOIN_SEND_WEAK,
  OP_REJOIN_SEND_STRONG,
  OP_REJOIN_GATHER_FINISH,
  OP_REJOIN_INVENT_UNDEF,
  OP_REJOIN_TRIM_INODE,
  OP_OPEN_INO_START,
  OP_DISCOVER_DIRFRAG,
  OP_DISCOVER_PATH_INODE,
  // Control / Bus drain
  OP_DRAIN_ALL,
  OP_STEP_BUS
}

type tMdsCfg = (
  // 15 mined open/historical Redmine & Telemetry crash toggles
  fixExportCapIdZero: bool,         // #84822 MDCache::export_remaining_imported_caps cap_id=0
  fixImportAbortSnapEval: bool,     // #83865 Migrator::import_reverse + Locker::try_eval non-auth/snaplock
  fixFragFinishPinRef: bool,        // #83858 CDir::finish_old_fragment refcount/pin assert on split/notify
  fixFragRollbackProjVer: bool,     // #82968 + NEW BUG 5: rollback_uncommitted_fragments projected_version != version
  fixSubtreeMapReplay: bool,        // #82971/#82939 ESubtreeMap::replay + EImportFinish::replay mismatch
  fixFileLockRejoining: bool,       // #84409 Locker::handle_file_lock/handle_simple_lock survivor STATE_REJOINING
  fixLockCacheMigrate: bool,        // #69351 Locker::acquire_locks MDLockCache auth/frozen asserts
  fixGetSessionInst: bool,          // #60980 MDSRank::get_session inst == imported_session->info.inst
  fixRenameRollbackRef: bool,       // #83853 cross-MDS rename peer rollback ref_map[by] > 0
  fixUnlinkStrayFirst: bool,        // #60669 Server::_unlink_local in->first <= straydn->first
  fixRejoinFetchComplete: bool,     // #82399 open_undef_inodes_dirfrags / open_ino_batch_submit !is_complete()
  fixRejoinWeakOrder: bool,         // #82990 handle_cache_rejoin_weak out-of-order/dup (already patched on 270313dc217)
  fixOpenInoLoop: bool,             // #84179 do_open_ino / handle_open_ino_reply infinite retry loop
  fixDiscoverSelf: bool,            // #84224 + NEW BUG 6c: discover_dir_frag self-send + discover_path(CInode*) waiter drop
  fixRejoinAuthUndef: bool,         // #60986 rejoin_send_rejoins auth >= 0 (CDIR_AUTH_UNDEF)

  // 5 BRAND-NEW unreported bugs discovered on main @ 270313dc217
  fixImportLogStartAbort: bool,     // NEW BUG 1: exporter fail in IMPORT_LOGGINGSTART -> import_logged_start crash + PIN/session leak
  fixConcForceOpenSess: bool,       // NEW BUG 2: concurrent prepare_force_open_sessions -> finish/close SIGABRT
  fixStaleExportCancel: bool,       // NEW BUG 3: missing tid check in handle_export_cancel & handle_export_notify_ack
  fixRejoinWeakNullInode: bool,     // NEW BUG 4: handle_cache_rejoin_weak survivor cap_exports null CInode* SIGSEGV
  fixExportCapsRace: bool,          // NEW BUG 6a+6b: handle_export_caps auth race + process_imported_caps rejoin_session_map gate

  numRanks: int,                    // 2 or 3 MDS ranks
  numClients: int,                  // 1 or 2 CephFS clients
  numDirs: int,                     // 2 or 3 subtrees/dirfrags
  enableBystander: bool,            // whether rank 2 holds bystander replicas of dir 0
  injectAmbiguousSubtreeMap: bool   // optional journal inconsistency injection for #82971
);

type tMdsReq = (
  op: tMdsOpKind,
  rank: int,
  peer: int,
  dirId: int,
  ino: int,
  client: int,
  arg1: int,
  arg2: int
);

type tMdsPhase = (
  reqs: seq[tMdsReq],
  drainBeforeCheck: bool,
  checkQuiescent: bool
);

type tAsyncMsg = (
  msgId: int,
  kind: tAsyncKind,
  fromRank: int,
  toRank: int,
  dirId: int,
  ino: int,
  client: int,
  tid: int,
  arg1: int,
  arg2: int,
  flag: bool
);

type tDirCache = (
  present: bool,
  authFirst: int,
  authSecond: int,
  isSubtreeRoot: bool,
  isComplete: bool,
  version: int,
  projectedVersion: int,
  isFrozenTree: bool,
  isFrozenDir: bool,
  isFragmenting: bool,
  isSplit: bool,
  replicas: set[int],
  pinImporting: int,
  pinRequest: int,
  pinPtrWaiter: int,
  authPins: int,
  lockCacheActive: bool,
  lockCacheOp: int
);

type tInodeCache = (
  present: bool,
  isAuth: bool,
  ambiguousAuth: bool,
  authRank: int,
  isRejoining: bool,
  isFrozenInode: bool,
  isFrozenAuthPin: bool,
  isExportingCaps: bool,
  firstSnap: int,
  parentDir: int,
  isRemoteLink: bool,
  pinImportingCaps: int,
  pinExportingCaps: int,
  pinTempExporting: int,
  pinFrozen: int,
  pinImporting: int,
  fileLock: tLockState,
  fileGather: set[int],
  snapLock: tLockState,
  snapGather: set[int],
  snapEvalPending: bool,
  policyLock: tLockState,
  policyEvalPending: bool,
  replicas: set[int],
  // Cap tracking for up to 2 clients (client 0 and client 1)
  c0CapId: int,
  c0Importing: bool,
  c1CapId: int,
  c1Importing: bool
);

type tSessionRec = (
  st: tSessState,
  stateSeq: int,
  instNonce: int,
  importingCount: int,
  clientOpened: bool
);

type tExportRec = (
  st: tExportState,
  peer: int,
  tid: int,
  peerCapId: int,
  hasC0Cap: bool,
  warningWaiting: set[int],
  notifyWaiting: set[int]
);

type tImportRec = (
  st: tImportState,
  peer: int,
  tid: int,
  bystanders: set[int],
  hasPeerExports: bool,
  // sessions recorded in stat.session_map (swapped in import_logged_start!)
  c0InStatMap: bool,
  c0StatSseq: int,
  c1InStatMap: bool,
  c1StatSseq: int
);

type tPeerRenameRec = (
  active: bool,
  leader: int,
  srcAuth: int,
  isInodeExporter: bool,
  isAmbiguousAuth: bool,
  isAmbiguousPeerUpdate: bool,
  hasRollbackBl: bool,
  peerUpdateJournaled: bool,
  srcdnPresent: bool,
  aborted: bool
);

type tJournalRec = (
  kind: tJournalKind,
  dirId: int,
  ver: int,
  peer: int,
  flag: bool
);

type tOpenInoRec = (
  active: bool,
  wantReplica: bool,
  discover: bool,
  authHint: int,
  checked: set[int],
  retries: int
);

type tMdsRank = (
  st: tRankState,
  epoch: int,
  globalSnapSeq: int,
  recoverySet: set[int],
  rejoinGather: set[int],
  rejoinSent: set[int],
  rejoinAckGather: set[int],
  rejoinWeakApplied: set[int],
  rejoinSessionMapNonEmpty: bool,
  rejoinClientMap: set[int],
  ambiguousImports: set[int],
  capImportsC0: set[int],
  capExportsTarget: map[int, int],
  rejoinUndefInodes: set[int],
  uncommittedFragDir: int,
  uncommittedFragOrigVer: int,
  uncommittedFragCommitted: bool,
  pendingDiscoverWaiters: int,
  dirs: seq[tDirCache],
  inodes: seq[tInodeCache],
  sessions: seq[tSessionRec],
  exports: seq[tExportRec],
  imports: seq[tImportRec],
  peerRenames: seq[tPeerRenameRec],
  openInos: seq[tOpenInoRec],
  journal: seq[tJournalRec]
);

type tClientRec = (
  instNonce: int,
  // capIds[ino * 3 + rank] = cap_id (0 if none)
  capIds: seq[int],
  droppedCaps: int
);

// Driver <-> Cluster <-> Worker events
event eMdsStartPhase: (reply: machine, reqs: seq[tMdsReq], drainBeforeCheck: bool, checkQuiescent: bool);
event eMdsPhaseDone;
event eMdsRunOp: (reply: machine, req: tMdsReq);
event eMdsOpDone;
event eMdsBusStep: (reply: machine, idx: int);
event eMdsBusStepDone: bool;
event eMdsDrainBus: machine;
event eMdsDrainDone;
event eMdsCheckQuiescence: machine;
event eMdsQuiescenceDone;
event eMdsQueryState: machine;
event eMdsStateSnap: (busLen: int, rankStates: seq[tRankState]);
