// Types, configuration flags, wire frames, and events for Classic AsyncMessenger v2,
// Crimson Seastar Messenger v2, and Classic <-> Crimson msgr2 interop model.
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/msg/async/ProtocolV2.cc:handle_reconnect
// @ceph-anchor src/msg/async/ProtocolV2.cc:reuse_connection
// @ceph-anchor src/msg/async/ProtocolV2.cc:send_server_ident
// @ceph-anchor src/msg/async/AsyncConnection.cc:process
// @ceph-anchor src/msg/async/AsyncMessenger.cc:reap_dead
// @ceph-anchor src/crimson/net/ProtocolV2.cc:trigger_replacing
// @ceph-anchor src/crimson/net/ProtocolV2.cc:execute_establishing
// @ceph-anchor src/crimson/net/io_handler.cc:to_new_sid
// @ceph-anchor src/crimson/net/FrameAssemblerV2.cc:shutdown_socket
// @ceph-anchor src/crimson/net/SocketMessenger.cc:mark_down_all_ports

enum tPeerImpl {
  IMPL_CLASSIC,
  IMPL_CRIMSON
}

enum tMsgrPolicy {
  POL_LOSSLESS_PEER,     // lossy=false, server=false, standby=true,  resetcheck=false
  POL_LOSSLESS_CLIENT,   // lossy=false, server=false, standby=false, resetcheck=true
  POL_LOSSY_CLIENT,      // lossy=true,  server=false, standby=false, resetcheck=false
  POL_STATEFUL_SERVER,   // lossy=false, server=true,  standby=true,  resetcheck=true
  POL_STATELESS_SERVER   // lossy=true,  server=true,  standby=false, resetcheck=false, register_lossy_clients=false
}

// Configuration toggles: false = upstream ceph/ceph main @ 270313dc217, true = fixed
type tMsgrCfg = (
  // Topology: up to 3 peers (0, 1, 2) with independent Classic/Crimson impl & policies
  impl0: tPeerImpl,
  impl1: tPeerImpl,
  impl2: tPeerImpl,
  pol0: tMsgrPolicy,
  pol1: tMsgrPolicy,
  pol2: tMsgrPolicy,

  // Classic AsyncMessenger v2 defects (1..9)
  fixClassicServerCookie: bool,      // #1: ProtocolV2.cc:2614-2636 validate server_cookie in handle_reconnect
  fixClassicReuseMetaWipe: bool,     // #2: ProtocolV2.cc:262-282,2842,2863-2864 assign auth_meta/comp_meta in deactivate_existing
  fixClassicCenterAffinity: bool,    // #3: ProtocolV2.cc:484-491, AsyncConnection.cc:345,818-844 guard send_keepalive/shutdown on !replacing
  fixClassicLosslessSeq: bool,       // #4: ProtocolV2.cc:228-249,2066-2075,2982-2984 reset out_seq=0 on fresh SERVER_IDENT & SESSION_RESET(false)
  fixClassicOldMsgWedge: bool,       // #5: ProtocolV2.cc:493-518,1470,1504-1514 reset_throttle + state=READY + continue on old msg
  fixClassicKeepaliveLost: bool,     // #6: ProtocolV2.cc:760-765,788-791,1363-1369 include keepalive in is_queued() and ready()
  fixClassicAcceptUnreg: bool,       // #7: ProtocolV2.cc:3015-3039 only unregister_conn when state==CLOSED, not state==NONE
  fixClassicWriteRaceUaf: bool,      // #8: ProtocolV2.cc:164-179,561-564,615-645,689-712 + AsyncConnection.cc:424-529
  fixClassicAddrDrift: bool,         // #9: ProtocolV2.cc:2190-2198 + AsyncMessenger.cc:872,1207-1216 re-key conns on peer_addrs change
  fixClassicReuseFrameAsmRace: bool, // Historical #55851 (PR #35816 / fix PR #47301): defer tx/rx_frame_asm.set_is_rev1() & peer_supported_features to deactivate_existing

  // Crimson Messenger v2 & Cross-Core ProtocolV2 <-> IOHandler defects (10..18)
  fixCrimsonShardCleanup: bool,      // #10: io_handler.cc:674-685,749-790 await cleanup_prv_shard in to_new_sid
  fixCrimsonProtoConn: bool,         // #11: io_handler.cc:384-398,725-738 reset protocol_is_connected=false on delay/drop fault
  fixCrimsonSockShutdown: bool,      // #12: FrameAssemblerV2.cc:190-221 + ProtocolV2.cc:2111-2119 capture sock ref & smp::submit_to close
  fixCrimsonMarkDownRace: bool,      // #13: SocketMessenger.h:167-178 + SocketMessenger.cc:286-290 shard-recheck retry loop on mark_down
  fixCrimsonStaleFault: bool,        // #14: ProtocolV2.cc:290-311,2186-2207 versioned open_epoch on notify_out_fault
  fixCrimsonReplaceOrder: bool,      // #15: ProtocolV2.cc:2085-2163 reset_session(true) & update features BEFORE dispatch_accept()
  fixCrimsonCloseDispatch: bool,     // #16: io_handler.cc:453-495,997-1005,1314-1352 + ProtocolV2.cc:1879-1919
  fixCrimsonLosslessSeq: bool,       // #19 (chaos): io_handler.cc:514-518,563-583,608 reset out_seq=0 on reset_session(false) & requeue_out_sent
  fixCrimsonServerCookie: bool,      // #20 (chaos): ProtocolV2.cc:1586-1729 validate reconnect.server_cookie() in server_reconnect()

  // Classic <-> Crimson Interop & Shared Protocol defects (17..18)
  fixInteropLossyCookie: bool,       // #17: reject client_cookie==0 on lossless & honor register_lossy_clients==false
  fixSharedStaleCsWait: bool         // #18: reset connect_seq=0 on send_server_ident & accept reconnect in STANDBY
);

// Wire protocol frame tags (shared by Classic & Crimson msgr2)
enum tFrameTag {
  FT_CLIENT_IDENT,
  FT_SERVER_IDENT,
  FT_SESSION_RECONNECT,
  FT_SESSION_RECONNECT_OK,
  FT_SESSION_RESET,
  FT_SESSION_RETRY,
  FT_SESSION_RETRY_GLOBAL,
  FT_WAIT,
  FT_MESSAGE,
  FT_ACK,
  FT_KEEPALIVE2,
  FT_KEEPALIVE2_ACK
}

enum tSockErr {
  ERR_NONE,
  ERR_CONN_RESET,
  ERR_BROKEN_PIPE,
  ERR_TIMEDOUT,
  ERR_HOSTUNREACH,
  ERR_TX_HANDLER
}

// Classic ProtocolV2 FSM states
enum tClassicState {
  CS_NONE,
  CS_START_CONNECT,
  CS_START_ACCEPT,
  CS_SESSION_CONNECTING,
  CS_SESSION_ACCEPTING,
  CS_SESSION_RECONNECTING,
  CS_READY,
  CS_STANDBY,
  CS_WAIT,
  CS_READ_MESSAGE_COMPLETE,
  CS_CLOSED
}

// Classic AsyncConnection outer states
enum tAsyncConnState {
  ACS_NONE,
  ACS_CONNECTING,
  ACS_ACCEPTING,
  ACS_ESTABLISHED,
  ACS_SHUTTING_DOWN,
  ACS_CLOSED
}

// Crimson ProtocolV2 FSM states (on msgr_sid = 0)
enum tCrimsonState {
  CRS_ACCEPTING,
  CRS_CONNECTING,
  CRS_ESTABLISHING,
  CRS_REPLACING,
  CRS_READY,
  CRS_STANDBY,
  CRS_WAIT,
  CRS_SERVER_WAIT,
  CRS_CLOSING
}

// Crimson IOHandler states (on current_sid in 0..2)
enum tIoState {
  IO_NONE,
  IO_OPEN,
  IO_DELAY,
  IO_DROP
}

// Dispatcher callback kinds for ordering verification
enum tCbKind {
  CB_ACCEPT,
  CB_CONNECT,
  CB_REMOTE_RESET,
  CB_RESET,
  CB_DISPATCH_START,
  CB_DISPATCH_END
}

type tWireFrame = (
  sockId: int,
  tag: tFrameTag,
  fromPeer: int,
  addrKey: int,
  peerId: int,
  globalSeq: int,
  connectSeq: int,
  msgSeq: int,
  ackSeq: int,
  clientCookie: int,
  serverCookie: int,
  lossyFlag: bool,
  fullReset: bool,
  features: int,
  payloadId: int,
  authMeta: int,
  compMeta: int
);

type tMsgItem = (
  payloadId: int,
  msgSeq: int,
  refCount: int,
  isRequeued: bool
);

type tWireSock = (
  sockId: int,
  ownerPeer: int,
  remotePeer: int,
  remoteSockId: int,
  connId: int,
  shardOrWorker: int,
  open: bool,
  isShutdown: bool,
  isClosed: bool,
  dropServerIdentOnce: bool,
  faultOnServerIdent: bool,
  injectTxErrorOnce: bool,
  injectOutErr: tSockErr
);

// Async task kinds across Classic workers, Crimson shards, and SMP _pending / _completed queues
enum tTaskKind {
  // Classic EventCenter / App worker tasks
  TK_CL_CONNECT_START,
  TK_CL_WRITE_EVENT,
  TK_CL_WRITE_MSG_UNLOCKED,
  TK_CL_WRITE_MSG_CHECK_LEN,
  TK_CL_READ_EVENT,
  TK_CL_RESET_RECV_STATE,
  TK_CL_DEACTIVATE_EXISTING,
  TK_CL_TRANSFER_EXISTING,
  TK_CL_FINISH_SERVER_IDENT,
  TK_CL_SHUTDOWN_TIMER,
  TK_CL_RESET_SESSION_WARP,
  TK_CL_SEND_KEEPALIVE_APP,
  TK_CL_SHUTDOWN_APP,
  TK_CL_RESET_SESSION_APP,
  TK_CL_CLOSE_AND_REAP,

  // Crimson Shard / ProtocolV2 / IOHandler / SMP tasks
  TK_CR_TO_NEW_SID_HOP1,
  TK_CR_TO_NEW_SID_HOP2,
  TK_CR_CLEANUP_PRV_SHARD,
  TK_CR_TO_NEW_SID_DONE,
  TK_CR_SET_IO_STATE,
  TK_CR_WAIT_IO_EXIT_DISP,
  TK_CR_WAIT_IO_EXIT_DONE,
  TK_CR_RESET_SESSION_IO,
  TK_CR_RESET_PEER_STATE_IO,
  TK_CR_REQUEUE_SENT_IO,
  TK_CR_CLOSE_IO,
  TK_CR_IO_MARK_DOWN,
  TK_CR_NOTIFY_MARK_DOWN,
  TK_CR_NOTIFY_OUT_FAULT,
  TK_CR_SHUTDOWN_SOCK,
  TK_CR_CLOSE_SOCK,
  TK_CR_DO_OUT_DISPATCH,
  TK_CR_FINISH_ASYNC_DISPATCH,
  TK_CR_REPLACING_CONTINUE,
  TK_CR_ESTABLISHING_FINISH,
  TK_CR_CONNECTING_FINISH,
  TK_CR_MARK_DOWN_CALL,
  TK_CR_LOSSY_ACCEPT_AFTER_RESET
}

type tAsyncTask = (
  kind: tTaskKind,
  peer: int,
  cid: int,
  targetLane: int,      // worker (0..1) or shard (0..2) where this task executes
  arg1: int,            // generic int payload (sockId / newSid / ccSeq / faultEpoch / authMeta / etc.)
  arg2: int,            // generic int payload (compMeta / prvSid / snapInSeq / errCode / payloadId)
  arg3: int,            // generic int payload (features / newPeerId / newClientCookie / msgSeq)
  arg4: int,            // generic int payload (newGlobalSeq / newConnectSeq / existingCid)
  flag1: bool,          // reconnect / full / isReplace / isDispatchReset
  flag2: bool,          // doReset / hasIsReplace / allowStale
  err: tSockErr
);

// Driver scenario operation kinds
enum tMsgrOpKind {
  OP_CONNECT,                // peer A connects to peer B (arg1=targetPeer, arg2=acceptWorkerOrShard, arg3=addrKey)
  OP_SEND_MSG,               // peer A sends logical message (arg1=targetPeer, arg2=payloadId, arg3=addrKey)
  OP_SEND_KEEPALIVE,         // peer A calls send_keepalive on conn to targetPeer
  OP_INJECT_FAULT,           // fault active socket on peer A -> targetPeer (arg2=errCode, flag1=faultBoth)
  OP_FORCE_SERVER_COOKIE_DESYNC, // establish stale CLIENT_IDENT(same cc) with dropped SERVER_IDENT so B rotates server_cookie
  OP_FORCE_REPLACE_CONN,     // peer A opens a fresh replacing socket to peer B (arg2=acceptWorkerOrShard, arg3=features, flag1=newCookie, flag2=acceptWindow)
  OP_INJECT_OLD_MSG_DUP,     // inject duplicate old MESSAGE(seq) then fresh MESSAGE(seq+1) on wire
  OP_CLASSIC_SHUTDOWN,       // call AsyncConnection::shutdown() on peer A -> targetPeer
  OP_CLASSIC_RESET_SESSION,  // trigger reset_session() from alternate worker racing write_event
  OP_CLASSIC_TX_ERROR_SEND,  // send message with TxHandlerError injected on append_frame
  OP_CLASSIC_CLOSE_AND_REAP, // close/unregister connection on peer A, run reap_dead(), then lookup+send to subset addr
  OP_CRIMSON_SHARD_SWITCH_PAIR, // trigger back-to-back to_new_sid (0 -> 1 -> 2)
  OP_CRIMSON_ACCEPT_FAULT_CONNECT, // accept on B, fault during send_server_ident before OPEN, then outbound connect
  OP_CRIMSON_SOCK_SHUTDOWN_RACE, // shutdown_socket<true> racing replace_shutdown_socket OR closing during trigger_replacing
  OP_CRIMSON_MARK_DOWN_RACE, // SocketMessenger::mark_down() racing to_new_sid()
  OP_CRIMSON_STALE_FAULT_RACE, // notify_out_fault on _pending racing trigger_replacing on _completed
  OP_CRIMSON_REPLACE_ORDER,  // reset_session(true) replace with send-inside-ms_handle_accept
  OP_CRIMSON_CLOSE_DISPATCH, // close_io racing active ms_dispatch + lossy replace + ETIMEDOUT out_dispatch
  OP_INTEROP_LOSSY_COOKIE,   // Classic lossy client -> Crimson lossless server (cookie=0) + concurrent stateless clients
  OP_SHARED_STALE_CS_WAIT,   // lossless_peer reconnect(cs=1), fresh CLIENT_IDENT, fault to STANDBY, reconnect(cs=1)
  OP_CHECK_QUIESCE_LIVENESS  // verify no RX wedge, no lost keepalive, no WAIT stall, no stranded shutdown, no dropped msgs
}

type tMsgrOp = (
  kind: tMsgrOpKind,
  peer: int,
  targetPeer: int,
  arg1: int,
  arg2: int,
  arg3: int,
  flag1: bool,
  flag2: bool
);

// Driver <-> Network events
event eMsgrRunPhase: (reply: machine, phaseId: int, ops: seq[tMsgrOp]);
event eMsgrPhaseDone: int;
event eSchedStep;

// Safety & liveness specification monitor events
event eMsgrSpecAbort: string;
event eMsgrSpecSeqViolation: string;
event eMsgrSpecMsgLossOrDup: string;
event eMsgrSpecOrderViolation: string;
event eMsgrSpecLiveness: string;
event eMsgrSpecRaceOrUaf: string;
event eMsgrSpecMetaCorrupt: string;
