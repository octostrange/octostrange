// Faithful Classic AsyncMessenger v2, Crimson Seastar Messenger v2, and
// Classic <-> Crimson msgr2 wire interop formal model.
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

// ============================================================================
// Peer & Connection State Records
// ============================================================================

type tClassicConn = (
  cid: int,
  ownerPeer: int,
  remotePeer: int,
  mapKey: int,                // key in AsyncMessenger::conns at insert time
  peerAddrs: int,             // current connection->peer_addrs (mutated on SERVER_IDENT)
  policy: tMsgrPolicy,
  center: int,                // owning EventCenter worker id (0 or 1)
  sockId: int,
  protoState: tClassicState,
  connState: tAsyncConnState,
  clientCookie: int,
  serverCookie: int,
  connectSeq: int,
  globalSeq: int,
  peerGlobalSeq: int,
  inSeq: int,
  outSeq: int,
  ackLeft: int,
  messageSeq: int,
  reconnecting: bool,
  replacing: bool,
  canWrite: bool,
  writeInProgress: bool,
  keepalive: bool,
  keepaliveSent: bool,
  keepaliveAcked: bool,
  shuttingDown: bool,
  shutdownDone: bool,
  unregistered: bool,
  authMeta: int,
  compMeta: int,
  txCryptoHandler: int,
  txCompHandler: int,
  outQueue: seq[tMsgItem],
  sentQueue: seq[tMsgItem],
  outgoingBlLen: int,
  outgoingBlBusyWriter: bool, // true while write_event released write_lock for write_message
  pendingReadActive: bool,    // true while AsyncConnection has pendingReadLen
  throttleHeld: int,
  rxBufferedMsgs: seq[tWireFrame],
  acceptWindowActive: bool,   // true in unlocked window after accept_conn() in send_server_ident()
  features: int,
  peerSupportedRev1: bool,    // HAVE_MSGR2_FEATURE(peer_supported_features, REVISION_1)
  txIsRev1: bool,             // tx_frame_asm.m_is_rev1
  rxIsRev1: bool,             // rx_frame_asm.m_is_rev1
  txDescsCount: int,          // tx_frame_asm.m_descs.size()
  txAsmInProgress: bool,      // true between assemble_frame() and get_frame_onwire_len()
  txAssembledRev1: bool,      // m_is_rev1 snapshot used by assemble_frame()
  reconnectAttempts: int,
  deliverCount: int,
  isAnon: bool
);

type tCrimsonConn = (
  cid: int,
  ownerPeer: int,
  remotePeer: int,
  peerAddr: int,
  policy: tMsgrPolicy,
  // ProtocolV2 side (always msgr_sid = 0)
  protoState: tCrimsonState,
  clientCookie: int,
  serverCookie: int,
  connectSeq: int,
  globalSeq: int,
  peerGlobalSeq: int,
  features: int,
  peerId: int,
  hasSocket: bool,
  isSocketValid: bool,
  faSockId: int,
  faSockSid: int,
  ioFaSockId: int,
  faIsShutdown: bool,
  prSwitchIoShard: bool,
  sessionGen: int,            // monotonic session/open epoch (fix #14)
  protoInSeq: int,
  protoOutPending: int,
  protoOutSent: int,
  crosscoreOutSeq: int,
  // IOHandler side (migrates across currentSid in 0..2)
  currentSid: int,
  ioState: tIoState,
  protocolIsConnected: bool,
  maybePrvShardStates: bool,
  prvSid: int,
  maybeDroppedSid: int,
  inDispatching: bool,
  outDispatching: bool,
  inSeq: int,
  outSeq: int,
  outPending: seq[tMsgItem],
  outSent: seq[tMsgItem],
  openEpoch: int,
  protoCcInSeq: int,
  needDispatchReset: bool,
  resetDispatched: bool,
  acceptDispatched: bool,
  remoteResetDispatched: bool,
  acceptSessionGen: int,
  remoteResetSessionGen: int,
  closedClean: bool,
  reconnectAttempts: int,
  deliverCount: int,
  // Tracking for replace/callback ordering checks
  expectedNewFeatures: int,
  awaitingAcceptPayload: int, // payload queued inside ms_handle_accept (bug #15)
  sendOnAcceptPayload: int,   // if > 0, ms_handle_accept queues this payload
  replacingOldCid: int,       // for lossy replace ordering (bug #16)
  isRegistered: bool
);

// ============================================================================
// Pure Policy & Address Helpers
// ============================================================================

fun PolLossy(pol: tMsgrPolicy): bool {
  return pol == POL_LOSSY_CLIENT || pol == POL_STATELESS_SERVER;
}

fun PolServer(pol: tMsgrPolicy): bool {
  return pol == POL_STATEFUL_SERVER || pol == POL_STATELESS_SERVER;
}

fun PolStandby(pol: tMsgrPolicy): bool {
  return pol == POL_LOSSLESS_PEER || pol == POL_STATEFUL_SERVER;
}

fun PolResetCheck(pol: tMsgrPolicy): bool {
  return pol == POL_LOSSLESS_CLIENT || pol == POL_STATEFUL_SERVER;
}

fun PolRegisterLossyClients(pol: tMsgrPolicy): bool {
  return pol != POL_STATELESS_SERVER;
}

fun AddrContains(fullAddr: int, targetAddr: int): bool {
  return fullAddr == targetAddr || fullAddr == (targetAddr + 1);
}

fun PeerSubsetAddr(p: int): int {
  return (p + 1) * 10;
}

fun PeerFullAddr(p: int): int {
  return (p + 1) * 10 + 1;
}

fun EmptyFrame(sockId: int, tag: tFrameTag, fromPeer: int): tWireFrame {
  return (
    sockId = sockId,
    tag = tag,
    fromPeer = fromPeer,
    addrKey = PeerSubsetAddr(fromPeer),
    peerId = 100 + fromPeer,
    globalSeq = 0,
    connectSeq = 0,
    msgSeq = 0,
    ackSeq = 0,
    clientCookie = 0,
    serverCookie = 0,
    lossyFlag = false,
    fullReset = false,
    features = 1,
    payloadId = 0,
    authMeta = 1,
    compMeta = 1
  );
}

fun EmptyTask(kind: tTaskKind, peer: int, cid: int, lane: int): tAsyncTask {
  return (
    kind = kind,
    peer = peer,
    cid = cid,
    targetLane = lane,
    arg1 = 0,
    arg2 = 0,
    arg3 = 0,
    arg4 = 0,
    flag1 = false,
    flag2 = false,
    err = ERR_NONE
  );
}

// ============================================================================
// Main Distributed MsgrV2Network Machine
// ============================================================================

machine MsgrV2Network {
  var cfg: tMsgrCfg;

  // Per-peer metadata (peers 0, 1, 2)
  var peerImpl: seq[tPeerImpl];
  var peerPol: seq[tMsgrPolicy];
  var peerGlobalSeq: seq[int];
  var peerUseFullServerAddr: seq[bool]; // for Bug #9 (server advertises full addrvec)

  // Monotonic ID generators
  var nextCid: int;
  var nextSockId: int;
  var nextCookie: int;
  var nextAuthMeta: int;

  // Active TCP wire sockets
  var socks: map[int, tWireSock];

  // Classic AsyncMessenger state (per peer: connMap stored as peer*1000 + addrKey -> cid)
  var clConnMap: map[int, int];
  var clDeletedConns: set[int];
  var clConns: map[int, tClassicConn];

  // Crimson SocketMessenger state (per peer: connections stored as peer*1000 + addrKey -> cid)
  var crConnMap: map[int, int];
  var crConns: map[int, tCrimsonConn];
  var crLossyResetFired: set[int]; // cids that already dispatched ms_handle_reset

  // Active execution queues scheduled nondeterministically by PChecker:
  //   wireQ         : TCP wire frames (FIFO per sockId, nondeterministic across socks)
  //   wQ0, wQ1, wQ2 : Classic EventCenter workers (0..1) / Crimson Shards (0..2) FIFO queues
  //   smpPendingQ   : Crimson Seastar SMP _pending queue / Classic App caller thread
  //   smpCompletedQ : Crimson Seastar SMP _completed reply queue
  //   waitingQ      : continuations awaiting crosscore / pr_switch_io_shard / close sync
  var wireQ: seq[tWireFrame];
  var wQ0: seq[tAsyncTask];
  var wQ1: seq[tAsyncTask];
  var wQ2: seq[tAsyncTask];
  var smpPendingQ: seq[tAsyncTask];
  var smpCompletedQ: seq[tAsyncTask];
  var waitingQ: seq[tAsyncTask];

  // Active phase synchronization with MsgrDriver
  var stepScheduled: bool;
  var hasPhaseReply: bool;
  var phaseReplyTarget: machine;
  var curPhaseId: int;
  var pendingQuiesceCheck: bool;
  var checkKeepalivePeer: int;
  var checkKeepaliveTarget: int;
  var checkDeliveredPeer: int;
  var checkDeliveredMin: int;
  var checkShutdownPeer: int;
  var checkShutdownTarget: int;
  var checkPayloadPresent: int;
  var checkPayloadReceiver: int;
  var deliveredByPeer: map[int, set[int]]; // peer -> set of delivered payloadIds
  var triggerSecondReplaceShard2: bool;
  var secondReplaceFrom: int;
  var secondReplaceTo: int;

  // --------------------------------------------------------------------------
  // Lookup & Queue Helpers
  // --------------------------------------------------------------------------

  fun MapKey(p: int, addrKey: int): int {
    return p * 1000 + addrKey;
  }

  fun NextGlobalSeq(p: int, minVal: int): int {
    if (minVal > peerGlobalSeq[p]) {
      peerGlobalSeq[p] = minVal;
    }
    peerGlobalSeq[p] = peerGlobalSeq[p] + 1;
    return peerGlobalSeq[p];
  }

  fun GenCookie(): int {
    nextCookie = nextCookie + 1;
    return nextCookie;
  }

  fun KickScheduler() {
    if (!stepScheduled) {
      stepScheduled = true;
      send this, eSchedStep;
    }
  }

  fun EnqueueWorker(lane: int, t: tAsyncTask) {
    if (lane == 0) {
      wQ0 += (sizeof(wQ0), t);
    } else if (lane == 1) {
      wQ1 += (sizeof(wQ1), t);
    } else {
      wQ2 += (sizeof(wQ2), t);
    }
    KickScheduler();
  }

  fun EnqueueWorkerHead(lane: int, t: tAsyncTask) {
    if (lane == 0) {
      wQ0 += (0, t);
    } else if (lane == 1) {
      wQ1 += (0, t);
    } else {
      wQ2 += (0, t);
    }
    KickScheduler();
  }

  fun EnqueueSmpPending(t: tAsyncTask) {
    smpPendingQ += (sizeof(smpPendingQ), t);
    KickScheduler();
  }

  fun EnqueueSmpCompleted(t: tAsyncTask) {
    smpCompletedQ += (sizeof(smpCompletedQ), t);
    KickScheduler();
  }

  fun RecordDelivery(receiverPeer: int, payloadId: int) {
    var s: set[int];
    if (receiverPeer in deliveredByPeer) {
      s = deliveredByPeer[receiverPeer];
    }
    s += (payloadId);
    deliveredByPeer[receiverPeer] = s;
  }

  fun WasDelivered(receiverPeer: int, payloadId: int): bool {
    var s: set[int];
    if (!(receiverPeer in deliveredByPeer)) {
      return false;
    }
    s = deliveredByPeer[receiverPeer];
    return payloadId in s;
  }

  // Find active Classic connection on peer p to remotePeer
  fun FindClassicConnTo(p: int, remotePeer: int): int {
    var k: int;
    var ks: seq[int];
    var i: int;
    var c: tClassicConn;
    k = MapKey(p, PeerSubsetAddr(remotePeer));
    if (k in clConnMap) {
      if ((clConnMap[k] in clConns) && !clConns[clConnMap[k]].unregistered && clConns[clConnMap[k]].protoState != CS_CLOSED) {
        return clConnMap[k];
      }
    }
    k = MapKey(p, PeerFullAddr(remotePeer));
    if (k in clConnMap) {
      if ((clConnMap[k] in clConns) && !clConns[clConnMap[k]].unregistered && clConns[clConnMap[k]].protoState != CS_CLOSED) {
        return clConnMap[k];
      }
    }
    ks = keys(clConns);
    i = 0;
    while (i < sizeof(ks)) {
      c = clConns[ks[i]];
      if (c.ownerPeer == p && c.remotePeer == remotePeer && !c.unregistered && c.protoState != CS_CLOSED) {
        return c.cid;
      }
      i = i + 1;
    }
    return -1;
  }

  // Find active Crimson connection on peer p to remotePeer
  fun FindCrimsonConnTo(p: int, remotePeer: int): int {
    var k: int;
    var ks: seq[int];
    var i: int;
    var c: tCrimsonConn;
    k = MapKey(p, PeerSubsetAddr(remotePeer));
    if (k in crConnMap) {
      return crConnMap[k];
    }
    ks = keys(crConns);
    i = 0;
    while (i < sizeof(ks)) {
      c = crConns[ks[i]];
      if (c.ownerPeer == p && c.remotePeer == remotePeer && c.protoState != CRS_CLOSING) {
        return c.cid;
      }
      i = i + 1;
    }
    return -1;
  }

  // --------------------------------------------------------------------------
  // Wire Transport Layer (Shared by Classic & Crimson)
  // --------------------------------------------------------------------------

  fun CreateSockPair(
    peerA: int, connA: int, laneA: int,
    peerB: int, laneB: int,
    dropServerIdent: bool, faultOnServerIdent: bool,
    injectTxErr: bool, injectOutErr: tSockErr
  ): int {
    var sockA: int;
    var sockB: int;
    var sA: tWireSock;
    var sB: tWireSock;

    nextSockId = nextSockId + 1;
    sockA = nextSockId;
    nextSockId = nextSockId + 1;
    sockB = nextSockId;

    sA = (
      sockId = sockA,
      ownerPeer = peerA,
      remotePeer = peerB,
      remoteSockId = sockB,
      connId = connA,
      shardOrWorker = laneA,
      open = true,
      isShutdown = false,
      isClosed = false,
      dropServerIdentOnce = dropServerIdent,
      faultOnServerIdent = faultOnServerIdent,
      injectTxErrorOnce = injectTxErr,
      injectOutErr = injectOutErr
    );
    sB = (
      sockId = sockB,
      ownerPeer = peerB,
      remotePeer = peerA,
      remoteSockId = sockA,
      connId = -1,
      shardOrWorker = laneB,
      open = true,
      isShutdown = false,
      isClosed = false,
      dropServerIdentOnce = dropServerIdent,
      faultOnServerIdent = faultOnServerIdent,
      injectTxErrorOnce = false,
      injectOutErr = ERR_NONE
    );
    socks[sockA] = sA;
    socks[sockB] = sB;
    return sockA;
  }

  fun WireSend(fromSockId: int, f: tWireFrame): bool {
    var s: tWireSock;
    var rs: tWireSock;
    var out: tWireFrame;

    if (!(fromSockId in socks)) {
      return false;
    }
    s = socks[fromSockId];
    if (!s.open || s.isShutdown || s.isClosed) {
      return false;
    }
    if (!(s.remoteSockId in socks)) {
      return false;
    }
    rs = socks[s.remoteSockId];
    if (!rs.open || rs.isShutdown || rs.isClosed) {
      return false;
    }

    // Optional fault during SERVER_IDENT write (Bug #1 and Bug #11)
    if (f.tag == FT_SERVER_IDENT && s.faultOnServerIdent) {
      s.faultOnServerIdent = false;
      socks[fromSockId] = s;
      WireFaultPair(fromSockId, ERR_CONN_RESET, true);
      return false;
    }
    if (f.tag == FT_SERVER_IDENT && s.dropServerIdentOnce) {
      s.dropServerIdentOnce = false;
      socks[fromSockId] = s;
      // Drop SERVER_IDENT and close only remote view so server advances server_cookie
      // while client never receives SERVER_IDENT
      s.open = false;
      rs.open = false;
      socks[fromSockId] = s;
      socks[rs.sockId] = rs;
      return true;
    }

    out = f;
    out.sockId = rs.sockId;
    wireQ += (sizeof(wireQ), out);
    KickScheduler();
    return true;
  }

  fun WireFaultPair(sockId: int, err: tSockErr, faultBoth: bool) {
    var s: tWireSock;
    var rs: tWireSock;
    if (!(sockId in socks)) {
      return;
    }
    s = socks[sockId];
    if (!s.open) {
      return;
    }
    s.open = false;
    socks[sockId] = s;
    NotifySockFault(s.ownerPeer, s.connId, sockId, err);

    if (faultBoth && (s.remoteSockId in socks)) {
      rs = socks[s.remoteSockId];
      if (rs.open) {
        rs.open = false;
        socks[rs.sockId] = rs;
        NotifySockFault(rs.ownerPeer, rs.connId, rs.sockId, err);
      }
    }
  }

  fun NotifySockFault(p: int, cid: int, sockId: int, err: tSockErr) {
    var cl: tClassicConn;
    var cr: tCrimsonConn;
    var t: tAsyncTask;

    if (cid < 0) {
      return;
    }
    if (peerImpl[p] == IMPL_CLASSIC) {
      if (!(cid in clConns)) {
        return;
      }
      cl = clConns[cid];
      if (cl.sockId != sockId || cl.protoState == CS_CLOSED || cl.protoState == CS_NONE) {
        return;
      }
      ClassicFault(p, cid);
    } else {
      if (!(cid in crConns)) {
        return;
      }
      cr = crConns[cid];
      if (cr.faSockId != sockId || cr.protoState == CRS_CLOSING) {
        return;
      }
      if (cr.ioState == IO_OPEN) {
        // IOHandler detects fault in do_out_dispatch/do_in_dispatch on currentSid
        t = EmptyTask(TK_CR_DO_OUT_DISPATCH, p, cid, cr.currentSid);
        t.err = err;
        EnqueueWorker(cr.currentSid, t);
      } else if (cr.protoState == CRS_ESTABLISHING || cr.protoState == CRS_CONNECTING ||
                 cr.protoState == CRS_REPLACING || cr.protoState == CRS_ACCEPTING) {
        CrimsonFault(p, cid, cr.protoState);
      }
    }
  }

  // ==========================================================================
  // CLASSIC ASYNCMESSENGER V2 (src/msg/async/)
  // ==========================================================================

  // @ceph-anchor src/msg/async/AsyncMessenger.h:_lookup_conn
  fun ClassicLookupConn(p: int, addrKey: int): int {
    var k: int;
    var cid: int;
    var c: tClassicConn;

    k = MapKey(p, addrKey);
    if (!(k in clConnMap)) {
      return -1;
    }
    cid = clConnMap[k];
    if (!(cid in clConns)) {
      return -1;
    }
    c = clConns[cid];
    // Lazy delete matching AsyncMessenger.h:349-358
    if (c.unregistered) {
      if (cid in clDeletedConns) {
        clDeletedConns -= (cid);
        clConnMap -= (k);
        return -1;
      }
      // BUG #9: if reap_dead() already cleared deleted_conns without finding
      // mutated peer_addrs in conns, _lookup_conn permanently returns dead zombie!
    }
    return cid;
  }

  // @ceph-anchor src/msg/async/AsyncMessenger.cc:accept_conn
  fun ClassicAcceptConn(p: int, cid: int): int {
    var c: tClassicConn;
    var k: int;
    var exCid: int;
    var ex: tClassicConn;

    c = clConns[cid];
    if (PolServer(c.policy) && PolLossy(c.policy) && !PolRegisterLossyClients(c.policy)) {
      return 0;
    }
    k = MapKey(p, c.peerAddrs);
    if (k in clConnMap) {
      exCid = clConnMap[k];
      if (exCid != cid && (exCid in clConns)) {
        ex = clConns[exCid];
        if (ex.replacing) {
          return -1;
        }
      }
    }
    c.mapKey = c.peerAddrs;
    clConns[cid] = c;
    clConnMap[k] = cid;
    return 0;
  }

  // @ceph-anchor src/msg/async/AsyncMessenger.h:unregister_conn
  fun ClassicUnregisterConn(p: int, cid: int) {
    var c: tClassicConn;
    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    c.unregistered = true;
    clConns[cid] = c;
    clDeletedConns += (cid);
  }

  // @ceph-anchor src/msg/async/AsyncMessenger.cc:reap_dead
  fun ClassicReapDead(p: int) {
    var ks: seq[int];
    var i: int;
    var cid: int;
    var c: tClassicConn;
    var eraseKey: int;
    var toRemove: seq[int];

    // Collect deleted conns belonging to peer p
    ks = keys(clConns);
    i = 0;
    while (i < sizeof(ks)) {
      cid = ks[i];
      if (cid in clDeletedConns) {
        c = clConns[cid];
        if (c.ownerPeer == p) {
          if (cfg.fixClassicAddrDrift) {
            // FIX #9: erase using tracked mapKey (or re-keyed peerAddrs)
            eraseKey = MapKey(p, c.mapKey);
          } else {
            // BUG #9: AsyncMessenger.cc:1209 looks up conns.find(*c->peer_addrs),
            // which misses when handle_server_ident mutated peer_addrs from subset -> full!
            eraseKey = MapKey(p, c.peerAddrs);
          }
          if (eraseKey in clConnMap) {
            if (clConnMap[eraseKey] == cid) {
              clConnMap -= (eraseKey);
            }
          }
          toRemove += (sizeof(toRemove), cid);
        }
      }
      i = i + 1;
    }
    i = 0;
    while (i < sizeof(toRemove)) {
      clDeletedConns -= (toRemove[i]);
      i = i + 1;
    }
  }

  // @ceph-anchor src/msg/async/AsyncMessenger.cc:create_connect
  fun ClassicCreateConnect(
    p: int, targetPeer: int, addrKey: int, workerId: int,
    acceptLaneOnRemote: int, authMeta: int, compMeta: int,
    isAnon: bool, dropServerIdent: bool, faultOnServerIdent: bool
  ): int {
    var cid: int;
    var sockA: int;
    var sockB: int;
    var c: tClassicConn;
    var k: int;
    var t: tAsyncTask;

    nextCid = nextCid + 1;
    cid = nextCid;
    sockA = CreateSockPair(
      p, cid, workerId, targetPeer, acceptLaneOnRemote,
      dropServerIdent, faultOnServerIdent, false, ERR_NONE
    );
    sockB = socks[sockA].remoteSockId;

    c = (
      cid = cid,
      ownerPeer = p,
      remotePeer = targetPeer,
      mapKey = addrKey,
      peerAddrs = addrKey,
      policy = peerPol[p],
      center = workerId,
      sockId = sockA,
      protoState = CS_START_CONNECT,
      connState = ACS_CONNECTING,
      clientCookie = 0,
      serverCookie = 0,
      connectSeq = 0,
      globalSeq = 0,
      peerGlobalSeq = 0,
      inSeq = 0,
      outSeq = 0,
      ackLeft = 0,
      messageSeq = 0,
      reconnecting = false,
      replacing = false,
      canWrite = false,
      writeInProgress = false,
      keepalive = false,
      keepaliveSent = false,
      keepaliveAcked = false,
      shuttingDown = false,
      shutdownDone = false,
      unregistered = false,
      authMeta = authMeta,
      compMeta = compMeta,
      txCryptoHandler = authMeta,
      txCompHandler = compMeta,
      outQueue = default(seq[tMsgItem]),
      sentQueue = default(seq[tMsgItem]),
      outgoingBlLen = 0,
      outgoingBlBusyWriter = false,
      pendingReadActive = false,
      throttleHeld = 0,
      rxBufferedMsgs = default(seq[tWireFrame]),
      acceptWindowActive = false,
      features = 1,
      peerSupportedRev1 = false,
      txIsRev1 = false,
      rxIsRev1 = false,
      txDescsCount = 0,
      txAsmInProgress = false,
      txAssembledRev1 = false,
      reconnectAttempts = 0,
      deliverCount = 0,
      isAnon = isAnon
    );
    clConns[cid] = c;

    if (!isAnon) {
      k = MapKey(p, addrKey);
      clConnMap[k] = cid;
    }

    // Remote peer accepts the TCP connection on acceptLaneOnRemote
    AcceptIncomingSock(targetPeer, sockB, p, acceptLaneOnRemote, authMeta, compMeta);

    // Schedule client banner + ident/reconnect on owning worker
    t = EmptyTask(TK_CL_CONNECT_START, p, cid, workerId);
    EnqueueWorker(workerId, t);
    return cid;
  }

  fun ClassicAcceptSocket(p: int, sockId: int, fromPeer: int, workerId: int, authMeta: int, compMeta: int): int {
    var cid: int;
    var c: tClassicConn;
    var s: tWireSock;

    nextCid = nextCid + 1;
    cid = nextCid;
    s = socks[sockId];
    s.connId = cid;
    socks[sockId] = s;

    c = (
      cid = cid,
      ownerPeer = p,
      remotePeer = fromPeer,
      mapKey = -1,
      peerAddrs = PeerSubsetAddr(fromPeer),
      policy = peerPol[p],
      center = workerId,
      sockId = sockId,
      protoState = CS_SESSION_ACCEPTING,
      connState = ACS_ESTABLISHED,
      clientCookie = 0,
      serverCookie = 0,
      connectSeq = 0,
      globalSeq = 0,
      peerGlobalSeq = 0,
      inSeq = 0,
      outSeq = 0,
      ackLeft = 0,
      messageSeq = 0,
      reconnecting = false,
      replacing = false,
      canWrite = false,
      writeInProgress = false,
      keepalive = false,
      keepaliveSent = false,
      keepaliveAcked = false,
      shuttingDown = false,
      shutdownDone = false,
      unregistered = false,
      authMeta = authMeta,
      compMeta = compMeta,
      txCryptoHandler = authMeta,
      txCompHandler = compMeta,
      outQueue = default(seq[tMsgItem]),
      sentQueue = default(seq[tMsgItem]),
      outgoingBlLen = 0,
      outgoingBlBusyWriter = false,
      pendingReadActive = false,
      throttleHeld = 0,
      rxBufferedMsgs = default(seq[tWireFrame]),
      acceptWindowActive = false,
      features = 1,
      peerSupportedRev1 = true,
      txIsRev1 = true,
      rxIsRev1 = true,
      txDescsCount = 0,
      txAsmInProgress = false,
      txAssembledRev1 = false,
      reconnectAttempts = 0,
      deliverCount = 0,
      isAnon = false
    );
    clConns[cid] = c;
    return cid;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:is_queued
  fun ClassicIsQueued(c: tClassicConn): bool {
    if (cfg.fixClassicKeepaliveLost) {
      // FIX #6: include keepalive in is_queued()
      return sizeof(c.outQueue) > 0 || c.keepalive || c.outgoingBlLen > 0;
    }
    // BUG #6: ProtocolV2.cc:788-791 ignores keepalive!
    return sizeof(c.outQueue) > 0 || c.outgoingBlLen > 0;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:send_client_ident
  fun ClassicSendClientIdent(p: int, cid: int) {
    var c: tClassicConn;
    var f: tWireFrame;

    c = clConns[cid];
    if (c.protoState == CS_CLOSED || c.protoState == CS_NONE) {
      return;
    }
    c.protoState = CS_SESSION_CONNECTING;
    c.connState = ACS_ESTABLISHED;
    c.peerSupportedRev1 = true;
    c.txIsRev1 = true;
    c.rxIsRev1 = true;
    c.globalSeq = NextGlobalSeq(p, 0);
    // ProtocolV2.cc:1976-1978: lossy client intentionally sends client_cookie = 0!
    if (!PolLossy(c.policy) && c.clientCookie == 0) {
      c.clientCookie = GenCookie();
    }
    clConns[cid] = c;

    f = EmptyFrame(c.sockId, FT_CLIENT_IDENT, p);
    f.addrKey = PeerSubsetAddr(p);
    f.globalSeq = c.globalSeq;
    f.clientCookie = c.clientCookie;
    f.lossyFlag = PolLossy(c.policy);
    f.features = c.features;
    f.authMeta = c.authMeta;
    f.compMeta = c.compMeta;
    WireSend(c.sockId, f);
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:send_reconnect
  fun ClassicSendReconnect(p: int, cid: int) {
    var c: tClassicConn;
    var f: tWireFrame;

    c = clConns[cid];
    if (c.protoState == CS_CLOSED || c.protoState == CS_NONE) {
      return;
    }
    c.protoState = CS_SESSION_RECONNECTING;
    c.connState = ACS_ESTABLISHED;
    c.globalSeq = NextGlobalSeq(p, 0);
    clConns[cid] = c;

    f = EmptyFrame(c.sockId, FT_SESSION_RECONNECT, p);
    f.addrKey = PeerSubsetAddr(p);
    f.globalSeq = c.globalSeq;
    f.connectSeq = c.connectSeq;
    f.msgSeq = c.inSeq;
    f.clientCookie = c.clientCookie;
    f.serverCookie = c.serverCookie;
    f.authMeta = c.authMeta;
    f.compMeta = c.compMeta;
    WireSend(c.sockId, f);
  }

  fun ClassicRequeueSent(p: int, cid: int) {
    var c: tClassicConn;
    var i: int;
    var item: tMsgItem;
    var newOq: seq[tMsgItem];

    c = clConns[cid];
    c.writeInProgress = false;
    if (sizeof(c.sentQueue) == 0) {
      clConns[cid] = c;
      return;
    }
    c.outSeq = c.outSeq - sizeof(c.sentQueue);
    i = 0;
    while (i < sizeof(c.sentQueue)) {
      item = c.sentQueue[i];
      item.isRequeued = true;
      newOq += (sizeof(newOq), item);
      i = i + 1;
    }
    i = 0;
    while (i < sizeof(c.outQueue)) {
      newOq += (sizeof(newOq), c.outQueue[i]);
      i = i + 1;
    }
    c.outQueue = newOq;
    c.sentQueue = default(seq[tMsgItem]);
    clConns[cid] = c;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:discard_requeued_up_to
  fun ClassicDiscardRequeuedUpTo(p: int, cid: int, seqNum: int): int {
    var c: tClassicConn;
    var hasRequeued: bool;
    var i: int;
    var count: int;
    var newOq: seq[tMsgItem];
    var item: tMsgItem;

    c = clConns[cid];
    hasRequeued = false;
    i = 0;
    while (i < sizeof(c.outQueue)) {
      if (c.outQueue[i].isRequeued) {
        hasRequeued = true;
      }
      i = i + 1;
    }
    if (!hasRequeued) {
      return seqNum;
    }
    count = c.outSeq;
    i = 0;
    while (i < sizeof(c.outQueue)) {
      item = c.outQueue[i];
      if (item.isRequeued && item.msgSeq != 0 && item.msgSeq <= seqNum) {
        count = count + 1;
      } else {
        newOq += (sizeof(newOq), item);
      }
      i = i + 1;
    }
    c.outQueue = newOq;
    clConns[cid] = c;
    return count;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:reset_security
  fun ClassicResetSecurity(p: int, cid: int) {
    var c: tClassicConn;
    c = clConns[cid];
    c.authMeta = 0;
    c.txCryptoHandler = 0;
    clConns[cid] = c;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:reset_compression
  fun ClassicResetCompression(p: int, cid: int) {
    var c: tClassicConn;
    c = clConns[cid];
    c.compMeta = 0;
    c.txCompHandler = 0;
    clConns[cid] = c;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:reset_recv_state
  fun ClassicResetRecvState(p: int, cid: int, callerWorker: int) {
    var c: tClassicConn;
    var t: tAsyncTask;

    c = clConns[cid];
    if (c.center != callerWorker) {
      // ProtocolV2.cc:265-278: non-blocking submit_to(existing->center) with always_async=true!
      t = EmptyTask(TK_CL_RESET_RECV_STATE, p, cid, c.center);
      EnqueueWorker(c.center, t);
    } else {
      ClassicResetSecurity(p, cid);
      ClassicResetCompression(p, cid);
    }
    c = clConns[cid];
    c.throttleHeld = 0;
    clConns[cid] = c;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:reset_session
  fun ClassicResetSession(p: int, cid: int, callerWorker: int) {
    var c: tClassicConn;
    var t: tAsyncTask;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    c.outQueue = default(seq[tMsgItem]);
    c.sentQueue = default(seq[tMsgItem]);
    c.writeInProgress = false;

    if (cfg.fixClassicWriteRaceUaf) {
      // FIX #8b: warp outgoing_bl.clear() to owning EventCenter thread
      if (callerWorker != c.center) {
        t = EmptyTask(TK_CL_RESET_SESSION_WARP, p, cid, c.center);
        EnqueueWorker(c.center, t);
      } else {
        c.outgoingBlLen = 0;
      }
    } else {
      // BUG #8b: ProtocolV2.cc:174 clears outgoing_bl while holding write_lock,
      // racing write_event() which unlocked write_lock around write_message()!
      if (c.outgoingBlBusyWriter && callerWorker != c.center) {
        announce eMsgrSpecRaceOrUaf,
          "Classic write/shutdown hazard: reset_session cleared outgoing_bl concurrently with unlocked write_event";
      }
      c.outgoingBlLen = 0;
    }

    c.outSeq = 0;
    c.inSeq = 0;
    c.clientCookie = 0;
    c.serverCookie = 0;
    c.connectSeq = 0;
    c.peerGlobalSeq = 0;
    c.messageSeq = 0;
    c.ackLeft = 0;
    c.canWrite = false;
    if (c.protoState == CS_READY) {
      c.protoState = CS_STANDBY;
    }
    clConns[cid] = c;
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:handle_client_ident
  fun ClassicHandleClientIdent(p: int, cid: int, f: tWireFrame) {
    var c: tClassicConn;
    var exCid: int;

    c = clConns[cid];
    if (c.protoState != CS_SESSION_ACCEPTING) {
      ClassicFault(p, cid);
      return;
    }
    c.peerAddrs = f.addrKey;
    c.clientCookie = f.clientCookie;
    c.peerGlobalSeq = f.globalSeq;
    c.features = f.features;
    c.authMeta = f.authMeta;
    c.compMeta = f.compMeta;
    c.txCryptoHandler = f.authMeta;
    c.txCompHandler = f.compMeta;
    clConns[cid] = c;

    // ProtocolV2.cc:2491-2495: stateless server skips lookup/registration when !register_lossy_clients
    if (PolServer(c.policy) && PolLossy(c.policy) && !PolRegisterLossyClients(c.policy)) {
      ClassicSendServerIdent(p, cid);
      return;
    }

    exCid = ClassicLookupConn(p, c.peerAddrs);
    if (exCid >= 0 && exCid != cid) {
      ClassicHandleExistingConnection(p, cid, exCid);
      return;
    }
    ClassicSendServerIdent(p, cid);
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:handle_existing_connection
  fun ClassicHandleExistingConnection(p: int, cid: int, exCid: int) {
    var c: tClassicConn;
    var ex: tClassicConn;
    var f: tWireFrame;

    c = clConns[cid];
    ex = clConns[exCid];

    if (ex.protoState == CS_CLOSED) {
      ClassicSendServerIdent(p, cid);
      return;
    }
    if (ex.replacing) {
      f = EmptyFrame(c.sockId, FT_WAIT, p);
      WireSend(c.sockId, f);
      return;
    }
    if (PolLossy(ex.policy)) {
      ex.protoState = CS_CLOSED;
      ex.connState = ACS_CLOSED;
      clConns[exCid] = ex;
      ClassicUnregisterConn(p, exCid);
      ClassicSendServerIdent(p, cid);
      return;
    }
    if (ex.serverCookie != 0 && ex.clientCookie != 0 && ex.clientCookie != c.clientCookie) {
      // Peer reseted: reuse existing connection!
      if (PolResetCheck(c.policy)) {
        ClassicResetSession(p, exCid, c.center);
      }
      ClassicReuseConnection(p, cid, exCid);
      return;
    }
    if (ex.clientCookie == c.clientCookie) {
      ClassicReuseConnection(p, cid, exCid);
      return;
    }
    if (ex.protoState == CS_READY || ex.protoState == CS_STANDBY) {
      ClassicReuseConnection(p, cid, exCid);
      return;
    }
    // Connection race tie-break (ProtocolV2.cc:2800-2823)
    if (c.peerAddrs < PeerSubsetAddr(p) || PolServer(ex.policy)) {
      ClassicReuseConnection(p, cid, exCid);
    } else {
      ClassicSendKeepalive(p, exCid);
      f = EmptyFrame(c.sockId, FT_WAIT, p);
      WireSend(c.sockId, f);
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:handle_reconnect
  fun ClassicHandleReconnect(p: int, cid: int, f: tWireFrame) {
    var c: tClassicConn;
    var exCid: int;
    var ex: tClassicConn;
    var resp: tWireFrame;

    c = clConns[cid];
    if (c.protoState != CS_SESSION_ACCEPTING) {
      ClassicFault(p, cid);
      return;
    }
    c.peerAddrs = f.addrKey;
    c.peerGlobalSeq = f.globalSeq;
    c.authMeta = f.authMeta;
    c.compMeta = f.compMeta;
    c.txCryptoHandler = f.authMeta;
    c.txCompHandler = f.compMeta;
    clConns[cid] = c;

    exCid = ClassicLookupConn(p, c.peerAddrs);
    if (exCid < 0) {
      resp = EmptyFrame(c.sockId, FT_SESSION_RESET, p);
      resp.fullReset = true;
      WireSend(c.sockId, resp);
      return;
    }
    ex = clConns[exCid];
    if (ex.protoState == CS_CLOSED) {
      resp = EmptyFrame(c.sockId, FT_SESSION_RESET, p);
      resp.fullReset = true;
      WireSend(c.sockId, resp);
      return;
    }
    if (ex.replacing) {
      resp = EmptyFrame(c.sockId, FT_SESSION_RETRY_GLOBAL, p);
      resp.globalSeq = ex.peerGlobalSeq;
      WireSend(c.sockId, resp);
      return;
    }

    // ProtocolV2.cc:2614-2636: cookie checks
    if (ex.clientCookie != f.clientCookie) {
      resp = EmptyFrame(c.sockId, FT_SESSION_RESET, p);
      resp.fullReset = PolResetCheck(c.policy);
      WireSend(c.sockId, resp);
      return;
    } else if (ex.serverCookie == 0) {
      resp = EmptyFrame(c.sockId, FT_SESSION_RESET, p);
      resp.fullReset = false;
      WireSend(c.sockId, resp);
      return;
    } else if (cfg.fixClassicServerCookie && ex.serverCookie != f.serverCookie) {
      // FIX #1: validate exproto->server_cookie == reconnect.server_cookie()
      resp = EmptyFrame(c.sockId, FT_SESSION_RESET, p);
      resp.fullReset = PolResetCheck(c.policy);
      WireSend(c.sockId, resp);
      return;
    }
    // BUG #1: when !fixClassicServerCookie, mismatched server_cookie is NOT checked!

    if (ex.peerGlobalSeq > f.globalSeq) {
      resp = EmptyFrame(c.sockId, FT_SESSION_RETRY_GLOBAL, p);
      resp.globalSeq = ex.peerGlobalSeq;
      WireSend(c.sockId, resp);
      return;
    }
    if (ex.connectSeq > f.connectSeq) {
      resp = EmptyFrame(c.sockId, FT_SESSION_RETRY, p);
      resp.connectSeq = ex.connectSeq;
      WireSend(c.sockId, resp);
      return;
    }
    if (ex.connectSeq == f.connectSeq) {
      // ProtocolV2.cc:2659-2679: reconnect race tie-break
      if (ex.peerAddrs > PeerSubsetAddr(p) && !PolServer(ex.policy)) {
        if (cfg.fixSharedStaleCsWait && ex.protoState == CS_STANDBY) {
          // FIX #18b: existing is idle in STANDBY, accept peer's reconnect!
        } else {
          // BUG #18: sends WAIT even when existing is idle in STANDBY!
          resp = EmptyFrame(c.sockId, FT_WAIT, p);
          WireSend(c.sockId, resp);
          return;
        }
      }
    }

    c.reconnecting = true;
    clConns[cid] = c;
    ex.connectSeq = f.connectSeq;
    ex.messageSeq = f.msgSeq;
    clConns[exCid] = ex;

    ClassicReuseConnection(p, cid, exCid);
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:reuse_connection
  fun ClassicReuseConnection(p: int, cid: int, exCid: int) {
    var c: tClassicConn;
    var ex: tClassicConn;
    var newSockId: int;
    var newWorker: int;
    var s: tWireSock;
    var t: tAsyncTask;

    c = clConns[cid];
    ex = clConns[exCid];
    newSockId = c.sockId;
    newWorker = c.center;

    // ProtocolV2.cc:2842: calls exproto->reset_recv_state() under existing->lock + write_lock.
    // When existing->center != newWorker, queues async reset_security/reset_compression onto existing->center!
    ClassicResetRecvState(p, exCid, newWorker);
    ex = clConns[exCid];

    if (!c.reconnecting) {
      ex.clientCookie = c.clientCookie;
      ex.features = c.features;
      if (!cfg.fixClassicReuseFrameAsmRace) {
        // Historical #55851 (PR #35816, ProtocolV2.cc:2648-2650): runs directly on connection->center (Worker B)
        // while existing->center (Worker A) can be inside unlocked write_message() ->
        // append_frame() -> Frame::get_buffer(tx_frame_asm)!
        // FrameAssembler::set_is_rev1() unconditionally calls m_descs.clear()!
        ex.peerSupportedRev1 = c.peerSupportedRev1;
        ex.txDescsCount = 0;
        ex.txIsRev1 = c.txIsRev1;
        ex.rxIsRev1 = c.rxIsRev1;
      }
    }
    ex.peerGlobalSeq = c.peerGlobalSeq;

    if (!cfg.fixClassicReuseMetaWipe) {
      // BUG #2: ProtocolV2.cc:2863-2864 sets auth_meta/comp_meta immediately on newWorker,
      // BEFORE warped reset_recv_state executes reset_security()/reset_compression() on old worker!
      ex.authMeta = c.authMeta;
      ex.compMeta = c.compMeta;
    }

    // Stop temporary incoming connection
    c.protoState = CS_CLOSED;
    c.connState = ACS_CLOSED;
    c.sockId = -1;
    clConns[cid] = c;

    // Mark existing connection as replacing, state = NONE (ProtocolV2.cc:2875-2882)
    ex.canWrite = false;
    ex.writeInProgress = false;
    ex.reconnecting = c.reconnecting;
    ex.replacing = true;
    ex.protoState = CS_NONE;
    ex.connState = ACS_NONE;
    clConns[exCid] = ex;

    // Submit deactivate_existing to existing->center (ProtocolV2.cc:2974)
    t = EmptyTask(TK_CL_DEACTIVATE_EXISTING, p, exCid, ex.center);
    t.arg1 = newSockId;
    t.arg2 = newWorker;
    t.arg3 = c.authMeta;
    t.arg4 = c.compMeta;
    t.flag1 = c.reconnecting;
    t.flag2 = c.txIsRev1;
    EnqueueWorker(ex.center, t);

    // Keep sock pointing to newSockId until deactivate_existing installs it
    if (newSockId in socks) {
      s = socks[newSockId];
      s.connId = exCid;
      socks[newSockId] = s;
    }
  }

  fun ClassicDeactivateExisting(t: tAsyncTask) {
    var ex: tClassicConn;
    var oldSockId: int;
    var s: tWireSock;
    var t2: tAsyncTask;

    if (!(t.cid in clConns)) {
      return;
    }
    ex = clConns[t.cid];
    ClassicRequeueSent(t.peer, t.cid);
    ex = clConns[t.cid];
    ex.outgoingBlLen = 0;
    ex.txCryptoHandler = t.arg3;
    ex.txCompHandler = t.arg4;
    if (cfg.fixClassicReuseMetaWipe) {
      // FIX #2: assign auth_meta/comp_meta inside deactivate_existing AFTER warped reset_recv_state!
      ex.authMeta = t.arg3;
      ex.compMeta = t.arg4;
    }
    if (cfg.fixClassicReuseFrameAsmRace && !t.flag1) {
      // Fixed #55851 (PR #47301 / c04256bab8): apply peer_supported_features and tx/rx_frame_asm.set_is_rev1()
      // inside deactivate_existing on existing->center (serialized with write_event/write_message)!
      ex.peerSupportedRev1 = t.flag2;
      ex.txDescsCount = 0;
      ex.txIsRev1 = t.flag2;
      ex.rxIsRev1 = t.flag2;
    }

    if (ex.protoState == CS_NONE) {
      oldSockId = ex.sockId;
      if (oldSockId in socks) {
        s = socks[oldSockId];
        s.open = false;
        s.isShutdown = true;
        socks[oldSockId] = s;
      }
      ex.sockId = t.arg1;
      ex.center = t.arg2; // switch existing->center to new_center!
      clConns[t.cid] = ex;
    } else if (ex.protoState == CS_CLOSED) {
      if (t.arg1 in socks) {
        s = socks[t.arg1];
        s.open = false;
        s.isClosed = true;
        socks[t.arg1] = s;
      }
      clConns[t.cid] = ex;
      return;
    } else {
      announce eMsgrSpecAbort, "deactivate_existing hit ceph_abort: unexpected exproto->state";
      return;
    }

    // Submit transfer_existing to new_center (ProtocolV2.cc:2966-2970)
    t2 = EmptyTask(TK_CL_TRANSFER_EXISTING, t.peer, t.cid, ex.center);
    EnqueueWorker(ex.center, t2);
  }

  fun ClassicTransferExisting(t: tAsyncTask) {
    var ex: tClassicConn;
    if (!(t.cid in clConns)) {
      return;
    }
    ex = clConns[t.cid];
    if (ex.protoState == CS_CLOSED) {
      return;
    }
    if (ex.protoState != CS_NONE) {
      announce eMsgrSpecAbort, "transfer_existing ceph_assert(exproto->state == NONE) failed";
      return;
    }
    ex.protoState = CS_SESSION_ACCEPTING;
    ex.connState = ACS_ESTABLISHED;
    ex.replacing = false;
    clConns[t.cid] = ex;

    if (!ex.reconnecting) {
      ClassicSendServerIdent(t.peer, t.cid);
    } else {
      ClassicSendReconnectOk(t.peer, t.cid);
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:send_server_ident
  fun ClassicSendServerIdent(p: int, cid: int) {
    var c: tClassicConn;
    var r: int;
    var t: tAsyncTask;

    c = clConns[cid];
    // ProtocolV2.cc:2983-2984
    if (cfg.fixClassicLosslessSeq) {
      // FIX #4: reset out_seq = 0 on fresh SERVER_IDENT while preserving requeued messages
      c.outSeq = 0;
    } else {
      // BUG #4: discard_requeued_up_to(out_seq, 0) returns non-zero out_seq when out_queue[HIGHEST] non-empty!
      c.outSeq = ClassicDiscardRequeuedUpTo(p, cid, 0);
      c = clConns[cid];
    }
    c.inSeq = 0;

    if (cfg.fixSharedStaleCsWait) {
      // FIX #18a: reset connect_seq = 0 on fresh SERVER_IDENT!
      c.connectSeq = 0;
    }
    // BUG #18: connect_seq is NOT reset to 0 on fresh SERVER_IDENT!

    if (!PolLossy(c.policy)) {
      c.serverCookie = GenCookie();
    }
    c.globalSeq = NextGlobalSeq(p, 0);
    clConns[cid] = c;

    // ProtocolV2.cc:3015-3022: unlock connection->lock, call accept_conn, unlocked window!
    r = ClassicAcceptConn(p, cid);
    c = clConns[cid];
    c.acceptWindowActive = true;
    clConns[cid] = c;

    // Yield across unlocked accept_conn() window onto owning worker so concurrent
    // reuse_connection() can interleave (Bug #7)!
    t = EmptyTask(TK_CL_FINISH_SERVER_IDENT, p, cid, c.center);
    t.arg1 = r;
    EnqueueWorker(c.center, t);
  }

  fun ClassicFinishServerIdent(p: int, cid: int, r: int) {
    var c: tClassicConn;
    var f: tWireFrame;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    c.acceptWindowActive = false;
    clConns[cid] = c;

    if (r < 0) {
      ClassicFault(p, cid);
      return;
    }
    if (c.protoState != CS_SESSION_ACCEPTING) {
      // ProtocolV2.cc:3031-3039!
      if (cfg.fixClassicAcceptUnreg) {
        // FIX #7: only unregister and fault when state == CLOSED, NOT state == NONE (live replacing!)
        if (c.protoState == CS_CLOSED) {
          ClassicUnregisterConn(p, cid);
          ClassicFault(p, cid);
        }
        return;
      } else {
        // BUG #7: unconditionally calls unregister_conn() and _fault() even when state == NONE (replacing)!
        if (c.protoState == CS_NONE && c.replacing) {
          ClassicUnregisterConn(p, cid);
          announce eMsgrSpecRaceOrUaf,
            "send_server_ident unregistered/faulted live replacing connection in state NONE";
          return;
        }
        ClassicUnregisterConn(p, cid);
        ClassicFault(p, cid);
        return;
      }
    }

    if (!c.txIsRev1 || !c.rxIsRev1 || !c.peerSupportedRev1) {
      announce eMsgrSpecMetaCorrupt,
        "send_server_ident ran with stale rev0 tx/rx_frame_asm or peer_supported_features";
      return;
    }

    f = EmptyFrame(c.sockId, FT_SERVER_IDENT, p);
    if (peerUseFullServerAddr[p]) {
      f.addrKey = PeerFullAddr(p);
    } else {
      f.addrKey = PeerSubsetAddr(p);
    }
    f.globalSeq = c.globalSeq;
    f.serverCookie = c.serverCookie;
    f.lossyFlag = PolLossy(c.policy);
    f.features = c.features;

    if (WireSend(c.sockId, f)) {
      ClassicReady(p, cid);
    }
  }

  fun ClassicSendReconnectOk(p: int, cid: int) {
    var c: tClassicConn;
    var f: tWireFrame;

    c = clConns[cid];
    c.outSeq = ClassicDiscardRequeuedUpTo(p, cid, c.messageSeq);
    c = clConns[cid];
    clConns[cid] = c;

    f = EmptyFrame(c.sockId, FT_SESSION_RECONNECT_OK, p);
    f.msgSeq = c.inSeq;
    f.serverCookie = c.serverCookie;
    if (WireSend(c.sockId, f)) {
      ClassicReady(p, cid);
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:ready
  fun ClassicReady(p: int, cid: int) {
    var c: tClassicConn;
    var t: tAsyncTask;

    c = clConns[cid];
    if (c.protoState == CS_CLOSED || c.protoState == CS_NONE) {
      return;
    }

    // Bug #2 check: auth_meta / comp_meta must match negotiated crypto/compression handlers!
    if ((c.txCryptoHandler != 0 && c.authMeta != c.txCryptoHandler) ||
        (c.txCompHandler != 0 && c.compMeta != c.txCompHandler)) {
      announce eMsgrSpecMetaCorrupt,
        format("cross-worker reuse_connection wiped auth_meta/comp_meta (auth={0} vs tx={1}, comp={2} vs tx={3})",
               c.authMeta, c.txCryptoHandler, c.compMeta, c.txCompHandler);
      return;
    }

    c.canWrite = true;
    c.replacing = false;
    c.reconnecting = false;
    c.protoState = CS_READY;
    c.connState = ACS_ESTABLISHED;
    clConns[cid] = c;

    // ProtocolV2.cc:1366-1368: wakeup write_handler if queued
    if (sizeof(c.outQueue) > 0 || (cfg.fixClassicKeepaliveLost && c.keepalive)) {
      t = EmptyTask(TK_CL_WRITE_EVENT, p, cid, c.center);
      EnqueueWorker(c.center, t);
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:handle_server_ident
  fun ClassicHandleServerIdent(p: int, cid: int, f: tWireFrame) {
    var c: tClassicConn;
    var oldKey: int;
    var newKey: int;

    c = clConns[cid];
    if (c.protoState != CS_SESSION_CONNECTING) {
      ClassicFault(p, cid);
      return;
    }
    if (!AddrContains(f.addrKey, c.peerAddrs)) {
      ClassicFault(p, cid);
      return;
    }

    c.serverCookie = f.serverCookie;
    c.peerGlobalSeq = f.globalSeq;
    c.features = f.features;

    // ProtocolV2.cc:2198: connection->set_peer_addrs(server_ident.addrs())!
    if (c.peerAddrs != f.addrKey) {
      if (cfg.fixClassicAddrDrift) {
        // FIX #9: re-key AsyncMessenger::conns when peer_addrs changes (and update mapKey)
        oldKey = MapKey(p, c.mapKey);
        newKey = MapKey(p, f.addrKey);
        if (oldKey in clConnMap) {
          if (clConnMap[oldKey] == cid) {
            clConnMap -= (oldKey);
          }
        }
        clConnMap[newKey] = cid;
        c.mapKey = f.addrKey;
      }
      // BUG #9: mutates peerAddrs from subset -> full WITHOUT re-keying clConnMap!
      c.peerAddrs = f.addrKey;
    }
    clConns[cid] = c;
    ClassicReady(p, cid);
  }

  fun ClassicHandleReconnectOk(p: int, cid: int, f: tWireFrame) {
    var c: tClassicConn;
    c = clConns[cid];
    if (c.protoState != CS_SESSION_RECONNECTING) {
      ClassicFault(p, cid);
      return;
    }
    c.outSeq = ClassicDiscardRequeuedUpTo(p, cid, f.msgSeq);
    clConns[cid] = c;
    ClassicReady(p, cid);
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:handle_session_reset
  fun ClassicHandleSessionReset(p: int, cid: int, f: tWireFrame) {
    var c: tClassicConn;
    c = clConns[cid];
    if (c.protoState != CS_SESSION_RECONNECTING) {
      ClassicFault(p, cid);
      return;
    }
    if (f.fullReset) {
      ClassicResetSession(p, cid, c.center);
      c = clConns[cid];
    } else {
      // ProtocolV2.cc:2068-2072
      c.serverCookie = 0;
      c.connectSeq = 0;
      c.inSeq = 0;
      if (cfg.fixClassicLosslessSeq) {
        // FIX #4: also reset out_seq = 0 on SESSION_RESET(false)!
        c.outSeq = 0;
      }
      // BUG #4: out_seq is NOT reset to 0 on SESSION_RESET(false)!
      clConns[cid] = c;
    }
    ClassicSendClientIdent(p, cid);
  }

  fun ClassicHandleWait(p: int, cid: int) {
    var c: tClassicConn;
    var remCid: int;
    var remCl: tClassicConn;
    var remCr: tCrimsonConn;

    c = clConns[cid];
    c.protoState = CS_WAIT;
    c.canWrite = false;
    clConns[cid] = c;

    // Check Bug #18: did peer send WAIT while peer's existing connection is idle in STANDBY?
    if (peerImpl[c.remotePeer] == IMPL_CLASSIC) {
      remCid = FindClassicConnTo(c.remotePeer, p);
      if (remCid >= 0) {
        remCl = clConns[remCid];
        if (remCl.protoState == CS_STANDBY && c.connectSeq > 0 && remCl.connectSeq >= c.connectSeq) {
          announce eMsgrSpecLiveness,
            "stale connect_seq caused WAIT stall while existing peer is idle in STANDBY";
        }
      }
    } else {
      remCid = FindCrimsonConnTo(c.remotePeer, p);
      if (remCid >= 0) {
        remCr = crConns[remCid];
        if (remCr.protoState == CRS_STANDBY && c.connectSeq > 0 && remCr.connectSeq >= c.connectSeq) {
          announce eMsgrSpecLiveness,
            "stale connect_seq caused WAIT stall while existing peer is idle in STANDBY";
        }
      }
    }
  }

  fun ClassicSendMessage(p: int, cid: int, payloadId: int) {
    var c: tClassicConn;
    var item: tMsgItem;
    var t: tAsyncTask;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    if (c.protoState == CS_CLOSED) {
      // Dropping message on a zombie CLOSED connection returned by _lookup_conn (Bug #9)!
      announce eMsgrSpecMsgLossOrDup,
        "_lookup_conn returned dead CLOSED zombie connection after peer_addrs drift";
      return;
    }
    item = (payloadId = payloadId, msgSeq = 0, refCount = 1, isRequeued = false);
    c.outQueue += (sizeof(c.outQueue), item);
    if (((!c.replacing && c.canWrite) || c.protoState == CS_STANDBY) && !c.writeInProgress) {
      c.writeInProgress = true;
      clConns[cid] = c;
      t = EmptyTask(TK_CL_WRITE_EVENT, p, cid, c.center);
      EnqueueWorker(c.center, t);
    } else {
      clConns[cid] = c;
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:send_keepalive
  fun ClassicSendKeepalive(p: int, cid: int) {
    var c: tClassicConn;
    var t: tAsyncTask;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    if (c.protoState == CS_CLOSED) {
      return;
    }
    c.keepalive = true;
    clConns[cid] = c;

    if (cfg.fixClassicCenterAffinity) {
      // FIX #3: guard send_keepalive() on (!replacing && canWrite) || state == STANDBY
      if ((!c.replacing && c.canWrite) || c.protoState == CS_STANDBY) {
        t = EmptyTask(TK_CL_WRITE_EVENT, p, cid, c.center);
        EnqueueWorker(c.center, t);
      }
    } else {
      // BUG #3: ProtocolV2.cc:487-490 dispatches write_handler onto current center
      // WITHOUT checking !replacing, racing deactivate_existing switching center!
      t = EmptyTask(TK_CL_WRITE_EVENT, p, cid, c.center);
      EnqueueWorker(c.center, t);
    }
  }

  // @ceph-anchor src/msg/async/AsyncConnection.cc:shutdown
  fun ClassicShutdown(p: int, cid: int) {
    var c: tClassicConn;
    var t: tAsyncTask;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    if (c.connState == ACS_CLOSED || c.connState == ACS_SHUTTING_DOWN) {
      return;
    }
    c.connState = ACS_SHUTTING_DOWN;
    c.shuttingDown = true;
    // Simulate in-progress partial read waiting for peer's ACK frame during graceful shutdown
    if (sizeof(c.sentQueue) > 0) {
      c.pendingReadActive = true;
    }
    clConns[cid] = c;

    // AsyncConnection.cc:831: submits shutdown timer re-arm to center!
    t = EmptyTask(TK_CL_SHUTDOWN_TIMER, p, cid, c.center);
    EnqueueWorker(c.center, t);

    // Kick write_handler to complete graceful shutdown once sentQueue & outQueue are empty
    if (!c.replacing && c.canWrite && sizeof(c.sentQueue) == 0 && sizeof(c.outQueue) == 0) {
      t = EmptyTask(TK_CL_WRITE_EVENT, p, cid, c.center);
      EnqueueWorker(c.center, t);
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:write_event
  fun ClassicWriteEvent(p: int, cid: int, workerId: int) {
    var c: tClassicConn;
    var item: tMsgItem;
    var f: tWireFrame;
    var t: tAsyncTask;
    var sockA: int;
    var sockB: int;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];

    // AsyncConnection.cc:345: ceph_assert(center->in_thread())!
    if (c.center != workerId) {
      announce eMsgrSpecAbort,
        format("ceph_assert(center->in_thread()) failed: write_handler ran on stale Worker {0} (center={1})",
               workerId, c.center);
      return;
    }

    if (c.canWrite) {
      if (c.keepalive) {
        c.keepalive = false;
        c.keepaliveSent = true;
        clConns[cid] = c;
        f = EmptyFrame(c.sockId, FT_KEEPALIVE2, p);
        WireSend(c.sockId, f);
      }

      c = clConns[cid];
      if (sizeof(c.outQueue) > 0) {
        item = c.outQueue[0];
        c.outQueue -= (0);
        if (!PolLossy(c.policy)) {
          // ProtocolV2.cc:694: sent.push_back(out_entry.m) (refCount += 1 -> 2)
          item.refCount = item.refCount + 1;
          c.sentQueue += (sizeof(c.sentQueue), item);
        }
        // ProtocolV2.cc:697: write_lock.unlock() before calling write_message()!
        c.outgoingBlBusyWriter = true;
        clConns[cid] = c;

        // Yield across unlocked write_message window so concurrent reset_session() can race (Bug #8b)!
        t = EmptyTask(TK_CL_WRITE_MSG_UNLOCKED, p, cid, workerId);
        t.arg1 = item.payloadId;
        t.arg2 = item.refCount;
        t.arg3 = c.sockId;
        EnqueueWorker(workerId, t);
        return;
      }

      c.writeInProgress = false;
      if (c.ackLeft > 0) {
        c.ackLeft = 0;
        clConns[cid] = c;
        f = EmptyFrame(c.sockId, FT_ACK, p);
        f.msgSeq = c.inSeq;
        WireSend(c.sockId, f);
        c = clConns[cid];
      }
      if (c.shuttingDown && sizeof(c.sentQueue) == 0 && sizeof(c.outQueue) == 0) {
        c.shutdownDone = true;
        c.connState = ACS_CLOSED;
        c.protoState = CS_CLOSED;
        c.canWrite = false;
        clConns[cid] = c;
        ClassicUnregisterConn(p, cid);
      } else {
        clConns[cid] = c;
      }
    } else {
      c.writeInProgress = false;
      // ProtocolV2.cc:760-765: wake up from STANDBY if !policy.server && is_queued()
      if (c.protoState == CS_STANDBY && !PolServer(c.policy) && ClassicIsQueued(c)) {
        if (c.serverCookie != 0) {
          c.connectSeq = c.connectSeq + 1;
        }
        sockA = CreateSockPair(
          p, cid, c.center, c.remotePeer, 0,
          false, false, false, ERR_NONE
        );
        sockB = socks[sockA].remoteSockId;
        c.sockId = sockA;
        c.connState = ACS_CONNECTING;
        clConns[cid] = c;
        AcceptIncomingSock(c.remotePeer, sockB, p, 0, c.authMeta, c.compMeta);
        if (c.serverCookie != 0) {
          ClassicSendReconnect(p, cid);
        } else {
          ClassicSendClientIdent(p, cid);
        }
      } else {
        clConns[cid] = c;
      }
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:write_message
  // @ceph-anchor src/msg/async/AsyncConnection.cc:_try_send
  fun ClassicWriteMessage(p: int, cid: int, workerId: int, payloadId: int, refCount: int, expectedSockId: int) {
    var c: tClassicConn;
    var s: tWireSock;
    var f: tWireFrame;
    var t: tAsyncTask;
    var idx: int;
    var item: tMsgItem;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    if (c.center != workerId) {
      announce eMsgrSpecAbort,
        format("ceph_assert(center->in_thread()) failed in _try_send on stale Worker {0}", workerId);
      return;
    }
    if (!c.canWrite || c.protoState != CS_READY || c.sockId != expectedSockId) {
      c.outgoingBlBusyWriter = false;
      clConns[cid] = c;
      return;
    }

    c.outSeq = c.outSeq + 1;
    // Update seq on matching sentQueue entry
    idx = sizeof(c.sentQueue) - 1;
    if (idx >= 0 && c.sentQueue[idx].payloadId == payloadId && c.sentQueue[idx].msgSeq == 0) {
      item = c.sentQueue[idx];
      item.msgSeq = c.outSeq;
      c.sentQueue[idx] = item;
    }

    // Check TxHandlerError injection (Bug #8a: ProtocolV2.cc:561-564)
    if (c.sockId in socks) {
      s = socks[c.sockId];
      if (s.injectTxErrorOnce) {
        s.injectTxErrorOnce = false;
        socks[c.sockId] = s;
        c.outgoingBlBusyWriter = false;
        clConns[cid] = c;
        if (!cfg.fixClassicWriteRaceUaf) {
          // BUG #8a: write_message takes const MessageRef& m, calls m->put() manually!
          // Caller's out_entry.m destructor + sentQueue cleanup then double-free!
          refCount = refCount - 1; // manual m->put()
          refCount = refCount - 1; // caller out_entry.m goes out of scope
          refCount = refCount - 1; // sentQueue releases ref -> refCount < 0 (UAF / double-free)!
          if (refCount < 0) {
            announce eMsgrSpecRaceOrUaf,
              "Classic write/shutdown hazard: write_message manual m->put() double-free/UAF on TxHandlerError";
          }
        }
        ClassicFault(p, cid);
        return;
      }
    }

    // Frame::get_buffer(tx_frame_asm) step 1 (frames_v2.h:393): assemble_frame() populates m_descs
    // without holding connection->lock or connection->write_lock!
    // Enqueue step 2 (frames_v2.h:395: get_frame_onwire_len()) at HEAD of workerId so Worker A
    // finishes write_message() before dequeuing deactivate_existing, while Worker B can race!
    c.txDescsCount = 4;
    c.txAsmInProgress = true;
    c.txAssembledRev1 = c.txIsRev1;
    clConns[cid] = c;

    t = EmptyTask(TK_CL_WRITE_MSG_CHECK_LEN, p, cid, workerId);
    t.arg1 = payloadId;
    t.arg2 = expectedSockId;
    EnqueueWorkerHead(workerId, t);
  }

  // @ceph-anchor src/msg/async/frames_v2.h:get_buffer
  fun ClassicWriteMessageCheckLen(p: int, cid: int, workerId: int, payloadId: int, expectedSockId: int) {
    var c: tClassicConn;
    var f: tWireFrame;
    var t: tAsyncTask;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    if (c.center != workerId) {
      announce eMsgrSpecAbort,
        format("ceph_assert(center->in_thread()) failed in write_message on stale Worker {0}", workerId);
      return;
    }

    // Frame::get_buffer(tx_frame_asm) step 2 (frames_v2.h:395,281):
    // ceph_assert(bl.length() == tx_frame_asm.get_frame_onwire_len()) -> get_epilogue_onwire_len()
    // asserts !m_descs.empty()! Runs unconditionally after assemble_frame() with NO locks held!
    if (c.txDescsCount == 0) {
      announce eMsgrSpecAbort,
        "ceph_assert(!m_descs.empty()) failed in tx_frame_asm.get_frame_onwire_len(): cross-worker reuse_connection() called tx_frame_asm.set_is_rev1() during unlocked write_message()";
      return;
    }
    if (c.txIsRev1 != c.txAssembledRev1) {
      announce eMsgrSpecAbort,
        "ceph_assert(bl.length() == tx_frame_asm.get_frame_onwire_len()) failed: cross-worker reuse_connection() mutated m_is_rev1 during unlocked write_message()";
      return;
    }

    c.txAsmInProgress = false;
    if (!c.canWrite || c.protoState != CS_READY || c.sockId != expectedSockId) {
      c.outgoingBlBusyWriter = false;
      clConns[cid] = c;
      return;
    }

    c.outgoingBlLen = c.outgoingBlLen + 1;
    f = EmptyFrame(c.sockId, FT_MESSAGE, p);
    f.msgSeq = c.outSeq;
    f.ackSeq = c.inSeq;
    f.payloadId = payloadId;
    c.ackLeft = 0;
    c.outgoingBlLen = 0;
    c.outgoingBlBusyWriter = false;
    clConns[cid] = c;

    if (!WireSend(c.sockId, f)) {
      ClassicFault(p, cid);
      return;
    }

    // Continue draining remaining messages in outQueue
    c = clConns[cid];
    if (sizeof(c.outQueue) > 0 && c.canWrite) {
      t = EmptyTask(TK_CL_WRITE_EVENT, p, cid, workerId);
      EnqueueWorker(workerId, t);
    } else {
      c.writeInProgress = false;
      clConns[cid] = c;
    }
  }

  // @ceph-anchor src/msg/async/AsyncConnection.cc:process
  // @ceph-anchor src/msg/async/ProtocolV2.cc:read_event
  fun ClassicProcessRead(p: int, cid: int, f: tWireFrame) {
    var c: tClassicConn;
    var resp: tWireFrame;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    if (c.protoState == CS_CLOSED || c.protoState == CS_NONE) {
      return;
    }
    if (f.sockId != c.sockId) {
      return;
    }

    // Bug #8d: AsyncConnection.cc:424-529 omits case STATE_SHUTTING_DOWN!
    if (c.connState == ACS_SHUTTING_DOWN && c.pendingReadActive) {
      if (cfg.fixClassicWriteRaceUaf) {
        // FIX #8d: handle STATE_SHUTTING_DOWN identically to STATE_CONNECTION_ESTABLISHED
        c.pendingReadActive = false;
        clConns[cid] = c;
      } else {
        announce eMsgrSpecLiveness,
          "Classic write/shutdown hazard: AsyncConnection::process omitted STATE_SHUTTING_DOWN breaking ACK drain";
        return;
      }
    }

    // Bug #5: ProtocolV2.cc:493-518 switch(state) has NO case READ_MESSAGE_COMPLETE!
    if (c.protoState == CS_READ_MESSAGE_COMPLETE) {
      c.rxBufferedMsgs += (sizeof(c.rxBufferedMsgs), f);
      clConns[cid] = c;
      return;
    }

    if (f.tag == FT_CLIENT_IDENT) {
      ClassicHandleClientIdent(p, cid, f);
    } else if (f.tag == FT_SERVER_IDENT) {
      ClassicHandleServerIdent(p, cid, f);
    } else if (f.tag == FT_SESSION_RECONNECT) {
      ClassicHandleReconnect(p, cid, f);
    } else if (f.tag == FT_SESSION_RECONNECT_OK) {
      ClassicHandleReconnectOk(p, cid, f);
    } else if (f.tag == FT_SESSION_RESET) {
      ClassicHandleSessionReset(p, cid, f);
    } else if (f.tag == FT_SESSION_RETRY) {
      c.connectSeq = f.connectSeq + 1;
      clConns[cid] = c;
      ClassicSendReconnect(p, cid);
    } else if (f.tag == FT_SESSION_RETRY_GLOBAL) {
      c.globalSeq = NextGlobalSeq(p, f.globalSeq);
      clConns[cid] = c;
      ClassicSendReconnect(p, cid);
    } else if (f.tag == FT_WAIT) {
      ClassicHandleWait(p, cid);
    } else if (f.tag == FT_MESSAGE) {
      ClassicHandleMessage(p, cid, f);
    } else if (f.tag == FT_ACK) {
      ClassicHandleMessageAck(p, cid, f.msgSeq);
    } else if (f.tag == FT_KEEPALIVE2) {
      resp = EmptyFrame(c.sockId, FT_KEEPALIVE2_ACK, p);
      WireSend(c.sockId, resp);
    } else if (f.tag == FT_KEEPALIVE2_ACK) {
      c.keepaliveAcked = true;
      clConns[cid] = c;
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:handle_message
  fun ClassicHandleMessage(p: int, cid: int, f: tWireFrame) {
    var c: tClassicConn;
    var t: tAsyncTask;

    c = clConns[cid];
    if (c.protoState != CS_READY) {
      return;
    }

    // Acquire dispatch_throttler and transition to READ_MESSAGE_COMPLETE (ProtocolV2.cc:1470)
    c.throttleHeld = c.throttleHeld + 1;
    c.protoState = CS_READ_MESSAGE_COMPLETE;
    clConns[cid] = c;

    if (c.shuttingDown) {
      c.throttleHeld = c.throttleHeld - 1;
      c.protoState = CS_READY;
      clConns[cid] = c;
      ClassicHandleMessageAck(p, cid, f.ackSeq);
      return;
    }

    // ProtocolV2.cc:1505-1514: old/duplicate message check
    if (f.msgSeq <= c.inSeq) {
      if (cfg.fixClassicOldMsgWedge) {
        // FIX #5: release throttler, restore state = READY, and continue reading!
        c.throttleHeld = c.throttleHeld - 1;
        c.protoState = CS_READY;
        clConns[cid] = c;
      }
      // BUG #5: returns nullptr leaving state == READ_MESSAGE_COMPLETE and throttleHeld leaked!
      return;
    }

    // ProtocolV2.cc:1515-1521: skipped incoming seq check!
    if (f.msgSeq > c.inSeq + 1) {
      announce eMsgrSpecSeqViolation,
        format("skipped incoming seq on Classic peer {0}: expected {1}, got {2}",
               p, c.inSeq + 1, f.msgSeq);
      return;
    }

    c.inSeq = f.msgSeq;
    c.ackLeft = c.ackLeft + 1;
    c.throttleHeld = c.throttleHeld - 1;
    c.deliverCount = c.deliverCount + 1;
    c.protoState = CS_READY;
    clConns[cid] = c;

    RecordDelivery(p, f.payloadId);
    ClassicHandleMessageAck(p, cid, f.ackSeq);

    // Trigger ACK write
    c = clConns[cid];
    if (c.ackLeft > 0 && c.canWrite && !c.writeInProgress) {
      c.writeInProgress = true;
      clConns[cid] = c;
      t = EmptyTask(TK_CL_WRITE_EVENT, p, cid, c.center);
      EnqueueWorker(c.center, t);
    }
  }

  // @ceph-anchor src/msg/async/ProtocolV2.cc:handle_message_ack
  fun ClassicHandleMessageAck(p: int, cid: int, ackSeq: int) {
    var c: tClassicConn;
    var popped: int;
    var maxPending: int;
    var t: tAsyncTask;

    c = clConns[cid];
    if (PolLossy(c.policy)) {
      return;
    }
    // Scale upstream max_pending=128 to 2 in formal model to exercise batch boundary
    maxPending = 2;
    popped = 0;
    while (sizeof(c.sentQueue) > 0 && c.sentQueue[0].msgSeq > 0 && c.sentQueue[0].msgSeq <= ackSeq) {
      if (!cfg.fixClassicWriteRaceUaf && popped >= maxPending) {
        // BUG #8c: ProtocolV2.cc:628 stops after max_pending, stranding acked msgs in sent!
        break;
      }
      c.sentQueue -= (0);
      popped = popped + 1;
    }
    clConns[cid] = c;

    if (c.shuttingDown && sizeof(c.sentQueue) == 0) {
      t = EmptyTask(TK_CL_WRITE_EVENT, p, cid, c.center);
      EnqueueWorker(c.center, t);
    }
  }

  fun ClassicFault(p: int, cid: int) {
    var c: tClassicConn;
    var sockA: int;
    var sockB: int;

    if (!(cid in clConns)) {
      return;
    }
    c = clConns[cid];
    if (c.protoState == CS_CLOSED || c.protoState == CS_NONE) {
      return;
    }

    ClassicRequeueSent(p, cid);
    c = clConns[cid];
    c.canWrite = false;
    c.outgoingBlLen = 0;

    if (PolLossy(c.policy) || c.shuttingDown) {
      c.protoState = CS_CLOSED;
      c.connState = ACS_CLOSED;
      clConns[cid] = c;
      ClassicUnregisterConn(p, cid);
      return;
    }

    if (PolServer(c.policy) || (PolStandby(c.policy) && !ClassicIsQueued(c))) {
      c.protoState = CS_STANDBY;
      clConns[cid] = c;
      return;
    }

    if (c.reconnectAttempts >= 4) {
      c.protoState = CS_STANDBY;
      clConns[cid] = c;
      return;
    }
    c.reconnectAttempts = c.reconnectAttempts + 1;
    if (c.serverCookie != 0) {
      c.connectSeq = c.connectSeq + 1;
    }
    sockA = CreateSockPair(
      p, cid, c.center, c.remotePeer, 0,
      false, false, false, ERR_NONE
    );
    sockB = socks[sockA].remoteSockId;
    c.sockId = sockA;
    clConns[cid] = c;

    AcceptIncomingSock(c.remotePeer, sockB, p, 0, c.authMeta, c.compMeta);
    if (c.serverCookie != 0) {
      ClassicSendReconnect(p, cid);
    } else {
      ClassicSendClientIdent(p, cid);
    }
  }

  // ==========================================================================
  // CRIMSON SEASTAR MESSENGER V2 (src/crimson/net/)
  // ==========================================================================

  fun CrimsonLookupConn(p: int, addrKey: int): int {
    var k: int;
    k = MapKey(p, addrKey);
    if (k in crConnMap) {
      return crConnMap[k];
    }
    return -1;
  }

  fun CrimsonRegisterConn(p: int, cid: int) {
    var c: tCrimsonConn;
    var k: int;
    c = crConns[cid];
    k = MapKey(p, c.peerAddr);
    crConnMap[k] = cid;
    c.isRegistered = true;
    crConns[cid] = c;
  }

  fun CrimsonUnregisterConn(p: int, cid: int) {
    var c: tCrimsonConn;
    var k: int;
    c = crConns[cid];
    k = MapKey(p, c.peerAddr);
    if (k in crConnMap) {
      if (crConnMap[k] == cid) {
        crConnMap -= (k);
      }
    }
    c.isRegistered = false;
    crConns[cid] = c;
  }

  fun CrimsonCreateConnect(
    p: int, targetPeer: int, addrKey: int, sockSid: int,
    acceptLaneOnRemote: int, faultOnServerIdent: bool
  ): int {
    var cid: int;
    var sockA: int;
    var sockB: int;
    var c: tCrimsonConn;

    nextCid = nextCid + 1;
    cid = nextCid;
    sockA = CreateSockPair(
      p, cid, sockSid, targetPeer, acceptLaneOnRemote,
      false, faultOnServerIdent, false, ERR_NONE
    );
    sockB = socks[sockA].remoteSockId;

    c = (
      cid = cid,
      ownerPeer = p,
      remotePeer = targetPeer,
      peerAddr = addrKey,
      policy = peerPol[p],
      protoState = CRS_CONNECTING,
      clientCookie = 0,
      serverCookie = 0,
      connectSeq = 0,
      globalSeq = 0,
      peerGlobalSeq = 0,
      features = 1,
      peerId = 100 + targetPeer,
      hasSocket = true,
      isSocketValid = true,
      faSockId = sockA,
      faSockSid = sockSid,
      ioFaSockId = -1,
      faIsShutdown = false,
      prSwitchIoShard = false,
      sessionGen = 1,
      protoInSeq = 0,
      protoOutPending = 0,
      protoOutSent = 0,
      crosscoreOutSeq = 0,
      currentSid = 0,
      ioState = IO_DELAY,
      protocolIsConnected = false,
      maybePrvShardStates = false,
      prvSid = -1,
      maybeDroppedSid = -1,
      inDispatching = false,
      outDispatching = false,
      inSeq = 0,
      outSeq = 0,
      outPending = default(seq[tMsgItem]),
      outSent = default(seq[tMsgItem]),
      openEpoch = 0,
      protoCcInSeq = 1,
      needDispatchReset = true,
      resetDispatched = false,
      acceptDispatched = false,
      remoteResetDispatched = false,
      acceptSessionGen = 0,
      remoteResetSessionGen = 0,
      closedClean = false,
      reconnectAttempts = 0,
      deliverCount = 0,
      expectedNewFeatures = 1,
      awaitingAcceptPayload = 0,
      sendOnAcceptPayload = 0,
      replacingOldCid = -1,
      isRegistered = false
    );
    crConns[cid] = c;
    CrimsonRegisterConn(p, cid);

    AcceptIncomingSock(targetPeer, sockB, p, acceptLaneOnRemote, 1, 1);
    CrimsonSendClientIdent(p, cid);
    return cid;
  }

  fun CrimsonAcceptSocket(p: int, sockId: int, fromPeer: int, sockSid: int): int {
    var cid: int;
    var c: tCrimsonConn;
    var s: tWireSock;

    nextCid = nextCid + 1;
    cid = nextCid;
    s = socks[sockId];
    s.connId = cid;
    s.shardOrWorker = sockSid;
    socks[sockId] = s;

    c = (
      cid = cid,
      ownerPeer = p,
      remotePeer = fromPeer,
      peerAddr = PeerSubsetAddr(fromPeer),
      policy = peerPol[p],
      protoState = CRS_ACCEPTING,
      clientCookie = 0,
      serverCookie = 0,
      connectSeq = 0,
      globalSeq = 0,
      peerGlobalSeq = 0,
      features = 1,
      peerId = 100 + fromPeer,
      hasSocket = true,
      isSocketValid = true,
      faSockId = sockId,
      faSockSid = sockSid,
      ioFaSockId = -1,
      faIsShutdown = false,
      prSwitchIoShard = false,
      sessionGen = 1,
      protoInSeq = 0,
      protoOutPending = 0,
      protoOutSent = 0,
      crosscoreOutSeq = 0,
      currentSid = 0,
      ioState = IO_DELAY,
      protocolIsConnected = false,
      maybePrvShardStates = false,
      prvSid = -1,
      maybeDroppedSid = -1,
      inDispatching = false,
      outDispatching = false,
      inSeq = 0,
      outSeq = 0,
      outPending = default(seq[tMsgItem]),
      outSent = default(seq[tMsgItem]),
      openEpoch = 0,
      protoCcInSeq = 1,
      needDispatchReset = true,
      resetDispatched = false,
      acceptDispatched = false,
      remoteResetDispatched = false,
      acceptSessionGen = 0,
      remoteResetSessionGen = 0,
      closedClean = false,
      reconnectAttempts = 0,
      deliverCount = 0,
      expectedNewFeatures = 1,
      awaitingAcceptPayload = 0,
      sendOnAcceptPayload = 0,
      replacingOldCid = -1,
      isRegistered = false
    );
    crConns[cid] = c;
    return cid;
  }

  fun CrimsonSendClientIdent(p: int, cid: int) {
    var c: tCrimsonConn;
    var f: tWireFrame;

    c = crConns[cid];
    if (c.protoState == CRS_CLOSING) {
      return;
    }
    c.globalSeq = NextGlobalSeq(p, 0);
    if (!PolLossy(c.policy) && c.clientCookie == 0) {
      c.clientCookie = GenCookie();
    }
    crConns[cid] = c;

    f = EmptyFrame(c.faSockId, FT_CLIENT_IDENT, p);
    f.addrKey = PeerSubsetAddr(p);
    f.globalSeq = c.globalSeq;
    f.clientCookie = c.clientCookie;
    f.lossyFlag = PolLossy(c.policy);
    f.features = c.features;
    f.peerId = 100 + p;
    WireSend(c.faSockId, f);
  }

  fun CrimsonSendReconnect(p: int, cid: int) {
    var c: tCrimsonConn;
    var f: tWireFrame;

    c = crConns[cid];
    if (c.protoState == CRS_CLOSING) {
      return;
    }
    c.globalSeq = NextGlobalSeq(p, 0);
    crConns[cid] = c;

    f = EmptyFrame(c.faSockId, FT_SESSION_RECONNECT, p);
    f.addrKey = PeerSubsetAddr(p);
    f.globalSeq = c.globalSeq;
    f.connectSeq = c.connectSeq;
    f.msgSeq = c.protoInSeq;
    f.clientCookie = c.clientCookie;
    f.serverCookie = c.serverCookie;
    WireSend(c.faSockId, f);
  }

  // @ceph-anchor src/crimson/net/Socket.cc:shutdown
  fun CrimsonSocketShutdown(sockId: int, callerSid: int, site: string) {
    var s: tWireSock;
    if (!(sockId in socks)) {
      return;
    }
    s = socks[sockId];
    if (callerSid != s.shardOrWorker) {
      announce eMsgrSpecRaceOrUaf,
        format("Crimson socket cross-shard race/abort ({2}): Socket::shutdown called on shard {0} != socket shard {1}",
               callerSid, s.shardOrWorker, site);
      return;
    }
    s.isShutdown = true;
    s.open = false;
    socks[sockId] = s;
  }

  // @ceph-anchor src/crimson/net/Socket.cc:close
  fun CrimsonSocketClose(sockId: int, callerSid: int) {
    var s: tWireSock;
    if (!(sockId in socks)) {
      return;
    }
    s = socks[sockId];
    if (callerSid != s.shardOrWorker) {
      announce eMsgrSpecRaceOrUaf,
        format("Crimson socket cross-shard race/abort: Socket::close called on shard {0} != socket shard {1}",
               callerSid, s.shardOrWorker);
      return;
    }
    s.isClosed = true;
    s.open = false;
    socks[sockId] = s;
  }

  // @ceph-anchor src/crimson/net/FrameAssemblerV2.cc:shutdown_socket
  fun CrimsonFrameShutdownSock(p: int, cid: int, mayCrossCore: bool) {
    var c: tCrimsonConn;
    var t: tAsyncTask;

    c = crConns[cid];
    if (!c.hasSocket || c.faSockId < 0) {
      return;
    }
    c.faIsShutdown = true;
    crConns[cid] = c;

    if (mayCrossCore) {
      // FrameAssemblerV2.cc:190-198: smp::submit_to(socket->get_shard_id(), ...)
      t = EmptyTask(TK_CR_SHUTDOWN_SOCK, p, cid, c.faSockSid);
      if (cfg.fixCrimsonSockShutdown) {
        // FIX #12a: capture socket ref/id directly by value!
        t.arg1 = c.faSockId;
      } else {
        // BUG #12a: captures [this] across smp::submit_to -> reads live frame_assembler->socket!
        t.arg1 = -1;
      }
      EnqueueSmpPending(t);
    } else {
      CrimsonSocketShutdown(c.faSockId, c.currentSid, "FrameShutdownSock");
    }
  }

  // @ceph-anchor src/crimson/net/FrameAssemblerV2.cc:replace_shutdown_socket
  fun CrimsonFrameReplaceShutdownSock(p: int, cid: int, newSockId: int, newSockSid: int) {
    var c: tCrimsonConn;
    var oldSockId: int;
    var oldSockSid: int;
    var t: tAsyncTask;
    var s: tWireSock;

    c = crConns[cid];
    oldSockId = c.faSockId;
    oldSockSid = c.faSockSid;
    c.faSockId = newSockId;
    c.faSockSid = newSockSid;
    c.faIsShutdown = false;
    c.hasSocket = true;
    c.isSocketValid = true;
    crConns[cid] = c;

    if (newSockId in socks) {
      s = socks[newSockId];
      s.connId = cid;
      socks[newSockId] = s;
    }
    if (oldSockId >= 0) {
      t = EmptyTask(TK_CR_CLOSE_SOCK, p, cid, oldSockSid);
      t.arg1 = oldSockId;
      EnqueueSmpPending(t);
    }
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:server_connect
  fun CrimsonServerConnect(p: int, cid: int, f: tWireFrame) {
    var c: tCrimsonConn;
    var exCid: int;

    c = crConns[cid];
    if (c.protoState != CRS_ACCEPTING) {
      return;
    }
    c.peerAddr = f.addrKey;
    c.peerId = f.peerId;
    c.clientCookie = f.clientCookie;
    c.features = f.features;
    c.expectedNewFeatures = f.features;
    c.peerGlobalSeq = f.globalSeq;
    crConns[cid] = c;

    // Bug #17a: Classic lossy_client sends client_cookie == 0 to Crimson lossless server!
    if (!PolLossy(c.policy) && c.clientCookie == 0) {
      if (cfg.fixInteropLossyCookie) {
        // FIX #17a: reject client_cookie == 0 on lossless policy cleanly without aborting
        CrimsonDoClose(p, cid, false, -1);
        return;
      }
      // BUG #17a: ProtocolV2.cc:1514-1518 logs mismatch and ignores it -> aborts in execute_ready()!
    }

    // Bug #17b: stateless_server register_lossy_clients == false
    if (cfg.fixInteropLossyCookie &&
        PolServer(c.policy) && PolLossy(c.policy) && !PolRegisterLossyClients(c.policy)) {
      // FIX #17b: honor register_lossy_clients == false (do NOT collide with concurrent lossy clients!)
      CrimsonExecuteEstablishing(p, cid, -1);
      return;
    }

    // BUG #17b: ProtocolV2.cc:1523 unconditionally looks up & collides concurrent lossy clients!
    exCid = CrimsonLookupConn(p, c.peerAddr);
    if (exCid >= 0 && exCid != cid) {
      CrimsonHandleExistingConnection(p, cid, exCid);
      return;
    }
    CrimsonExecuteEstablishing(p, cid, -1);
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:handle_existing_connection
  fun CrimsonHandleExistingConnection(p: int, cid: int, exCid: int) {
    var c: tCrimsonConn;
    var ex: tCrimsonConn;
    var f: tWireFrame;

    c = crConns[cid];
    ex = crConns[exCid];

    if (ex.protoState == CRS_CLOSING) {
      CrimsonExecuteEstablishing(p, cid, -1);
      return;
    }
    if (ex.protoState == CRS_REPLACING) {
      f = EmptyFrame(c.faSockId, FT_WAIT, p);
      WireSend(c.faSockId, f);
      return;
    }
    if (PolLossy(ex.policy)) {
      // Bug #17b: on stateless_server (!register_lossy_clients), tearing down a healthy concurrent
      // lossy client causes silent session drop / message loss!
      if (PolServer(ex.policy) && !PolRegisterLossyClients(ex.policy) && !cfg.fixInteropLossyCookie) {
        announce eMsgrSpecMsgLossOrDup,
          "Interop lossy cookie/stateless hazard: Crimson stateless_server ignored register_lossy_clients=false and tore down concurrent lossy client";
        return;
      }
      CrimsonExecuteEstablishing(p, cid, exCid);
      return;
    }
    if (ex.serverCookie != 0 && ex.clientCookie != 0 && ex.clientCookie != c.clientCookie) {
      // Peer reseted: reuse_connection with do_reset = policy.resetcheck!
      CrimsonTriggerReplacing(
        p, exCid, false, PolResetCheck(c.policy),
        c.faSockId, c.faSockSid, c.clientCookie, c.peerId, c.features,
        c.peerGlobalSeq, 0, 0
      );
      c.hasSocket = false;
      c.isSocketValid = false;
      c.faSockId = -1;
      c.protoState = CRS_CLOSING;
      crConns[cid] = c;
      return;
    }
    if (ex.clientCookie == c.clientCookie || ex.protoState == CRS_READY || ex.protoState == CRS_STANDBY) {
      CrimsonTriggerReplacing(
        p, exCid, false, false,
        c.faSockId, c.faSockSid, c.clientCookie, c.peerId, c.features,
        c.peerGlobalSeq, 0, 0
      );
      c.hasSocket = false;
      c.isSocketValid = false;
      c.faSockId = -1;
      c.protoState = CRS_CLOSING;
      crConns[cid] = c;
      return;
    }
    // Connection race tie-break
    if (ex.peerAddr < PeerSubsetAddr(p) || PolServer(ex.policy)) {
      CrimsonTriggerReplacing(
        p, exCid, false, false,
        c.faSockId, c.faSockSid, c.clientCookie, c.peerId, c.features,
        c.peerGlobalSeq, 0, 0
      );
      c.hasSocket = false;
      c.isSocketValid = false;
      c.faSockId = -1;
      c.protoState = CRS_CLOSING;
      crConns[cid] = c;
    } else {
      f = EmptyFrame(c.faSockId, FT_WAIT, p);
      WireSend(c.faSockId, f);
    }
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:server_reconnect
  fun CrimsonServerReconnect(p: int, cid: int, f: tWireFrame) {
    var c: tCrimsonConn;
    var exCid: int;
    var ex: tCrimsonConn;
    var resp: tWireFrame;

    c = crConns[cid];
    c.peerAddr = f.addrKey;
    c.peerGlobalSeq = f.globalSeq;
    crConns[cid] = c;

    exCid = CrimsonLookupConn(p, c.peerAddr);
    if (exCid < 0) {
      resp = EmptyFrame(c.faSockId, FT_SESSION_RESET, p);
      resp.fullReset = true;
      WireSend(c.faSockId, resp);
      return;
    }
    ex = crConns[exCid];
    if (ex.protoState == CRS_REPLACING) {
      resp = EmptyFrame(c.faSockId, FT_SESSION_RETRY_GLOBAL, p);
      resp.globalSeq = ex.peerGlobalSeq;
      WireSend(c.faSockId, resp);
      return;
    }
    if (ex.clientCookie != f.clientCookie) {
      resp = EmptyFrame(c.faSockId, FT_SESSION_RESET, p);
      resp.fullReset = PolResetCheck(c.policy);
      WireSend(c.faSockId, resp);
      return;
    } else if (ex.serverCookie == 0) {
      resp = EmptyFrame(c.faSockId, FT_SESSION_RESET, p);
      resp.fullReset = false;
      WireSend(c.faSockId, resp);
      return;
    }
    // Chaos Bug #20 (CM-CHAOS-2): Crimson ProtocolV2.cc:1659-1680 NEVER validates server_cookie!
    if (ex.serverCookie != f.serverCookie) {
      if (cfg.fixCrimsonServerCookie) {
        resp = EmptyFrame(c.faSockId, FT_SESSION_RESET, p);
        resp.fullReset = PolResetCheck(c.policy);
        WireSend(c.faSockId, resp);
        return;
      } else {
        announce eMsgrSpecMetaCorrupt,
          format("Crimson server_reconnect accepted mismatched server_cookie: existing={0}, reconnect={1}",
                 ex.serverCookie, f.serverCookie);
        return;
      }
    }
    if (ex.peerGlobalSeq > f.globalSeq) {
      resp = EmptyFrame(c.faSockId, FT_SESSION_RETRY_GLOBAL, p);
      resp.globalSeq = ex.peerGlobalSeq;
      WireSend(c.faSockId, resp);
      return;
    }
    if (ex.connectSeq > f.connectSeq) {
      resp = EmptyFrame(c.faSockId, FT_SESSION_RETRY, p);
      resp.connectSeq = ex.connectSeq;
      WireSend(c.faSockId, resp);
      return;
    }
    if (ex.connectSeq == f.connectSeq) {
      // ProtocolV2.cc:1696-1715: peer_wins() is (peer_addr < my_addr || policy.server)
      if (!(ex.peerAddr < PeerSubsetAddr(p) || PolServer(ex.policy))) {
        if (cfg.fixSharedStaleCsWait && ex.protoState == CRS_STANDBY) {
          // FIX #18b: existing is idle in STANDBY, accept reconnect!
        } else {
          // BUG #18: sends WAIT while existing is idle in STANDBY!
          resp = EmptyFrame(c.faSockId, FT_WAIT, p);
          WireSend(c.faSockId, resp);
          return;
        }
      }
    }

    CrimsonTriggerReplacing(
      p, exCid, true, false,
      c.faSockId, c.faSockSid, c.clientCookie, c.peerId, c.features,
      c.peerGlobalSeq, f.connectSeq, f.msgSeq
    );
    c.hasSocket = false;
    c.isSocketValid = false;
    c.faSockId = -1;
    c.protoState = CRS_CLOSING;
    crConns[cid] = c;
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:execute_establishing
  fun CrimsonExecuteEstablishing(p: int, cid: int, exCid: int) {
    var c: tCrimsonConn;
    var t: tAsyncTask;
    var ccSeq: int;
    var isReplace: bool;

    c = crConns[cid];
    c.protoState = CRS_ESTABLISHING;
    isReplace = (exCid >= 0);
    if (exCid >= 0) {
      c.replacingOldCid = exCid;
      crConns[cid] = c;
      // ProtocolV2.cc:1879-1881: close existing asynchronously (queues close_io -> ms_handle_reset)
      CrimsonDoClose(p, exCid, true, cid);
      // Register new conn immediately after unregistering old
      CrimsonRegisterConn(p, cid);
    } else {
      crConns[cid] = c;
      if (!(cfg.fixInteropLossyCookie && PolServer(c.policy) && PolLossy(c.policy) && !PolRegisterLossyClients(c.policy))) {
        CrimsonRegisterConn(p, cid);
      }
    }

    c = crConns[cid];
    if (cfg.fixCrimsonCloseDispatch && exCid >= 0) {
      // FIX #16b: wait for existing->close_io() to dispatch ms_handle_reset(old) before dispatch_accept(new)!
      t = EmptyTask(TK_CR_LOSSY_ACCEPT_AFTER_RESET, p, cid, 0);
      t.arg4 = exCid;
      t.flag1 = isReplace;
      waitingQ += (sizeof(waitingQ), t);
      KickScheduler();
      return;
    }

    // Dispatch accept -> IOHandler::to_new_sid
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
    ccSeq = c.crosscoreOutSeq;
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1; // 2 hops
    c.prSwitchIoShard = true;
    crConns[cid] = c;

    t = EmptyTask(TK_CR_TO_NEW_SID_HOP1, p, cid, c.currentSid);
    t.arg1 = c.faSockSid; // new_io_shard
    t.arg2 = ccSeq;
    t.arg3 = 1; // callerMode: 1 = execute_establishing
    t.arg4 = c.sessionGen;
    t.flag1 = isReplace;
    t.flag2 = true; // hasIsReplace = true (dispatch_accept)
    EnqueueWorker(c.currentSid, t);
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:send_server_ident
  fun CrimsonSendServerIdent(p: int, cid: int) {
    var c: tCrimsonConn;
    var f: tWireFrame;
    var ccSeq: int;
    var t: tAsyncTask;

    c = crConns[cid];
    if (c.protoState != CRS_ESTABLISHING && c.protoState != CRS_REPLACING) {
      return;
    }
    c.globalSeq = NextGlobalSeq(p, 0);
    if (cfg.fixSharedStaleCsWait) {
      // FIX #18a: reset connect_seq = 0 on fresh SERVER_IDENT!
      c.connectSeq = 0;
    }
    if (!PolLossy(c.policy)) {
      c.serverCookie = GenCookie();
    }
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
    ccSeq = c.crosscoreOutSeq;
    c.protoInSeq = 0;
    crConns[cid] = c;

    t = EmptyTask(TK_CR_RESET_PEER_STATE_IO, p, cid, c.currentSid);
    t.arg2 = ccSeq;
    EnqueueWorker(c.currentSid, t);

    f = EmptyFrame(c.faSockId, FT_SERVER_IDENT, p);
    f.addrKey = PeerSubsetAddr(p);
    f.globalSeq = c.globalSeq;
    f.serverCookie = c.serverCookie;
    f.lossyFlag = PolLossy(c.policy);
    f.features = c.features;

    if (WireSend(c.faSockId, f)) {
      CrimsonExecuteReady(p, cid);
    } else {
      // Write faulted during send_server_ident() BEFORE execute_ready() (Bug #11)!
      CrimsonFault(p, cid, c.protoState);
    }
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:trigger_replacing
  fun CrimsonTriggerReplacing(
    p: int, exCid: int, reconnect: bool, doReset: bool,
    newSockId: int, newSockSid: int, newCc: int, newPeerId: int,
    newFeatures: int, newPgs: int, newCs: int, newMsgSeq: int
  ) {
    var ex: tCrimsonConn;
    var ccSeq1: int;
    var ccSeq2: int;
    var ccSeq3: int;
    var t: tAsyncTask;

    ex = crConns[exCid];
    if (ex.protoState == CRS_CLOSING) {
      // Already closing: close incoming mover.socket cleanly on its shard
      t = EmptyTask(TK_CR_CLOSE_SOCK, p, exCid, newSockSid);
      t.arg1 = newSockId;
      EnqueueSmpPending(t);
      return;
    }

    if (ex.isSocketValid) {
      CrimsonFrameShutdownSock(p, exCid, true);
      ex = crConns[exCid];
      ex.isSocketValid = false;
    }
    ex.protoState = CRS_REPLACING;
    ex.sessionGen = ex.sessionGen + 1; // invalidate any in-flight notify_out_fault from prior open epoch
    if (!reconnect) {
      ex.expectedNewFeatures = newFeatures;
    }

    // Schedule phase 2: set_io_state(IO_DELAY) + dispatch_accept + continue
    ex.crosscoreOutSeq = ex.crosscoreOutSeq + 1;
    ccSeq1 = ex.crosscoreOutSeq;
    crConns[exCid] = ex;

    t = EmptyTask(TK_CR_SET_IO_STATE, p, exCid, ex.currentSid);
    t.arg1 = 2; // IO_DELAY
    t.arg2 = ccSeq1;
    t.arg3 = ex.sessionGen;
    EnqueueWorker(ex.currentSid, t);

    if (cfg.fixCrimsonReplaceOrder) {
      // FIX #15: update features/peerId and run reset_session(true) BEFORE dispatch_accept()!
      ex = crConns[exCid];
      if (!reconnect) {
        ex.features = newFeatures;
        ex.peerId = newPeerId;
        ex.clientCookie = newCc;
      }
      crConns[exCid] = ex;
      if (doReset) {
        CrimsonResetSessionProto(p, exCid, true, true);
      }
    }

    // Queue dispatch_accept (to_new_sid) to switch to newSockSid (may wait on prSwitchIoShard!)
    ex = crConns[exCid];
    ex.crosscoreOutSeq = ex.crosscoreOutSeq + 1;
    ccSeq2 = ex.crosscoreOutSeq;
    ex.crosscoreOutSeq = ex.crosscoreOutSeq + 1; // 2 hops
    crConns[exCid] = ex;

    // Store replacing continuation payload in waitingQ/task
    t = EmptyTask(TK_CR_REPLACING_CONTINUE, p, exCid, 0);
    t.arg1 = newSockId;
    t.arg2 = newSockSid;
    t.arg3 = newFeatures;
    t.arg4 = newCc;
    t.flag1 = reconnect;
    t.flag2 = doReset;
    // Also remember peerGlobalSeq / connectSeq / msgSeq on connection for continuation
    ex = crConns[exCid];
    ex.peerGlobalSeq = newPgs;
    if (reconnect) {
      ex.connectSeq = newCs;
    }
    crConns[exCid] = ex;

    // Dispatch to_new_sid hop 1 (will await prSwitchIoShard if another switch is in progress!)
    ccSeq3 = ccSeq2;
    StartCrimsonToNewSid(p, exCid, newSockSid, ccSeq3, true, false, 2, t);
  }

  fun StartCrimsonToNewSid(
    p: int, cid: int, newSid: int, ccSeq: int,
    hasIsReplace: bool, isReplace: bool, callerMode: int, cont: tAsyncTask
  ) {
    var c: tCrimsonConn;
    var t: tAsyncTask;

    c = crConns[cid];
    if (c.prSwitchIoShard) {
      // Wait for previous to_new_sid to finish (models wait_switch_io_shard()!)
      t = EmptyTask(TK_CR_TO_NEW_SID_HOP1, p, cid, c.currentSid);
      t.arg1 = newSid;
      t.arg2 = ccSeq;
      t.arg3 = callerMode;
      t.arg4 = c.sessionGen;
      t.flag1 = isReplace;
      t.flag2 = hasIsReplace;
      waitingQ += (sizeof(waitingQ), t);
      if (callerMode == 2) {
        waitingQ += (sizeof(waitingQ), cont);
      }
      KickScheduler();
      return;
    }

    c.prSwitchIoShard = true;
    crConns[cid] = c;

    if (callerMode == 2) {
      // Park replacing continuation until TK_CR_TO_NEW_SID_DONE arrives on smpCompletedQ
      waitingQ += (sizeof(waitingQ), cont);
    }

    t = EmptyTask(TK_CR_TO_NEW_SID_HOP1, p, cid, c.currentSid);
    t.arg1 = newSid;
    t.arg2 = ccSeq;
    t.arg3 = callerMode;
    t.arg4 = c.sessionGen;
    t.flag1 = isReplace;
    t.flag2 = hasIsReplace;
    EnqueueWorker(c.currentSid, t);
  }

  fun CrimsonFinishReplacing(t: tAsyncTask) {
    var p: int;
    var cid: int;
    var c: tCrimsonConn;
    var newSockId: int;
    var newSockSid: int;
    var reconnect: bool;
    var doReset: bool;
    var f: tWireFrame;
    var ccSeq: int;
    var t2: tAsyncTask;

    p = t.peer;
    cid = t.cid;
    newSockId = t.arg1;
    newSockSid = t.arg2;
    reconnect = t.flag1;
    doReset = t.flag2;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];

    // BUG #15: ProtocolV2.cc:2106 calls reset_session(true) AFTER dispatch_accept()!
    if (!cfg.fixCrimsonReplaceOrder && c.protoState == CRS_REPLACING && doReset) {
      CrimsonResetSessionProto(p, cid, true, true);
      c = crConns[cid];
    }

    // Bug #12b: ProtocolV2.cc:2111-2119 if state became CLOSING mid-replace!
    if (c.protoState != CRS_REPLACING) {
      if (cfg.fixCrimsonSockShutdown) {
        // FIX #12b: route mover.socket->close() via smp::submit_to(mover.socket->get_shard_id())!
        t2 = EmptyTask(TK_CR_CLOSE_SOCK, p, cid, newSockSid);
        t2.arg1 = newSockId;
        EnqueueSmpPending(t2);
      } else {
        // BUG #12b: calls mover.socket->close() directly on msgr_sid = 0!
        CrimsonSocketClose(newSockId, 0);
      }
      return;
    }

    // Replace FrameAssemblerV2 socket (ProtocolV2.cc:2123-2131)
    CrimsonFrameReplaceShutdownSock(p, cid, newSockId, newSockSid);
    c = crConns[cid];

    if (reconnect) {
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      crConns[cid] = c;

      t2 = EmptyTask(TK_CR_REQUEUE_SENT_IO, p, cid, c.currentSid);
      t2.arg2 = ccSeq;
      t2.arg3 = 0;
      EnqueueSmpPending(t2);

      f = EmptyFrame(c.faSockId, FT_SESSION_RECONNECT_OK, p);
      f.msgSeq = c.protoInSeq;
      f.serverCookie = c.serverCookie;
      if (WireSend(c.faSockId, f)) {
        CrimsonExecuteReady(p, cid);
      } else {
        CrimsonFault(p, cid, CRS_REPLACING);
      }
    } else {
      c.clientCookie = t.arg4;
      c.features = t.arg3;
      crConns[cid] = c;
      CrimsonSendServerIdent(p, cid);
    }
  }

  fun CrimsonResetSessionProto(p: int, cid: int, full: bool, fromReplacing: bool) {
    var c: tCrimsonConn;
    var ccSeq: int;
    var t: tAsyncTask;

    c = crConns[cid];
    c.serverCookie = 0;
    c.connectSeq = 0;
    c.protoInSeq = 0;
    if (full) {
      c.clientCookie = GenCookie();
      c.peerGlobalSeq = 0;
      c.protoOutPending = 0;
      c.protoOutSent = 0;
    }
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
    ccSeq = c.crosscoreOutSeq;
    crConns[cid] = c;

    t = EmptyTask(TK_CR_RESET_SESSION_IO, p, cid, c.currentSid);
    t.arg2 = ccSeq;
    if (fromReplacing) {
      t.arg3 = c.sessionGen;
    } else {
      t.arg3 = -1;
    }
    t.flag1 = full;
    EnqueueSmpPending(t);
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:execute_ready
  fun CrimsonExecuteReady(p: int, cid: int) {
    var c: tCrimsonConn;
    var ccSeq: int;
    var t: tAsyncTask;

    c = crConns[cid];
    if (c.protoState == CRS_CLOSING) {
      return;
    }
    // ProtocolV2.cc:2211: assert(conn.policy.lossy || (client_cookie != 0 && server_cookie != 0))!
    if (!PolLossy(c.policy) && (c.clientCookie == 0 || c.serverCookie == 0)) {
      announce eMsgrSpecAbort,
        "Interop lossy cookie/stateless hazard: Crimson lossless execute_ready asserted on Classic lossy client_cookie == 0";
      return;
    }

    c.protoState = CRS_READY;
    c.isSocketValid = false;
    c.sessionGen = c.sessionGen + 1; // monotonic open epoch for fix #14
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
    ccSeq = c.crosscoreOutSeq;
    crConns[cid] = c;

    t = EmptyTask(TK_CR_SET_IO_STATE, p, cid, c.currentSid);
    t.arg1 = 1; // IO_OPEN
    t.arg2 = ccSeq;
    t.arg3 = c.sessionGen;
    t.arg4 = c.faSockId;
    EnqueueWorker(c.currentSid, t);

    // Causal back-to-back shard migration (Bug #10): once Replace #1 completes to_new_sid
    // and enters READY, peer immediately triggers Replace #2 arriving on shard 2!
    if (triggerSecondReplaceShard2 && p == secondReplaceTo) {
      triggerSecondReplaceShard2 = false;
      TriggerShard2Replace(secondReplaceFrom, secondReplaceTo);
    }
  }

  fun TriggerShard2Replace(fromPeer: int, toPeer: int) {
    var sockA: int;
    var sockB: int;
    var f: tWireFrame;
    var cc: int;
    cc = GenCookie();
    sockA = CreateSockPair(fromPeer, -1, 0, toPeer, 2, false, false, false, ERR_NONE);
    sockB = socks[sockA].remoteSockId;
    ResetInitiatorForRestart(fromPeer, toPeer, sockA, cc);
    AcceptIncomingSock(toPeer, sockB, fromPeer, 2, 1, 1);
    f = EmptyFrame(sockA, FT_CLIENT_IDENT, fromPeer);
    f.addrKey = PeerSubsetAddr(fromPeer);
    f.globalSeq = NextGlobalSeq(fromPeer, 0);
    f.clientCookie = cc;
    WireSend(sockA, f);
  }

  fun ResetInitiatorForRestart(fromPeer: int, toPeer: int, newSockA: int, newCc: int) {
    var cid: int;
    var newCid: int;
    var cl: tClassicConn;
    var cr: tCrimsonConn;
    var s: tWireSock;
    var k: int;
    if (peerImpl[fromPeer] == IMPL_CLASSIC) {
      cid = FindClassicConnTo(fromPeer, toPeer);
      if (cid >= 0) {
        cl = clConns[cid];
        if (cl.sockId in socks) {
          s = socks[cl.sockId];
          s.open = false;
          socks[cl.sockId] = s;
        }
        ClassicUnregisterConn(fromPeer, cid);
        clConns -= (cid);
        nextCid = nextCid + 1;
        newCid = nextCid;
        cl.cid = newCid;
        cl.clientCookie = newCc;
        cl.serverCookie = 0;
        cl.connectSeq = 0;
        cl.inSeq = 0;
        cl.outSeq = 0;
        cl.ackLeft = 0;
        cl.reconnecting = false;
        cl.replacing = false;
        cl.canWrite = false;
        cl.writeInProgress = false;
        cl.keepalive = false;
        cl.shuttingDown = false;
        cl.shutdownDone = false;
        cl.unregistered = false;
        cl.outQueue = default(seq[tMsgItem]);
        cl.sentQueue = default(seq[tMsgItem]);
        cl.outgoingBlLen = 0;
        cl.outgoingBlBusyWriter = false;
        cl.txDescsCount = 0;
        cl.txAsmInProgress = false;
        cl.pendingReadActive = false;
        cl.throttleHeld = 0;
        cl.rxBufferedMsgs = default(seq[tWireFrame]);
        cl.acceptWindowActive = false;
        cl.reconnectAttempts = 0;
        cl.sockId = newSockA;
        cl.protoState = CS_SESSION_CONNECTING;
        cl.connState = ACS_CONNECTING;
        clConns[newCid] = cl;
        if (!cl.isAnon && cl.mapKey >= 0) {
          k = MapKey(fromPeer, cl.mapKey);
          clConnMap[k] = newCid;
        }
        s = socks[newSockA];
        s.connId = newCid;
        socks[newSockA] = s;
      }
    } else {
      cid = FindCrimsonConnTo(fromPeer, toPeer);
      if (cid >= 0) {
        cr = crConns[cid];
        if (cr.faSockId in socks) {
          s = socks[cr.faSockId];
          s.open = false;
          socks[cr.faSockId] = s;
        }
        if (cr.ioFaSockId in socks) {
          s = socks[cr.ioFaSockId];
          s.open = false;
          socks[cr.ioFaSockId] = s;
        }
        CrimsonUnregisterConn(fromPeer, cid);
        crConns -= (cid);
        nextCid = nextCid + 1;
        newCid = nextCid;
        cr.cid = newCid;
        cr.clientCookie = newCc;
        cr.serverCookie = 0;
        cr.connectSeq = 0;
        cr.protoInSeq = 0;
        cr.inSeq = 0;
        cr.outSeq = 0;
        cr.outPending = default(seq[tMsgItem]);
        cr.outSent = default(seq[tMsgItem]);
        cr.ioState = IO_DELAY;
        cr.ioFaSockId = -1;
        cr.protocolIsConnected = false;
        cr.prSwitchIoShard = false;
        cr.maybePrvShardStates = false;
        cr.prvSid = -1;
        cr.maybeDroppedSid = -1;
        cr.inDispatching = false;
        cr.outDispatching = false;
        cr.crosscoreOutSeq = 0;
        cr.protoCcInSeq = 1;
        cr.sessionGen = 1;
        cr.openEpoch = 0;
        cr.acceptDispatched = false;
        cr.remoteResetDispatched = false;
        cr.acceptSessionGen = 0;
        cr.remoteResetSessionGen = 0;
        cr.awaitingAcceptPayload = 0;
        cr.sendOnAcceptPayload = 0;
        cr.replacingOldCid = -1;
        cr.reconnectAttempts = 0;
        cr.protoState = CRS_CONNECTING;
        cr.faSockId = newSockA;
        cr.faSockSid = socks[newSockA].shardOrWorker;
        cr.currentSid = socks[newSockA].shardOrWorker;
        cr.hasSocket = true;
        cr.isSocketValid = true;
        crConns[newCid] = cr;
        CrimsonRegisterConn(fromPeer, newCid);
        s = socks[newSockA];
        s.connId = newCid;
        socks[newSockA] = s;
      }
    }
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:notify_out_fault
  fun CrimsonNotifyOutFault(p: int, cid: int, snapInSeq: int, faultEpoch: int) {
    var c: tCrimsonConn;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];

    if (cfg.fixCrimsonStaleFault) {
      // FIX #14: check monotonic sessionGen/openEpoch BEFORE touching io_states or calling fault()!
      if (faultEpoch != c.sessionGen) {
        return;
      }
    } else {
      // BUG #14: ProtocolV2.cc:2202 unconditionally overwrites io_states BEFORE checking state/epoch!
      if (faultEpoch != c.sessionGen) {
        if (c.protoState == CRS_READY) {
          announce eMsgrSpecMetaCorrupt,
            format("stale notify_out_fault (epoch={0} != gen={1}) tore down brand-new healthy READY session",
                   faultEpoch, c.sessionGen);
          return;
        }
        if (c.protoState == CRS_WAIT) {
          announce eMsgrSpecMetaCorrupt,
            "stale notify_out_fault tripped state assert in state_t::WAIT";
          return;
        }
        if (snapInSeq != c.protoInSeq) {
          c.protoInSeq = snapInSeq;
          crConns[cid] = c;
          announce eMsgrSpecMetaCorrupt,
            format("stale notify_out_fault overwrote io_states.in_seq to stale {0} after reset_session",
                   snapInSeq);
          return;
        }
      }
      c.protoInSeq = snapInSeq;
      crConns[cid] = c;
    }

    CrimsonFault(p, cid, CRS_READY);
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:fault
  fun CrimsonFault(p: int, cid: int, expectedState: tCrimsonState) {
    var c: tCrimsonConn;
    var ccSeq: int;
    var t: tAsyncTask;
    var sockA: int;
    var sockB: int;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];
    if (c.protoState != expectedState) {
      // ProtocolV2.cc:298-308 debug assert when expectedState == READY and state == WAIT!
      if (expectedState == CRS_READY && c.protoState == CRS_WAIT) {
        announce eMsgrSpecMetaCorrupt,
          "stale notify_out_fault tripped state assert in state_t::WAIT";
      }
      return;
    }

    if (c.protoState == CRS_ACCEPTING || c.protoState == CRS_SERVER_WAIT) {
      CrimsonDoClose(p, cid, false, -1);
      return;
    }
    if (c.protoState != CRS_CONNECTING && PolLossy(c.policy)) {
      CrimsonDoClose(p, cid, true, -1);
      return;
    }

    if (c.hasSocket && c.isSocketValid) {
      CrimsonFrameShutdownSock(p, cid, true);
      c = crConns[cid];
      c.isSocketValid = false;
    }

    if (PolServer(c.policy) || (PolStandby(c.policy) && sizeof(c.outPending) == 0 && sizeof(c.outSent) == 0)) {
      c.protoState = CRS_STANDBY;
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      crConns[cid] = c;
      t = EmptyTask(TK_CR_SET_IO_STATE, p, cid, c.currentSid);
      t.arg1 = 2; // IO_DELAY
      t.arg2 = ccSeq;
      t.arg3 = c.sessionGen;
      EnqueueSmpPending(t);
      return;
    }

    if (c.protoState == CRS_CONNECTING || c.protoState == CRS_REPLACING) {
      c.protoState = CRS_WAIT;
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      crConns[cid] = c;
      t = EmptyTask(TK_CR_SET_IO_STATE, p, cid, c.currentSid);
      t.arg1 = 2; // IO_DELAY
      t.arg2 = ccSeq;
      t.arg3 = c.sessionGen;
      EnqueueSmpPending(t);
      return;
    }

    if (c.reconnectAttempts >= 4) {
      c.protoState = CRS_STANDBY;
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      crConns[cid] = c;
      t = EmptyTask(TK_CR_SET_IO_STATE, p, cid, c.currentSid);
      t.arg1 = 2; // IO_DELAY
      t.arg2 = ccSeq;
      t.arg3 = c.sessionGen;
      EnqueueSmpPending(t);
      return;
    }
    // Transition to CONNECTING (ProtocolV2.cc:363-371)
    c.reconnectAttempts = c.reconnectAttempts + 1;
    c.protoState = CRS_CONNECTING;
    if (c.serverCookie != 0) {
      c.connectSeq = c.connectSeq + 1;
    }
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
    ccSeq = c.crosscoreOutSeq;
    crConns[cid] = c;

    t = EmptyTask(TK_CR_SET_IO_STATE, p, cid, c.currentSid);
    t.arg1 = 2; // IO_DELAY
    t.arg2 = ccSeq;
    t.arg3 = c.sessionGen;
    EnqueueSmpPending(t);

    // Open fresh outbound socket and initiate CLIENT_IDENT / SESSION_RECONNECT
    sockA = CreateSockPair(p, cid, c.currentSid, c.remotePeer, 0, false, false, false, ERR_NONE);
    sockB = socks[sockA].remoteSockId;
    CrimsonFrameReplaceShutdownSock(p, cid, sockA, c.currentSid);
    AcceptIncomingSock(c.remotePeer, sockB, p, 0, 1, 1);

    c = crConns[cid];
    if (c.serverCookie != 0) {
      CrimsonSendReconnect(p, cid);
    } else {
      CrimsonSendClientIdent(p, cid);
    }
  }

  // @ceph-anchor src/crimson/net/ProtocolV2.cc:do_close
  fun CrimsonDoClose(p: int, cid: int, isDispatchReset: bool, replacingCid: int) {
    var c: tCrimsonConn;
    var cc1: int;
    var cc2: int;
    var cc3: int;
    var t: tAsyncTask;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];
    if (c.protoState == CRS_CLOSING) {
      return;
    }

    CrimsonUnregisterConn(p, cid);
    c = crConns[cid];
    if (c.isSocketValid) {
      CrimsonFrameShutdownSock(p, cid, true);
      c = crConns[cid];
      c.isSocketValid = false;
    }

    c.protoState = CRS_CLOSING;
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
    cc1 = c.crosscoreOutSeq;
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
    cc2 = c.crosscoreOutSeq;
    c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
    cc3 = c.crosscoreOutSeq;
    crConns[cid] = c;

    // 1. set_io_state(IO_DROP)
    t = EmptyTask(TK_CR_SET_IO_STATE, p, cid, c.currentSid);
    t.arg1 = 3; // IO_DROP
    t.arg2 = cc1;
    t.arg3 = c.sessionGen;
    EnqueueSmpPending(t);

    // 2. wait_io_exit_dispatching()
    t = EmptyTask(TK_CR_WAIT_IO_EXIT_DISP, p, cid, c.currentSid);
    t.arg2 = cc2;
    EnqueueSmpPending(t);

    // 3. close_io(is_dispatch_reset, is_replace)
    t = EmptyTask(TK_CR_CLOSE_IO, p, cid, c.currentSid);
    t.arg2 = cc3;
    t.flag1 = isDispatchReset;
    t.flag2 = (replacingCid >= 0);
    EnqueueSmpPending(t);
  }

  // ==========================================================================
  // CRIMSON IOHANDLER (src/crimson/net/io_handler.cc)
  // ==========================================================================

  // @ceph-anchor src/crimson/net/io_handler.cc:do_set_io_state
  fun CrimsonIoDoSetState(p: int, cid: int, newIoState: tIoState, openEpoch: int, movedSockId: int) {
    var c: tCrimsonConn;
    var prvState: tIoState;
    var t: tAsyncTask;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];
    prvState = c.ioState;

    if (prvState == IO_DROP) {
      if (newIoState == IO_OPEN && movedSockId >= 0) {
        CrimsonSocketShutdown(movedSockId, c.currentSid, "IoDoSetState_DROP_OPEN");
      }
      return;
    }
    if (newIoState == IO_OPEN) {
      if (!c.protocolIsConnected) {
        announce eMsgrSpecAbort,
          "ceph_assert_always(protocol_is_connected == true) failed in do_set_io_state(open)";
        return;
      }
      c.ioFaSockId = movedSockId;
      c.openEpoch = openEpoch;
    } else if (prvState == IO_OPEN) {
      c.protocolIsConnected = false;
      if (c.ioFaSockId >= 0) {
        CrimsonSocketShutdown(c.ioFaSockId, c.currentSid, "IoDoSetState_FROM_OPEN");
        c.ioFaSockId = -1;
      }
    } else {
      // prvState == IO_DELAY -> IO_DELAY or IO_DROP!
      if (cfg.fixCrimsonProtoConn) {
        // FIX #11: reset protocol_is_connected = false when leaving delay on fault/drop!
        c.protocolIsConnected = false;
      }
      // BUG #11: io_handler.cc:389-398 leaves protocol_is_connected == true when fault happens
      // in delay after dispatch_accept()!
    }

    c.ioState = newIoState;
    crConns[cid] = c;

    if (newIoState == IO_OPEN && sizeof(c.outPending) > 0) {
      t = EmptyTask(TK_CR_DO_OUT_DISPATCH, p, cid, c.currentSid);
      EnqueueWorker(c.currentSid, t);
    }
  }

  // @ceph-anchor src/crimson/net/io_handler.cc:to_new_sid
  fun CrimsonIoToNewSidHop1(t: tAsyncTask) {
    var p: int;
    var cid: int;
    var c: tCrimsonConn;
    var newSid: int;
    var ccSeq: int;
    var hasIsReplace: bool;
    var isReplace: bool;
    var isDropped: bool;
    var prvSid: int;
    var t2: tAsyncTask;

    p = t.peer;
    cid = t.cid;
    newSid = t.arg1;
    ccSeq = t.arg2;
    isReplace = t.flag1;
    hasIsReplace = t.flag2;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];
    if (c.protoCcInSeq < ccSeq) {
      c.prSwitchIoShard = false;
      crConns[cid] = c;
      waitingQ += (sizeof(waitingQ), t);
      return;
    }
    c.protoCcInSeq = ccSeq + 1;

    if (c.ioState != IO_DROP) {
      if (!hasIsReplace) {
        // dispatch_connect(): io_handler.cc:733 ceph_assert_always(protocol_is_connected == false)!
        if (c.protocolIsConnected) {
          announce eMsgrSpecAbort,
            "ceph_assert_always(protocol_is_connected == false) failed in dispatch_connect/to_new_sid";
          return;
        }
      }
      c.protocolIsConnected = true;
      isDropped = false;
    } else {
      isDropped = true;
    }

    prvSid = c.currentSid;
    // io_handler.cc:750: ceph_assert_always(maybe_prv_shard_states == nullptr)!
    if (c.maybePrvShardStates) {
      announce eMsgrSpecAbort,
        "ceph_assert_always(maybe_prv_shard_states == nullptr) failed in to_new_sid/cleanup_prv_shard";
      return;
    }
    c.maybePrvShardStates = true;
    c.prvSid = prvSid;
    c.currentSid = newSid;
    crConns[cid] = c;

    // Submit hop-2 to newSid
    t2 = EmptyTask(TK_CR_TO_NEW_SID_HOP2, p, cid, newSid);
    t2.arg1 = prvSid;
    t2.arg2 = ccSeq + 1;
    t2.arg3 = t.arg3; // callerMode (1=establishing, 2=replacing, 3=connecting)
    t2.arg4 = t.arg4;
    t2.flag1 = isReplace;
    t2.flag2 = hasIsReplace;
    // Encode isDropped in err != ERR_NONE? Better: store in arg4? Keep clean: check ioState == IO_DROP
    EnqueueWorker(newSid, t2);
  }

  fun CrimsonIoToNewSidHop2(t: tAsyncTask) {
    var p: int;
    var cid: int;
    var c: tCrimsonConn;
    var prvSid: int;
    var ccSeq: int;
    var hasIsReplace: bool;
    var isReplace: bool;
    var callerMode: int;
    var tClean: tAsyncTask;
    var tDone: tAsyncTask;
    var item: tMsgItem;

    p = t.peer;
    cid = t.cid;
    prvSid = t.arg1;
    ccSeq = t.arg2;
    callerMode = t.arg3;
    isReplace = t.flag1;
    hasIsReplace = t.flag2;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];
    if (c.maybeDroppedSid >= 0) {
      announce eMsgrSpecAbort,
        "ceph_assert_always(!maybe_dropped_sid.has_value()) failed in to_new_sid";
      return;
    }
    c.protoCcInSeq = ccSeq + 1;

    if (c.ioState == IO_DROP) {
      if (cfg.fixCrimsonShardCleanup) {
        // FIX #10: even on drop, await cleanup_prv_shard(prvSid) before completing to_new_sid()
        // so maybe_prv_shard_states never remains non-null if another switch races close_io!
        crConns[cid] = c;
        tClean = EmptyTask(TK_CR_CLEANUP_PRV_SHARD, p, cid, prvSid);
        tClean.arg1 = prvSid;
        tClean.arg3 = callerMode;
        tClean.flag1 = true;
        EnqueueWorker(prvSid, tClean);
        return;
      }
      c.maybeDroppedSid = prvSid;
      crConns[cid] = c;
      // Return completion on SMP _completed queue
      tDone = EmptyTask(TK_CR_TO_NEW_SID_DONE, p, cid, 0);
      tDone.arg1 = c.currentSid;
      tDone.arg3 = callerMode;
      EnqueueSmpCompleted(tDone);
      return;
    }

    // Invoke user dispatcher callbacks (io_handler.cc:796-803)
    if (hasIsReplace) {
      c.acceptDispatched = true;
      c.acceptSessionGen = t.arg4;
      // Bug #16b check: lossy replace ms_handle_accept(new) must NOT fire before ms_handle_reset(old)!
      if (isReplace && c.replacingOldCid >= 0 && !(c.replacingOldCid in crLossyResetFired)) {
        announce eMsgrSpecOrderViolation,
          "Crimson close/dispatch hazard: lossy replace fired ms_handle_accept(new) before ms_handle_reset(old)";
        return;
      }
      // Bug #15 check: ms_handle_accept sees updated features and queues welcome payload!
      if (c.sendOnAcceptPayload > 0) {
        if (c.features != c.expectedNewFeatures) {
          announce eMsgrSpecOrderViolation,
            "trigger_replacing inverted remote_reset/accept order or exposed stale features in ms_handle_accept";
          return;
        }
        item = (payloadId = c.sendOnAcceptPayload, msgSeq = 0, refCount = 1, isRequeued = false);
        c.outPending += (sizeof(c.outPending), item);
        c.awaitingAcceptPayload = c.sendOnAcceptPayload;
        c.sendOnAcceptPayload = 0;
      }
    }
    crConns[cid] = c;

    if (cfg.fixCrimsonShardCleanup) {
      // FIX #10: await cleanup_prv_shard(prvSid) on prvSid BEFORE completing to_new_sid()!
      tClean = EmptyTask(TK_CR_CLEANUP_PRV_SHARD, p, cid, prvSid);
      tClean.arg1 = prvSid;
      tClean.arg3 = callerMode;
      tClean.flag1 = true; // signal completion after cleanup finishes!
      EnqueueWorker(prvSid, tClean);
    } else {
      // BUG #10: io_handler.cc:785-788 dispatches cleanup_prv_shard on prvSid in background and returns immediately!
      tClean = EmptyTask(TK_CR_CLEANUP_PRV_SHARD, p, cid, prvSid);
      tClean.arg1 = prvSid;
      tClean.flag1 = false;
      EnqueueWorker(prvSid, tClean);

      tDone = EmptyTask(TK_CR_TO_NEW_SID_DONE, p, cid, 0);
      tDone.arg1 = c.currentSid;
      tDone.arg3 = callerMode;
      EnqueueSmpCompleted(tDone);
    }
  }

  // @ceph-anchor src/crimson/net/io_handler.cc:cleanup_prv_shard
  fun CrimsonIoCleanupPrvShard(t: tAsyncTask) {
    var c: tCrimsonConn;
    var tNext: tAsyncTask;
    var tDone: tAsyncTask;

    if (!(t.cid in crConns)) {
      return;
    }
    c = crConns[t.cid];
    if (t.arg4 == 0) {
      // Step 1 on prvSid: prv_states.close() async gate close (io_handler.cc:674-682)
      if (!c.maybePrvShardStates) {
        announce eMsgrSpecAbort,
          "cleanup_prv_shard assert(maybe_prv_shard_states != nullptr) failed";
        return;
      }
      tNext = t;
      tNext.arg4 = 1;
      EnqueueWorker(t.arg1, tNext);
      return;
    }
    // Step 2: prv_states.close() finishes and checks maybe_prv_shard_states (io_handler.cc:684)
    if (!c.maybePrvShardStates || c.prvSid != t.arg1) {
      announce eMsgrSpecAbort,
        "ceph_assert_always(maybe_prv_shard_states == nullptr) failed in to_new_sid/cleanup_prv_shard";
      return;
    }
    c.maybePrvShardStates = false;
    c.prvSid = -1;
    crConns[t.cid] = c;

    if (t.flag1) {
      tDone = EmptyTask(TK_CR_TO_NEW_SID_DONE, t.peer, t.cid, 0);
      tDone.arg1 = c.currentSid;
      tDone.arg3 = t.arg3;
      EnqueueSmpCompleted(tDone);
    }
  }

  // @ceph-anchor src/crimson/net/io_handler.cc:reset_session
  fun CrimsonIoResetSession(t: tAsyncTask) {
    var c: tCrimsonConn;
    if (!(t.cid in crConns)) {
      return;
    }
    c = crConns[t.cid];
    if (c.protoCcInSeq < t.arg2) {
      waitingQ += (sizeof(waitingQ), t);
      return;
    }
    c.protoCcInSeq = t.arg2 + 1;
    c.inSeq = 0;

    if (t.flag1) { // full == true
      // Bug #15 check: if ms_handle_accept already ran FOR THIS SAME replacing sessionGen and queued
      // awaitingAcceptPayload, reset_out() silently wipes it AND ms_handle_remote_reset fires AFTER ms_handle_accept!
      if (c.acceptDispatched && c.acceptSessionGen == t.arg3 &&
          c.remoteResetSessionGen < t.arg3 && c.awaitingAcceptPayload > 0) {
        c.outPending = default(seq[tMsgItem]);
        c.outSent = default(seq[tMsgItem]);
        c.outSeq = 0;
        c.remoteResetDispatched = true;
        c.remoteResetSessionGen = t.arg3;
        crConns[t.cid] = c;
        announce eMsgrSpecOrderViolation,
          "trigger_replacing inverted remote_reset/accept order or dropped msg sent in ms_handle_accept";
        return;
      }
      c.outPending = default(seq[tMsgItem]);
      c.outSent = default(seq[tMsgItem]);
      c.outSeq = 0;
      c.awaitingAcceptPayload = 0;
      c.remoteResetDispatched = true;
      c.remoteResetSessionGen = t.arg3;
    } else if (cfg.fixCrimsonLosslessSeq) {
      // FIX #19 (CM-CHAOS-1): reset_session(false) under lossless_peer must requeue out_sent & reset out_seq = 0!
      c.outSeq = 0;
    }
    crConns[t.cid] = c;
  }

  // @ceph-anchor src/crimson/net/io_handler.cc:do_requeue_out_sent_up_to
  fun CrimsonIoRequeueOutSentUpTo(t: tAsyncTask, isResetPeer: bool) {
    var c: tCrimsonConn;
    var seqNum: int;
    var newPending: seq[tMsgItem];
    var i: int;
    var item: tMsgItem;

    if (!(t.cid in crConns)) {
      return;
    }
    c = crConns[t.cid];
    if (c.protoCcInSeq < t.arg2) {
      waitingQ += (sizeof(waitingQ), t);
      return;
    }
    c.protoCcInSeq = t.arg2 + 1;

    if (isResetPeer) {
      c.inSeq = 0;
      seqNum = 0;
    } else {
      seqNum = t.arg3;
    }

    if (t.flag1) {
      // Real io_handler.cc:563-583 do_requeue_out_sent() called by handle_server_ident():
      // skips reset if out_sent_msgs.empty(), and only subtracts out_sent_msgs.size()!
      if (sizeof(c.outSent) > 0) {
        c.outSeq = c.outSeq - sizeof(c.outSent);
        i = 0;
        while (i < sizeof(c.outSent)) {
          item = c.outSent[i];
          item.msgSeq = 0;
          newPending += (sizeof(newPending), item);
          i = i + 1;
        }
        i = 0;
        while (i < sizeof(c.outPending)) {
          newPending += (sizeof(newPending), c.outPending[i]);
          i = i + 1;
        }
        c.outPending = newPending;
        c.outSent = default(seq[tMsgItem]);
      }
      if (cfg.fixCrimsonLosslessSeq) {
        c.outSeq = 0;
      }
      crConns[t.cid] = c;
      return;
    }

    if (sizeof(c.outSent) == 0 && sizeof(c.outPending) == 0) {
      c.outSeq = seqNum;
      crConns[t.cid] = c;
      return;
    }

    while (sizeof(c.outSent) > 0 && c.outSent[0].msgSeq != 0 && c.outSent[0].msgSeq <= seqNum) {
      c.outSent -= (0);
    }
    if (sizeof(c.outSent) > 0) {
      c.outSeq = c.outSeq - sizeof(c.outSent);
      i = 0;
      while (i < sizeof(c.outSent)) {
        item = c.outSent[i];
        item.msgSeq = 0;
        newPending += (sizeof(newPending), item);
        i = i + 1;
      }
      i = 0;
      while (i < sizeof(c.outPending)) {
        newPending += (sizeof(newPending), c.outPending[i]);
        i = i + 1;
      }
      c.outPending = newPending;
      c.outSent = default(seq[tMsgItem]);
    } else if (cfg.fixCrimsonLosslessSeq) {
      // FIX #19 (CM-CHAOS-1): io_handler.cc:608 skips out_seq = seq when out_sent_msgs.empty() && !out_pending_msgs.empty()!
      c.outSeq = seqNum;
    }
    if (isResetPeer) {
      // Real io_handler.cc:540 calls discard_out_sent() -> out_seq = 0 in reset_peer_state()
      c.outSeq = 0;
    }
    crConns[t.cid] = c;
  }

  // @ceph-anchor src/crimson/net/io_handler.cc:wait_io_exit_dispatching
  fun CrimsonIoWaitExitDispatching(t: tAsyncTask) {
    var c: tCrimsonConn;
    if (!(t.cid in crConns)) {
      return;
    }
    c = crConns[t.cid];
    if (c.protoCcInSeq < t.arg2) {
      waitingQ += (sizeof(waitingQ), t);
      return;
    }
    if (cfg.fixCrimsonCloseDispatch) {
      // FIX #16a: do NOT advance proto_crosscore until in_dispatching && out_dispatching have exited!
      if (c.inDispatching || c.outDispatching) {
        waitingQ += (sizeof(waitingQ), t);
        return;
      }
      c.protoCcInSeq = t.arg2 + 1;
      crConns[t.cid] = c;
    } else {
      // BUG #16a: io_handler.cc:457-485 advances proto_crosscore immediately BEFORE awaiting
      // in_exit_dispatching, letting close_io() run and fire ms_handle_reset while ms_dispatch is active!
      c.protoCcInSeq = t.arg2 + 1;
      crConns[t.cid] = c;
    }
  }

  // @ceph-anchor src/crimson/net/io_handler.cc:close_io
  fun CrimsonIoCloseIo(t: tAsyncTask) {
    var c: tCrimsonConn;
    if (!(t.cid in crConns)) {
      return;
    }
    c = crConns[t.cid];
    if (c.protoCcInSeq < t.arg2) {
      waitingQ += (sizeof(waitingQ), t);
      return;
    }
    c.protoCcInSeq = t.arg2 + 1;

    if (t.flag1) { // is_dispatch_reset
      // Bug #16a check: ms_handle_reset MUST NOT fire while async ms_dispatch is still running!
      if (c.inDispatching) {
        announce eMsgrSpecOrderViolation,
          "Crimson close/dispatch hazard: close_io fired ms_handle_reset while async ms_dispatch still active";
        return;
      }
      c.resetDispatched = true;
      crLossyResetFired += (t.cid);
    }
    c.closedClean = true;
    // io_handler.cc:1341-1345: cleanup maybe_dropped_sid / maybe_prv_shard_states during close_io
    if (c.maybeDroppedSid >= 0) {
      c.maybePrvShardStates = false;
      c.prvSid = -1;
      c.maybeDroppedSid = -1;
    }
    crConns[t.cid] = c;
  }

  // @ceph-anchor src/crimson/net/io_handler.cc:do_out_dispatch
  fun CrimsonIoDoOutDispatch(t: tAsyncTask) {
    var p: int;
    var cid: int;
    var c: tCrimsonConn;
    var item: tMsgItem;
    var f: tWireFrame;
    var s: tWireSock;
    var err: tSockErr;
    var tFault: tAsyncTask;
    var tMore: tAsyncTask;

    p = t.peer;
    cid = t.cid;
    err = t.err;
    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];
    if (c.ioState != IO_OPEN) {
      return;
    }

    // Check socket error injection (ETIMEDOUT / EHOSTUNREACH / TxHandlerError / CONN_RESET)
    if (err == ERR_NONE && (c.ioFaSockId in socks)) {
      s = socks[c.ioFaSockId];
      if (s.injectOutErr != ERR_NONE) {
        err = s.injectOutErr;
        s.injectOutErr = ERR_NONE;
        socks[c.ioFaSockId] = s;
      }
    }

    if (err != ERR_NONE) {
      // Bug #16c: io_handler.cc:997-1005 only handles broken_pipe & connection_reset!
      // ETIMEDOUT, EHOSTUNREACH, and TxHandlerError trigger ceph_abort()!
      if (!cfg.fixCrimsonCloseDispatch &&
          (err == ERR_TIMEDOUT || err == ERR_HOSTUNREACH || err == ERR_TX_HANDLER)) {
        announce eMsgrSpecAbort,
          "Crimson close/dispatch hazard: do_out_dispatch ceph_abort on ETIMEDOUT/EHOSTUNREACH/TxHandlerError";
        return;
      }
      // Handle fault cleanly: set ioState = IO_DELAY and submit notify_out_fault onto SMP _pending!
      c.ioState = IO_DELAY;
      c.protocolIsConnected = false;
      if (c.ioFaSockId >= 0) {
        CrimsonSocketShutdown(c.ioFaSockId, c.currentSid, "IoDoOutDispatch");
        c.ioFaSockId = -1;
      }
      crConns[cid] = c;

      tFault = EmptyTask(TK_CR_NOTIFY_OUT_FAULT, p, cid, 0);
      tFault.arg1 = c.openEpoch;
      tFault.arg2 = c.inSeq;
      EnqueueSmpPending(tFault);
      return;
    }

    if (sizeof(c.outPending) == 0 || c.ioFaSockId < 0) {
      return;
    }
    item = c.outPending[0];
    c.outPending -= (0);
    c.outSeq = c.outSeq + 1;
    item.msgSeq = c.outSeq;
    if (!PolLossy(c.policy)) {
      c.outSent += (sizeof(c.outSent), item);
    }
    crConns[cid] = c;

    f = EmptyFrame(c.ioFaSockId, FT_MESSAGE, p);
    f.msgSeq = item.msgSeq;
    f.ackSeq = c.inSeq;
    f.payloadId = item.payloadId;
    if (!WireSend(c.ioFaSockId, f)) {
      c = crConns[cid];
      c.ioState = IO_DELAY;
      c.protocolIsConnected = false;
      crConns[cid] = c;
      tFault = EmptyTask(TK_CR_NOTIFY_OUT_FAULT, p, cid, 0);
      tFault.arg1 = c.openEpoch;
      tFault.arg2 = c.inSeq;
      EnqueueSmpPending(tFault);
      return;
    }

    c = crConns[cid];
    if (sizeof(c.outPending) > 0 && c.ioState == IO_OPEN) {
      tMore = EmptyTask(TK_CR_DO_OUT_DISPATCH, p, cid, c.currentSid);
      EnqueueWorker(c.currentSid, tMore);
    }
  }

  // @ceph-anchor src/crimson/net/SocketMessenger.h:mark_down
  // @ceph-anchor src/crimson/net/SocketMessenger.cc:mark_down_all_ports
  fun CrimsonMsgrMarkDown(p: int, targetAddr: int) {
    var cid: int;
    var c: tCrimsonConn;
    var snapSid: int;
    var t: tAsyncTask;

    cid = CrimsonLookupConn(p, targetAddr);
    if (cid < 0) {
      return;
    }
    c = crConns[cid];
    snapSid = c.currentSid;
    // Submit IOHandler::mark_down() to snapSid via SMP _pending (races to_new_sid()!)
    t = EmptyTask(TK_CR_IO_MARK_DOWN, p, cid, snapSid);
    t.arg1 = snapSid;
    EnqueueSmpPending(t);
  }

  // @ceph-anchor src/crimson/net/io_handler.cc:mark_down
  fun CrimsonIoMarkDown(t: tAsyncTask) {
    var c: tCrimsonConn;
    var callerSid: int;
    var tRetry: tAsyncTask;
    var tNotify: tAsyncTask;

    if (!(t.cid in crConns)) {
      return;
    }
    c = crConns[t.cid];
    callerSid = t.arg1;

    if (callerSid != c.currentSid) {
      if (cfg.fixCrimsonMarkDownRace) {
        // FIX #13: shard-recheck retry loop (like send_recheck_shard())!
        tRetry = EmptyTask(TK_CR_IO_MARK_DOWN, t.peer, t.cid, c.currentSid);
        tRetry.arg1 = c.currentSid;
        EnqueueSmpPending(tRetry);
        return;
      } else {
        // BUG #13: io_handler.cc:305 ceph_assert_always(seastar::this_shard_id() == get_shard_id())!
        announce eMsgrSpecAbort,
          format("ceph_assert_always(this_shard_id == get_shard_id) failed in IOHandler::mark_down ({0} != {1})",
                 callerSid, c.currentSid);
        return;
      }
    }

    c.needDispatchReset = false;
    if (c.ioState == IO_DROP) {
      crConns[t.cid] = c;
      return;
    }
    crConns[t.cid] = c;
    CrimsonIoDoSetState(t.peer, t.cid, IO_DROP, 0, -1);

    tNotify = EmptyTask(TK_CR_NOTIFY_MARK_DOWN, t.peer, t.cid, 0);
    EnqueueSmpPending(tNotify);
  }

  fun CrimsonSendMessage(p: int, cid: int, payloadId: int) {
    var c: tCrimsonConn;
    var item: tMsgItem;
    var t: tAsyncTask;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];
    item = (payloadId = payloadId, msgSeq = 0, refCount = 1, isRequeued = false);
    c.outPending += (sizeof(c.outPending), item);
    crConns[cid] = c;

    if (c.ioState == IO_OPEN) {
      t = EmptyTask(TK_CR_DO_OUT_DISPATCH, p, cid, c.currentSid);
      EnqueueWorker(c.currentSid, t);
    } else if (c.protoState == CRS_STANDBY && !PolServer(c.policy)) {
      // notify_out wakes STANDBY -> CONNECTING
      CrimsonFault(p, cid, CRS_STANDBY);
    }
  }

  fun CrimsonOnRecvFrame(p: int, cid: int, f: tWireFrame) {
    var c: tCrimsonConn;
    var resp: tWireFrame;
    var ccSeq: int;
    var t: tAsyncTask;
    var remCid: int;
    var remCl: tClassicConn;
    var remCr: tCrimsonConn;

    if (!(cid in crConns)) {
      return;
    }
    c = crConns[cid];
    if (c.protoState == CRS_CLOSING) {
      return;
    }
    if (f.sockId != c.faSockId) {
      return;
    }

    if (f.tag == FT_CLIENT_IDENT) {
      CrimsonServerConnect(p, cid, f);
    } else if (f.tag == FT_SERVER_IDENT) {
      if (c.protoState != CRS_CONNECTING) {
        return;
      }
      c.serverCookie = f.serverCookie;
      c.peerGlobalSeq = f.globalSeq;
      c.features = f.features;
      // ProtocolV2.cc:856-866: update policy.lossy from server flags
      if (f.lossyFlag && !PolLossy(c.policy)) {
        c.policy = POL_LOSSY_CLIENT;
        c.connectSeq = 0;
        c.serverCookie = 0;
      }
      // ProtocolV2.cc:799-810: requeue_out_sent(cc_seq) before dispatch_connect()!
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      crConns[cid] = c;
      t = EmptyTask(TK_CR_REQUEUE_SENT_IO, p, cid, c.currentSid);
      t.arg2 = ccSeq;
      t.arg3 = 0;
      t.flag1 = true; // from SERVER_IDENT (requeue_out_sent)
      EnqueueSmpPending(t);

      // dispatch_connect -> to_new_sid(..., hasIsReplace = false) -> execute_ready
      c = crConns[cid];
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      crConns[cid] = c;
      StartCrimsonToNewSid(
        p, cid, c.faSockSid, ccSeq, false, false, 3,
        EmptyTask(TK_CR_CONNECTING_FINISH, p, cid, 0)
      );
    } else if (f.tag == FT_SESSION_RECONNECT) {
      CrimsonServerReconnect(p, cid, f);
    } else if (f.tag == FT_SESSION_RECONNECT_OK) {
      if (c.protoState != CRS_CONNECTING) {
        return;
      }
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      crConns[cid] = c;
      t = EmptyTask(TK_CR_REQUEUE_SENT_IO, p, cid, c.currentSid);
      t.arg2 = ccSeq;
      t.arg3 = f.msgSeq;
      EnqueueSmpPending(t);

      c = crConns[cid];
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      crConns[cid] = c;
      StartCrimsonToNewSid(
        p, cid, c.faSockSid, ccSeq, false, false, 3,
        EmptyTask(TK_CR_CONNECTING_FINISH, p, cid, 0)
      );
    } else if (f.tag == FT_SESSION_RESET) {
      if (c.protoState != CRS_CONNECTING) {
        return;
      }
      CrimsonResetSessionProto(p, cid, f.fullReset, false);
      CrimsonSendClientIdent(p, cid);
    } else if (f.tag == FT_SESSION_RETRY) {
      if (c.protoState != CRS_CONNECTING) {
        return;
      }
      c.connectSeq = f.connectSeq + 1;
      crConns[cid] = c;
      CrimsonSendReconnect(p, cid);
    } else if (f.tag == FT_SESSION_RETRY_GLOBAL) {
      if (c.protoState != CRS_CONNECTING) {
        return;
      }
      c.globalSeq = NextGlobalSeq(p, f.globalSeq);
      crConns[cid] = c;
      CrimsonSendReconnect(p, cid);
    } else if (f.tag == FT_WAIT) {
      if (c.protoState != CRS_CONNECTING) {
        return;
      }
      c.protoState = CRS_WAIT;
      c.crosscoreOutSeq = c.crosscoreOutSeq + 1;
      ccSeq = c.crosscoreOutSeq;
      crConns[cid] = c;
      t = EmptyTask(TK_CR_SET_IO_STATE, p, cid, c.currentSid);
      t.arg1 = 2; // IO_DELAY (execute_wait calls trigger_state(WAIT, delay))
      t.arg2 = ccSeq;
      t.arg3 = c.sessionGen;
      EnqueueSmpPending(t);
      // Check Bug #18: peer sent WAIT while peer's existing conn is idle in STANDBY!
      if (peerImpl[c.remotePeer] == IMPL_CLASSIC) {
        remCid = FindClassicConnTo(c.remotePeer, p);
        if (remCid >= 0) {
          remCl = clConns[remCid];
          if (remCl.protoState == CS_STANDBY && c.connectSeq > 0 && remCl.connectSeq >= c.connectSeq) {
            announce eMsgrSpecLiveness,
              "stale connect_seq caused WAIT stall while existing peer is idle in STANDBY";
          }
        }
      } else {
        remCid = FindCrimsonConnTo(c.remotePeer, p);
        if (remCid >= 0) {
          remCr = crConns[remCid];
          if (remCr.protoState == CRS_STANDBY && c.connectSeq > 0 && remCr.connectSeq >= c.connectSeq) {
            announce eMsgrSpecLiveness,
              "stale connect_seq caused WAIT stall while existing peer is idle in STANDBY";
          }
        }
      }
    } else if (f.tag == FT_MESSAGE) {
      if (c.ioState != IO_OPEN) {
        return;
      }
      if (f.msgSeq > c.inSeq + 1) {
        announce eMsgrSpecSeqViolation,
          format("skipped incoming seq on Crimson peer {0}: expected {1}, got {2}",
                 p, c.inSeq + 1, f.msgSeq);
        return;
      }
      if (f.msgSeq <= c.inSeq) {
        return;
      }
      c.inSeq = f.msgSeq;
      c.protoInSeq = f.msgSeq;
      c.inDispatching = true;
      c.deliverCount = c.deliverCount + 1;
      // Ack outgoing sent msgs up to f.ackSeq
      while (sizeof(c.outSent) > 0 && c.outSent[0].msgSeq <= f.ackSeq) {
        c.outSent -= (0);
      }
      crConns[cid] = c;
      RecordDelivery(p, f.payloadId);

      // Async ms_dispatch finishes on IO shard (races close_io in Bug #16a!)
      t = EmptyTask(TK_CR_FINISH_ASYNC_DISPATCH, p, cid, c.currentSid);
      EnqueueWorker(c.currentSid, t);

      resp = EmptyFrame(c.faSockId, FT_ACK, p);
      resp.msgSeq = c.inSeq;
      WireSend(c.faSockId, resp);
    } else if (f.tag == FT_ACK) {
      while (sizeof(c.outSent) > 0 && c.outSent[0].msgSeq <= f.msgSeq) {
        c.outSent -= (0);
      }
      crConns[cid] = c;
    } else if (f.tag == FT_KEEPALIVE2) {
      resp = EmptyFrame(c.faSockId, FT_KEEPALIVE2_ACK, p);
      WireSend(c.faSockId, resp);
    }
  }

  // ==========================================================================
  // Unified Accept & Task Dispatcher
  // ==========================================================================

  fun AcceptIncomingSock(targetPeer: int, sockId: int, fromPeer: int, lane: int, authMeta: int, compMeta: int) {
    if (peerImpl[targetPeer] == IMPL_CLASSIC) {
      ClassicAcceptSocket(targetPeer, sockId, fromPeer, lane, authMeta, compMeta);
    } else {
      CrimsonAcceptSocket(targetPeer, sockId, fromPeer, lane);
    }
  }

  fun ExecuteTask(t: tAsyncTask, execLane: int) {
    var cl: tClassicConn;
    var cr: tCrimsonConn;
    var sockId: int;
    var i: int;
    var wt: tAsyncTask;
    var foundCont: bool;
    var tNew: tAsyncTask;

    if (t.kind == TK_CL_CONNECT_START) {
      if (!(t.cid in clConns)) {
        return;
      }
      cl = clConns[t.cid];
      if (cl.serverCookie != 0) {
        ClassicSendReconnect(t.peer, t.cid);
      } else {
        ClassicSendClientIdent(t.peer, t.cid);
      }
    } else if (t.kind == TK_CL_WRITE_EVENT) {
      ClassicWriteEvent(t.peer, t.cid, execLane);
    } else if (t.kind == TK_CL_WRITE_MSG_UNLOCKED) {
      ClassicWriteMessage(t.peer, t.cid, execLane, t.arg1, t.arg2, t.arg3);
    } else if (t.kind == TK_CL_WRITE_MSG_CHECK_LEN) {
      ClassicWriteMessageCheckLen(t.peer, t.cid, execLane, t.arg1, t.arg2);
    } else if (t.kind == TK_CL_RESET_RECV_STATE) {
      if (t.cid in clConns) {
        ClassicResetSecurity(t.peer, t.cid);
        ClassicResetCompression(t.peer, t.cid);
      }
    } else if (t.kind == TK_CL_DEACTIVATE_EXISTING) {
      ClassicDeactivateExisting(t);
    } else if (t.kind == TK_CL_TRANSFER_EXISTING) {
      ClassicTransferExisting(t);
    } else if (t.kind == TK_CL_FINISH_SERVER_IDENT) {
      ClassicFinishServerIdent(t.peer, t.cid, t.arg1);
    } else if (t.kind == TK_CL_SHUTDOWN_TIMER) {
      if (!(t.cid in clConns)) {
        return;
      }
      cl = clConns[t.cid];
      if (cl.center != execLane) {
        if (cfg.fixClassicCenterAffinity) {
          // FIX #3: re-dispatch shutdown timer onto new center
          tNew = t;
          tNew.targetLane = cl.center;
          EnqueueWorker(cl.center, tNew);
        } else {
          announce eMsgrSpecAbort,
            format("ceph_assert(center->in_thread()) failed: shutdown timer ran on stale Worker {0} (center={1})",
                   execLane, cl.center);
        }
      }
    } else if (t.kind == TK_CL_RESET_SESSION_WARP) {
      if (t.cid in clConns) {
        cl = clConns[t.cid];
        cl.outgoingBlLen = 0;
        clConns[t.cid] = cl;
      }
    } else if (t.kind == TK_CL_SEND_KEEPALIVE_APP) {
      ClassicSendKeepalive(t.peer, t.cid);
    } else if (t.kind == TK_CL_SHUTDOWN_APP) {
      ClassicShutdown(t.peer, t.cid);
    } else if (t.kind == TK_CL_RESET_SESSION_APP) {
      // Runs from alternate worker / app thread (lane != owner center)
      if (!(t.cid in clConns) || clConns[t.cid].replacing) {
        return;
      }
      ClassicResetSession(t.peer, t.cid, 1);
      if (t.cid in clConns) {
        cl = clConns[t.cid];
        if (cl.sockId >= 0) {
          WireFaultPair(cl.sockId, ERR_CONN_RESET, true);
        }
      }
    } else if (t.kind == TK_CR_TO_NEW_SID_HOP1) {
      CrimsonIoToNewSidHop1(t);
    } else if (t.kind == TK_CR_TO_NEW_SID_HOP2) {
      CrimsonIoToNewSidHop2(t);
    } else if (t.kind == TK_CR_CLEANUP_PRV_SHARD) {
      CrimsonIoCleanupPrvShard(t);
    } else if (t.kind == TK_CR_TO_NEW_SID_DONE) {
      if (!(t.cid in crConns)) {
        return;
      }
      cr = crConns[t.cid];
      cr.prSwitchIoShard = false;
      crConns[t.cid] = cr;
      if (t.arg3 == 1) {
        // execute_establishing finished dispatch_accept -> send_server_ident
        if (cr.protoState == CRS_ESTABLISHING) {
          CrimsonSendServerIdent(t.peer, t.cid);
        }
      } else if (t.arg3 == 2) {
        // trigger_replacing finished dispatch_accept -> pop parked TK_CR_REPLACING_CONTINUE!
        foundCont = false;
        i = 0;
        while (i < sizeof(waitingQ)) {
          wt = waitingQ[i];
          if (!foundCont && wt.kind == TK_CR_REPLACING_CONTINUE && wt.cid == t.cid && wt.arg2 == t.arg1) {
            waitingQ -= (i);
            foundCont = true;
            CrimsonFinishReplacing(wt);
          } else {
            i = i + 1;
          }
        }
      } else if (t.arg3 == 3) {
        // execute_connecting finished dispatch_connect -> execute_ready
        if (cr.protoState == CRS_CONNECTING) {
          CrimsonExecuteReady(t.peer, t.cid);
        }
      }
    } else if (t.kind == TK_CR_SET_IO_STATE) {
      if (!(t.cid in crConns)) {
        return;
      }
      cr = crConns[t.cid];
      if (cr.protoCcInSeq < t.arg2) {
        waitingQ += (sizeof(waitingQ), t);
        return;
      }
      cr.protoCcInSeq = t.arg2 + 1;
      crConns[t.cid] = cr;
      if (t.arg1 == 1) {
        CrimsonIoDoSetState(t.peer, t.cid, IO_OPEN, t.arg3, t.arg4);
      } else if (t.arg1 == 2) {
        CrimsonIoDoSetState(t.peer, t.cid, IO_DELAY, 0, -1);
      } else {
        CrimsonIoDoSetState(t.peer, t.cid, IO_DROP, 0, -1);
      }
    } else if (t.kind == TK_CR_WAIT_IO_EXIT_DISP) {
      CrimsonIoWaitExitDispatching(t);
    } else if (t.kind == TK_CR_RESET_SESSION_IO) {
      CrimsonIoResetSession(t);
    } else if (t.kind == TK_CR_RESET_PEER_STATE_IO) {
      CrimsonIoRequeueOutSentUpTo(t, true);
    } else if (t.kind == TK_CR_REQUEUE_SENT_IO) {
      CrimsonIoRequeueOutSentUpTo(t, false);
    } else if (t.kind == TK_CR_CLOSE_IO) {
      CrimsonIoCloseIo(t);
    } else if (t.kind == TK_CR_IO_MARK_DOWN) {
      CrimsonIoMarkDown(t);
    } else if (t.kind == TK_CR_NOTIFY_MARK_DOWN) {
      CrimsonDoClose(t.peer, t.cid, t.flag1, -1);
    } else if (t.kind == TK_CR_NOTIFY_OUT_FAULT) {
      CrimsonNotifyOutFault(t.peer, t.cid, t.arg2, t.arg1);
    } else if (t.kind == TK_CR_SHUTDOWN_SOCK) {
      if (!(t.cid in crConns)) {
        return;
      }
      cr = crConns[t.cid];
      if (t.arg1 >= 0) {
        // FIX #12a: captured socket id directly!
        sockId = t.arg1;
      } else {
        // BUG #12a: captured [this], dereferences live frame_assembler->socket!
        sockId = cr.faSockId;
      }
      if (sockId >= 0) {
        CrimsonSocketShutdown(sockId, t.targetLane, "TK_CR_SHUTDOWN_SOCK");
      }
    } else if (t.kind == TK_CR_CLOSE_SOCK) {
      CrimsonSocketClose(t.arg1, t.targetLane);
    } else if (t.kind == TK_CR_DO_OUT_DISPATCH) {
      CrimsonIoDoOutDispatch(t);
    } else if (t.kind == TK_CR_FINISH_ASYNC_DISPATCH) {
      if (t.cid in crConns) {
        cr = crConns[t.cid];
        cr.inDispatching = false;
        crConns[t.cid] = cr;
      }
    } else if (t.kind == TK_CR_MARK_DOWN_CALL) {
      CrimsonMsgrMarkDown(t.peer, t.arg1);
    }

    WakeWaitingTasks();
  }

  fun WakeWaitingTasks() {
    var i: int;
    var wt: tAsyncTask;
    var cr: tCrimsonConn;
    var ccSeq: int;
    var tHop: tAsyncTask;

    i = 0;
    while (i < sizeof(waitingQ)) {
      wt = waitingQ[i];
      if (wt.kind == TK_CR_REPLACING_CONTINUE) {
        // Woken explicitly by TK_CR_TO_NEW_SID_DONE
        i = i + 1;
      } else if (wt.kind == TK_CR_LOSSY_ACCEPT_AFTER_RESET) {
        if (wt.arg4 in crLossyResetFired) {
          waitingQ -= (i);
          if (wt.cid in crConns) {
            cr = crConns[wt.cid];
            cr.crosscoreOutSeq = cr.crosscoreOutSeq + 1;
            ccSeq = cr.crosscoreOutSeq;
            cr.crosscoreOutSeq = cr.crosscoreOutSeq + 1;
            cr.prSwitchIoShard = true;
            crConns[wt.cid] = cr;
            tHop = EmptyTask(TK_CR_TO_NEW_SID_HOP1, wt.peer, wt.cid, cr.currentSid);
            tHop.arg1 = cr.faSockSid;
            tHop.arg2 = ccSeq;
            tHop.arg3 = 1;
            tHop.arg4 = cr.sessionGen;
            tHop.flag1 = wt.flag1;
            tHop.flag2 = true;
            EnqueueSmpPending(tHop);
          }
        } else {
          i = i + 1;
        }
      } else if (wt.cid in crConns) {
        cr = crConns[wt.cid];
        if (wt.kind == TK_CR_TO_NEW_SID_HOP1 && !cr.prSwitchIoShard && cr.protoCcInSeq >= wt.arg2) {
          waitingQ -= (i);
          cr.prSwitchIoShard = true;
          crConns[wt.cid] = cr;
          wt.targetLane = cr.currentSid;
          EnqueueSmpPending(wt);
        } else if (wt.kind == TK_CR_WAIT_IO_EXIT_DISP && cr.protoCcInSeq >= wt.arg2 &&
                   (!cfg.fixCrimsonCloseDispatch || (!cr.inDispatching && !cr.outDispatching))) {
          waitingQ -= (i);
          EnqueueSmpPending(wt);
        } else if (wt.kind != TK_CR_TO_NEW_SID_HOP1 && wt.kind != TK_CR_WAIT_IO_EXIT_DISP &&
                   cr.protoCcInSeq >= wt.arg2) {
          waitingQ -= (i);
          EnqueueSmpPending(wt);
        } else {
          i = i + 1;
        }
      } else {
        waitingQ -= (i);
      }
    }
  }

  // ==========================================================================
  // Quiescence Liveness & Delivery Invariant Verification
  // ==========================================================================

  fun RunQuiesceChecks() {
    var cid: int;
    var cl: tClassicConn;
    var ks: seq[int];
    var i: int;

    if (!pendingQuiesceCheck) {
      return;
    }
    pendingQuiesceCheck = false;

    // 1. Check Classic keepalive liveness (Bug #6)
    if (checkKeepalivePeer >= 0) {
      cid = FindClassicConnTo(checkKeepalivePeer, checkKeepaliveTarget);
      if (cid >= 0) {
        cl = clConns[cid];
        if (cl.keepalive || !cl.keepaliveAcked) {
          announce eMsgrSpecLiveness,
            "send_keepalive() permanently stalled in STANDBY/READY without sending KEEPALIVE2";
        }
      }
      checkKeepalivePeer = -1;
    }

    // 2. Check Classic RX wedge / throttler leak / delivered message count (Bug #5)
    if (checkDeliveredPeer >= 0) {
      if (peerImpl[checkDeliveredPeer] == IMPL_CLASSIC) {
        ks = keys(clConns);
        i = 0;
        while (i < sizeof(ks)) {
          cl = clConns[ks[i]];
          if (cl.ownerPeer == checkDeliveredPeer) {
            if (cl.protoState == CS_READ_MESSAGE_COMPLETE || sizeof(cl.rxBufferedMsgs) > 0 || cl.throttleHeld > 0) {
              announce eMsgrSpecLiveness,
                "RX permanently wedged in READ_MESSAGE_COMPLETE after old message (dispatch_throttler leaked)";
            }
          }
          i = i + 1;
        }
      }
      checkDeliveredPeer = -1;
    }

    // 3. Check Classic graceful shutdown ACK drain (Bug #8c)
    if (checkShutdownPeer >= 0) {
      cid = FindClassicConnTo(checkShutdownPeer, checkShutdownTarget);
      if (cid >= 0) {
        cl = clConns[cid];
        if (cl.shuttingDown && (!cl.shutdownDone || sizeof(cl.sentQueue) > 0)) {
          announce eMsgrSpecLiveness,
            "Classic write/shutdown hazard: handle_message_ack capped at max_pending stranding sent queue during shutdown";
        }
      }
      checkShutdownPeer = -1;
    }

    // 4. Check specific logical payload delivery (Bug #15 send-in-accept, Bug #17 stateless, Bug #18 stale cs)
    if (checkPayloadPresent > 0) {
      if (!WasDelivered(checkPayloadReceiver, checkPayloadPresent)) {
        announce eMsgrSpecMsgLossOrDup,
          format("expected payload {0} was dropped and never delivered to peer {1}",
                 checkPayloadPresent, checkPayloadReceiver);
      }
      checkPayloadPresent = 0;
    }
  }

  // ==========================================================================
  // Driver Operation Handlers
  // ==========================================================================

  fun ApplyOp(op: tMsgrOp) {
    var cid: int;
    var cid2: int;
    var cl: tClassicConn;
    var cr: tCrimsonConn;
    var s: tWireSock;
    var f: tWireFrame;
    var t: tAsyncTask;
    var sockA: int;
    var sockB: int;
    var addrKey: int;
    var authM: int;
    var compM: int;

    if (op.kind == OP_CONNECT) {
      addrKey = op.arg3;
      if (addrKey == 0) {
        addrKey = PeerSubsetAddr(op.targetPeer);
      }
      if (op.flag2) {
        peerUseFullServerAddr[op.targetPeer] = true;
      }
      if (peerImpl[op.peer] == IMPL_CLASSIC) {
        if (!op.flag1 && ClassicLookupConn(op.peer, addrKey) >= 0) {
          return;
        }
        ClassicCreateConnect(
          op.peer, op.targetPeer, addrKey, op.arg1, op.arg2,
          1, 1, op.flag1, false, false
        );
      } else {
        if (FindCrimsonConnTo(op.peer, op.targetPeer) >= 0) {
          return;
        }
        CrimsonCreateConnect(
          op.peer, op.targetPeer, addrKey, op.arg1, op.arg2, false
        );
      }
    } else if (op.kind == OP_SEND_MSG) {
      if (peerImpl[op.peer] == IMPL_CLASSIC) {
        addrKey = op.arg3;
        if (addrKey == 0) {
          addrKey = PeerSubsetAddr(op.targetPeer);
        }
        cid = ClassicLookupConn(op.peer, addrKey);
        if (cid < 0) {
          if (PolServer(peerPol[op.peer])) {
            return;
          }
          cid = ClassicCreateConnect(op.peer, op.targetPeer, addrKey, 0, 0, 1, 1, false, false, false);
        }
        ClassicSendMessage(op.peer, cid, op.arg2);
      } else {
        cid = FindCrimsonConnTo(op.peer, op.targetPeer);
        if (cid < 0) {
          if (PolServer(peerPol[op.peer])) {
            return;
          }
          cid = CrimsonCreateConnect(op.peer, op.targetPeer, PeerSubsetAddr(op.targetPeer), 0, 0, false);
        }
        CrimsonSendMessage(op.peer, cid, op.arg2);
      }
    } else if (op.kind == OP_SEND_KEEPALIVE) {
      cid = FindClassicConnTo(op.peer, op.targetPeer);
      if (cid >= 0) {
        t = EmptyTask(TK_CL_SEND_KEEPALIVE_APP, op.peer, cid, 0);
        EnqueueSmpPending(t);
      }
    } else if (op.kind == OP_INJECT_FAULT) {
      if (peerImpl[op.peer] == IMPL_CLASSIC) {
        cid = FindClassicConnTo(op.peer, op.targetPeer);
        if (cid >= 0) {
          cl = clConns[cid];
          if (cl.sockId >= 0) {
            WireFaultPair(cl.sockId, ERR_CONN_RESET, op.flag1);
          }
        }
      } else {
        cid = FindCrimsonConnTo(op.peer, op.targetPeer);
        if (cid >= 0) {
          cr = crConns[cid];
          if (cr.faSockId >= 0) {
            WireFaultPair(cr.faSockId, ERR_CONN_RESET, op.flag1);
          }
        }
      }
    } else if (op.kind == OP_FORCE_SERVER_COOKIE_DESYNC) {
      // Bug #1 / #20: A previously sent CLIENT_IDENT(same cc) that B accepted, generating new server_cookie S2
      // and resetting B's in_seq=0, while SERVER_IDENT(S2) dropped before reaching A (so A retains S1)!
      if (peerImpl[op.peer] == IMPL_CLASSIC) {
        cid = FindClassicConnTo(op.peer, op.targetPeer);
        if (cid >= 0) {
          cl = clConns[cid];
          nextAuthMeta = nextAuthMeta + 1;
          sockA = CreateSockPair(
            op.peer, -1, 0, op.targetPeer, 0,
            true, false, false, ERR_NONE
          );
          sockB = socks[sockA].remoteSockId;
          AcceptIncomingSock(op.targetPeer, sockB, op.peer, 0, 1, 1);
          f = EmptyFrame(sockA, FT_CLIENT_IDENT, op.peer);
          f.addrKey = PeerSubsetAddr(op.peer);
          f.globalSeq = NextGlobalSeq(op.peer, 0);
          f.clientCookie = cl.clientCookie; // SAME client_cookie!
          f.authMeta = 1;
          f.compMeta = 1;
          WireSend(sockA, f);
        }
      } else {
        cid = FindCrimsonConnTo(op.peer, op.targetPeer);
        if (cid >= 0) {
          cr = crConns[cid];
          sockA = CreateSockPair(
            op.peer, -1, 0, op.targetPeer, 0,
            true, false, false, ERR_NONE
          );
          sockB = socks[sockA].remoteSockId;
          AcceptIncomingSock(op.targetPeer, sockB, op.peer, 0, 1, 1);
          f = EmptyFrame(sockA, FT_CLIENT_IDENT, op.peer);
          f.addrKey = PeerSubsetAddr(op.peer);
          f.globalSeq = NextGlobalSeq(op.peer, 0);
          f.clientCookie = cr.clientCookie; // SAME client_cookie!
          WireSend(sockA, f);
        }
      }
    } else if (op.kind == OP_FORCE_REPLACE_CONN) {
      // Open a fresh incoming connection from peer -> targetPeer on acceptLane = op.arg2
      // with new negotiated auth/comp metadata and optional new client_cookie / features!
      nextAuthMeta = nextAuthMeta + 1;
      authM = nextAuthMeta;
      compM = nextAuthMeta;
      sockA = CreateSockPair(
        op.peer, -1, op.arg1, op.targetPeer, op.arg2,
        false, false, false, ERR_NONE
      );
      sockB = socks[sockA].remoteSockId;
      AcceptIncomingSock(op.targetPeer, sockB, op.peer, op.arg2, authM, compM);

      if (peerImpl[op.peer] == IMPL_CLASSIC) {
        cid = FindClassicConnTo(op.peer, op.targetPeer);
        if (cid >= 0) {
          cl = clConns[cid];
          if (op.flag1) {
            // Fresh CLIENT_IDENT with new client_cookie (client restart / reset): replace cid cleanly!
            if (PolLossy(cl.policy)) {
              ResetInitiatorForRestart(op.peer, op.targetPeer, sockA, 0);
            } else {
              ResetInitiatorForRestart(op.peer, op.targetPeer, sockA, GenCookie());
            }
            cid2 = FindClassicConnTo(op.peer, op.targetPeer);
            if (cid2 >= 0) {
              cl = clConns[cid2];
              cl.authMeta = authM;
              cl.compMeta = compM;
              cl.txCryptoHandler = authM;
              cl.txCompHandler = compM;
              if (op.arg3 > 0) {
                cl.features = op.arg3;
              }
              clConns[cid2] = cl;
              ClassicSendClientIdent(op.peer, cid2);
            }
          } else {
            // Reconnect / concurrent ident on new socket
            if (cl.serverCookie != 0 && !op.flag2) {
              if (cl.sockId in socks) {
                s = socks[cl.sockId];
                s.open = false;
                socks[cl.sockId] = s;
              }
              cl.sockId = sockA;
              cl.canWrite = false;
              cl.writeInProgress = false;
              cl.authMeta = authM;
              cl.compMeta = compM;
              cl.txCryptoHandler = authM;
              cl.txCompHandler = compM;
              cl.connectSeq = cl.connectSeq + 1;
              clConns[cid] = cl;
              s = socks[sockA];
              s.connId = cid;
              socks[sockA] = s;
              ClassicSendReconnect(op.peer, cid);
            } else if (cl.serverCookie == 0) {
              if (cl.sockId in socks) {
                s = socks[cl.sockId];
                s.open = false;
                socks[cl.sockId] = s;
              }
              cl.sockId = sockA;
              cl.canWrite = false;
              cl.writeInProgress = false;
              cl.authMeta = authM;
              cl.compMeta = compM;
              cl.txCryptoHandler = authM;
              cl.txCompHandler = compM;
              clConns[cid] = cl;
              s = socks[sockA];
              s.connId = cid;
              socks[sockA] = s;
              ClassicSendClientIdent(op.peer, cid);
            }
          }
        }
      } else {
        // Crimson peer initiating replacing CLIENT_IDENT or RECONNECT
        cid = FindCrimsonConnTo(op.peer, op.targetPeer);
        if (cid >= 0) {
          cr = crConns[cid];
          if (cr.protoState == CRS_CLOSING || cr.ioState == IO_DROP) {
            return;
          }
          if (op.flag1) {
            // Peer restart with fresh client_cookie: replace cid cleanly so no stale pre-restart SMP tasks leak!
            ResetInitiatorForRestart(op.peer, op.targetPeer, sockA, GenCookie());
            cid2 = FindCrimsonConnTo(op.peer, op.targetPeer);
            if (cid2 >= 0) {
              cr = crConns[cid2];
              if (op.arg3 > 0) {
                cr.features = op.arg3;
                cr.expectedNewFeatures = op.arg3;
              }
              crConns[cid2] = cr;
              // If flag2==true, keep restarted peer in CONNECTING before its CLIENT_IDENT reaches target
              // (so target's RECONNECT hits restarted peer's server_reconnect -> SESSION_RESET(false), CM-CHAOS-1!)
              if (!op.flag2) {
                CrimsonSendClientIdent(op.peer, cid2);
              }
            }
          } else if (cr.protoState == CRS_STANDBY || cr.protoState == CRS_WAIT) {
            if (cr.faSockId in socks) {
              s = socks[cr.faSockId];
              s.open = false;
              socks[cr.faSockId] = s;
            }
            cr.protoState = CRS_CONNECTING;
            cr.crosscoreOutSeq = cr.crosscoreOutSeq + 1;
            t = EmptyTask(TK_CR_SET_IO_STATE, op.peer, cid, cr.currentSid);
            t.arg1 = 2; // IO_DELAY (execute_connecting calls trigger_state(CONNECTING, delay))
            t.arg2 = cr.crosscoreOutSeq;
            t.arg3 = cr.sessionGen;
            EnqueueSmpPending(t);
            cr.faSockId = sockA;
            cr.faSockSid = op.arg1;
            cr.hasSocket = true;
            cr.isSocketValid = true;
            if (!PolLossy(cr.policy) && cr.serverCookie != 0) {
              cr.connectSeq = cr.connectSeq + 1;
              crConns[cid] = cr;
              s = socks[sockA];
              s.connId = cid;
              socks[sockA] = s;
              CrimsonSendReconnect(op.peer, cid);
            } else {
              crConns[cid] = cr;
              s = socks[sockA];
              s.connId = cid;
              socks[sockA] = s;
              CrimsonSendClientIdent(op.peer, cid);
            }
          }
        }
      }
    } else if (op.kind == OP_INJECT_OLD_MSG_DUP) {
      // Bug #5: deliver duplicate old MESSAGE(seq = op.arg1) followed by fresh MESSAGE(seq = op.arg2)
      cid = FindClassicConnTo(op.peer, op.targetPeer);
      if (cid >= 0) {
        cl = clConns[cid];
        f = EmptyFrame(cl.sockId, FT_MESSAGE, op.peer);
        f.msgSeq = op.arg1; // old duplicate seq <= in_seq!
        f.payloadId = 501;
        WireSend(cl.sockId, f);

        f = EmptyFrame(cl.sockId, FT_MESSAGE, op.peer);
        f.msgSeq = op.arg2; // fresh valid seq == in_seq + 1!
        f.payloadId = 502;
        WireSend(cl.sockId, f);
      }
    } else if (op.kind == OP_CLASSIC_SHUTDOWN) {
      cid = FindClassicConnTo(op.peer, op.targetPeer);
      if (cid >= 0) {
        t = EmptyTask(TK_CL_SHUTDOWN_APP, op.peer, cid, 0);
        EnqueueSmpPending(t);
      }
    } else if (op.kind == OP_CLASSIC_RESET_SESSION) {
      cid = FindClassicConnTo(op.peer, op.targetPeer);
      if (cid >= 0) {
        t = EmptyTask(TK_CL_RESET_SESSION_APP, op.peer, cid, 1);
        EnqueueSmpPending(t);
      }
    } else if (op.kind == OP_CLASSIC_TX_ERROR_SEND) {
      cid = FindClassicConnTo(op.peer, op.targetPeer);
      if (cid >= 0) {
        cl = clConns[cid];
        if (cl.sockId in socks) {
          s = socks[cl.sockId];
          s.injectTxErrorOnce = true;
          socks[cl.sockId] = s;
        }
        ClassicSendMessage(op.peer, cid, op.arg2);
      }
    } else if (op.kind == OP_CLASSIC_CLOSE_AND_REAP) {
      // Bug #9: close/unregister connection on peer, run reap_dead(), then lookup + send to subset addr
      cid = FindClassicConnTo(op.peer, op.targetPeer);
      if (cid >= 0) {
        cl = clConns[cid];
        cl.protoState = CS_CLOSED;
        cl.connState = ACS_CLOSED;
        cl.canWrite = false;
        clConns[cid] = cl;
        ClassicUnregisterConn(op.peer, cid);
        ClassicReapDead(op.peer);
      }
    } else if (op.kind == OP_CRIMSON_SHARD_SWITCH_PAIR) {
      // Bug #10: trigger back-to-back to_new_sid (0 -> 1, then immediately 1 -> 2 on READY)!
      cid = FindCrimsonConnTo(op.targetPeer, op.peer);
      if (cid >= 0) {
        triggerSecondReplaceShard2 = true;
        secondReplaceFrom = op.peer;
        secondReplaceTo = op.targetPeer;
        authM = GenCookie();
        sockA = CreateSockPair(op.peer, -1, 0, op.targetPeer, 1, false, false, false, ERR_NONE);
        sockB = socks[sockA].remoteSockId;
        ResetInitiatorForRestart(op.peer, op.targetPeer, sockA, authM);
        AcceptIncomingSock(op.targetPeer, sockB, op.peer, 1, 1, 1);
        f = EmptyFrame(sockA, FT_CLIENT_IDENT, op.peer);
        f.addrKey = PeerSubsetAddr(op.peer);
        f.globalSeq = NextGlobalSeq(op.peer, 0);
        f.clientCookie = authM;
        WireSend(sockA, f);
      }
    } else if (op.kind == OP_CRIMSON_ACCEPT_FAULT_CONNECT) {
      // Bug #11: Peer A connects to Crimson Peer B (POL_LOSSLESS_PEER); B runs dispatch_accept()
      // setting protocol_is_connected=true while io_state=delay, then send_server_ident() faults!
      // B has an outbound message queued, so B transitions to CONNECTING -> dispatch_connect()!
      peerUseFullServerAddr[op.targetPeer] = false;
      cid = ClassicCreateConnect(
        op.peer, op.targetPeer, PeerSubsetAddr(op.targetPeer), 0, 1,
        1, 1, false, false, true // faultOnServerIdent = true!
      );
      // Pre-queue an outbound message on Crimson Peer B as soon as accepted so fault() goes to CONNECTING
      cid2 = FindCrimsonConnTo(op.targetPeer, op.peer);
      if (cid2 >= 0) {
        CrimsonSendMessage(op.targetPeer, cid2, 1101);
      }
    } else if (op.kind == OP_CRIMSON_SOCK_SHUTDOWN_RACE) {
      // Bug #12: trigger shutdown_socket<true> (on shard 1) racing replace_shutdown_socket (shard 2)
      // AND/OR mark_down -> CLOSING mid-trigger_replacing with mover.socket on shard 1!
      cid = FindCrimsonConnTo(op.targetPeer, op.peer);
      if (cid >= 0) {
        // Replacement socket on shard 2 triggers shutdown_socket<true> on old shard-1 socket
        // while concurrently mark_down (or another replace) races it!
        authM = GenCookie();
        sockA = CreateSockPair(op.peer, -1, 0, op.targetPeer, 2, false, false, false, ERR_NONE);
        sockB = socks[sockA].remoteSockId;
        ResetInitiatorForRestart(op.peer, op.targetPeer, sockA, authM);
        AcceptIncomingSock(op.targetPeer, sockB, op.peer, 2, 1, 1);
        f = EmptyFrame(sockA, FT_CLIENT_IDENT, op.peer);
        f.addrKey = PeerSubsetAddr(op.peer);
        f.globalSeq = NextGlobalSeq(op.peer, 0);
        f.clientCookie = authM;
        WireSend(sockA, f);

        if (op.flag1) {
          // Concurrent mark_down triggers state = CLOSING mid-trigger_replacing (Bug #12b)
          t = EmptyTask(TK_CR_MARK_DOWN_CALL, op.targetPeer, cid, 0);
          t.arg1 = PeerSubsetAddr(op.peer);
          EnqueueSmpPending(t);
        }
      }
    } else if (op.kind == OP_CRIMSON_MARK_DOWN_RACE) {
      // Bug #13: SocketMessenger::mark_down() concurrently racing to_new_sid(0 -> 1)!
      cid = FindCrimsonConnTo(op.targetPeer, op.peer);
      if (cid >= 0) {
        // Trigger shard switch 0 -> 1 via incoming replace
        authM = GenCookie();
        sockA = CreateSockPair(op.peer, -1, 0, op.targetPeer, 1, false, false, false, ERR_NONE);
        sockB = socks[sockA].remoteSockId;
        ResetInitiatorForRestart(op.peer, op.targetPeer, sockA, authM);
        AcceptIncomingSock(op.targetPeer, sockB, op.peer, 1, 1, 1);
        f = EmptyFrame(sockA, FT_CLIENT_IDENT, op.peer);
        f.addrKey = PeerSubsetAddr(op.peer);
        f.globalSeq = NextGlobalSeq(op.peer, 0);
        f.clientCookie = authM;
        WireSend(sockA, f);

        // Concurrently call SocketMessenger::mark_down() (reads snapSid=0 before switch completes!)
        CrimsonMsgrMarkDown(op.targetPeer, PeerSubsetAddr(op.peer));
      }
    } else if (op.kind == OP_CRIMSON_STALE_FAULT_RACE) {
      // Bug #14: IOHandler faults on old socket -> enqueues notify_out_fault(epoch=1, inSeq=old) onto _pending;
      // concurrently peer replaces -> trigger_replacing completes via _completed with reset_session(true) + new READY!
      cid = FindCrimsonConnTo(op.targetPeer, op.peer);
      if (cid >= 0) {
        cr = crConns[cid];
        // Inject fault on IOHandler (queues notify_out_fault onto smpPendingQ)
        t = EmptyTask(TK_CR_DO_OUT_DISPATCH, op.targetPeer, cid, cr.currentSid);
        t.err = ERR_CONN_RESET;
        EnqueueWorker(cr.currentSid, t);

        // Concurrently open fresh replacing CLIENT_IDENT (completes via smpCompletedQ)
        authM = GenCookie();
        sockA = CreateSockPair(op.peer, -1, 0, op.targetPeer, 1, false, false, false, ERR_NONE);
        sockB = socks[sockA].remoteSockId;
        ResetInitiatorForRestart(op.peer, op.targetPeer, sockA, authM);
        AcceptIncomingSock(op.targetPeer, sockB, op.peer, 1, 1, 1);
        f = EmptyFrame(sockA, FT_CLIENT_IDENT, op.peer);
        f.addrKey = PeerSubsetAddr(op.peer);
        f.globalSeq = NextGlobalSeq(op.peer, 0);
        f.clientCookie = authM;
        WireSend(sockA, f);
      }
    } else if (op.kind == OP_CRIMSON_REPLACE_ORDER) {
      // Bug #15: Arm sendOnAcceptPayload on Crimson server, then send reset CLIENT_IDENT with new features!
      cid = FindCrimsonConnTo(op.targetPeer, op.peer);
      if (cid >= 0) {
        cr = crConns[cid];
        cr.sendOnAcceptPayload = op.arg2; // payload sent inside ms_handle_accept!
        cr.acceptDispatched = false;
        cr.remoteResetDispatched = false;
        crConns[cid] = cr;
      }
    } else if (op.kind == OP_CRIMSON_CLOSE_DISPATCH) {
      // Bug #16: (a) close_io racing active async ms_dispatch, (b) lossy replace, (c) ETIMEDOUT in do_out_dispatch
      cid = FindCrimsonConnTo(op.targetPeer, op.peer);
      if (cid >= 0) {
        if (op.arg1 == 1) {
          // (a) Concurrent do_close(reset=true) via SMP queue racing async ms_dispatch & out_dispatch
          t = EmptyTask(TK_CR_NOTIFY_MARK_DOWN, op.targetPeer, cid, 0);
          t.flag1 = true;
          EnqueueSmpPending(t);
        } else if (op.arg1 == 2) {
          // (c) Inject ETIMEDOUT during do_out_dispatch
          cr = crConns[cid];
          if (cr.ioFaSockId in socks) {
            s = socks[cr.ioFaSockId];
            s.injectOutErr = ERR_TIMEDOUT;
            socks[cr.ioFaSockId] = s;
          } else if (cr.faSockId in socks) {
            s = socks[cr.faSockId];
            s.injectOutErr = ERR_TIMEDOUT;
            socks[cr.faSockId] = s;
          }
          CrimsonSendMessage(op.targetPeer, cid, op.arg2);
        }
      }
    } else if (op.kind == OP_INTEROP_LOSSY_COOKIE) {
      // Bug #17: Classic lossy client opens a second concurrent lossy connection to Crimson stateless server
      ClassicCreateConnect(
        op.peer, op.targetPeer, PeerSubsetAddr(op.targetPeer), 1, 1,
        1, 1, true, false, false
      );
    } else if (op.kind == OP_CHECK_QUIESCE_LIVENESS) {
      pendingQuiesceCheck = true;
      if (op.arg1 == 1) {
        checkKeepalivePeer = op.peer;
        checkKeepaliveTarget = op.targetPeer;
      } else if (op.arg1 == 2) {
        checkDeliveredPeer = op.peer;
        checkDeliveredMin = op.arg2;
      } else if (op.arg1 == 3) {
        checkShutdownPeer = op.peer;
        checkShutdownTarget = op.targetPeer;
      } else if (op.arg1 == 4) {
        checkPayloadReceiver = op.peer;
        checkPayloadPresent = op.arg2;
      }
    }
  }

  // ==========================================================================
  // Nondeterministic Scheduler Step (Explored by PChecker PCT-3)
  // ==========================================================================

  fun RunOneStep() {
    var runnable: seq[int];
    var pick: int;
    var t: tAsyncTask;
    var f: tWireFrame;
    var sockHeads: seq[int];
    var seenSocks: set[int];
    var i: int;
    var wIdx: int;
    var s: tWireSock;
    var crTmp: tCrimsonConn;
    var canDeliverWire: bool;

    // Collect head-of-line deliverable frames per TCP socket (strict per-socket FIFO;
    // keep data frames buffered in kernel TCP recv buffer while Crimson READY awaits IO_OPEN!)
    i = 0;
    while (i < sizeof(wireQ)) {
      if (!(wireQ[i].sockId in seenSocks)) {
        seenSocks += (wireQ[i].sockId);
        f = wireQ[i];
        canDeliverWire = true;
        if (f.sockId in socks) {
          s = socks[f.sockId];
          if (s.open && !s.isShutdown && !s.isClosed && s.connId >= 0 &&
              peerImpl[s.ownerPeer] == IMPL_CRIMSON &&
              (f.tag == FT_MESSAGE || f.tag == FT_ACK || f.tag == FT_KEEPALIVE2 || f.tag == FT_KEEPALIVE2_ACK) &&
              (s.connId in crConns)) {
            crTmp = crConns[s.connId];
            if (crTmp.ioState != IO_OPEN) {
              canDeliverWire = false;
            }
          }
        }
        if (canDeliverWire) {
          sockHeads += (sizeof(sockHeads), i);
        }
      }
      i = i + 1;
    }

    if (sizeof(sockHeads) > 0) {
      runnable += (sizeof(runnable), 0);
    }
    if (sizeof(wQ0) > 0) {
      runnable += (sizeof(runnable), 1);
    }
    if (sizeof(wQ1) > 0) {
      runnable += (sizeof(runnable), 2);
    }
    if (sizeof(wQ2) > 0) {
      runnable += (sizeof(runnable), 3);
    }
    if (sizeof(smpPendingQ) > 0) {
      runnable += (sizeof(runnable), 4);
    }
    if (sizeof(smpCompletedQ) > 0) {
      runnable += (sizeof(runnable), 5);
    }

    if (sizeof(runnable) == 0) {
      // Global quiescence reached across all peers, workers, shards, SMP queues, and wire!
      RunQuiesceChecks();
      if (hasPhaseReply) {
        hasPhaseReply = false;
        send phaseReplyTarget, eMsgrPhaseDone, curPhaseId;
      }
      return;
    }

    pick = runnable[choose(sizeof(runnable))];

    if (pick == 0) {
      wIdx = sockHeads[choose(sizeof(sockHeads))];
      f = wireQ[wIdx];
      wireQ -= (wIdx);

      if (f.sockId in socks) {
        s = socks[f.sockId];
        if (s.open && !s.isShutdown && !s.isClosed && s.connId >= 0) {
          if (peerImpl[s.ownerPeer] == IMPL_CLASSIC) {
            ClassicProcessRead(s.ownerPeer, s.connId, f);
          } else {
            CrimsonOnRecvFrame(s.ownerPeer, s.connId, f);
          }
        }
      }
    } else if (pick == 1) {
      t = wQ0[0];
      wQ0 -= (0);
      ExecuteTask(t, 0);
    } else if (pick == 2) {
      t = wQ1[0];
      wQ1 -= (0);
      ExecuteTask(t, 1);
    } else if (pick == 3) {
      t = wQ2[0];
      wQ2 -= (0);
      ExecuteTask(t, 2);
    } else if (pick == 4) {
      // SMP _pending queue: nondeterministic across cross-core senders / app tasks!
      wIdx = choose(sizeof(smpPendingQ));
      t = smpPendingQ[wIdx];
      smpPendingQ -= (wIdx);
      ExecuteTask(t, t.targetLane);
    } else if (pick == 5) {
      // SMP _completed queue: reply continuations returning to caller shard!
      t = smpCompletedQ[0];
      smpCompletedQ -= (0);
      ExecuteTask(t, t.targetLane);
    }

    KickScheduler();
  }

  // ==========================================================================
  // Machine Lifecycle
  // ==========================================================================

  start state Active {
    entry (c: tMsgrCfg) {
      cfg = c;
      peerImpl += (0, c.impl0);
      peerImpl += (1, c.impl1);
      peerImpl += (2, c.impl2);
      peerPol += (0, c.pol0);
      peerPol += (1, c.pol1);
      peerPol += (2, c.pol2);
      peerGlobalSeq += (0, 1);
      peerGlobalSeq += (1, 1);
      peerGlobalSeq += (2, 1);
      peerUseFullServerAddr += (0, false);
      peerUseFullServerAddr += (1, false);
      peerUseFullServerAddr += (2, false);

      nextCid = 0;
      nextSockId = 0;
      nextCookie = 100;
      nextAuthMeta = 1;
      stepScheduled = false;
      hasPhaseReply = false;
      curPhaseId = 0;
      pendingQuiesceCheck = false;
      checkKeepalivePeer = -1;
      checkKeepaliveTarget = -1;
      checkDeliveredPeer = -1;
      checkDeliveredMin = 0;
      checkShutdownPeer = -1;
      checkShutdownTarget = -1;
      checkPayloadPresent = 0;
      checkPayloadReceiver = -1;
      triggerSecondReplaceShard2 = false;
      secondReplaceFrom = -1;
      secondReplaceTo = -1;
    }

    on eMsgrRunPhase do (req: (reply: machine, phaseId: int, ops: seq[tMsgrOp])) {
      var i: int;
      hasPhaseReply = true;
      phaseReplyTarget = req.reply;
      curPhaseId = req.phaseId;

      i = 0;
      while (i < sizeof(req.ops)) {
        ApplyOp(req.ops[i]);
        i = i + 1;
      }
      KickScheduler();
    }

    on eSchedStep do {
      stepScheduled = false;
      RunOneStep();
    }
  }
}
