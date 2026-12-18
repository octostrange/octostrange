// Test drivers and paired Main vs Fix scenarios for Classic AsyncMessenger v2,
// Crimson Seastar Messenger v2, and Classic <-> Crimson msgr2 interop.

machine MsgrDriver {
  var net: MsgrV2Network;
  var phases: seq[seq[tMsgrOp]];
  var curPhase: int;

  fun LaunchPhase() {
    if (curPhase >= sizeof(phases)) {
      return;
    }
    send net, eMsgrRunPhase, (reply = this, phaseId = curPhase, ops = phases[curPhase]);
  }

  start state Run {
    entry (p: (cfg: tMsgrCfg, script: seq[seq[tMsgrOp]])) {
      net = new MsgrV2Network(p.cfg);
      phases = p.script;
      curPhase = 0;
      LaunchPhase();
    }

    on eMsgrPhaseDone do (donePhaseId: int) {
      curPhase = curPhase + 1;
      LaunchPhase();
    }
  }
}

fun MsgrCfgAllFixed(
  i0: tPeerImpl, i1: tPeerImpl, i2: tPeerImpl,
  p0: tMsgrPolicy, p1: tMsgrPolicy, p2: tMsgrPolicy
): tMsgrCfg {
  return (
    impl0 = i0,
    impl1 = i1,
    impl2 = i2,
    pol0 = p0,
    pol1 = p1,
    pol2 = p2,
    fixClassicServerCookie = true,
    fixClassicReuseMetaWipe = true,
    fixClassicCenterAffinity = true,
    fixClassicLosslessSeq = true,
    fixClassicOldMsgWedge = true,
    fixClassicKeepaliveLost = true,
    fixClassicAcceptUnreg = true,
    fixClassicWriteRaceUaf = true,
    fixClassicAddrDrift = true,
    fixClassicReuseFrameAsmRace = true,
    fixCrimsonShardCleanup = true,
    fixCrimsonProtoConn = true,
    fixCrimsonSockShutdown = true,
    fixCrimsonMarkDownRace = true,
    fixCrimsonStaleFault = true,
    fixCrimsonReplaceOrder = true,
    fixCrimsonCloseDispatch = true,
    fixCrimsonLosslessSeq = true,
    fixCrimsonServerCookie = true,
    fixInteropLossyCookie = true,
    fixSharedStaleCsWait = true
  );
}

fun Op(
  kind: tMsgrOpKind, peer: int, targetPeer: int,
  a1: int, a2: int, a3: int, f1: bool, f2: bool
): tMsgrOp {
  return (
    kind = kind,
    peer = peer,
    targetPeer = targetPeer,
    arg1 = a1,
    arg2 = a2,
    arg3 = a3,
    flag1 = f1,
    flag2 = f2
  );
}

fun P1(a: tMsgrOp): seq[tMsgrOp] {
  var s: seq[tMsgrOp];
  s += (0, a);
  return s;
}

fun P2(a: tMsgrOp, b: tMsgrOp): seq[tMsgrOp] {
  var s: seq[tMsgrOp];
  s += (0, a);
  s += (1, b);
  return s;
}

fun P3(a: tMsgrOp, b: tMsgrOp, c: tMsgrOp): seq[tMsgrOp] {
  var s: seq[tMsgrOp];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  return s;
}

fun P4(a: tMsgrOp, b: tMsgrOp, c: tMsgrOp, d: tMsgrOp): seq[tMsgrOp] {
  var s: seq[tMsgrOp];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  return s;
}

fun P5(a: tMsgrOp, b: tMsgrOp, c: tMsgrOp, d: tMsgrOp, e: tMsgrOp): seq[tMsgrOp] {
  var s: seq[tMsgrOp];
  s += (0, a);
  s += (1, b);
  s += (2, c);
  s += (3, d);
  s += (4, e);
  return s;
}

// ============================================================================
// 1. Classic: handle_reconnect() never validates server_cookie (ProtocolV2.cc:2614-2636)
// ============================================================================
fun ScriptClassicServerCookie(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: establish session (cc=C1, sc=S1) and deliver msg 1 (out_seq=1, in_seq=1)
  sc += (sizeof(sc), P2(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 101, 0, false, false)
  ));
  // Phase 1: B accepts CLIENT_IDENT(C1) rotating to sc=S2, in_seq=0, but SERVER_IDENT(S2) drops
  sc += (sizeof(sc), P1(
    Op(OP_FORCE_SERVER_COOKIE_DESYNC, 0, 1, 0, 0, 0, false, false)
  ));
  // Phase 2: A sends msg 2 on old socket -> faults, requeues msg 2, reconnects with stale sc=S1!
  sc += (sizeof(sc), P1(
    Op(OP_SEND_MSG, 0, 1, 0, 102, 0, false, false)
  ));
  return sc;
}

machine TestMsgClassicServerCookieMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicServerCookie = false;
      new MsgrDriver((cfg = c, script = ScriptClassicServerCookie()));
    }
  }
}

machine TestMsgClassicServerCookieFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicServerCookie()));
    }
  }
}

// ============================================================================
// 2. Classic: Cross-worker reuse_connection() wipes auth_meta/comp_meta (ProtocolV2.cc:262-282,2842,2863-2864)
// ============================================================================
fun ScriptClassicReuseMetaWipe(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: B accepts existing conn on Worker 0
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  // Phase 1: A reconnects/replaces, accepted by B on Worker 1 with fresh auth/comp metadata!
  sc += (sizeof(sc), P1(
    Op(OP_FORCE_REPLACE_CONN, 0, 1, 0, 1, 0, false, false)
  ));
  return sc;
}

machine TestMsgClassicReuseMetaWipeMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicReuseMetaWipe = false;
      new MsgrDriver((cfg = c, script = ScriptClassicReuseMetaWipe()));
    }
  }
}

machine TestMsgClassicReuseMetaWipeFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicReuseMetaWipe()));
    }
  }
}

// ============================================================================
// 3. Classic: send_keepalive()/shutdown() center affinity violation during replace
// ============================================================================
fun ScriptClassicCenterAffinity(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: B accepts existing conn on Worker 0
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  // Phase 1: Cross-worker replace (Worker 0 -> Worker 1) racing send_keepalive() & shutdown() on B!
  sc += (sizeof(sc), P3(
    Op(OP_FORCE_REPLACE_CONN, 0, 1, 0, 1, 0, false, false),
    Op(OP_SEND_KEEPALIVE, 1, 0, 0, 0, 0, false, false),
    Op(OP_CLASSIC_SHUTDOWN, 1, 0, 0, 0, 0, false, false)
  ));
  return sc;
}

machine TestMsgClassicCenterAffinityMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicCenterAffinity = false;
      new MsgrDriver((cfg = c, script = ScriptClassicCenterAffinity()));
    }
  }
}

machine TestMsgClassicCenterAffinityFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicCenterAffinity()));
    }
  }
}

// ============================================================================
// 4. Classic: lossless_peer discard_requeued_up_to(out_seq, 0) & handle_session_reset(false)
// ============================================================================
fun ScriptClassicLosslessSeq(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: establish lossless_peer session and exchange seq=1 both ways
  sc += (sizeof(sc), P3(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 401, 0, false, false),
    Op(OP_SEND_MSG, 1, 0, 0, 402, 0, false, false)
  ));
  // Phase 1: B sends msg 404 (seq=2 in sent) concurrently with A restarting (fresh CLIENT_IDENT)!
  // Under resetcheck=false, B requeues 404 into out_queue[HIGHEST] and calls discard_requeued_up_to(out_seq, 0)
  sc += (sizeof(sc), P2(
    Op(OP_SEND_MSG, 1, 0, 0, 404, 0, false, false),
    Op(OP_FORCE_REPLACE_CONN, 0, 1, 0, 0, 0, true, false)
  ));
  return sc;
}

machine TestMsgClassicLosslessSeqMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicLosslessSeq = false;
      new MsgrDriver((cfg = c, script = ScriptClassicLosslessSeq()));
    }
  }
}

machine TestMsgClassicLosslessSeqFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicLosslessSeq()));
    }
  }
}

// ============================================================================
// 5. Classic: Old/duplicate MESSAGE wedges RX in READ_MESSAGE_COMPLETE & leaks throttler
// ============================================================================
fun ScriptClassicOldMsgWedge(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  sc += (sizeof(sc), P2(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 500, 0, false, false)
  ));
  // Deliver duplicate seq=1 (<= in_seq=1) followed by fresh valid seq=2
  sc += (sizeof(sc), P2(
    Op(OP_INJECT_OLD_MSG_DUP, 0, 1, 1, 2, 0, false, false),
    Op(OP_CHECK_QUIESCE_LIVENESS, 1, 0, 2, 2, 0, false, false)
  ));
  return sc;
}

machine TestMsgClassicOldMsgWedgeMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicOldMsgWedge = false;
      new MsgrDriver((cfg = c, script = ScriptClassicOldMsgWedge()));
    }
  }
}

machine TestMsgClassicOldMsgWedgeFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicOldMsgWedge()));
    }
  }
}

// ============================================================================
// 6. Classic: is_queued() and ready() ignore keepalive -> stalled in STANDBY
// ============================================================================
fun ScriptClassicKeepaliveLost(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  // Fault idle session so Peer 0 enters STANDBY
  sc += (sizeof(sc), P1(
    Op(OP_INJECT_FAULT, 0, 1, 0, 0, 0, true, false)
  ));
  // Send keepalive from STANDBY and verify KEEPALIVE2_ACK is received
  sc += (sizeof(sc), P2(
    Op(OP_SEND_KEEPALIVE, 0, 1, 0, 0, 0, false, false),
    Op(OP_CHECK_QUIESCE_LIVENESS, 0, 1, 1, 0, 0, false, false)
  ));
  return sc;
}

machine TestMsgClassicKeepaliveLostMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicKeepaliveLost = false;
      new MsgrDriver((cfg = c, script = ScriptClassicKeepaliveLost()));
    }
  }
}

machine TestMsgClassicKeepaliveLostFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicKeepaliveLost()));
    }
  }
}

// ============================================================================
// 7. Classic: Unlocked accept_conn() window unregisters live replacing conn (state == NONE)
// ============================================================================
fun ScriptClassicAcceptUnreg(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Two concurrent incoming CLIENT_IDENT connections from Peer 0 to Peer 1 on Workers 0 & 1!
  sc += (sizeof(sc), P2(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false),
    Op(OP_CONNECT, 0, 1, 1, 1, 0, true, false)
  ));
  return sc;
}

machine TestMsgClassicAcceptUnregMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicAcceptUnreg = false;
      new MsgrDriver((cfg = c, script = ScriptClassicAcceptUnreg()));
    }
  }
}

machine TestMsgClassicAcceptUnregFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicAcceptUnreg()));
    }
  }
}

// ============================================================================
// 8. Classic: write_message m->put() UAF, unlocked outgoing_bl race, ack cap, STATE_SHUTTING_DOWN
// ============================================================================
fun ScriptClassicWriteRaceUaf(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  // Concurrent TxHandlerError send + unlocked write_event vs reset_session
  sc += (sizeof(sc), P3(
    Op(OP_SEND_MSG, 0, 1, 0, 801, 0, false, false),
    Op(OP_CLASSIC_TX_ERROR_SEND, 0, 1, 0, 802, 0, false, false),
    Op(OP_CLASSIC_RESET_SESSION, 0, 1, 0, 0, 0, false, false)
  ));
  // Re-establish clean session and test 3-msg batch ACK (> max_pending=2) + graceful shutdown
  sc += (sizeof(sc), P5(
    Op(OP_SEND_MSG, 0, 1, 0, 805, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 806, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 807, 0, false, false),
    Op(OP_CLASSIC_SHUTDOWN, 0, 1, 0, 0, 0, false, false),
    Op(OP_CHECK_QUIESCE_LIVENESS, 0, 1, 3, 0, 0, false, false)
  ));
  return sc;
}

machine TestMsgClassicWriteRaceUafMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicWriteRaceUaf = false;
      new MsgrDriver((cfg = c, script = ScriptClassicWriteRaceUaf()));
    }
  }
}

machine TestMsgClassicWriteRaceUafFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicWriteRaceUaf()));
    }
  }
}

// ============================================================================
// 9. Classic: peer_addrs subset->full drift leaks zombie CLOSED conn in conns after reap_dead()
// ============================================================================
fun ScriptClassicAddrDrift(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Connect using subset addr (20); Peer 1 advertises full addr (21) in SERVER_IDENT (flag2=true)
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 20, false, true)
  ));
  // Close + unregister + reap_dead() on Peer 0
  sc += (sizeof(sc), P1(
    Op(OP_CLASSIC_CLOSE_AND_REAP, 0, 1, 0, 0, 0, false, false)
  ));
  // Lookup & send to subset addr (20) -> zombie CLOSED conn in Main; fresh conn in Fix!
  sc += (sizeof(sc), P2(
    Op(OP_SEND_MSG, 0, 1, 0, 901, 20, false, false),
    Op(OP_CHECK_QUIESCE_LIVENESS, 1, 0, 4, 901, 0, false, false)
  ));
  return sc;
}

machine TestMsgClassicAddrDriftMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_CLIENT, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      c.fixClassicAddrDrift = false;
      new MsgrDriver((cfg = c, script = ScriptClassicAddrDrift()));
    }
  }
}

machine TestMsgClassicAddrDriftFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_CLIENT, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptClassicAddrDrift()));
    }
  }
}

// ============================================================================
// 10. Crimson: to_new_sid() background cleanup_prv_shard() aborts on back-to-back migration
// ============================================================================
fun ScriptCrimsonShardCleanup(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: initial connection on Crimson Peer 1 shard 0
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  // Phase 1: rapid back-to-back migrations 0 -> 1 -> 2
  sc += (sizeof(sc), P1(
    Op(OP_CRIMSON_SHARD_SWITCH_PAIR, 0, 1, 0, 0, 0, false, false)
  ));
  return sc;
}

machine TestMsgCrimsonShardCleanupMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      c.fixCrimsonShardCleanup = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonShardCleanup()));
    }
  }
}

machine TestMsgCrimsonShardCleanupFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonShardCleanup()));
    }
  }
}

// ============================================================================
// 11. Crimson: dispatch_accept sets protocol_is_connected=true in delay; fault -> dispatch_connect aborts
// ============================================================================
fun ScriptCrimsonProtoConn(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  sc += (sizeof(sc), P1(
    Op(OP_CRIMSON_ACCEPT_FAULT_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  return sc;
}

machine TestMsgCrimsonProtoConnMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixCrimsonProtoConn = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonProtoConn()));
    }
  }
}

machine TestMsgCrimsonProtoConnFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonProtoConn()));
    }
  }
}

// ============================================================================
// 12. Crimson: shutdown_socket<true>[this] race & mover.socket->close() on msgr_sid
// ============================================================================
fun ScriptCrimsonSockShutdown(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: Establish session cleanly on shard 1
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 1, 0, false, false)
  ));
  // Phase 1: Shard-2 replace racing concurrent mark_down -> CLOSING (mover.socket->close on msgr_sid)
  sc += (sizeof(sc), P1(
    Op(OP_CRIMSON_SOCK_SHUTDOWN_RACE, 0, 1, 0, 0, 0, true, false)
  ));
  return sc;
}

machine TestMsgCrimsonSockShutdownMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      c.fixCrimsonSockShutdown = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonSockShutdown()));
    }
  }
}

machine TestMsgCrimsonSockShutdownFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonSockShutdown()));
    }
  }
}

// ============================================================================
// 13. Crimson: SocketMessenger::mark_down() races to_new_sid() -> shard assert abort
// ============================================================================
fun ScriptCrimsonMarkDownRace(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  sc += (sizeof(sc), P1(
    Op(OP_CRIMSON_MARK_DOWN_RACE, 0, 1, 0, 0, 0, false, false)
  ));
  return sc;
}

machine TestMsgCrimsonMarkDownRaceMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      c.fixCrimsonMarkDownRace = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonMarkDownRace()));
    }
  }
}

machine TestMsgCrimsonMarkDownRaceFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonMarkDownRace()));
    }
  }
}

// ============================================================================
// 14. Crimson: Unversioned notify_out_fault() on _pending races trigger_replacing() on _completed
// ============================================================================
fun ScriptCrimsonStaleFault(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Establish session on shard 1 and advance in_seq = 2
  sc += (sizeof(sc), P3(
    Op(OP_CONNECT, 0, 1, 0, 1, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 1401, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 1402, 0, false, false)
  ));
  // Concurrently fault old IOHandler (_pending notify_out_fault) & replace via fresh CLIENT_IDENT (_completed)!
  sc += (sizeof(sc), P1(
    Op(OP_CRIMSON_STALE_FAULT_RACE, 0, 1, 0, 0, 0, false, false)
  ));
  return sc;
}

machine TestMsgCrimsonStaleFaultMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      c.fixCrimsonStaleFault = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonStaleFault()));
    }
  }
}

machine TestMsgCrimsonStaleFaultFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonStaleFault()));
    }
  }
}

// ============================================================================
// 15. Crimson: trigger_replacing() calls dispatch_accept() before reset_session(true) & feature update
// ============================================================================
fun ScriptCrimsonReplaceOrder(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  // Arm send-inside-ms_handle_accept (payload 1501), replace with new cookie & features=2, verify delivery!
  sc += (sizeof(sc), P3(
    Op(OP_CRIMSON_REPLACE_ORDER, 0, 1, 0, 1501, 0, false, false),
    Op(OP_FORCE_REPLACE_CONN, 0, 1, 0, 1, 2, true, false),
    Op(OP_CHECK_QUIESCE_LIVENESS, 0, 1, 4, 1501, 0, false, false)
  ));
  return sc;
}

machine TestMsgCrimsonReplaceOrderMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_CLIENT, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      c.fixCrimsonReplaceOrder = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonReplaceOrder()));
    }
  }
}

machine TestMsgCrimsonReplaceOrderFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_CLIENT, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonReplaceOrder()));
    }
  }
}

// ============================================================================
// 16. Crimson: wait_io_exit_dispatching vs close_io ms_handle_reset & do_out_dispatch ETIMEDOUT
// ============================================================================
fun ScriptCrimsonCloseDispatch(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  // Concurrent incoming msg (async ms_dispatch) + do_close(reset=true) + ETIMEDOUT on out_dispatch
  sc += (sizeof(sc), P3(
    Op(OP_SEND_MSG, 0, 1, 0, 1601, 0, false, false),
    Op(OP_CRIMSON_CLOSE_DISPATCH, 0, 1, 1, 0, 0, false, false),
    Op(OP_CRIMSON_CLOSE_DISPATCH, 0, 1, 2, 1602, 0, false, false)
  ));
  return sc;
}

machine TestMsgCrimsonCloseDispatchMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      c.fixCrimsonCloseDispatch = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonCloseDispatch()));
    }
  }
}

machine TestMsgCrimsonCloseDispatchFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonCloseDispatch()));
    }
  }
}

// ============================================================================
// 17. Interop: Classic lossy_client (cookie=0) -> Crimson lossless server & stateless_server collision
// ============================================================================
fun ScriptInteropLossyCookie(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Peer 0 (Classic lossy_client) connects to Peer 1 (Crimson lossless stateful_server)
  // AND Peer 2 (Crimson stateless_server with register_lossy_clients=false)
  sc += (sizeof(sc), P2(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false),
    Op(OP_CONNECT, 0, 2, 0, 0, 0, true, false)
  ));
  // Second concurrent Classic lossy client connection to Crimson stateless_server (Peer 2)
  sc += (sizeof(sc), P1(
    Op(OP_INTEROP_LOSSY_COOKIE, 0, 2, 0, 0, 0, false, false)
  ));
  return sc;
}

machine TestMsgInteropLossyCookieMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSY_CLIENT, POL_STATEFUL_SERVER, POL_STATELESS_SERVER);
      c.fixInteropLossyCookie = false;
      new MsgrDriver((cfg = c, script = ScriptInteropLossyCookie()));
    }
  }
}

machine TestMsgInteropLossyCookieFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSY_CLIENT, POL_STATEFUL_SERVER, POL_STATELESS_SERVER);
      new MsgrDriver((cfg = c, script = ScriptInteropLossyCookie()));
    }
  }
}

// ============================================================================
// 18. Shared Classic <-> Crimson: stale connect_seq after CLIENT_IDENT -> WAIT stall vs STANDBY
// ============================================================================
fun ScriptSharedStaleCsWait(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: Peer 1 (Crimson lossless_peer, addr=20) connects to Peer 0 (Classic lossless_peer, addr=10)
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 1, 0, 0, 0, 0, false, false)
  ));
  // Phase 1: Fault & reconnect with msg 1801 so both peers advance connect_seq = 1
  sc += (sizeof(sc), P2(
    Op(OP_INJECT_FAULT, 1, 0, 0, 0, 0, true, false),
    Op(OP_SEND_MSG, 1, 0, 0, 1801, 0, false, false)
  ));
  // Phase 2: Peer 1 restarts with fresh CLIENT_IDENT (Peer1.cs=0; Peer0.cs stays 1 under Main!)
  sc += (sizeof(sc), P1(
    Op(OP_FORCE_REPLACE_CONN, 1, 0, 0, 0, 0, true, false)
  ));
  // Phase 3: Fault idle connection -> Peer 0 enters STANDBY (with stale cs=1), Peer 1 enters STANDBY (cs=0)
  sc += (sizeof(sc), P1(
    Op(OP_INJECT_FAULT, 1, 0, 0, 0, 0, true, false)
  ));
  // Phase 4: Peer 1 sends msg 1802 -> reconnects with cs=1 -> hits WAIT stall on idle STANDBY Peer 0!
  sc += (sizeof(sc), P2(
    Op(OP_SEND_MSG, 1, 0, 0, 1802, 0, false, false),
    Op(OP_CHECK_QUIESCE_LIVENESS, 0, 1, 4, 1802, 0, false, false)
  ));
  return sc;
}

machine TestMsgSharedStaleCsWaitMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixSharedStaleCsWait = false;
      new MsgrDriver((cfg = c, script = ScriptSharedStaleCsWait()));
    }
  }
}

machine TestMsgSharedStaleCsWaitFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptSharedStaleCsWait()));
    }
  }
}

// ============================================================================
// 19. Combined All-Fixed Stress: Classic<->Classic + Crimson<->Crimson + Classic<->Crimson
// ============================================================================
machine TestMsgAllFixedStress {
  start state Init {
    entry {
      var cCl: tMsgrCfg;
      var cCr: tMsgrCfg;
      var cIn: tMsgrCfg;
      var scCl: seq[seq[tMsgrOp]];
      var scCr: seq[seq[tMsgrOp]];
      var scIn: seq[seq[tMsgrOp]];

      // Topology 1: Classic <-> Classic full stress (workers, replace, keepalive, old msg, addr drift, shutdown)
      cCl = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                            POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      scCl += (sizeof(scCl), P3(
        Op(OP_CONNECT, 0, 1, 0, 0, 20, false, true),
        Op(OP_SEND_MSG, 0, 1, 0, 2001, 20, false, false),
        Op(OP_SEND_MSG, 1, 0, 0, 2002, 0, false, false)
      ));
      scCl += (sizeof(scCl), P3(
        Op(OP_FORCE_REPLACE_CONN, 0, 1, 0, 1, 0, false, false),
        Op(OP_SEND_KEEPALIVE, 1, 0, 0, 0, 0, false, false),
        Op(OP_INJECT_OLD_MSG_DUP, 0, 1, 1, 2, 0, false, false)
      ));
      scCl += (sizeof(scCl), P3(
        Op(OP_SEND_MSG, 0, 1, 0, 2003, 0, false, false),
        Op(OP_CLASSIC_TX_ERROR_SEND, 0, 1, 0, 2004, 0, false, false),
        Op(OP_CLASSIC_RESET_SESSION, 0, 1, 0, 0, 0, false, false)
      ));
      scCl += (sizeof(scCl), P2(
        Op(OP_INJECT_FAULT, 0, 1, 0, 0, 0, true, false),
        Op(OP_SEND_KEEPALIVE, 0, 1, 0, 0, 0, false, false)
      ));
      scCl += (sizeof(scCl), P2(
        Op(OP_CLASSIC_CLOSE_AND_REAP, 0, 1, 0, 0, 0, false, false),
        Op(OP_SEND_MSG, 0, 1, 0, 2005, 20, false, false)
      ));
      new MsgrDriver((cfg = cCl, script = scCl));

      // Topology 2: Crimson <-> Crimson full stress (shard switches, stale fault, replace order, mark_down, close)
      cCr = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                            POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      scCr += (sizeof(scCr), P3(
        Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false),
        Op(OP_SEND_MSG, 0, 1, 0, 3001, 0, false, false),
        Op(OP_CRIMSON_SHARD_SWITCH_PAIR, 0, 1, 0, 0, 0, false, false)
      ));
      scCr += (sizeof(scCr), P3(
        Op(OP_CRIMSON_REPLACE_ORDER, 0, 1, 0, 3002, 0, false, false),
        Op(OP_FORCE_REPLACE_CONN, 0, 1, 0, 1, 2, true, false),
        Op(OP_CRIMSON_STALE_FAULT_RACE, 0, 1, 0, 0, 0, false, false)
      ));
      scCr += (sizeof(scCr), P3(
        Op(OP_SEND_MSG, 0, 1, 0, 3003, 0, false, false),
        Op(OP_CRIMSON_CLOSE_DISPATCH, 0, 1, 2, 3004, 0, false, false),
        Op(OP_CRIMSON_MARK_DOWN_RACE, 0, 1, 0, 0, 0, false, false)
      ));
      new MsgrDriver((cfg = cCr, script = scCr));

      // Topology 3: Classic <-> Crimson interop stress (stale cs vs STANDBY + stateless concurrent lossy clients)
      cIn = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                            POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_STATELESS_SERVER);
      scIn += (sizeof(scIn), P2(
        Op(OP_CONNECT, 1, 0, 0, 0, 0, false, false),
        Op(OP_CONNECT, 0, 2, 0, 0, 0, true, false)
      ));
      scIn += (sizeof(scIn), P3(
        Op(OP_INJECT_FAULT, 1, 0, 0, 0, 0, true, false),
        Op(OP_SEND_MSG, 1, 0, 0, 4001, 0, false, false),
        Op(OP_INTEROP_LOSSY_COOKIE, 0, 2, 0, 0, 0, false, false)
      ));
      scIn += (sizeof(scIn), P1(
        Op(OP_FORCE_REPLACE_CONN, 1, 0, 0, 0, 0, true, false)
      ));
      scIn += (sizeof(scIn), P1(
        Op(OP_INJECT_FAULT, 1, 0, 0, 0, 0, true, false)
      ));
      scIn += (sizeof(scIn), P2(
        Op(OP_SEND_MSG, 1, 0, 0, 4002, 0, false, false),
        Op(OP_CHECK_QUIESCE_LIVENESS, 0, 1, 4, 4002, 0, false, false)
      ));
      new MsgrDriver((cfg = cIn, script = scIn));
    }
  }
}

// ============================================================================
// 19. Crimson (chaos): lossless_peer reset_session(false) + requeue_out_sent()
//     leaves out_seq > 0 after peer ResetFrame(full=false) -> skipped incoming seq
// ============================================================================
fun ScriptCrimsonLosslessSeq(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: establish Crimson lossless_peer session and exchange seq=1 both ways
  sc += (sizeof(sc), P3(
    Op(OP_CONNECT, 0, 1, 0, 1, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 1901, 0, false, false),
    Op(OP_SEND_MSG, 1, 0, 0, 1902, 0, false, false)
  ));
  // Phase 1: Peer 1 (higher addr=20) restarts with new client_cookie (in CONNECTING before its
  // CLIENT_IDENT reaches Peer 0) while Peer 0 (lower addr=10) queues msg 1903, faults, and sends
  // RECONNECT(old_cc) -> Peer 1 replies SESSION_RESET(full=false); Peer 0 calls reset_session(false)
  // leaving out_seq=1, completes CLIENT_IDENT/SERVER_IDENT (Peer 0 wins tie-break 10 < 20),
  // and transmits msg 1903 with seq=2 while Peer 1 expects seq=1!
  sc += (sizeof(sc), P3(
    Op(OP_FORCE_REPLACE_CONN, 1, 0, 1, 0, 0, true, true),
    Op(OP_SEND_MSG, 0, 1, 0, 1903, 0, false, false),
    Op(OP_INJECT_FAULT, 0, 1, 0, 0, 0, false, false)
  ));
  // Phase 2: send one more message on the newly established session (seq=2 on Main vs seq=1 on Fix)
  sc += (sizeof(sc), P1(
    Op(OP_SEND_MSG, 0, 1, 0, 1904, 0, false, false)
  ));
  return sc;
}

machine TestMsgCrimsonLosslessSeqMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixCrimsonLosslessSeq = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonLosslessSeq()));
    }
  }
}

machine TestMsgCrimsonLosslessSeqFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonLosslessSeq()));
    }
  }
}

// ============================================================================
// 20. Crimson (chaos): server_reconnect() never validates reconnect.server_cookie()
// ============================================================================
fun ScriptCrimsonServerCookie(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: establish Crimson lossless_peer session (cc=C1, sc=S1) and deliver msg 1
  sc += (sizeof(sc), P2(
    Op(OP_CONNECT, 0, 1, 0, 1, 0, false, false),
    Op(OP_SEND_MSG, 0, 1, 0, 2001, 0, false, false)
  ));
  // Phase 1: B accepts CLIENT_IDENT(C1) rotating to sc=S2, in_seq=0, but SERVER_IDENT(S2) drops
  sc += (sizeof(sc), P1(
    Op(OP_FORCE_SERVER_COOKIE_DESYNC, 0, 1, 0, 0, 0, false, false)
  ));
  // Phase 2: A sends msg 2002 on old socket -> faults, reconnects with stale sc=S1!
  sc += (sizeof(sc), P1(
    Op(OP_SEND_MSG, 0, 1, 0, 2002, 0, false, false)
  ));
  return sc;
}

machine TestMsgCrimsonServerCookieMain {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixCrimsonServerCookie = false;
      new MsgrDriver((cfg = c, script = ScriptCrimsonServerCookie()));
    }
  }
}

machine TestMsgCrimsonServerCookieFix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptCrimsonServerCookie()));
    }
  }
}

// ============================================================================
// 21. Unscripted Nondeterministic Chaos Exploration (choose(...))
// ============================================================================
machine MsgrChaosDriver {
  var net: MsgrV2Network;
  var mode: int;         // 0 = Classic, 1 = Crimson, 2 = Interop
  var bidir: bool;       // true when both peer 0 & peer 1 are LOSSLESS_PEER
  var isLossy0: bool;    // true when peer 0 is LOSSY_CLIENT
  var phasesLeft: int;
  var curPhase: int;
  var nextPayload: int;

  fun NextPayload(): int {
    nextPayload = nextPayload + 1;
    return nextPayload;
  }

  fun RandClassicOp(): tMsgrOp {
    var k: int;
    var src: int;
    var dst: int;
    var addrK: int;

    src = 0;
    dst = 1;
    if ($) {
      src = 1;
      dst = 0;
    }
    addrK = 0;
    if (src == 0 && $) {
      addrK = 20;
    }

    k = choose(10);
    if (k == 0) {
      if (!bidir) { src = 0; dst = 1; }
      return Op(OP_CONNECT, src, dst, choose(2), choose(2), addrK, $, $);
    } else if (k == 1 || k == 2) {
      return Op(OP_SEND_MSG, src, dst, 0, NextPayload(), addrK, false, false);
    } else if (k == 3) {
      return Op(OP_SEND_KEEPALIVE, src, dst, 0, 0, 0, false, false);
    } else if (k == 4) {
      return Op(OP_INJECT_FAULT, src, dst, 0, 0, 0, $, false);
    } else if (k == 5) {
      if (!bidir) { src = 0; dst = 1; }
      return Op(OP_FORCE_SERVER_COOKIE_DESYNC, src, dst, 0, 0, 0, false, false);
    } else if (k == 6) {
      if (!bidir) { src = 0; dst = 1; }
      return Op(OP_FORCE_REPLACE_CONN, src, dst, choose(2), choose(2), choose(2) + 1, $, $);
    } else if (k == 7) {
      return Op(OP_CLASSIC_SHUTDOWN, src, dst, 0, 0, 0, false, false);
    } else if (k == 8) {
      return Op(OP_CLASSIC_RESET_SESSION, src, dst, 0, 0, 0, false, false);
    } else {
      if ($) {
        return Op(OP_CLASSIC_TX_ERROR_SEND, src, dst, 0, NextPayload(), 0, false, false);
      }
      return Op(OP_CLASSIC_CLOSE_AND_REAP, src, dst, 0, 0, 0, false, false);
    }
  }

  fun RandCrimsonOp(): tMsgrOp {
    var k: int;
    var src: int;
    var dst: int;

    src = 0;
    dst = 1;
    if ($) {
      src = 1;
      dst = 0;
    }

    k = choose(10);
    if (k == 0 || k == 1) {
      return Op(OP_SEND_MSG, src, dst, 0, NextPayload(), 0, false, false);
    } else if (k == 2) {
      return Op(OP_INJECT_FAULT, src, dst, 0, 0, 0, $, false);
    } else if (k == 3) {
      if (!bidir) { src = 0; dst = 1; }
      return Op(OP_FORCE_REPLACE_CONN, src, dst, choose(3), choose(3), choose(2) + 1, $, $);
    } else if (k == 4) {
      return Op(OP_CRIMSON_SHARD_SWITCH_PAIR, 0, 1, 0, 0, 0, false, false);
    } else if (k == 5) {
      return Op(OP_CRIMSON_SOCK_SHUTDOWN_RACE, 0, 1, 0, 0, 0, $, false);
    } else if (k == 6) {
      return Op(OP_CRIMSON_MARK_DOWN_RACE, 0, 1, 0, 0, 0, false, false);
    } else if (k == 7) {
      return Op(OP_CRIMSON_STALE_FAULT_RACE, 0, 1, 0, 0, 0, false, false);
    } else if (k == 8) {
      return Op(OP_CRIMSON_REPLACE_ORDER, 0, 1, 0, NextPayload(), 0, false, false);
    } else {
      return Op(OP_CRIMSON_CLOSE_DISPATCH, 0, 1, choose(2) + 1, NextPayload(), 0, false, false);
    }
  }

  fun RandInteropOp(): tMsgrOp {
    var k: int;
    var src: int;
    var dst: int;

    src = 0;
    dst = 1;
    if ($) {
      src = 1;
      dst = 0;
    }

    k = choose(13);
    if (k == 0 || k == 1) {
      if (isLossy0 && $) {
        return Op(OP_SEND_MSG, 0, 2, 0, NextPayload(), 0, false, false);
      }
      return Op(OP_SEND_MSG, src, dst, 0, NextPayload(), 0, false, false);
    } else if (k == 2) {
      return Op(OP_SEND_KEEPALIVE, 0, 1, 0, 0, 0, false, false);
    } else if (k == 3) {
      return Op(OP_INJECT_FAULT, src, dst, 0, 0, 0, $, false);
    } else if (k == 4) {
      if (!bidir) { src = 0; dst = 1; }
      return Op(OP_FORCE_REPLACE_CONN, src, dst, choose(2), choose(3), choose(2) + 1, $, $);
    } else if (k == 5) {
      return Op(OP_CRIMSON_SHARD_SWITCH_PAIR, 0, 1, 0, 0, 0, false, false);
    } else if (k == 6) {
      return Op(OP_CRIMSON_SOCK_SHUTDOWN_RACE, 0, 1, 0, 0, 0, $, false);
    } else if (k == 7) {
      return Op(OP_CRIMSON_MARK_DOWN_RACE, 0, 1, 0, 0, 0, false, false);
    } else if (k == 8) {
      return Op(OP_CRIMSON_STALE_FAULT_RACE, 0, 1, 0, 0, 0, false, false);
    } else if (k == 9) {
      return Op(OP_CRIMSON_REPLACE_ORDER, 0, 1, 0, NextPayload(), 0, false, false);
    } else if (k == 10) {
      return Op(OP_CRIMSON_CLOSE_DISPATCH, 0, 1, choose(2) + 1, NextPayload(), 0, false, false);
    } else if (k == 11) {
      if (isLossy0) {
        return Op(OP_INTEROP_LOSSY_COOKIE, 0, 2, 0, 0, 0, false, false);
      }
      if (bidir && $) {
        return Op(OP_CRIMSON_ACCEPT_FAULT_CONNECT, 0, 1, 0, 0, 0, false, false);
      }
      return Op(OP_CLASSIC_RESET_SESSION, 0, 1, 0, 0, 0, false, false);
    } else {
      return Op(OP_CLASSIC_CLOSE_AND_REAP, 0, 1, 0, 0, 0, false, false);
    }
  }

  fun LaunchNextPhase() {
    var batch: seq[tMsgrOp];
    var nOps: int;
    var i: int;

    if (curPhase == 0) {
      // Phase 0: establish initial connection(s) with randomized lanes/drift/cross-connect
      if (mode == 0) {
        batch += (sizeof(batch), Op(OP_CONNECT, 0, 1, choose(2), choose(2), 20, false, $));
        if (bidir && $) {
          batch += (sizeof(batch), Op(OP_CONNECT, 1, 0, choose(2), choose(2), 0, false, false));
        }
      } else if (mode == 1) {
        batch += (sizeof(batch), Op(OP_CONNECT, 0, 1, choose(3), choose(3), 0, false, false));
        if (bidir && $) {
          batch += (sizeof(batch), Op(OP_CONNECT, 1, 0, choose(3), choose(3), 0, false, false));
        }
      } else {
        if (bidir && $) {
          batch += (sizeof(batch), Op(OP_CONNECT, 1, 0, choose(3), choose(2), 0, false, false));
        } else {
          batch += (sizeof(batch), Op(OP_CONNECT, 0, 1, choose(2), choose(3), 0, false, false));
        }
        if ($) {
          batch += (sizeof(batch), Op(OP_CONNECT, 0, 2, choose(2), choose(3), 0, true, false));
        }
      }
      send net, eMsgrRunPhase, (reply = this, phaseId = curPhase, ops = batch);
      return;
    }

    if (phasesLeft <= 0) {
      return;
    }
    phasesLeft = phasesLeft - 1;

    nOps = 2 + choose(3); // 2..4 concurrent chaos ops per phase
    i = 0;
    while (i < nOps) {
      if (mode == 0) {
        batch += (sizeof(batch), RandClassicOp());
      } else if (mode == 1) {
        batch += (sizeof(batch), RandCrimsonOp());
      } else {
        batch += (sizeof(batch), RandInteropOp());
      }
      i = i + 1;
    }
    send net, eMsgrRunPhase, (reply = this, phaseId = curPhase, ops = batch);
  }

  start state Run {
    entry (p: (cfg: tMsgrCfg, mode: int, bidir: bool, isLossy0: bool, phases: int)) {
      net = new MsgrV2Network(p.cfg);
      mode = p.mode;
      bidir = p.bidir;
      isLossy0 = p.isLossy0;
      phasesLeft = p.phases;
      curPhase = 0;
      nextPayload = 5000;
      LaunchNextPhase();
    }

    on eMsgrPhaseDone do (donePhaseId: int) {
      curPhase = curPhase + 1;
      LaunchNextPhase();
    }
  }
}

machine TestMsgChaosClassic {
  start state Init {
    entry {
      var c: tMsgrCfg;
      var bidir: bool;
      bidir = $;
      if (bidir) {
        c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                            POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      } else {
        c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                            POL_LOSSLESS_CLIENT, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      }
      new MsgrChaosDriver((cfg = c, mode = 0, bidir = bidir, isLossy0 = false, phases = 3));
    }
  }
}

machine TestMsgChaosCrimson {
  start state Init {
    entry {
      var c: tMsgrCfg;
      var bidir: bool;
      bidir = $;
      if (bidir) {
        c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                            POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      } else {
        c = MsgrCfgAllFixed(IMPL_CRIMSON, IMPL_CRIMSON, IMPL_CRIMSON,
                            POL_LOSSLESS_PEER, POL_STATEFUL_SERVER, POL_LOSSLESS_PEER);
      }
      new MsgrChaosDriver((cfg = c, mode = 1, bidir = bidir, isLossy0 = false, phases = 3));
    }
  }
}

machine TestMsgChaosInterop {
  start state Init {
    entry {
      var c: tMsgrCfg;
      var kind: int;
      var bidir: bool;
      var lossy0: bool;
      kind = choose(3);
      bidir = false;
      lossy0 = false;
      if (kind == 0) {
        bidir = true;
        c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                            POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_STATELESS_SERVER);
      } else if (kind == 1) {
        c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                            POL_LOSSLESS_CLIENT, POL_STATEFUL_SERVER, POL_STATELESS_SERVER);
      } else {
        lossy0 = true;
        c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CRIMSON, IMPL_CRIMSON,
                            POL_LOSSY_CLIENT, POL_STATEFUL_SERVER, POL_STATELESS_SERVER);
      }
      new MsgrChaosDriver((cfg = c, mode = 2, bidir = bidir, isLossy0 = lossy0, phases = 3));
    }
  }
}

// ============================================================================
// Historical #55851 (PR #35816 / fix PR #47301 c04256bab8):
// Cross-worker reuse_connection() calls exproto->tx_frame_asm.set_is_rev1()
// (which clears m_descs) directly on connection->center (Worker 1) while
// existing->center (Worker 0) is inside unlocked write_event() ->
// write_message() -> append_frame() -> Frame::get_buffer(tx_frame_asm),
// crashing on ceph_assert(!m_descs.empty())!
// ============================================================================
fun ScriptT_55851(): seq[seq[tMsgrOp]] {
  var sc: seq[seq[tMsgrOp]];
  // Phase 0: Establish lossless_peer session; Peer 1 accepts existing on Worker 0
  sc += (sizeof(sc), P1(
    Op(OP_CONNECT, 0, 1, 0, 0, 0, false, false)
  ));
  // Phase 1: Peer 1 actively writes a message on Worker 0 (unlocked write_message ->
  // Frame::get_buffer(tx_frame_asm)) concurrently with Peer 0 restarting and sending a fresh
  // CLIENT_IDENT accepted on Peer 1 Worker 1 -> cross-worker reuse_connection(!reconnecting)!
  sc += (sizeof(sc), P2(
    Op(OP_SEND_MSG, 1, 0, 0, 5001, 0, false, false),
    Op(OP_FORCE_REPLACE_CONN, 0, 1, 0, 1, 0, true, false)
  ));
  // Phase 2: Verify subsequent message delivery on replaced session
  sc += (sizeof(sc), P2(
    Op(OP_SEND_MSG, 1, 0, 0, 5002, 0, false, false),
    Op(OP_CHECK_QUIESCE_LIVENESS, 0, 1, 4, 5002, 0, false, false)
  ));
  return sc;
}

machine TestMsgT_55851_Post {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      c.fixClassicReuseFrameAsmRace = false;
      new MsgrDriver((cfg = c, script = ScriptT_55851()));
    }
  }
}

machine TestMsgT_55851_Fix {
  start state Init {
    entry {
      var c: tMsgrCfg;
      c = MsgrCfgAllFixed(IMPL_CLASSIC, IMPL_CLASSIC, IMPL_CLASSIC,
                          POL_LOSSLESS_PEER, POL_LOSSLESS_PEER, POL_LOSSLESS_PEER);
      new MsgrDriver((cfg = c, script = ScriptT_55851()));
    }
  }
}
