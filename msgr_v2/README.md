# `msgr_v2` — Formal P Model for Classic AsyncMessenger v2, Crimson Seastar Messenger v2, and Classic↔Crimson Interop

Models both **Classic AsyncMessenger v2** (`src/msg/async/`) and **Crimson Seastar Messenger v2** (`src/crimson/net/`), plus **Classic↔Crimson msgr2 wire interop**, synchronized against upstream `ceph/ceph` `main` (`270313dc217a6254bfa06d68d50513edf42cf472`).

## Architecture

- **`PSrc/Types.p`**: Peer implementations (`IMPL_CLASSIC`, `IMPL_CRIMSON`), msgr2 policies (`POL_LOSSLESS_PEER`, `POL_LOSSLESS_CLIENT`, `POL_LOSSY_CLIENT`, `POL_STATEFUL_SERVER`, `POL_STATELESS_SERVER`), shared wire frames (`CLIENT_IDENT`, `SERVER_IDENT`, `SESSION_RECONNECT`, `SESSION_RECONNECT_OK`, `SESSION_RESET`, `SESSION_RETRY`, `SESSION_RETRY_GLOBAL`, `WAIT`, `MESSAGE`, `ACK`, `KEEPALIVE2`, `KEEPALIVE2_ACK`), worker/shard/SMP task records, and 18 independent fix toggles (`tMsgrCfg`).
- **`PSrc/MsgrV2Network.p`**: Unified distributed msgr2 network and concurrency model:
  - **Classic AsyncMessenger v2**: Multi-worker `EventCenter` FIFO queues (Worker 0 / Worker 1), `AsyncMessenger` connection table (`conns`, `deleted_conns`, `accept_conn`, `unregister_conn`, `reap_dead`, `_lookup_conn`), `AsyncConnection` lifecycle (`STATE_SHUTTING_DOWN`, unlocked `outgoing_bl`, `center->in_thread()`), and `ProtocolV2` session/reconnect/keepalive/write/read state machine.
  - **Crimson Seastar Messenger v2**: Split `ProtocolV2` (`msgr_sid = 0`) ↔ `IOHandler` (`current_sid ∈ {0, 1, 2}`) with `proto_crosscore` sequencing, distinct Seastar SMP `_pending` and `_completed` queues, `to_new_sid()` / `cleanup_prv_shard()` shard migration, `FrameAssemblerV2` cross-core socket shutdown/replacement, `Socket` shard ownership assertions, and `SocketMessenger::mark_down()` / `mark_down_all_ports()`.
  - **Classic ↔ Crimson Wire Interop**: Classic and Crimson peers exchange the exact same `tWireFrame` messages over per-socket FIFO TCP channels with fault injection, simultaneous replacement, and tie-breaking.
- **`PSpec/Specs.p`**: `spec MsgrV2Safety` observing:
  - `eMsgrSpecAbort`: Fatal assertion/abort freedom (`center->in_thread()`, `maybe_prv_shard_states == nullptr`, `protocol_is_connected == false`, `this_shard_id == get_shard_id`, `do_out_dispatch` transient errors, lossless `execute_ready` cookie invariant).
  - `eMsgrSpecSeqViolation`: Session cookie and message sequence monotonicity (`skipped incoming seq`, `server_cookie` incarnation consistency).
  - `eMsgrSpecMsgLossOrDup`: Delivery integrity (no dead zombie `_lookup_conn` drops, no stateless lossy client collision teardown, no silent drops on replace).
  - `eMsgrSpecOrderViolation`: Dispatcher callback ordering (`ms_handle_remote_reset < ms_handle_accept`, updated features visible in `ms_handle_accept`, `ms_dispatch` completion before `ms_handle_reset`, lossy replace `reset < accept`).
  - `eMsgrSpecLiveness`: Progress / stall freedom (no `READ_MESSAGE_COMPLETE` RX wedge or throttler leak, no `STANDBY`/`READY` keepalive stall, no graceful shutdown ACK-drain wedge, no stale `connect_seq` `WAIT` stall against idle `STANDBY`).
  - `eMsgrSpecRaceOrUaf`: Cross-worker / cross-shard race and memory safety (no `unregister_conn` on live replacing `NONE` connection, no `write_message` manual `m->put()` double-free, no unlocked `outgoing_bl` race, no cross-shard `Socket::shutdown`/`Socket::close`).
  - `eMsgrSpecMetaCorrupt`: Session metadata consistency (no cross-worker `reuse_connection` wiping `auth_meta`/`comp_meta`, no stale `notify_out_fault` corrupting `io_states` or tearing down a new `READY` session).
- **`PTst/Tests.p` & `PTst/TestCases.p`**: 37 test cases — 18 paired `Main` (upstream `270313dc217`) vs `Fix` scenarios plus `tcMsgAllFixedStress` exercising Classic↔Classic, Crimson↔Crimson, and Classic↔Crimson concurrently with all 18 fixes enabled.

## Verification

```bash
./octostrange check-names
./run.sh msgr_v2 5000 4
./run.sh msgr_v2 20000 4
```

## Modeled Upstream Defects (`ceph/ceph` `main @ 270313dc217`)

### Classic AsyncMessenger v2 (9 Pairs)

| # | Test Pair | Upstream Site (`270313dc217`) | Defect & Fix |
|---|---|---|---|
| 1 | `tcMsgClassicServerCookieMain` / `Fix` | `src/msg/async/ProtocolV2.cc:2614-2636` | `handle_reconnect()` checks `client_cookie` and `exproto->server_cookie == 0` but never validates `exproto->server_cookie == reconnect.server_cookie()`, splicing distinct incarnations with divergent seqs. Fix: reject mismatched `server_cookie` with `SESSION_RESET(full=policy.resetcheck)`. |
| 2 | `tcMsgClassicReuseMetaWipeMain` / `Fix` | `src/msg/async/ProtocolV2.cc:262-282,2842,2863-2864,2911-2912,2974` | Cross-worker `reuse_connection()` queues async `reset_recv_state()` on Worker A then immediately sets `auth_meta`/`comp_meta` on Worker B; Worker A executes `reset_security()`/`reset_compression()` afterward, wiping negotiated metadata. Fix: assign `auth_meta`/`comp_meta` inside `deactivate_existing` after `reset_recv_state`. |
| 3 | `tcMsgClassicCenterAffinityMain` / `Fix` | `src/msg/async/ProtocolV2.cc:484-491,2917-2927`, `AsyncConnection.cc:345,818-844` | `send_keepalive()` and `shutdown()` lack `!replacing && can_write` guard, queuing `write_handler`/timer onto old Worker A while `deactivate_existing` switches `center` to Worker B, hitting `ceph_assert(center->in_thread())`. Fix: guard on `!replacing` and re-dispatch on center migration. |
| 4 | `tcMsgClassicLosslessSeqMain` / `Fix` | `src/msg/async/ProtocolV2.cc:228-249,2066-2075,2614-2622,2982-2984`, `src/crimson/net/ProtocolV2.cc:799-810,919-935,1659-1665` | Under `lossless_peer` (`resetcheck == false`), `send_server_ident()` calls `discard_requeued_up_to(out_seq, 0)` returning non-zero `out_seq` when `out_queue[HIGHEST]` is non-empty, and `handle_session_reset(false)` never resets `out_seq = 0`, causing `skipped incoming seq`. Fix: reset `out_seq = 0` on fresh `SERVER_IDENT` / `SESSION_RESET(false)` while preserving requeued messages. |
| 5 | `tcMsgClassicOldMsgWedgeMain` / `Fix` | `src/msg/async/ProtocolV2.cc:493-518,1470,1504-1514` | Receiving an old/duplicate `MESSAGE` (`seq <= in_seq`) returns `nullptr` leaving `state == READ_MESSAGE_COMPLETE` (unhandled in `read_event()`), permanently wedging RX and leaking `dispatch_throttler`. Fix: call `reset_throttle()`, set `state = READY`, and continue reading frames. |
| 6 | `tcMsgClassicKeepaliveLostMain` / `Fix` | `src/msg/async/ProtocolV2.cc:760-765,788-791,1363-1369` | `is_queued()` and `ready()` ignore `keepalive == true`, leaving `send_keepalive()` permanently stalled in `STANDBY` or unsent after handshake. Fix: include `keepalive` in `is_queued()` and `ready()` wakeup checks. |
| 7 | `tcMsgClassicAcceptUnregMain` / `Fix` | `src/msg/async/ProtocolV2.cc:3015-3039` | Unlocked `accept_conn()` window in `send_server_ident()` allows concurrent `reuse_connection()` to set `state = NONE, replacing = true`; resuming thread calls `unregister_conn()` on the live replaced connection. Fix: only unregister when `state == CLOSED`. |
| 8 | `tcMsgClassicWriteRaceUafMain` / `Fix` | `src/msg/async/ProtocolV2.cc:164-179,561-564,615-645,689-712`, `AsyncConnection.cc:424-529` | Write/shutdown data-path hazards: (a) `write_message()` manual `m->put()` on `TxHandlerError`; (b) unlocked `write_event()` racing `reset_session()` `outgoing_bl.clear()`; (c) `handle_message_ack()` stopping at `max_pending` stranding `sent`; (d) `AsyncConnection::process()` omitting `STATE_SHUTTING_DOWN`. Fix: remove manual `m->put()`, warp `outgoing_bl.clear()` to owner worker, drain `sent` fully, and handle `STATE_SHUTTING_DOWN`. |
| 9 | `tcMsgClassicAddrDriftMain` / `Fix` | `src/msg/async/ProtocolV2.cc:2190-2198`, `AsyncMessenger.cc:872,1207-1216`, `AsyncMessenger.h:349-358` | `handle_server_ident()` mutates `peer_addrs` from subset to full without re-keying `conns`; after close + `reap_dead()`, `_lookup_conn(subset)` permanently returns the dead `CLOSED` zombie connection. Fix: re-key `conns` on `peer_addrs` mutation / track map key independently. |

### Crimson Seastar Messenger v2 & Cross-Core `ProtocolV2`↔`IOHandler` (7 Pairs)

| # | Test Pair | Upstream Site (`270313dc217`) | Defect & Fix |
|---|---|---|---|
| 10 | `tcMsgCrimsonShardCleanupMain` / `Fix` | `src/crimson/net/io_handler.cc:674-685,749-790` | `to_new_sid()` fires `cleanup_prv_shard()` in the background before returning; back-to-back migration trips `ceph_assert_always(maybe_prv_shard_states == nullptr)`. Fix: await `cleanup_prv_shard()` before completing `to_new_sid()`. |
| 11 | `tcMsgCrimsonProtoConnMain` / `Fix` | `src/crimson/net/io_handler.cc:384-398,725-738`, `src/crimson/net/ProtocolV2.cc:1917-1942,2089-2180` | `dispatch_accept()` sets `protocol_is_connected = true` while `io_state == delay`; fault before `open` leaves it `true`, causing next `dispatch_connect()` to abort on `ceph_assert_always(protocol_is_connected == false)`. Fix: clear `protocol_is_connected = false` on `delay`/`drop` transitions. |
| 12 | `tcMsgCrimsonSockShutdownMain` / `Fix` | `src/crimson/net/FrameAssemblerV2.cc:190-221`, `src/crimson/net/ProtocolV2.cc:2111-2119`, `src/crimson/net/Socket.cc:245,267` | `FrameAssemblerV2::shutdown_socket<true>` captures `[this]` racing `replace_shutdown_socket()`, and `trigger_replacing()` calls `mover.socket->close()` on `msgr_sid` without `smp::submit_to`. Fix: capture socket ref by value and route `close()` to the owning shard. |
| 13 | `tcMsgCrimsonMarkDownRaceMain` / `Fix` | `src/crimson/net/SocketMessenger.h:167-178`, `SocketMessenger.cc:286-290`, `io_handler.cc:303-305` | `mark_down()` / `mark_down_all_ports()` submits directly to `conn->get_shard_id()` without shard-recheck, racing `to_new_sid()` and aborting on `this_shard_id == get_shard_id`. Fix: shard-recheck retry loop. |
| 14 | `tcMsgCrimsonStaleFaultMain` / `Fix` | `src/crimson/net/ProtocolV2.cc:290-311,2186-2207`, `io_handler.cc:1018-1027` | Unversioned `notify_out_fault()` arriving on SMP `_pending` after `trigger_replacing()` completes via `_completed` overwrites `io_states`, tears down a new `READY` session, or asserts in `WAIT`. Fix: stamp `notify_out_fault()` with monotonic `session_gen`/`open_epoch`. |
| 15 | `tcMsgCrimsonReplaceOrderMain` / `Fix` | `src/crimson/net/ProtocolV2.cc:2085-2163`, `io_handler.cc:511-520,796-803` | `trigger_replacing()` invokes `dispatch_accept()` before `reset_session(true)` and feature updates, inverting `remote_reset`/`accept` order and silently dropping messages sent inside `ms_handle_accept`. Fix: update features and call `reset_session(true)` before `dispatch_accept()`. |
| 16 | `tcMsgCrimsonCloseDispatchMain` / `Fix` | `src/crimson/net/io_handler.cc:453-495,997-1005,1314-1352`, `src/crimson/net/ProtocolV2.cc:1879-1919` | `wait_io_exit_dispatching()` releases `proto_crosscore` early before `in_exit_dispatching` (`ms_handle_reset` races active `ms_dispatch`), lossy replace dispatches `accept` before `reset`, and `do_out_dispatch()` aborts on `ETIMEDOUT`/`EHOSTUNREACH`/`TxHandlerError`. Fix: await dispatching exit, serialize lossy replace, and handle transient errors cleanly. |

### Classic ↔ Crimson Interop & Shared Protocol (2 Pairs + Stress)

| # | Test Pair | Upstream Site (`270313dc217`) | Defect & Fix |
|---|---|---|---|
| 17 | `tcMsgInteropLossyCookieMain` / `Fix` | Classic `src/msg/async/ProtocolV2.cc:1976-1978,2491-2495`, Crimson `src/crimson/net/ProtocolV2.cc:1494,1514-1523,1857,2211` | Classic `lossy_client` sends `client_cookie = 0` causing Crimson lossless `execute_ready()` to abort, and Crimson ignores `register_lossy_clients = false` on `stateless_server`, tearing down concurrent lossy clients. Fix: reject `client_cookie == 0` on lossless policy and honor `register_lossy_clients == false`. |
| 18 | `tcMsgSharedStaleCsWaitMain` / `Fix` | Crimson `src/crimson/net/ProtocolV2.cc:1396,1696-1715,1949-1999`, Classic `src/msg/async/ProtocolV2.cc:2659-2679,2778-2781,2979-3050` | Under `lossless_peer` (`resetcheck == false`), replacing via fresh `CLIENT_IDENT` never resets `connect_seq = 0`, leaving stale `cs = 1` vs `0`; next fault puts idle peer in `STANDBY` and sends `WAIT` (15-second stall). Fix: reset `connect_seq = 0` in `send_server_ident()` and accept reconnect when existing is in `STANDBY`. |
| 19 | `tcMsgAllFixedStress` | All above | Combined stress test across Classic↔Classic, Crimson↔Crimson, and Classic↔Crimson pairs with all 18 fixes enabled. |
