# `objecter_client` — Formal P Model for Ceph RADOS Objecter Client Correctness

Models Ceph's RADOS `Objecter` client (`src/osdc/Objecter.{h,cc}`, `src/osdc/SplitOp.{h,cc}`, `src/msg/async/ProtocolV2.h`, `src/osd/Session.cc`, and `src/common/ceph_timer.h`) against upstream `ceph/ceph` `main` (`270313dc217a6254bfa06d68d50513edf42cf472`).

## Architecture (`PSrc/`)

- **`ObjecterCluster` + concurrent `ObjWorker` threads**: Models concurrent client threads, OSD reply handlers, monitor `CB_Op_Map_Latest` / `CB_Linger_Map_Latest` callbacks, multi-epoch `handle_osd_map()` updates, Asio `op_post_split_op_complete` / `op_cancellation` continuations, `ProtocolV2::out_queue` priority-ordered wire draining (`std::greater<int>`), OSD `Session::check_backoff` / `ack_backoff`, `Objecter::tick()`, and `ceph::timer::timer_thread`'s unlocked callback window.
- **Real Lock Semantics**: Explicit shared/unique `Objecter::rwlock`, per-session `OSDSession::lock` (`osd_sessions`, `homeless_session`, `splitop_session`) with lock-ownership / double-unlock (`EPERM`) checks, and `ceph::timer::lock` with waitqueues and instant deadlock detection.
- **Fine-grained Upstream Anchors**: `65` `// @ceph-anchor <path>:<symbol>` comments across `PSrc/Types.p` and `PSrc/ObjecterCluster.p` verified against `ceph/ceph` `main @ 270313dc217a6254bfa06d68d50513edf42cf472`.

## Verification Summary (`./run.sh objecter_client 20000 4`)

- **29 / 29 test cases match `expect.txt` at 20,000 PCT-3 schedules** (`14` upstream `Main` violations + `14` paired `Fix` witnesses + `1` combined `tcObjAllFixedStress` scenario; `0 UNEXPECTED`, `0 WRONG-FAILURE`).
- **`./octostrange check-names objecter_client`**: `0 prefix collisions, expect.txt matches PTst/`.

## Properties Checked (`PSpec/Specs.p`)

- **`ObjecterSafety`**:
  - **Abort / Crash Freedom (`eObjSpecAbort`)**: No `EPERM` double-unlock of session locks (`subsystem_cancel`), no `ceph_assert(pi)` crash on deleted pools (`~ECSplitOp`), no `ceph_assert(op->session)` crash (`need_resend_linger`), no `nullptr` `info->session` dereference (`_linger_cancel`), no `_finish_op` `check_latest_map_ops` assertion failure, no migration redirect `ceph_assert(found)` crash, and no `NULL` `c->session` dereference (`command_op_cancel`).
  - **Data-Race & Memory Safety (`eObjSpecDataRace`)**: No unlocked `check_latest_map_ops.find()` racing `rwlock` writers, no unlocked `osdmap` dereference in `ECSplitOp::assemble_buffer_read()`, no stale `pg_pool_t* pi` or freed `sub_op` dereference across `SplitOp::create()` relocks, and no raw `CommandOp*` UAF/data race across `ceph::timer`'s unlocked callback execution window.
  - **Inflight Accounting (`eObjSpecAccounting`)**: `num_in_flight` and `inflight_ops` must never underflow on `-EAGAIN`/redirect resubmission and must return cleanly to `0` at quiescence (no `_finish_unsent_op` leak).
  - **Protocol Safety (`eObjSpecSafety`)**: Ops must never be sent or orphaned when a pool has `FLAG_EIO`; `handle_osd_backoff(UNBLOCK)` must never bypass `op->target.paused` (`PAUSERD`/`PAUSEWR`/`FULL`/`epoch_barrier`); Asio `op_cancellation` must never report `SUCCESS` (`osdcode(+125)`); and `op_cancel_writes()` must cancel writes in `homeless_session`.
  - **Liveness & Deadlock Freedom (`eObjSpecLiveness`)**: No `rwlock` deadlock in `subsystem_cancel()` on `splitop_session`, no missed child cancel or lost timeout deadline in `SplitOp::create()` / redrive, and no permanent `MOSDOp` drop via `ACK_BLOCK` priority inversion in `ProtocolV2::out_queue`.
  - **Linger / Watch Callback Contract (`eObjSpecCallback`)**: `_check_linger_pool_eio()` must report `pool_eio` (not `pool_dne`); stale `_linger_reconnect()` must not clear `last_error` or trigger duplicate `watch_error`; failed `_linger_commit()` must not set `registered = true`; and `_linger_cancel()` must cancel pending `check_latest_map_lingers`.

## Modeled Upstream Defects (`ceph/ceph` `main @ 270313dc217`)

| # | Test Pair | Code Site (`270313dc217`) | Spec Event | Defect Summary |
|---|---|---|---|---|
| 1 | `tcObjFinishMapCheckRaceMain` / `Fix` | `Objecter.cc:4309,4376,3815,2512,1639` | `eObjSpecDataRace` | `handle_osd_op_reply` / `op_post_split_op_complete` drops `rwlock` before `complete_op_reply` → `_finish_op()` calls `check_latest_map_ops.find()` concurrently with `CB_Op_Map_Latest` / `_send_op_map_check`. |
| 2 | `tcObjInflightUnderflowMain` / `Fix` | `Objecter.cc:2567-2579,2635-2639,4290-4306,4368,2517-2521,3839-3842` | `eObjSpecAccounting` | `-EAGAIN`/redirect decrements `num_in_flight` while `inflight_accounted` stays `true` (underflow to `UINT_MAX` on completion); SplitOp `-EAGAIN` → `POOL_EIO` leaks `num_in_flight` in `_finish_unsent_op`. |
| 3 | `tcObjSubsysCancelCrashMain` / `Fix` | `Objecter.cc:2942-2967,2871-2889` | `eObjSpecAbort` / `eObjSpecLiveness` | `subsystem_cancel()` omits `sl.lock()` on `homeless_session`/`splitop_session` (`EPERM` double-unlock), and `op_cancel(splitop_session)` leaves parent op while holding unique `rwlock` blocking `op_post_split_op_complete`. |
| 4 | `tcObjSplitAssembleRaceMain` / `Fix` | `SplitOp.h:557-559`, `SplitOp.cc:77-78,136-137`, `Objecter.cc:4309,4384-4395,1376,1388` | `eObjSpecDataRace` / `eObjSpecAbort` | `~ECSplitOp()` → `assemble_buffer_read()` reads `objecter.osdmap->get_pg_pool()` outside `rwlock` racing `handle_osd_map()` and crashes `ceph_assert(pi)` on pool deletion. |
| 5 | `tcObjSplitCreateRelockMain` / `Fix` | `SplitOp.cc:1209,1323-1364`, `Objecter.cc:2498-2524,2553,2763,2832` | `eObjSpecDataRace` / `eObjSpecLiveness` | `SplitOp::create()` retains raw `pi` across `_op_submit` relock, dereferences `sub_op` post-submit, publishes parent op before `tids` are populated, and `-EAGAIN` redrive skips `_maybe_arm_op_timeout`. |
| 6 | `tcObjMultiEpochLingerMain` / `Fix` | `Objecter.cc:1234-1254,1323,1528-1536` | `eObjSpecAbort` | Multi-epoch `handle_osd_map()` appends raw `LingerOp*` to `need_resend_linger` on epoch 1, then `_linger_cancel()` nulls `op->session` and puts ref on epoch 2 (`POOL_EIO`/`POOL_DNE`) → `ceph_assert(op->session)` / UAF. |
| 7 | `tcObjLingerEioNullMain` / `Fix` | `Objecter.cc:988-996,1913-1928,870-874` | `eObjSpecCallback` / `eObjSpecAbort` | `linger_watch`/`linger_notify` on a `FLAG_EIO` pool hits `_check_linger_pool_eio()` (returning `pool_dne`) and leaves `info->session == nullptr`, crashing caller's `linger_cancel()`. |
| 8 | `tcObjPoolEioMapCheckMain` / `Fix` | `Objecter.cc:1784-1813,3815,2772-2773,1477-1483` | `eObjSpecAbort` / `eObjSpecSafety` | `_check_op_pool_eio()` omits `_op_cancel_map_check(op)` (aborting in `_finish_op`); `_op_submit` relock and `handle_osd_map` `need_resend` ignore `RECALC_OP_TARGET_POOL_EIO`. |
| 9 | `tcObjBackoffBypassPauseMain` / `Fix` | `Objecter.cc:4468-4479,3862` | `eObjSpecSafety` | `handle_osd_backoff(UNBLOCK)` calls `_send_op()` without checking `!op->target.paused`, bypassing `PAUSERD`/`PAUSEWR`/`FULL`/`epoch_barrier`. |
| 10 | `tcObjBackoffPrioInvertMain` / `Fix` | `Objecter.cc:4434-4439,3883-3886`, `ProtocolV2.h:103`, `Session.cc:80-108` | `eObjSpecLiveness` | `MOSDBackoff(ACK_BLOCK)` is queued at priority `63` while high-priority `MOSDOp` (`196`) overtakes it in `out_queue` after `UNBLOCK`; OSD `STATE_DELETING` backoff drops the op permanently. |
| 11 | `tcObjLingerReconnectMain` / `Fix` | `Objecter.cc:694-712,761-776,866-885,1036-1044,1839-1870,2388` | `eObjSpecCallback` | Stale `_linger_reconnect()` clears `last_error` (duplicate `watch_error`), failed `_linger_commit()` sets `registered = true`, and `_linger_cancel()` omits `_linger_cancel_map_check()`. |
| 12 | `tcObjMigrationRelockMain` / `Fix` | `Objecter.cc:2762-2779,4213-4239` | `eObjSpecAbort` | `_op_submit()` relock checks only `orig_epoch != osdmap->get_epoch()`, missing same-epoch `pool_migration_watermarks` advance → redirect sees `hobj < previous_watermark` → `ceph_assert(found)` crash. |
| 13 | `tcObjTimerRawPtrUafMain` / `Fix` | `Objecter.cc:5831-5837,5944-5955`, `ceph_timer.h:126-135` | `eObjSpecDataRace` / `eObjSpecAbort` | `submit_command()` timeout lambda captures raw `CommandOp*` (`c->session`) across `ceph::timer`'s unlocked callback window racing `_finish_command()` / `close_session()`. |
| 14 | `tcObjAsioCancelSuccessMain` / `Fix` | `Objecter.cc:200-202,2711-2718,2894,3056-3096` | `eObjSpecSafety` | Asio `op_cancellation` passes positive `+125` (`operation_aborted`) so `osdcode(+125)` returns `SUCCESS`; `op_cancel_writes()` skips `homeless_session` so canceled writes execute after PG recovery. |
| 15 | `tcObjAllFixedStress` | All 14 fixes combined | All specs | 4-phase concurrent stress test exercising ops, splits, multi-epoch maps, migration, backoffs, lingers, commands/timers, and cancellations under all 14 fixes. |
