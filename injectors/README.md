# OctoStrange Deterministic SyncPoint Latches & Fault Injectors

OctoStrange provides two zero-schema-edit, RocksDB-`SyncPoint`-inspired **deterministic barrier / dependency latch and fault-injection headers** (no `rgw.yaml.in` / `osd.yaml.in` edits, keeping incremental `ninja radosgw` / `ninja crimson-osd` rebuilds fast):

- **[`octostrange_sync_point.h`](octostrange_sync_point.h)** — Boost.Asio (`optional_yield`) and `std::thread` latch header for **Ceph RGW** and **Classic OSD**.
- **[`octostrange_seastar_sync_point.h`](octostrange_seastar_sync_point.h)** — Seastar-native cooperative coroutine latch header (`seastar::future<>` + `seastar::sleep()`) for **Crimson OSD** and **SeaStore** (never blocks a Seastar reactor thread).

Both headers emit the same JSONL witness schema verified by `./octostrange witness <plan> <witness.jsonl>`.

## Why SyncPoint Latches Matter for Sound CEGAR

In a concurrent storage system, `sleep()`-based reproducers make a failed
repro ambiguous: did real Ceph C++ prevent the interleaving, or did the sleep
window just miss?

With deterministic `dep <before> -> <after>` latches and JSONL witness logs:
- **`ENFORCED` + bug observed** → deterministic **`CONFIRMED_BUG`**
- **`ENFORCED` + invariant held** → sound **`HELD_MODEL_SPURIOUS`** (the exact
  interleaving ran and C++ rejected/prevented it → safe to refine the P model)
- **`LOCK_BLOCKED`** (`after` parked and timed out waiting for `before`) →
  strong evidence of a real C++ mutex/RADOS lock serializing the two paths →
  refine the P model to include that lock
- **`UNREACHED`** (planned hooks or faults never executed) → **blocks**
  unsound model refinement and routes to `INJECTOR_GAP` / `INJECTOR_TUNE`

## Drop-in Instrumentation

`./octostrange vstart prep` automatically installs:
- `injectors/octostrange_sync_point.h` -> `<worktree>/src/rgw/octostrange_sync_point.h`
- `injectors/octostrange_seastar_sync_point.h` -> `<worktree>/src/crimson/osd/octostrange_seastar_sync_point.h`

### RGW / Boost.Asio (`octostrange_sync_point.h`)

```cpp
#include "octostrange_sync_point.h"

// Park/signal without blocking Boost.Asio worker threads:
OCTO_SYNC_POINT_YIELD("rgw_write_meta_before_head", obj.key.name, y);

// Park/signal + optional one-shot negative errno injection:
if (int octo_rc = OCTO_SYNC_INJECT_YIELD("rgw_index_complete", obj.key.name, y);
    octo_rc != 0) {
  return octo_rc;
}
```

For synchronous paths without `optional_yield y`, use `OCTO_SYNC_POINT(name, key)`
and `OCTO_SYNC_INJECT(name, key)`.

### Crimson OSD / Seastar (`octostrange_seastar_sync_point.h`)

```cpp
#include "crimson/osd/octostrange_seastar_sync_point.h"

// Inside a Seastar coroutine (yields cooperatively without stalling the reactor):
co_await interruptor::make_interruptible(
    OCTO_CR_SYNC("cr_after_can_serve_read", m->get_hobj().oid.name));

// Inside a non-coroutine continuation chain:
return OCTO_CR_SYNC("pct_before_dispatch", fmt::format("{}", req->get_map_epoch()))
    .then([this] { /* ... */ });

// Synchronous non-blocking signal-only hook:
OCTO_CR_SIGNAL("repop_after_clear_obc", req->poid.oid.name);

// One-shot named action hook (e.g. simulate client TCP disconnect):
if (OCTO_CR_ACTION("drop_conn", "cr_before_send_reply", m->get_hobj().oid.name)) {
  get_foreign_connection().mark_down();
  co_return;
}

// Cooperative latch + optional negative errno injection:
if (int rc = co_await OCTO_CR_INJECT("seastore_write_header", "cbj"); rc != 0) {
  /* handle injected error */
}
```

When `OCTOSTRANGE_SYNC_CONFIG` is unset, every `OCTO_CR_*` call reduces to a single atomic load no-op.

## Plan File Format (`OCTOSTRANGE_SYNC_CONFIG`)

```text
timeout_ms 8000

# Park hit #1 of write_meta_before_head until set_olh_after finishes:
dep rgw_olh_after_set -> rgw_write_meta_before_head#1

# Two-way rendezvous barrier (both fibers/threads pause until both arrive):
barrier rgw_head_write_race 2

# Cooperative scheduling delay (Seastar / Crimson):
delay repop_in_do_txn@obj_slow 5000

# One-shot errno injection (-110 = -ETIMEDOUT, -5 = -EIO):
fail rgw_index_complete#1 -110

# One-shot named action (e.g. drop client connection before reply):
action drop_conn cr_before_send_reply@obj_err

# Simulate abrupt daemon crash (_exit(137)):
crash rgw_role_after_name#1
```

Set `OCTOSTRANGE_SYNC_DIR=/path/to/dir` to mirror cleared dependency tokens across separate processes (e.g., `radosgw-admin` <-> `radosgw`, or across multiple `crimson-osd` daemons).

Selectors support:
- `<point>` — any hit
- `<point>#<N>` — N-th global hit (1-based; disambiguates concurrent calls to the same function)
- `<point>@<key>` — hits matching `key` (e.g. S3 object name)
- `<point>#<N>@<key>` — N-th hit for `key`

## Canonical RGW Hook Names

| Hook Name | Typical Ceph C++ Placement | P Model Correspondence |
|---|---|---|
| `rgw_write_meta_before_head` | `RGWRados::Object::Write::_do_write_meta` (just before head `operate`) | `rgw_overwrite` `eHeadWrite` |
| `rgw_write_meta_after_head` | `_do_write_meta` (immediately after head write succeeds) | `rgw_overwrite` `eHeadWritten` |
| `rgw_write_meta_before_gc` | `_do_write_meta` (before `send_gc` / GC defer) | `rgw_overwrite` `eSendGc` |
| `rgw_index_complete` | `RGWRados::Object::Write::_do_write_meta` / `complete_atomic_modification` | `rgw_overwrite` `eIndexComplete` |
| `rgw_index_cancel` | `cancel_atomic_modification` / `cancel_prepared` | `rgw_overwrite` `eIndexCancel` |
| `rgw_mp_before_write_meta` | `RadosMultipartUpload::complete` (before `write_meta`) | `rgw_overwrite` MP `eHeadWrite` |
| `rgw_mp_before_clear_tag` | `RadosMultipartUpload::complete` (before clearing `RGW_ATTR_MP_COMPLETION_TAG`) | `rgw_overwrite` `eMetaMarkCas` clear |
| `rgw_mp_before_meta_delete` | `RadosMultipartUpload::complete` (before deleting meta object) | `rgw_overwrite` `eMetaDelete` |
| `rgw_mp_abort_before_gc` | `RadosMultipartUpload::abort` (after `check_completed` / before GC) | `rgw_overwrite` Abort GC |
| `rgw_olh_after_read` | `transition_obj` / `write_cloud_tier` / `restore_obj_from_cloud` / `rewrite_obj` (after reading head/OLH) | `rgw_olh` `eReadOlh` |
| `rgw_olh_before_set` | `RGWRados::set_olh` (before `apply_olh_log`) | `rgw_olh` `eSetOlh` |
| `rgw_olh_after_set` | `RGWRados::set_olh` (after `set_olh` succeeds) | `rgw_olh` `eSetOlhRc` |

## Canonical Crimson OSD Hook Names (`octostrange_seastar_sync_point.h`)

| Hook Name | Typical Ceph C++ Placement (`src/crimson/osd/`) | P Model Correspondence (`crimson_osd_pipeline`) |
|---|---|---|
| `repop_after_clear_obc` | `pg.cc`: `PG::handle_rep_op` (immediately after `log_operation` / `clear_repop_obc`) | `tcOsdReplicaReadMain` |
| `repop_in_do_txn` | `pg.cc`: `PG::handle_rep_op` (just before `with_store_do_transaction`) | `tcOsdReplicaReadMain`, `tcOsdCommittedToMain`, `tcOsdReqCommittedMain`, `tcOsdPrematureLcodMain` |
| `repop_after_lcod` | `pg.cc`: `PG::handle_rep_op` (immediately after `update_last_complete_ondisk`) | `tcOsdPrematureLcodMain` |
| `logmissing_before_send_reply` | `pg.cc`: `PG::do_update_log_missing` (just before `conn->send(reply)`) | `tcOsdStaleLogMissMain` |
| `cr_after_can_serve_read` | `osd_operations/client_request.cc`: `with_pg_process_interruptible` (after `can_serve_read` on replica read) | `tcOsdReplicaReadMain` |
| `cr_after_load_obc` | `osd_operations/client_request.cc`: `process_op` (after `obc_loader.load_and_lock`) | `tcOsdReplicaReadMain`, `tcOsdCloneLockMain` |
| `cr_after_exec_before_submit` | `osd_operations/client_request.cc`: `do_process` (after `run_executer`, before submit/reply) | `tcOsdRequeueOutdataMain` |
| `cr_before_send_reply` | `osd_operations/client_request.cc`: `do_process` (just before `send_with_throttling`, paired with `action drop_conn`) | `tcOsdReqCommittedMain` |
| `snaptrim_in_wait_repop` | `osd_operations/snaptrim_event.cc`: `SnapTrimObjSubEvent::start` (inside `wait_repop`) | `tcOsdCloneLockMain` |
| `recover_before_with_obc` | `replicated_recovery_backend.cc`: `recover_object` (before `obc_loader.with_obc`) | `tcOsdRecovLeakMain` |
| `primary_in_do_txn` | `replicated_backend.cc`: `submit_transaction` (before `with_store_do_transaction`) | `tcOsdCommittedToMain`, `tcOsdReqCommittedMain` |
| `pct_before_dispatch` | `osd_operations/pgpct_request.cc`: `PGPCTRequest::with_pg` (before `with_interruption`) | `tcOsdStalePctMain` |
