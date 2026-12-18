# OctoStrange Deterministic SyncPoint Latches & Fault Injectors

[`octostrange_sync_point.h`](octostrange_sync_point.h) provides zero-dependency,
RocksDB-`SyncPoint`-inspired **deterministic barrier / dependency latches and
one-shot errno injection** for Ceph RGW — without modifying
`src/common/options/rgw.yaml.in` (so incremental `ninja radosgw` stays ~10–20s).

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

`./octostrange vstart prep` automatically copies `octostrange_sync_point.h` into
`<worktree>/src/rgw/octostrange_sync_point.h`. Include it in the 1–2 `.cc` files
under test:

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

## Plan File Format (`OCTOSTRANGE_SYNC_CONFIG`)

```text
timeout_ms 5000

# Park hit #1 of write_meta_before_head until set_olh_after finishes:
dep rgw_olh_after_set -> rgw_write_meta_before_head#1

# Two-way rendezvous barrier (both threads pause until both arrive):
barrier rgw_head_write_race 2

# One-shot errno injection (-110 = -ETIMEDOUT, -5 = -EIO):
fail rgw_index_complete#1 -110
```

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
