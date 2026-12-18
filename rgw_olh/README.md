# RGW OLH & null-version duality: a P model

Models a single key in a versioned or versioning-suspended bucket where the
null version's head RADOS object (`""`) also carries the OLH xattrs
(`RGW_ATTR_OLH_*`), alongside separate versioned instance heads.

## What is modelled

- **`RGWObjectCtx` per-`(key, instance)` state cache:** `CTX_NULL` (`"null"`)
  vs `CTX_EMPTY` (`""`). Clearing `obj.key.instance` from `"null"` to `""`
  without copying the cached `RGWObjStateManifest` causes `write_meta()` to
  miss the cache, re-read the live head, and guard against the live head's tag
  instead of the tag that was read (PR #74094).
- **OLH xattr preservation across head resets:** `remove_rgw_head_obj()`
  preserves on-disk `RGW_ATTR_OLH_*` xattrs while resetting null-version data,
  so any caller that passes read head attrs back to `write_meta()` without
  calling `erase_olh_attrs()` overwrites concurrent versioned PUTs or delete
  markers (PR #74758).
- **Sibling callers covered:** `transition_obj`, `write_cloud_tier`,
  `restore_obj_from_cloud`, `handle_obj_expiry`, `rewrite_obj`, and `copy_obj`.
- **Bug Scrub cluster (conditional creates, suspended self-copy, OLH log & relink):**
  - `#72118 × #74065`: concurrent conditional `If-None-Match: *` versioned creates
    (raw `#72118` dangling head data deletion, `#72118 + #74065` 500 + leaked unlinked
    version head/tail, and clean `cleanupRefusedInst` fix).
  - `#72118` pure OLH head unguarded in versioning-suspended bucket (`If-None-Match: *`
    concurrent write destroys winner's 200 OK object vs `cmpxattr(ID_TAG == "")` fix).
  - `#72101`: versioning-suspended self-copy `key[""] -> key[""]` over non-null current
    version `v1` falsely entering `copy_itself` and failing 500 after 3 retries vs
    comparing `dest_obj == resolved_src_obj`.
  - `#72945`: `execute_olh_log_operations` running unguarded `delete_obj(null)` before
    checking `OLH_VER` / null tag against a concurrent suspended-bucket `PUT`.
  - `#72102`: expired pending-op `relink_index_entry` checking only `olh.present` on a
    pure OLH head and resurrecting a phantom 0-byte null bucket index entry.

## Properties (`PSpec/Specs.p`)

- **HeadIntact:** no data object referenced by any live version is deleted.
- **NoResurrectedNull:** an explicit `DELETE ?versionId=null` is never undone
  by a concurrent background transition, cloud tiering, restore, or expiry.
- **NoClobberedNull:** a suspended-bucket `PUT` replacing the null version is
  never overwritten by a stale background rewrite.
- **OlhMatchesLatest:** background head rewrites never clobber concurrent
  versioned `PUT` or delete-marker OLH updates.
- **NoOlhOnInstance:** versioned instance head objects never carry `RGW_ATTR_OLH_*`.
- **NoOrphans:** after GC drains at quiesce, every surviving data object is
  referenced by a live version and no unlinked refused version heads leak.
- **ValidCondAndCopyStatus:** conditional `If-None-Match: *` creates and
  versioning-suspended self-copies never return `ERR_INTERNAL_ERROR` (500), and
  at most one concurrent `If-None-Match: *` create succeeds with `OK`.
- **NullIndexMatchesData:** `nullIdxListed` always matches `olh.nullDataExists`
  (no phantom null index entries).

## Running

```bash
../run.sh . 20000 16
# or via OctoStrange:
../octostrange run rgw_olh --schedules 20000 --jobs 16
```
