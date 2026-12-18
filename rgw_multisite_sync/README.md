# RGW Multisite Active-Active Sync & Forwarding: a P model

Models a 2-zone active-active Ceph RGW multisite cluster (`Zone A = metadata master`,
`Zone B = secondary zone`) covering:

- Per-zone RADOS OLH head objects + versioned bucket-index (`BIOLHEntry`, `pending_log`,
  and version tables) for both versioned (`BUCKET_VERSIONED`) and versioning-suspended
  (`BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED`) buckets.
- Asynchronous bidirectional data-sync workers (`DataSyncWorker`) replicating
  `PutObject`, unversioned `DeleteObject` (delete markers), and `unlink_instance`
  across Zone A and Zone B under arbitrary network reordering, delays, sync stalls,
  and concurrent active-active client writes.
- Master-zone metadata store + `mdlog` + secondary-zone metadata sync workers
  (`MetaSyncWorker`, modeling `RGWMetadataHandler` replication for Roles, OIDC
  providers, and Buckets).
- Secondary-to-master forwarded REST requests for IAM/metadata mutations
  (`forward_iam_request_to_master` / `RGWRESTConn::forward_iam_request`) and
  STS-authenticated S3 writes re-signed with system-user credentials while
  preserving `x-amz-security-token` (`rgw_forward_request_to_master` +
  `STSEngine::authenticate`).

## Closed Redmine Multisite Defects Modeled

1. **`#68466`** (intro PR `#3526` `7e5e1ea1a516` -> fix PR `#62469` `297f7e572294`,
   flag `olhUsesTimestampEpochs`, default `true`):
   - Active-active writes to the same versioned key across Zone A and Zone B
     using per-zone sequential OLH epochs (`2, 3, ...`) collide on the same epoch
     (causing `rgw_bucket_read_olh_log`'s `upper_bound(ver_marker)` to skip the
     colliding `pending_log` entry) and invert chronological order, leaving
     Zone A and Zone B diverged on the current OLH target.
   - Anchor: `src/cls/rgw/cls_rgw.cc:rgw_bucket_link_olh`
2. **`#75340`** (intro PR `#62469` `297f7e572294` -> fix PR `#67661` `ea612be2289b`,
   flag `unlinkZeroEpochBumpsOlh`, default `false`):
   - Regression introduced by PR `#62469`: a local `rgw_bucket_unlink_instance`
     with `olh_epoch == 0` unconditionally bumped `olh.epoch = now_epoch`
     (for both non-head unlinks and head demotions), rejecting subsequent
     remote-synced `link_olh` ops with older remote timestamp epochs as stale
     and permanently diverging Zone A and Zone B.
   - Fix (`#67661`) decouples `pending_log` op epochs from `olh.epoch`, keeps
     `olh.epoch` unchanged on non-head unlinks (`start_modify(cand, replace=false)`),
     and sets `olh.epoch = next.versioned_epoch` on head demotion.
   - Anchor: `src/cls/rgw/cls_rgw.cc:rgw_bucket_unlink_instance`
3. **`#73540`** (intro PR `#7709` `0f45d5890327` -> fix PR `#65948` `ba63fd529e2d`,
   flag `syncRemovePreservesSuspended`, default `true`):
   - `RGWAsyncRemoveObj::_send_request()` set `versioning_status = BUCKET_VERSIONED`
     without ORing `bucket->get_info().versioning_status()`, dropping
     `BUCKET_VERSIONS_SUSPENDED` when syncing an empty `marker_version_id` and
     generating a random non-null version ID instead of a null delete marker (`""`).
   - Anchor: `src/rgw/driver/rados/rgw_cr_rados.cc:RGWAsyncRemoveObj::_send_request`
4. **`#64431`** (intro PR `#34275` `64aa8e7b8757` -> fix PR `#67536` `0f06abec1045`,
   flag `oidcReplicatesMetadata`, default `true`):
   - `CreateOpenIDConnectProvider` / `DeleteOpenIDConnectProvider` lacked an
     `RGWMetadataHandler` / `mdlog` integration and secondary-to-master
     forwarding, so OIDC providers created on Zone A never replicated to Zone B
     and Zone B writes remained local instead of forwarding to metadata master.
   - Anchor: `src/rgw/rgw_rest_oidc_provider.cc:RGWCreateOIDCProvider`
5. **`#71112`** (intro PR `#23504` `f873c5957f9f` -> fix PR `#56576` `1f95ea175651`,
   flag `stsAcceptsForwardedSystemSig`, default `true`):
   - When secondary Zone B forwards an STS-authenticated S3 write (`CreateBucket`
     after `AssumeRole`) to master Zone A re-signed with system-user credentials
     while keeping `x-amz-security-token`, `STSEngine::authenticate` rejected
     `token.access_key_id != system_access_key` with `403 AccessDenied` instead
     of validating the system-user signature on meta master and applying role
     permissions (while still rejecting spoofed non-system requests).
   - Anchor: `src/rgw/rgw_rest_s3.cc:STSEngine::authenticate`
6. **`#71098`** (intro PR `#415` `aa7448cd1794` -> fix PR `#62993` `d95463cffda2`,
   flag `forwardPreservesErrorCode`, default `true`):
   - When secondary Zone B forwards an IAM/S3 request (`DeleteRole` on a role
     with attached policies -> master `409 DeleteConflict`, or invalid
     `PutBucketPolicy` -> `400 InvalidArgument`), discarding the XML `<Error>`
     body and converting HTTP status via `rgw_http_error_to_errno(409) == -ENOTEMPTY`
     corrupted the client error code to `BucketNotEmpty`.
   - Anchor: `src/rgw/rgw_rest_conn.cc:RGWRESTConn::forward_iam_request`

## Properties (`PSpec/Specs.p`)

- **`OlhZonesConverge`:** at quiesce (after all async data-sync ops drain),
  Zone A and Zone B have identical OLH head presence, current OLH target
  (matching each zone's bucket-index `BIOLHEntry`), delete-marker state,
  null-version delete-marker representation, surviving version set, and
  chronologically newest current target.
- **`MetadataZonesConverge`:** at quiesce (after all async `mdlog` sync ops
  drain), Zone A and Zone B have identical OIDC provider, IAM Role, and
  Bucket metadata.
- **`ForwardedS3IamContract`:** forwarded STS-authenticated S3 writes succeed
  (never falsely 403), spoofed non-system STS requests remain rejected with 403,
  and forwarded IAM/S3 error responses preserve exact master error codes
  (`DeleteConflict`, `InvalidArgument`, never `BucketNotEmpty`).

## Running

```bash
cd /home/kyle/src/OctoStrange
./octostrange check-names
./octostrange run rgw_multisite_sync --schedules 5000 --jobs 4
```
