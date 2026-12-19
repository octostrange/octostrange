/*
 * Types, configuration, and events for the RGW multisite active-active
 * data-sync, metadata-sync, and secondary-to-master forwarding model.
 *
 * Models a 2-zone active-active Ceph RGW multisite cluster:
 *   - Zone A (Z_A = 0): metadata master zone
 *   - Zone B (Z_B = 1): secondary zone
 *
 * Covers 6 real closed Redmine multisite protocol defects:
 *   1. #68466 (PR #3526  -> fix PR #62469): sequential OLH epoch collisions &
 *      chronological inversion under active-active writes across zones
 *   2. #75340 (PR #62469 -> fix PR #67661): local unlink_instance(olh_epoch=0)
 *      unconditionally bumping olh.epoch = now_epoch & rejecting remote link_olh
 *   3. #73540 (PR #7709  -> fix PR #65948): RGWAsyncRemoveObj::_send_request
 *      dropping BUCKET_VERSIONS_SUSPENDED when syncing null delete markers
 *   4. #64431 (PR #34275 -> fix PR #67536): CreateOpenIDConnectProvider lacking
 *      RGWMetadataHandler/mdlog integration and secondary-to-master forwarding
 *   5. #71112 (PR #23504 -> fix PR #56576): STSEngine::authenticate rejecting
 *      forwarded system-user-signed S3 writes carrying x-amz-security-token
 *   6. #71098 (PR #415   -> fix PR #62993): forward_iam_request_to_master
 *      discarding XML <Error> body and mapping HTTP 409 -> -ENOTEMPTY -> BucketNotEmpty
 */

// Zone IDs
fun Z_A(): int { return 0; } // Metadata master zone
fun Z_B(): int { return 1; } // Secondary zone
fun PeerZone(z: int): int {
  if (z == 0) {
    return 1;
  }
  return 0;
}

// Well-known credentials for STS & system-user forwarding
fun SYS_ACCESS_KEY(): int { return 9001; }
fun SYS_SECRET_KEY(): int { return 9002; }
fun ATTACKER_ACCESS_KEY(): int { return 8001; }
fun ATTACKER_SECRET_KEY(): int { return 8002; }

// Bucket versioning status
enum tVerStatus {
  VS_VERSIONED,  // BUCKET_VERSIONED
  VS_SUSPENDED   // BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED
}

// S3 / IAM / STS error codes
enum tErrCode {
  EC_NONE,
  EC_ACCESS_DENIED,
  EC_DELETE_CONFLICT,
  EC_BUCKET_NOT_EMPTY,
  EC_NO_SUCH_ENTITY,
  EC_NO_SUCH_KEY,
  EC_INVALID_ARGUMENT,
  EC_ENTITY_ALREADY_EXISTS,
  EC_INTERNAL_ERROR
}

fun ErrName(e: tErrCode): string {
  if (e == EC_NONE) { return "OK"; }
  if (e == EC_ACCESS_DENIED) { return "AccessDenied"; }
  if (e == EC_DELETE_CONFLICT) { return "DeleteConflict"; }
  if (e == EC_BUCKET_NOT_EMPTY) { return "BucketNotEmpty"; }
  if (e == EC_NO_SUCH_ENTITY) { return "NoSuchEntity"; }
  if (e == EC_NO_SUCH_KEY) { return "NoSuchKey"; }
  if (e == EC_INVALID_ARGUMENT) { return "InvalidArgument"; }
  if (e == EC_ENTITY_ALREADY_EXISTS) { return "EntityAlreadyExists"; }
  return "InternalError";
}

// Client request operations
enum tOp {
  O_PUT_VER,              // Active-active PutObject on versioned/suspended bucket
  O_DEL_OBJ,              // Unversioned DeleteObject (creates versioned or null delete marker)
  O_UNLINK_INST,          // Explicit DeleteObject(?versionId=X) / admin object rm
  O_PAUSE_SYNC,           // Pause bucket data sync (disable_bucket_sync / WAN stall)
  O_RESUME_SYNC,          // Resume bucket data sync (enable_bucket_sync)
  O_WAIT_SYNC,            // Checkpoint: wait until all in-flight data & meta sync ops drain
  O_CREATE_OIDC,          // IAM CreateOpenIDConnectProvider
  O_DELETE_OIDC,          // IAM DeleteOpenIDConnectProvider
  O_CREATE_ROLE,          // IAM CreateRole (with optional policy)
  O_ATTACH_ROLE_POLICY,   // IAM AttachRolePolicy
  O_DETACH_ROLE_POLICY,   // IAM DetachRolePolicy
  O_DELETE_ROLE,          // IAM DeleteRole (forwards secondary -> master)
  O_ASSUME_ROLE,          // STS AssumeRole -> outputs temporary credentials in outSlot
  O_STS_CREATE_BUCKET,    // S3 CreateBucket using STS creds from inSlot (forwards sec -> master)
  O_STS_SPOOF_BUCKET,     // Negative security test: non-system user spoofing STS token on master
  O_PUT_BAD_BUCKET_POLICY // S3 PutBucketPolicy with invalid policy document (400 InvalidArgument)
}

type tReq = (
  op: tOp,
  zone: int,        // Z_A (0) or Z_B (1)
  argId: int,       // target instId / oidcId / roleId / bucketId
  argVal: int,      // thumbprint / role policy flags (1 = hasPolicies, 2 = allowsCreateBucket, 3 = both)
  inSlot: int,
  outSlot: int
);

type tOut = (
  inst: int,
  stsAccessKey: int,
  stsSecretKey: int,
  stsRoleId: int,
  httpStatus: int,
  errCode: tErrCode,
  valid: bool
);

fun InSlot(r: tReq): int { return r.inSlot; }
fun OutSlot(r: tReq): int { return r.outSlot; }
fun FirstRid(): int { return 10; }

// Model configuration: defaults represent fully fixed upstream main
type tCfg = (
  olhUsesTimestampEpochs: bool,      // #68466 (PR #62469): timestamp vs sequential OLH epochs (default true)
  unlinkZeroEpochBumpsOlh: bool,     // #75340 (PR #62469 -> #67661): unlink(epoch=0) bumps olh.epoch (default false)
  syncRemovePreservesSuspended: bool,// #73540 (PR #65948): RGWAsyncRemoveObj ORs bucket versioning_status (default true)
  oidcReplicatesMetadata: bool,      // #64431 (PR #67536): OIDC mdlog handler + sec->master forward (default true)
  stsAcceptsForwardedSystemSig: bool,// #71112 (PR #56576): STSEngine accepts forwarded system-user sig (default true)
  forwardPreservesErrorCode: bool,   // #71098 (PR #62993): forward_iam/forward parses XML <Error> code (default true)
  staleNullLinkPreservesNewer: bool, // cls_rgw.cc:1905-1925,2012: stale remote link_olh on null instance must not clobber newer null entry
  staleNullUnlinkPreservesNewer: bool,// cls_rgw.cc:2206-2295: stale remote unlink_instance on null instance must not unlink newer null entry
  nullUnlinkLogsEntryEpoch: bool,    // cls_rgw.cc:2249,2310 (PR #67661 regression): null unlink must log unlinked entry's epoch, not now_epoch
  clearOlhPreservesSuspendedEpoch: bool // cls_rgw.cc:2500: clear_olh wiping olh.epoch=0 lets stale null entry resurrect on suspended bucket
);

fun DefaultCfg(): tCfg {
  return (
    olhUsesTimestampEpochs = true,
    unlinkZeroEpochBumpsOlh = false,
    syncRemovePreservesSuspended = true,
    oidcReplicatesMetadata = true,
    stsAcceptsForwardedSystemSig = true,
    forwardPreservesErrorCode = true,
    staleNullLinkPreservesNewer = true,
    staleNullUnlinkPreservesNewer = true,
    nullUnlinkLogsEntryEpoch = true,
    clearOlhPreservesSuspendedEpoch = true
  );
}

// Initial state of the 2-zone multisite cluster before the scenario runs
type tInit = (
  verStatus: tVerStatus,
  initVersions: int,        // 0 = empty, 1 = null obj (suspended), 3 = V1,V2,V3 synced on both zones
  initRole: bool,           // Seed role 1 synced on both zones
  initRoleHasPolicies: bool,// Whether seeded role 1 has attached policy (triggers 409 DeleteConflict)
  initRoleAllowsBucket: bool,// Whether seeded role 1 grants s3:CreateBucket
  initOidc: bool            // Seed OIDC provider 1 synced on both zones
);

// Per-version entry in a zone's versioned bucket index
type tVerEntry = (
  inst: int,       // 0 = null version / null delete marker, >0 = versioned instance ID
  epoch: int,      // versioned_epoch stored in bucket index
  mtime: int,      // logical modification timestamp
  isDm: bool,      // FLAG_DELETE_MARKER
  isCurrent: bool  // FLAG_CURRENT
);

// OLH pending log entry (cls_rgw_olh_log_entry)
enum tOlhLogKind {
  OLH_LOG_LINK,
  OLH_LOG_UNLINK,
  OLH_LOG_REMOVE_INST
}

type tOlhLogEntry = (
  logEpoch: int,
  kind: tOlhLogKind,
  targetInst: int,
  isDm: bool
);

// Metadata entries
type tRoleMeta = (
  present: bool,
  hasPolicies: bool,
  allowsCreateBucket: bool,
  metaVer: int
);

type tOidcMeta = (
  present: bool,
  thumbprint: int,
  metaVer: int
);

// Per-zone RADOS OLH, bucket-index, and metadata store state
type tZoneState = (
  verStatus: tVerStatus,
  // Bucket-index OLH entry (BIOLHEntry)
  olhFound: bool,
  olhPresent: bool,
  olhEpoch: int,
  olhTargetInst: int,       // -1 = none, 0 = null (""), >0 = versioned instance ID
  olhDeleteMarker: bool,
  // RADOS OLH head object (applied by apply_olh_log, read by follow_olh / GET)
  headPresent: bool,
  headVer: int,             // RGW_ATTR_OLH_VER (ver_marker passed to rgw_bucket_read_olh_log)
  headTargetInst: int,
  headDeleteMarker: bool,
  // Pending OLH log (olh_data_entry.pending_log)
  pendingLog: seq[tOlhLogEntry],
  // Versioned bucket-index entries (inst -> tVerEntry)
  versions: map[int, tVerEntry],
  // Zone metadata objects
  roles: map[int, tRoleMeta],
  oidcProviders: map[int, tOidcMeta],
  buckets: set[int]
);

// Async data-sync item (bilog entry queued from srcZone -> dstZone)
enum tDataSyncKind {
  SK_LINK_PUT,
  SK_LINK_DM,
  SK_UNLINK_INST
}

type tDataSyncItem = (
  srcZone: int,
  dstZone: int,
  kind: tDataSyncKind,
  inst: int,
  epoch: int,
  mtime: int,
  isDm: bool
);

// Async metadata-sync item (mdlog entry queued from Master Zone A -> Secondary Zone B)
enum tMetaSyncKind {
  MK_OIDC,
  MK_ROLE,
  MK_BUCKET
}

type tMetaSyncItem = (
  kind: tMetaSyncKind,
  objId: int,
  metaVer: int
);

// --- Store <-> Rgw events ---

event eLocalPutVer: (reply: machine, zone: int, rid: int);
event eLocalPutVerRes: (inst: int, epoch: int, rc: tRc);

event eLocalDelObj: (reply: machine, zone: int, rid: int);
event eLocalDelObjRes: (inst: int, epoch: int, rc: tRc);

event eLocalUnlinkInst: (reply: machine, zone: int, targetInst: int, rid: int);
event eLocalUnlinkInstRes: tRc;

event ePauseSync: machine;
event eResumeSync: machine;
event eSyncControlAck;

event eWaitSync: machine;
event eSyncDrained;

// Metadata & forwarded IAM/STS/S3 operations
event eOidcMutate: (
  reply: machine,
  zone: int,
  isCreate: bool,
  oidcId: int,
  thumbprint: int,
  forwardedFromSec: bool,
  rid: int
);
event eOidcMutateRes: (httpStatus: int, errCode: tErrCode);

event eRoleCreate: (
  reply: machine,
  zone: int,
  roleId: int,
  hasPolicies: bool,
  allowsCreateBucket: bool,
  forwardedFromSec: bool,
  rid: int
);
event eRolePolicyUpdate: (
  reply: machine,
  zone: int,
  roleId: int,
  attach: bool,
  forwardedFromSec: bool,
  rid: int
);
event eRoleDelete: (
  reply: machine,
  zone: int,
  roleId: int,
  forwardedFromSec: bool,
  rid: int
);
event eIamOpRes: (httpStatus: int, errCode: tErrCode);

event eAssumeRole: (reply: machine, zone: int, roleId: int, rid: int);
event eAssumeRoleRes: (
  ok: bool,
  stsAccessKey: int,
  stsSecretKey: int,
  stsRoleId: int,
  httpStatus: int,
  errCode: tErrCode
);

// STS-authenticated S3 CreateBucket (direct or forwarded with system signature)
event eStsCreateBucket: (
  reply: machine,
  zone: int,
  bucketId: int,
  sigAccessKey: int,
  sigSecretKey: int,
  hasSecToken: bool,
  tokenAccessKey: int,
  tokenSecretKey: int,
  tokenRoleId: int,
  rid: int
);
event eStsCreateBucketRes: (httpStatus: int, errCode: tErrCode);

// Forwarded S3 PutBucketPolicy with invalid policy document
event ePutBadBucketPolicy: (reply: machine, zone: int, bucketId: int, forwardedFromSec: bool, rid: int);

// --- Store <-> SyncWorker events ---
event eApplyDataSync: (worker: machine, item: tDataSyncItem);
event eApplyDataSyncAck;

event eApplyMetaSync: (worker: machine, item: tMetaSyncItem);
event eApplyMetaSyncAck;

// --- Spec observation events ---
event eSpecOlhQuiesce: (
  zA: tZoneState,
  zB: tZoneState
);

event eSpecMetaQuiesce: (
  zA: tZoneState,
  zB: tZoneState
);

event eSpecForwardedS3Result: (
  rid: int,
  op: tOp,
  zone: int,
  httpStatus: int,
  errCode: tErrCode,
  validSts: bool,
  spoofed: bool
);

event eSpecForwardedIamResult: (
  rid: int,
  op: tOp,
  masterHttpStatus: int,
  masterErrCode: tErrCode,
  clientHttpStatus: int,
  clientErrCode: tErrCode
);
