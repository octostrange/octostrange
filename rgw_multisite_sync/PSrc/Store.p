/*
 * 2-zone RADOS & multisite cluster Store plus async DataSyncWorker and
 * MetaSyncWorker machines.
 *
 * Models:
 * - Zone A (metadata master, Z_A = 0) and Zone B (secondary, Z_B = 1), each
 *   with its own RADOS OLH head object, versioned bucket-index BIOLHEntry +
 *   pending_log, version table, and metadata store (roles, OIDC providers,
 *   buckets).
 * - Exact cls_rgw.cc rgw_bucket_link_olh, rgw_bucket_unlink_instance, and
 *   rgw_bucket_read_olh_log / RGWRados::apply_olh_log semantics (#68466, #75340).
 * - Async bidirectional DataSyncWorker machines (RGWAsyncRemoveObj::_send_request,
 *   RGWAsyncFetchRemoteObj) delivering bilog entries in arbitrary order and
 *   interleaving freely with active-active client operations (#73540).
 * - Master-zone mdlog + async MetaSyncWorker machines replicating metadata
 *   objects from Zone A to Zone B (#64431).
 * - Master-zone STSEngine::authenticate verifying forwarded system-user
 *   signatures alongside x-amz-security-token (#71112).
 */
// @ceph-anchor src/cls/rgw/cls_rgw.cc:rgw_bucket_link_olh
// @ceph-anchor src/cls/rgw/cls_rgw.cc:rgw_bucket_unlink_instance
// @ceph-anchor src/cls/rgw/cls_rgw.cc:rgw_bucket_read_olh_log
// @ceph-anchor src/cls/rgw/cls_rgw.cc:rgw_bucket_clear_olh
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::apply_olh_log
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::clear_olh
// @ceph-anchor src/rgw/driver/rados/rgw_cr_rados.cc:RGWAsyncRemoveObj::_send_request
// @ceph-anchor src/rgw/driver/rados/rgw_data_sync.cc:RGWBucketShardIncrementalSyncCR::operate
// @ceph-anchor src/rgw/driver/rados/rgw_data_sync.cc:RGWBucketIncSyncShardMarkerTrack::can_do_op
// @ceph-anchor src/rgw/driver/rados/oidc.cc:rgwrados::oidc::write
// @ceph-anchor src/rgw/rgw_rest_s3.cc:STSEngine::authenticate
// @ceph-anchor src/rgw/rgw_auth.cc:rgw::auth::RoleApplier::modify_request_state

// Async worker replicating a single bilog data-sync item from srcZone -> dstZone
machine DataSyncWorker {
  start state Run {
    entry (p: (store: machine, item: tDataSyncItem)) {
      send p.store, eApplyDataSync, (worker = this, item = p.item);
      receive {
        case eApplyDataSyncAck: {
        }
      }
    }
  }
}

// Async worker replicating a single mdlog metadata-sync item from Zone A -> Zone B
machine MetaSyncWorker {
  start state Run {
    entry (p: (store: machine, item: tMetaSyncItem)) {
      send p.store, eApplyMetaSync, (worker = this, item = p.item);
      receive {
        case eApplyMetaSyncAck: {
        }
      }
    }
  }
}

machine Store {
  var cfg: tCfg;
  var init: tInit;
  var zoneA: tZoneState;
  var zoneB: tZoneState;

  // Cluster logical clock (timestamp ticks) and globally unique version ID generator
  var clock: int;
  var nextInst: int;
  var nextMetaVer: int;

  // Async data-sync & metadata-sync queues and in-flight worker tracking
  // Per-source-zone bilog queues + RGWBucketIncSyncShardMarkerTrack::can_do_op
  // serialization (src/rgw/driver/rados/rgw_data_sync.cc:4327-4348, 5127-5155)
  var syncPaused: bool;
  var queueFromA: seq[tDataSyncItem];
  var queueFromB: seq[tDataSyncItem];
  var inflightInstA: set[int];
  var inflightInstB: set[int];
  var inflightOlhA: bool;
  var inflightOlhB: bool;
  var activeDataWorkers: int;
  var activeMetaWorkers: int;

  // Waiters for O_WAIT_SYNC checkpoints and eQuiesce
  var syncWaiters: seq[machine];
  var hasQuiesceWaiter: bool;
  var quiesceWaiter: machine;

  start state Serve {
    entry (p: (cfg: tCfg, init: tInit)) {
      cfg = p.cfg;
      init = p.init;
      clock = 100;
      nextInst = 10;
      nextMetaVer = 1;
      syncPaused = false;
      inflightOlhA = false;
      inflightOlhB = false;
      activeDataWorkers = 0;
      activeMetaWorkers = 0;
      hasQuiesceWaiter = false;

      zoneA = MakeEmptyZone(init.verStatus);
      zoneB = MakeEmptyZone(init.verStatus);

      SeedInitialState();
    }

    // --- Local client S3 data-plane operations ---

    on eLocalPutVer do (p: (reply: machine, zone: int, rid: int)) {
      var z: tZoneState;
      var inst: int;
      var mtime: int;
      var epoch: int;

      z = GetZone(p.zone);
      clock = clock + 1;
      mtime = clock;

      if (z.verStatus == VS_SUSPENDED) {
        inst = 0; // null version ""
      } else {
        inst = nextInst;
        nextInst = nextInst + 1;
      }

      epoch = LinkOlh(p.zone, inst, false, 0, mtime);
      EnqueueDataSync((
        srcZone = p.zone,
        dstZone = PeerZone(p.zone),
        kind = SK_LINK_PUT,
        inst = inst,
        epoch = epoch,
        mtime = mtime,
        isDm = false
      ));
      send p.reply, eLocalPutVerRes, (inst = inst, epoch = epoch, rc = OK);
    }

    on eLocalDelObj do (p: (reply: machine, zone: int, rid: int)) {
      var z: tZoneState;
      var dmInst: int;
      var mtime: int;
      var epoch: int;

      z = GetZone(p.zone);
      clock = clock + 1;
      mtime = clock;

      if (z.verStatus == VS_SUSPENDED) {
        // Versioning suspended: unversioned DeleteObject creates a null delete marker ("")
        dmInst = 0;
      } else {
        dmInst = nextInst;
        nextInst = nextInst + 1;
      }

      epoch = LinkOlh(p.zone, dmInst, true, 0, mtime);
      EnqueueDataSync((
        srcZone = p.zone,
        dstZone = PeerZone(p.zone),
        kind = SK_LINK_DM,
        inst = dmInst,
        epoch = epoch,
        mtime = mtime,
        isDm = true
      ));
      send p.reply, eLocalDelObjRes, (inst = dmInst, epoch = epoch, rc = OK);
    }

    on eLocalUnlinkInst do (p: (reply: machine, zone: int, targetInst: int, rid: int)) {
      var res: (rc: tRc, epoch: int);
      res = UnlinkInstance(p.zone, p.targetInst, 0);
      if (res.rc == OK) {
        EnqueueDataSync((
          srcZone = p.zone,
          dstZone = PeerZone(p.zone),
          kind = SK_UNLINK_INST,
          inst = p.targetInst,
          epoch = res.epoch,
          mtime = clock,
          isDm = false
        ));
      }
      send p.reply, eLocalUnlinkInstRes, res.rc;
    }

    // --- Sync pause / resume / checkpoint controls ---

    on ePauseSync do (reply: machine) {
      syncPaused = true;
      send reply, eSyncControlAck;
    }

    on eResumeSync do (reply: machine) {
      syncPaused = false;
      DispatchDataSync();
      send reply, eSyncControlAck;
      MaybeNotifyWaiters();
    }

    on eWaitSync do (reply: machine) {
      if (activeDataWorkers == 0 && activeMetaWorkers == 0 &&
          sizeof(queueFromA) == 0 && sizeof(queueFromB) == 0) {
        send reply, eSyncDrained;
      } else {
        syncWaiters += (sizeof(syncWaiters), reply);
      }
    }

    // --- Async DataSyncWorker delivery (RGWAsyncRemoveObj::_send_request) ---
    on eApplyDataSync do (p: (worker: machine, item: tDataSyncItem)) {
      var dst: tZoneState;
      var effectiveStatus: tVerStatus;
      var actualInst: int;
      var unlinkRes: (rc: tRc, epoch: int);

      dst = GetZone(p.item.dstZone);

      if (p.item.kind == SK_LINK_PUT) {
        LinkOlh(p.item.dstZone, p.item.inst, false, p.item.epoch, p.item.mtime);
      } else if (p.item.kind == SK_LINK_DM) {
        // RGWAsyncRemoveObj::_send_request():
        // Bug (#73540): setting versioning_status = BUCKET_VERSIONED without ORing
        // bucket->get_info().versioning_status() drops BUCKET_VERSIONS_SUSPENDED,
        // causing delete_obj() to generate a random non-null version ID for an
        // empty marker_version_id instead of a null delete marker ("").
        if (cfg.syncRemovePreservesSuspended) {
          effectiveStatus = dst.verStatus;
        } else {
          effectiveStatus = VS_VERSIONED;
        }

        if (p.item.inst == 0) {
          if (effectiveStatus == VS_SUSPENDED) {
            actualInst = 0;
          } else {
            actualInst = nextInst;
            nextInst = nextInst + 1;
          }
        } else {
          actualInst = p.item.inst;
        }

        LinkOlh(p.item.dstZone, actualInst, true, p.item.epoch, p.item.mtime);
      } else if (p.item.kind == SK_UNLINK_INST) {
        unlinkRes = UnlinkInstance(p.item.dstZone, p.item.inst, p.item.epoch);
      }

      if (p.item.srcZone == Z_A()) {
        inflightInstA -= (p.item.inst);
        if (HasOlhEpoch(p.item.kind)) {
          inflightOlhA = false;
        }
      } else {
        inflightInstB -= (p.item.inst);
        if (HasOlhEpoch(p.item.kind)) {
          inflightOlhB = false;
        }
      }
      activeDataWorkers = activeDataWorkers - 1;
      send p.worker, eApplyDataSyncAck;
      DispatchDataSync();
      MaybeNotifyWaiters();
    }

    // --- Async MetaSyncWorker delivery (Zone A mdlog -> Zone B) ---
    on eApplyMetaSync do (p: (worker: machine, item: tMetaSyncItem)) {
      var srcOidc: tOidcMeta;
      var dstOidc: tOidcMeta;
      var srcRole: tRoleMeta;
      var dstRole: tRoleMeta;

      if (p.item.kind == MK_OIDC) {
        // Pull authoritative state from master Zone A (with monotonic version check)
        if (p.item.objId in zoneA.oidcProviders) {
          srcOidc = zoneA.oidcProviders[p.item.objId];
          if (!(p.item.objId in zoneB.oidcProviders)) {
            zoneB.oidcProviders[p.item.objId] = srcOidc;
          } else {
            dstOidc = zoneB.oidcProviders[p.item.objId];
            if (srcOidc.metaVer >= dstOidc.metaVer) {
              zoneB.oidcProviders[p.item.objId] = srcOidc;
            }
          }
        } else {
          if (p.item.objId in zoneB.oidcProviders) {
            dstOidc = zoneB.oidcProviders[p.item.objId];
            if (p.item.metaVer >= dstOidc.metaVer) {
              zoneB.oidcProviders -= (p.item.objId);
            }
          }
        }
      } else if (p.item.kind == MK_ROLE) {
        if (p.item.objId in zoneA.roles) {
          srcRole = zoneA.roles[p.item.objId];
          if (!(p.item.objId in zoneB.roles)) {
            zoneB.roles[p.item.objId] = srcRole;
          } else {
            dstRole = zoneB.roles[p.item.objId];
            if (srcRole.metaVer >= dstRole.metaVer) {
              zoneB.roles[p.item.objId] = srcRole;
            }
          }
        } else {
          if (p.item.objId in zoneB.roles) {
            dstRole = zoneB.roles[p.item.objId];
            if (p.item.metaVer >= dstRole.metaVer) {
              zoneB.roles -= (p.item.objId);
            }
          }
        }
      } else if (p.item.kind == MK_BUCKET) {
        if (p.item.objId in zoneA.buckets) {
          zoneB.buckets += (p.item.objId);
        }
      }

      activeMetaWorkers = activeMetaWorkers - 1;
      send p.worker, eApplyMetaSyncAck;
      MaybeNotifyWaiters();
    }

    // --- Metadata operations: OIDC Providers (#64431, rgwrados::oidc::write) ---
    on eOidcMutate do (p: (
      reply: machine,
      zone: int,
      isCreate: bool,
      oidcId: int,
      thumbprint: int,
      forwardedFromSec: bool,
      rid: int
    )) {
      var z: tZoneState;
      var ver: int;

      z = GetZone(p.zone);
      nextMetaVer = nextMetaVer + 1;
      ver = nextMetaVer;

      if (p.isCreate) {
        if (p.oidcId in z.oidcProviders) {
          send p.reply, eOidcMutateRes, (httpStatus = 409, errCode = EC_ENTITY_ALREADY_EXISTS);
          return;
        }
        z.oidcProviders[p.oidcId] = (present = true, thumbprint = p.thumbprint, metaVer = ver);
        SetZone(p.zone, z);
        if (p.zone == Z_A() && cfg.oidcReplicatesMetadata) {
          EnqueueMetaSync((kind = MK_OIDC, objId = p.oidcId, metaVer = ver));
        }
        send p.reply, eOidcMutateRes, (httpStatus = 200, errCode = EC_NONE);
      } else {
        if (!(p.oidcId in z.oidcProviders)) {
          send p.reply, eOidcMutateRes, (httpStatus = 404, errCode = EC_NO_SUCH_ENTITY);
          return;
        }
        z.oidcProviders -= (p.oidcId);
        SetZone(p.zone, z);
        if (p.zone == Z_A() && cfg.oidcReplicatesMetadata) {
          EnqueueMetaSync((kind = MK_OIDC, objId = p.oidcId, metaVer = ver));
        }
        send p.reply, eOidcMutateRes, (httpStatus = 200, errCode = EC_NONE);
      }
    }

    // --- Metadata operations: IAM Roles (#71098) ---
    on eRoleCreate do (p: (
      reply: machine,
      zone: int,
      roleId: int,
      hasPolicies: bool,
      allowsCreateBucket: bool,
      forwardedFromSec: bool,
      rid: int
    )) {
      var ver: int;
      // Role mutations always execute on master Zone A
      if (p.roleId in zoneA.roles) {
        send p.reply, eIamOpRes, (httpStatus = 409, errCode = EC_ENTITY_ALREADY_EXISTS);
        return;
      }
      nextMetaVer = nextMetaVer + 1;
      ver = nextMetaVer;
      zoneA.roles[p.roleId] = (
        present = true,
        hasPolicies = p.hasPolicies,
        allowsCreateBucket = p.allowsCreateBucket,
        metaVer = ver
      );
      EnqueueMetaSync((kind = MK_ROLE, objId = p.roleId, metaVer = ver));
      send p.reply, eIamOpRes, (httpStatus = 200, errCode = EC_NONE);
    }

    on eRolePolicyUpdate do (p: (
      reply: machine,
      zone: int,
      roleId: int,
      attach: bool,
      forwardedFromSec: bool,
      rid: int
    )) {
      var role: tRoleMeta;
      var ver: int;
      if (!(p.roleId in zoneA.roles)) {
        send p.reply, eIamOpRes, (httpStatus = 404, errCode = EC_NO_SUCH_ENTITY);
        return;
      }
      nextMetaVer = nextMetaVer + 1;
      ver = nextMetaVer;
      role = zoneA.roles[p.roleId];
      role.hasPolicies = p.attach;
      role.metaVer = ver;
      zoneA.roles[p.roleId] = role;
      EnqueueMetaSync((kind = MK_ROLE, objId = p.roleId, metaVer = ver));
      send p.reply, eIamOpRes, (httpStatus = 200, errCode = EC_NONE);
    }

    on eRoleDelete do (p: (
      reply: machine,
      zone: int,
      roleId: int,
      forwardedFromSec: bool,
      rid: int
    )) {
      var role: tRoleMeta;
      var ver: int;
      // Master Zone A checks role existence & attached policies
      if (!(p.roleId in zoneA.roles)) {
        send p.reply, eIamOpRes, (httpStatus = 404, errCode = EC_NO_SUCH_ENTITY);
        return;
      }
      role = zoneA.roles[p.roleId];
      if (role.hasPolicies) {
        // Master returns HTTP 409 with XML <ErrorResponse><Error><Code>DeleteConflict</Code>
        send p.reply, eIamOpRes, (httpStatus = 409, errCode = EC_DELETE_CONFLICT);
        return;
      }
      nextMetaVer = nextMetaVer + 1;
      ver = nextMetaVer;
      zoneA.roles -= (p.roleId);
      EnqueueMetaSync((kind = MK_ROLE, objId = p.roleId, metaVer = ver));
      send p.reply, eIamOpRes, (httpStatus = 200, errCode = EC_NONE);
    }

    // --- STS AssumeRole & Forwarded STS S3 CreateBucket (#71112) ---
    on eAssumeRole do (p: (reply: machine, zone: int, roleId: int, rid: int)) {
      var z: tZoneState;
      z = GetZone(p.zone);
      if (!(p.roleId in z.roles)) {
        send p.reply, eAssumeRoleRes, (
          ok = false,
          stsAccessKey = 0,
          stsSecretKey = 0,
          stsRoleId = 0,
          httpStatus = 404,
          errCode = EC_NO_SUCH_ENTITY
        );
        return;
      }
      send p.reply, eAssumeRoleRes, (
        ok = true,
        stsAccessKey = 500 + p.rid,
        stsSecretKey = 600 + p.rid,
        stsRoleId = p.roleId,
        httpStatus = 200,
        errCode = EC_NONE
      );
    }

    // STSEngine::authenticate & RoleApplier::modify_request_state (#71112)
    on eStsCreateBucket do (p: (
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
    )) {
      var z: tZoneState;
      var expectedSecret: int;
      var role: tRoleMeta;
      var ver: int;

      z = GetZone(p.zone);

      if (!p.hasSecToken) {
        send p.reply, eStsCreateBucketRes, (httpStatus = 403, errCode = EC_ACCESS_DENIED);
        return;
      }

      // STSEngine::authenticate(): compare token.access_key_id vs request access_key_id
      if (p.tokenAccessKey != p.sigAccessKey) {
        // Forwarded request from secondary zone is re-signed with system user creds
        // while keeping the original x-amz-security-token header.
        if (cfg.stsAcceptsForwardedSystemSig) {
          // PR #56576: allow system user on meta master to validate signature while
          // still authenticating and authorizing via the STS session token's Role.
          if (p.sigAccessKey == SYS_ACCESS_KEY() && p.zone == Z_A()) {
            expectedSecret = SYS_SECRET_KEY();
          } else {
            // Non-system user spoofing another's security token MUST still be rejected
            send p.reply, eStsCreateBucketRes, (httpStatus = 403, errCode = EC_ACCESS_DENIED);
            return;
          }
        } else {
          // Pre-#56576 bug (#71112): unconditionally rejects access_key mismatch with -EPERM (403)
          send p.reply, eStsCreateBucketRes, (httpStatus = 403, errCode = EC_ACCESS_DENIED);
          return;
        }
      } else {
        expectedSecret = p.tokenSecretKey;
      }

      // Verify request signature
      if (p.sigSecretKey != expectedSecret) {
        send p.reply, eStsCreateBucketRes, (httpStatus = 403, errCode = EC_ACCESS_DENIED);
        return;
      }

      // Authorize via RoleApplier permissions
      if (!(p.tokenRoleId in z.roles)) {
        send p.reply, eStsCreateBucketRes, (httpStatus = 403, errCode = EC_ACCESS_DENIED);
        return;
      }
      role = z.roles[p.tokenRoleId];
      if (!role.allowsCreateBucket) {
        send p.reply, eStsCreateBucketRes, (httpStatus = 403, errCode = EC_ACCESS_DENIED);
        return;
      }

      // On Zone A (metadata master), persist bucket metadata and log to mdlog
      if (p.zone == Z_A()) {
        nextMetaVer = nextMetaVer + 1;
        ver = nextMetaVer;
        zoneA.buckets += (p.bucketId);
        EnqueueMetaSync((kind = MK_BUCKET, objId = p.bucketId, metaVer = ver));
      }

      send p.reply, eStsCreateBucketRes, (httpStatus = 200, errCode = EC_NONE);
    }

    on ePutBadBucketPolicy do (p: (reply: machine, zone: int, bucketId: int, forwardedFromSec: bool, rid: int)) {
      // Master returns HTTP 400 InvalidArgument for unparseable policy document
      send p.reply, eIamOpRes, (httpStatus = 400, errCode = EC_INVALID_ARGUMENT);
    }

    // --- Quiesce: resume & drain all async data/meta sync workers before checking specs ---
    on eQuiesce do (driver: machine) {
      hasQuiesceWaiter = true;
      quiesceWaiter = driver;
      if (syncPaused) {
        syncPaused = false;
        DispatchDataSync();
      }
      MaybeNotifyWaiters();
    }
  }

  // --- Helpers ---

  fun MakeEmptyZone(vs: tVerStatus): tZoneState {
    var emptyLog: seq[tOlhLogEntry];
    var emptyVers: map[int, tVerEntry];
    var emptyRoles: map[int, tRoleMeta];
    var emptyOidc: map[int, tOidcMeta];
    var emptyBuckets: set[int];
    return (
      verStatus = vs,
      olhFound = false,
      olhPresent = false,
      olhEpoch = 0,
      olhTargetInst = -1,
      olhDeleteMarker = false,
      headPresent = false,
      headVer = 0,
      headTargetInst = -1,
      headDeleteMarker = false,
      pendingLog = emptyLog,
      versions = emptyVers,
      roles = emptyRoles,
      oidcProviders = emptyOidc,
      buckets = emptyBuckets
    );
  }

  fun GetZone(zid: int): tZoneState {
    if (zid == Z_A()) {
      return zoneA;
    }
    return zoneB;
  }

  fun SetZone(zid: int, z: tZoneState) {
    if (zid == Z_A()) {
      zoneA = z;
    } else {
      zoneB = z;
    }
  }

  fun SeedInitialState() {
    var e1: int;
    var e2: int;
    var e3: int;

    if (init.initVersions == 1) {
      // Seed initial null object synced on both Zone A and Zone B (suspended bucket)
      clock = clock + 1;
      e1 = LinkOlh(Z_A(), 0, false, 0, clock);
      LinkOlh(Z_B(), 0, false, e1, clock);
    } else if (init.initVersions == 3) {
      // Seed V1, V2, V3 synced on both Zone A and Zone B
      clock = clock + 1;
      e1 = LinkOlh(Z_A(), 1, false, 0, clock);
      LinkOlh(Z_B(), 1, false, e1, clock);

      clock = clock + 1;
      e2 = LinkOlh(Z_A(), 2, false, 0, clock);
      LinkOlh(Z_B(), 2, false, e2, clock);

      clock = clock + 1;
      e3 = LinkOlh(Z_A(), 3, false, 0, clock);
      LinkOlh(Z_B(), 3, false, e3, clock);
    }

    if (init.initRole) {
      nextMetaVer = nextMetaVer + 1;
      zoneA.roles[1] = (
        present = true,
        hasPolicies = init.initRoleHasPolicies,
        allowsCreateBucket = init.initRoleAllowsBucket,
        metaVer = nextMetaVer
      );
      zoneB.roles[1] = zoneA.roles[1];
    }

    if (init.initOidc) {
      nextMetaVer = nextMetaVer + 1;
      zoneA.oidcProviders[1] = (present = true, thumbprint = 101, metaVer = nextMetaVer);
      zoneB.oidcProviders[1] = zoneA.oidcProviders[1];
    }
  }

  // Matches src/rgw/driver/rados/rgw_data_sync.cc:4824 has_olh_epoch()
  fun HasOlhEpoch(k: tDataSyncKind): bool {
    return k == SK_LINK_PUT || k == SK_UNLINK_INST;
  }

  // Matches RGWBucketIncSyncShardMarkerTrack::can_do_op()
  // (src/rgw/driver/rados/rgw_data_sync.cc:4341-4348)
  fun CanDoDataSync(srcZone: int, item: tDataSyncItem): bool {
    if (srcZone == Z_A()) {
      if (HasOlhEpoch(item.kind) && inflightOlhA) {
        return false;
      }
      return !(item.inst in inflightInstA);
    }
    if (HasOlhEpoch(item.kind) && inflightOlhB) {
      return false;
    }
    return !(item.inst in inflightInstB);
  }

  fun DispatchDataSync() {
    var item: tDataSyncItem;
    if (syncPaused) {
      return;
    }
    while (sizeof(queueFromA) > 0 && CanDoDataSync(Z_A(), queueFromA[0])) {
      item = queueFromA[0];
      queueFromA -= (0);
      inflightInstA += (item.inst);
      if (HasOlhEpoch(item.kind)) {
        inflightOlhA = true;
      }
      activeDataWorkers = activeDataWorkers + 1;
      new DataSyncWorker((store = this, item = item));
    }
    while (sizeof(queueFromB) > 0 && CanDoDataSync(Z_B(), queueFromB[0])) {
      item = queueFromB[0];
      queueFromB -= (0);
      inflightInstB += (item.inst);
      if (HasOlhEpoch(item.kind)) {
        inflightOlhB = true;
      }
      activeDataWorkers = activeDataWorkers + 1;
      new DataSyncWorker((store = this, item = item));
    }
  }

  fun EnqueueDataSync(item: tDataSyncItem) {
    if (item.srcZone == Z_A()) {
      queueFromA += (sizeof(queueFromA), item);
    } else {
      queueFromB += (sizeof(queueFromB), item);
    }
    DispatchDataSync();
  }

  fun EnqueueMetaSync(item: tMetaSyncItem) {
    activeMetaWorkers = activeMetaWorkers + 1;
    new MetaSyncWorker((store = this, item = item));
  }

  fun MaybeNotifyWaiters() {
    var w: machine;
    if (activeDataWorkers == 0 && activeMetaWorkers == 0 &&
        sizeof(queueFromA) == 0 && sizeof(queueFromB) == 0) {
      while (sizeof(syncWaiters) > 0) {
        w = syncWaiters[0];
        syncWaiters -= (0);
        send w, eSyncDrained;
      }
      if (hasQuiesceWaiter) {
        hasQuiesceWaiter = false;
        announce eSpecOlhQuiesce, (zA = zoneA, zB = zoneB);
        announce eSpecMetaQuiesce, (zA = zoneA, zB = zoneB);
        send quiesceWaiter, eQuiesced;
      }
    }
  }

  // Exact cls_rgw.cc:rgw_bucket_link_olh + apply_olh_log (#68466, #75340)
  fun LinkOlh(zoneId: int, inst: int, isDm: bool, remoteEpoch: int, mtime: int): int {
    var z: tZoneState;
    var nowEpoch: int;
    var prevEpoch: int;
    var candidateEpoch: int;
    var canModify: bool;
    var promote: bool;
    var logEpoch: int;
    var oldEntry: tVerEntry;

    z = GetZone(zoneId);
    clock = clock + 1;
    nowEpoch = clock;
    prevEpoch = z.olhEpoch;

    if (remoteEpoch > 0) {
      candidateEpoch = remoteEpoch;
    } else if (cfg.olhUsesTimestampEpochs) {
      // PR #62469 / #67661: monotonic timestamp-based epoch
      candidateEpoch = mtime;
    } else {
      // Pre-#62469 (#68466): per-zone sequential OLH epoch (starts at 2, increments by 1)
      if (z.olhEpoch == 0) {
        candidateEpoch = 2;
      } else {
        candidateEpoch = z.olhEpoch + 1;
      }
    }

    canModify = (candidateEpoch >= z.olhEpoch);

    if (canModify) {
      z.olhEpoch = candidateEpoch;
      promote = (!z.olhPresent) ||
                (z.olhEpoch > prevEpoch) ||
                (z.olhEpoch == prevEpoch && z.olhTargetInst >= inst);

      if (promote && z.olhPresent && z.olhTargetInst != inst && (z.olhTargetInst in z.versions)) {
        oldEntry = z.versions[z.olhTargetInst];
        oldEntry.isCurrent = false;
        z.versions[z.olhTargetInst] = oldEntry;
      }

      if (promote) {
        z.olhTargetInst = inst;
        z.olhDeleteMarker = isDm;
        z.olhPresent = true;
        z.olhFound = true;
      }

      z.versions[inst] = (
        inst = inst,
        epoch = z.olhEpoch,
        mtime = mtime,
        isDm = isDm,
        isCurrent = promote
      );

      // PR #67661 decouples pending_log op epochs (always monotonic nowEpoch)
      // from olh.epoch; pre-#67661 keyed pending_log by olh.epoch.
      if (cfg.olhUsesTimestampEpochs && !cfg.unlinkZeroEpochBumpsOlh) {
        logEpoch = nowEpoch;
      } else {
        logEpoch = z.olhEpoch;
      }

      z.pendingLog += (sizeof(z.pendingLog), (
        logEpoch = logEpoch,
        kind = OLH_LOG_LINK,
        targetInst = inst,
        isDm = isDm
      ));

      SetZone(zoneId, z);
      ApplyOlhLog(zoneId);
    } else {
      // Stale epoch (candidateEpoch < z.olhEpoch):
      // Upstream bug (src/cls/rgw/cls_rgw.cc:1905-1925, 2011-2026): for null instance
      // (inst == 0 in a suspended bucket), rgw_bucket_link_olh unlinks other_obj
      // (e.g. a newer null delete marker) BEFORE checking olh.start_modify(candidate_epoch)
      // and then writes the stale null entry in the else branch, clobbering the single
      // null version slot and diverging zones.
      // Fix (staleNullLinkPreservesNewer): when inst == 0 and !canModify, keep the
      // newer null entry intact instead of overwriting it with the stale op.
      if (inst != 0 || !cfg.staleNullLinkPreservesNewer) {
        z.versions[inst] = (
          inst = inst,
          epoch = candidateEpoch,
          mtime = mtime,
          isDm = isDm,
          isCurrent = false
        );
        SetZone(zoneId, z);
      }
    }

    return candidateEpoch;
  }

  // Exact cls_rgw.cc:rgw_bucket_unlink_instance (#75340, PR #62469 -> PR #67661)
  fun UnlinkInstance(zoneId: int, targetInst: int, remoteEpoch: int): (rc: tRc, epoch: int) {
    var z: tZoneState;
    var nowEpoch: int;
    var candidateEpoch: int;
    var canModify: bool;
    var logEpoch: int;
    var foundNext: bool;
    var bestInst: int;
    var bestEpoch: int;
    var bestIsDm: bool;
    var k: int;
    var ent: tVerEntry;
    var unlinkedEpoch: int;

    z = GetZone(zoneId);
    if (!(targetInst in z.versions)) {
      return (rc = ENOENT, epoch = 0);
    }
    unlinkedEpoch = z.versions[targetInst].epoch;

    clock = clock + 1;
    nowEpoch = clock;

    if (remoteEpoch > 0) {
      candidateEpoch = remoteEpoch;
    } else if (cfg.olhUsesTimestampEpochs) {
      candidateEpoch = nowEpoch;
    } else {
      // Pre-#62469 sequential epoch bump on unlink
      if (z.olhEpoch == 0) {
        candidateEpoch = 2;
      } else {
        candidateEpoch = z.olhEpoch + 1;
      }
    }

    canModify = (candidateEpoch >= z.olhEpoch);

    // Upstream bug (src/cls/rgw/cls_rgw.cc:2206-2295): for null instance (targetInst == 0
    // in a suspended bucket), the else branch of olh.start_modify(candidate_epoch, false)
    // still calls obj.unlink_list_entry(header) on the newer null entry sharing the single
    // null instance slot, permanently erasing it on the destination zone.
    // Fix (staleNullUnlinkPreservesNewer): do not unlink a newer null entry when !canModify.
    if (!canModify && targetInst == 0 && cfg.staleNullUnlinkPreservesNewer) {
      // Upstream bug (src/cls/rgw/cls_rgw.cc:2249,2310, regression in PR #67661 75c7b8ece796):
    // when unlinking the last surviving null version (targetInst == 0) locally, olh.epoch stays
    // at unlinkedEpoch (if != 0), yet line 2310 logs ver.epoch = candidate_epoch (now_epoch) to
    // the bilog! A peer zone that created a newer null delete marker at unlinkedEpoch < t2 < now_epoch
    // accepts the remote unlink (now_epoch >= t2) and deletes t2, while the local zone accepts t2
    // (t2 >= unlinkedEpoch) and resurrects it -> permanent divergence.
    // Fix (nullUnlinkLogsEntryEpoch): for null instance (targetInst == 0), log unlinkedEpoch so
    // the remote unlink only removes the <= unlinkedEpoch generation it actually deleted.
    if (remoteEpoch == 0 && targetInst == 0 && cfg.olhUsesTimestampEpochs && cfg.nullUnlinkLogsEntryEpoch) {
      return (rc = OK, epoch = unlinkedEpoch);
    }
    return (rc = OK, epoch = candidateEpoch);
    }

    // Remove the unlinked version entry from the bucket index
    z.versions -= (targetInst);

    if (canModify) {
      // Bug (#75340, introduced by PR #62469): start_modify(candidate_epoch)
      // unconditionally bumped olh.epoch = candidate_epoch even for non-head unlinks
      // and head demotions!
      // Fix (PR #67661): start_modify(candidate_epoch, replace=false) keeps olh.epoch
      // unchanged for non-head unlinks and sets olh.epoch = next.versioned_epoch on
      // head demotion.
      if (!cfg.olhUsesTimestampEpochs || cfg.unlinkZeroEpochBumpsOlh) {
        z.olhEpoch = candidateEpoch;
      }

      if (cfg.olhUsesTimestampEpochs && !cfg.unlinkZeroEpochBumpsOlh) {
        logEpoch = nowEpoch;
      } else {
        logEpoch = z.olhEpoch;
      }

      if (z.olhPresent && z.olhTargetInst == targetInst) {
        // Current head was deleted: find next newest surviving version
        foundNext = false;
        bestInst = -1;
        bestEpoch = -1;
        bestIsDm = false;
        foreach (k in keys(z.versions)) {
          ent = z.versions[k];
          if (!foundNext || ent.epoch > bestEpoch || (ent.epoch == bestEpoch && ent.inst < bestInst)) {
            foundNext = true;
            bestInst = ent.inst;
            bestEpoch = ent.epoch;
            bestIsDm = ent.isDm;
          }
        }

        if (foundNext) {
          ent = z.versions[bestInst];
          ent.isCurrent = true;
          if (cfg.olhUsesTimestampEpochs && !cfg.unlinkZeroEpochBumpsOlh) {
            // PR #67661: preserve next's original versioned_epoch and set olh.epoch = next_epoch
            ent.epoch = bestEpoch;
            z.olhEpoch = bestEpoch;
          } else {
            // Pre-#67661: rewrote next with bumped olh.epoch
            ent.epoch = z.olhEpoch;
          }
          z.versions[bestInst] = ent;

          z.olhTargetInst = bestInst;
          z.olhDeleteMarker = bestIsDm;
          z.olhPresent = true;
          z.pendingLog += (sizeof(z.pendingLog), (
            logEpoch = logEpoch,
            kind = OLH_LOG_LINK,
            targetInst = bestInst,
            isDm = bestIsDm
          ));
        } else {
          // No surviving versions remain
          z.olhTargetInst = -1;
          z.olhDeleteMarker = false;
          z.olhPresent = false;
          if (z.olhEpoch == 0) {
            z.olhEpoch = candidateEpoch;
          }
          z.pendingLog += (sizeof(z.pendingLog), (
            logEpoch = logEpoch,
            kind = OLH_LOG_UNLINK,
            targetInst = -1,
            isDm = false
          ));
        }
      } else {
        // Non-head unlink: log REMOVE_INSTANCE without changing current OLH target
        z.pendingLog += (sizeof(z.pendingLog), (
          logEpoch = logEpoch,
          kind = OLH_LOG_REMOVE_INST,
          targetInst = targetInst,
          isDm = false
        ));
      }

      SetZone(zoneId, z);
      ApplyOlhLog(zoneId);
    } else {
      // Stale remote unlink: already unlinked from z.versions above; log REMOVE_INSTANCE
      if (cfg.olhUsesTimestampEpochs && !cfg.unlinkZeroEpochBumpsOlh) {
        logEpoch = nowEpoch;
      } else {
        logEpoch = candidateEpoch;
      }
      z.pendingLog += (sizeof(z.pendingLog), (
        logEpoch = logEpoch,
        kind = OLH_LOG_REMOVE_INST,
        targetInst = targetInst,
        isDm = false
      ));
      SetZone(zoneId, z);
      ApplyOlhLog(zoneId);
    }

    // Upstream bug (src/cls/rgw/cls_rgw.cc:2249,2310, regression in PR #67661 75c7b8ece796):
    // when unlinking the last surviving null version (targetInst == 0) locally, olh.epoch stays
    // at unlinkedEpoch (if != 0), yet line 2310 logs ver.epoch = candidate_epoch (now_epoch) to
    // the bilog! A peer zone that created a newer null delete marker at unlinkedEpoch < t2 < now_epoch
    // accepts the remote unlink (now_epoch >= t2) and deletes t2, while the local zone accepts t2
    // (t2 >= unlinkedEpoch) and resurrects it -> permanent divergence.
    // Fix (nullUnlinkLogsEntryEpoch): for null instance (targetInst == 0), log unlinkedEpoch so
    // the remote unlink only removes the <= unlinkedEpoch generation it actually deleted.
    if (remoteEpoch == 0 && targetInst == 0 && cfg.olhUsesTimestampEpochs && cfg.nullUnlinkLogsEntryEpoch) {
      return (rc = OK, epoch = unlinkedEpoch);
    }
    return (rc = OK, epoch = candidateEpoch);
  }

  // Exact rgw_bucket_read_olh_log(ver_marker = headVer) + RGWRados::apply_olh_log
  fun ApplyOlhLog(zoneId: int) {
    var z: tZoneState;
    var i: int;
    var logEnt: tOlhLogEntry;
    var linkEpoch: int;
    var needLink: bool;
    var needUnlink: bool;
    var curTarget: int;
    var curDm: bool;
    var maxVer: int;
    var remaining: seq[tOlhLogEntry];

    z = GetZone(zoneId);
    linkEpoch = z.headVer;
    maxVer = z.headVer;
    needLink = false;
    needUnlink = false;
    curTarget = z.headTargetInst;
    curDm = z.headDeleteMarker;

    // rgw_bucket_read_olh_log uses log.upper_bound(op.ver_marker), which
    // strictly skips any pending_log entry with logEpoch <= headVer!
    i = 0;
    while (i < sizeof(z.pendingLog)) {
      logEnt = z.pendingLog[i];
      if (logEnt.logEpoch > z.headVer) {
        if (logEnt.logEpoch > maxVer) {
          maxVer = logEnt.logEpoch;
        }
        if (logEnt.kind == OLH_LOG_LINK) {
          if (needUnlink || linkEpoch < logEnt.logEpoch || curTarget <= 0 || curTarget > logEnt.targetInst) {
            needLink = true;
            needUnlink = false;
            curTarget = logEnt.targetInst;
            curDm = logEnt.isDm;
            linkEpoch = logEnt.logEpoch;
          }
        } else if (logEnt.kind == OLH_LOG_UNLINK) {
          needUnlink = true;
          needLink = false;
          curTarget = -1;
          curDm = false;
        }
      }
      i = i + 1;
    }

    if (maxVer > z.headVer) {
      z.headVer = maxVer;
      if (needLink) {
        z.headPresent = true;
        z.headTargetInst = curTarget;
        z.headDeleteMarker = curDm;
      } else if (needUnlink) {
        // RGWRados::apply_olh_log -> clear_olh -> cls_rgw.cc:2500 rgw_bucket_clear_olh
        // removes the RADOS OLH head object and deletes BIOLHEntry from the bucket index.
        // For VS_VERSIONED, resetting olhEpoch=0 lets an older surviving remote version
        // become head when it syncs.
        // Upstream bug (cls_rgw.cc:2500): for VS_SUSPENDED (single null slot inst==0),
        // wiping olhEpoch=0 lets a superseded older remote null delete marker/object
        // resurrect on the zone that unlinked the newer null entry.
        z.headPresent = false;
        z.headTargetInst = -1;
        z.headDeleteMarker = false;
        z.olhPresent = false;
        z.olhTargetInst = -1;
        z.olhDeleteMarker = false;
        if (z.verStatus == VS_VERSIONED || !cfg.clearOlhPreservesSuspendedEpoch) {
          z.olhFound = false;
          z.olhEpoch = 0;
          z.headVer = 0;
        }
      }
    }

    // Trim all entries with logEpoch <= headVer (rgw_bucket_trim_olh_log)
    i = 0;
    while (i < sizeof(z.pendingLog)) {
      if (z.pendingLog[i].logEpoch > z.headVer) {
        remaining += (sizeof(remaining), z.pendingLog[i]);
      }
      i = i + 1;
    }
    z.pendingLog = remaining;
    SetZone(zoneId, z);
  }
}
