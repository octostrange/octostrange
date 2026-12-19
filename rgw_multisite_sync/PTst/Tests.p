/*
 * Test driver scenarios for the RGW multisite active-active sync & forwarding model.
 */

// Request constructor helpers
fun ReqZ(op: tOp, z: int): tReq {
  return (op = op, zone = z, argId = 0, argVal = 0, inSlot = 0, outSlot = 0);
}
fun ReqArg(op: tOp, z: int, argId: int, argVal: int): tReq {
  return (op = op, zone = z, argId = argId, argVal = argVal, inSlot = 0, outSlot = 0);
}
fun ReqOut(op: tOp, z: int, argId: int, outSlot: int): tReq {
  return (op = op, zone = z, argId = argId, argVal = 0, inSlot = 0, outSlot = outSlot);
}
fun ReqIn(op: tOp, z: int, argId: int, inSlot: int): tReq {
  return (op = op, zone = z, argId = argId, argVal = 0, inSlot = inSlot, outSlot = 0);
}

// Initial state helpers
fun InitEmptyVer(): tInit {
  return (
    verStatus = VS_VERSIONED,
    initVersions = 0,
    initRole = false,
    initRoleHasPolicies = false,
    initRoleAllowsBucket = false,
    initOidc = false
  );
}

fun InitThreeVers(): tInit {
  return (
    verStatus = VS_VERSIONED,
    initVersions = 3,
    initRole = false,
    initRoleHasPolicies = false,
    initRoleAllowsBucket = false,
    initOidc = false
  );
}

fun InitSuspendedNull(): tInit {
  return (
    verStatus = VS_SUSPENDED,
    initVersions = 1,
    initRole = false,
    initRoleHasPolicies = false,
    initRoleAllowsBucket = false,
    initOidc = false
  );
}

fun InitWithRole(hasPolicies: bool, allowsBucket: bool): tInit {
  return (
    verStatus = VS_VERSIONED,
    initVersions = 0,
    initRole = true,
    initRoleHasPolicies = hasPolicies,
    initRoleAllowsBucket = allowsBucket,
    initOidc = false
  );
}

fun InitAllCluster(roleHasPolicies: bool, withOidc: bool): tInit {
  return (
    verStatus = VS_VERSIONED,
    initVersions = 3,
    initRole = true,
    initRoleHasPolicies = roleHasPolicies,
    initRoleAllowsBucket = true,
    initOidc = withOidc
  );
}

// =========================================================================
// 1. #68466 (PR #3526 -> PR #62469): Active-active OLH epoch collisions
// =========================================================================

fun Script68466(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  // Active-active concurrent writes to the same versioned key on Zone A and Zone B
  sc += (sizeof(sc), Two(ReqZ(O_PUT_VER, Z_A()), ReqZ(O_PUT_VER, Z_B())));
  return sc;
}

machine TestMs68466Post {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.olhUsesTimestampEpochs = false;
      new Driver((cfg = c, init = InitEmptyVer(), script = Script68466()));
    }
  }
}

machine TestMs68466Fix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitEmptyVer(), script = Script68466()));
    }
  }
}

// =========================================================================
// 2. #75340 (PR #62469 -> PR #67661): Local unlink(olh_epoch=0) bumps olh.epoch
// =========================================================================

// Non-head unlink scenario (models test_versioned_bucket_sync_disable_enable_object_delete):
// V1, V2, V3 synced -> sync stall -> Zone A writes V4 & V5 while Zone B unlinks V2 -> sync resumes.
// Pre-#62469: Zone A gets epochs 5 & 6, Zone B bumps 4 -> 5, so V5 (6 > 5) still wins on Zone B.
// Post-#62469 (#75340): Zone B bumps olh.epoch = t6 > t5 > t4, rejecting V4 & V5 as stale -> DIVERGED!
// Fix (#67661): Zone B keeps olh.epoch = t3 on non-head unlink -> V4 & V5 accepted -> CONVERGED!
fun Script75340NonHead(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (sizeof(sc), One(ReqZ(O_PAUSE_SYNC, Z_A())));
  sc += (sizeof(sc), One(ReqZ(O_PUT_VER, Z_A())));       // V4 at t4
  sc += (sizeof(sc), One(ReqZ(O_PUT_VER, Z_A())));       // V5 at t5
  sc += (sizeof(sc), One(ReqArg(O_UNLINK_INST, Z_B(), 2, 0))); // Unlink non-head V2 at t6 > t5
  sc += (sizeof(sc), One(ReqZ(O_RESUME_SYNC, Z_A())));
  return sc;
}

// Head-demotion unlink scenario:
// V1, V2, V3 synced -> sync stall -> Zone A writes V4 (t4), Zone B unlinks HEAD V3 (t5 > t4) -> sync resumes.
// Post-#62469 (#75340): Zone B bumps olh.epoch = t5 & rewrites V2 at t5 -> V4 (t4 < t5) rejected -> DIVERGED!
// Fix (#67661): Zone B sets olh.epoch = V2.epoch (t2) -> V4 (t4 > t2) wins on both zones -> CONVERGED!
fun Script75340Head(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (sizeof(sc), One(ReqZ(O_PAUSE_SYNC, Z_A())));
  sc += (sizeof(sc), One(ReqZ(O_PUT_VER, Z_A())));       // V4 at t4
  sc += (sizeof(sc), One(ReqArg(O_UNLINK_INST, Z_B(), 3, 0))); // Unlink head V3 at t5 > t4
  sc += (sizeof(sc), One(ReqZ(O_RESUME_SYNC, Z_A())));
  return sc;
}

machine TestMs75340Pre {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.olhUsesTimestampEpochs = false;
      c.unlinkZeroEpochBumpsOlh = false;
      new Driver((cfg = c, init = InitThreeVers(), script = Script75340NonHead()));
    }
  }
}

machine TestMs75340Post {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.olhUsesTimestampEpochs = true;
      c.unlinkZeroEpochBumpsOlh = true;
      new Driver((cfg = c, init = InitThreeVers(), script = Script75340NonHead()));
    }
  }
}

machine TestMs75340Fix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitThreeVers(), script = Script75340NonHead()));
    }
  }
}

machine TestMs75340HeadPost {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.olhUsesTimestampEpochs = true;
      c.unlinkZeroEpochBumpsOlh = true;
      new Driver((cfg = c, init = InitThreeVers(), script = Script75340Head()));
    }
  }
}

machine TestMs75340HeadFix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitThreeVers(), script = Script75340Head()));
    }
  }
}

// =========================================================================
// 3. #73540 (PR #7709 -> PR #65948): Syncing null delete marker on suspended bucket
// =========================================================================

fun Script73540(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  // Versioning-suspended bucket with synced null object; unversioned DeleteObject on Zone A
  sc += (sizeof(sc), One(ReqZ(O_DEL_OBJ, Z_A())));
  return sc;
}

machine TestMs73540Post {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.syncRemovePreservesSuspended = false;
      new Driver((cfg = c, init = InitSuspendedNull(), script = Script73540()));
    }
  }
}

machine TestMs73540Fix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitSuspendedNull(), script = Script73540()));
    }
  }
}

// =========================================================================
// 4. #64431 (PR #34275 -> PR #67536): OIDC provider metadata sync & forwarding
// =========================================================================

fun Script64431Master(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (sizeof(sc), One(ReqArg(O_CREATE_OIDC, Z_A(), 1, 101)));
  return sc;
}

fun Script64431Secondary(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (sizeof(sc), One(ReqArg(O_CREATE_OIDC, Z_B(), 2, 202)));
  return sc;
}

fun Script64431Full(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  // Create on master Zone A and secondary Zone B concurrently, then delete provider 1 from Zone B
  sc += (sizeof(sc), Two(ReqArg(O_CREATE_OIDC, Z_A(), 1, 101), ReqArg(O_CREATE_OIDC, Z_B(), 2, 202)));
  sc += (sizeof(sc), One(ReqZ(O_WAIT_SYNC, Z_A())));
  sc += (sizeof(sc), One(ReqArg(O_DELETE_OIDC, Z_B(), 1, 0)));
  return sc;
}

machine TestMs64431Post {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.oidcReplicatesMetadata = false;
      new Driver((cfg = c, init = InitEmptyVer(), script = Script64431Master()));
    }
  }
}

machine TestMs64431SecPost {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.oidcReplicatesMetadata = false;
      new Driver((cfg = c, init = InitEmptyVer(), script = Script64431Secondary()));
    }
  }
}

machine TestMs64431Fix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitEmptyVer(), script = Script64431Full()));
    }
  }
}

// =========================================================================
// 5. #71112 (PR #23504 -> PR #56576): Forwarded STS-authenticated S3 CreateBucket
// =========================================================================

fun Script71112(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  // AssumeRole on secondary Zone B -> CreateBucket on secondary Zone B (forwarded to Zone A)
  // Plus negative security check: non-system attacker spoofing STS token on Zone A
  sc += (sizeof(sc), One(ReqOut(O_ASSUME_ROLE, Z_B(), 1, 1)));
  sc += (sizeof(sc), Two(ReqIn(O_STS_CREATE_BUCKET, Z_B(), 10, 1), ReqIn(O_STS_SPOOF_BUCKET, Z_A(), 11, 1)));
  return sc;
}

machine TestMs71112Post {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.stsAcceptsForwardedSystemSig = false;
      new Driver((cfg = c, init = InitWithRole(false, true), script = Script71112()));
    }
  }
}

machine TestMs71112Fix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitWithRole(false, true), script = Script71112()));
    }
  }
}

// =========================================================================
// 6. #71098 (PR #415 -> PR #62993): Forwarded IAM/S3 XML error code preservation
// =========================================================================

fun Script71098(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  // Role 1 has attached policy -> DeleteRole on secondary Zone B must return 409 DeleteConflict
  // (never corrupted to BucketNotEmpty); also test forwarded PutBucketPolicy 400 InvalidArgument.
  // Then detach policy and delete role cleanly so both zones converge.
  sc += (sizeof(sc), Two(ReqArg(O_DELETE_ROLE, Z_B(), 1, 0), ReqArg(O_PUT_BAD_BUCKET_POLICY, Z_B(), 1, 0)));
  sc += (sizeof(sc), One(ReqArg(O_DETACH_ROLE_POLICY, Z_B(), 1, 0)));
  sc += (sizeof(sc), One(ReqArg(O_DELETE_ROLE, Z_B(), 1, 0)));
  return sc;
}

machine TestMs71098Post {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.forwardPreservesErrorCode = false;
      new Driver((cfg = c, init = InitWithRole(true, true), script = Script71098()));
    }
  }
}

machine TestMs71098Fix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitWithRole(true, true), script = Script71098()));
    }
  }
}

// =========================================================================
// 6b. Chaos-discovered upstream cls_rgw.cc suspended-bucket null-slot bugs
// =========================================================================

// Bug A (cls_rgw.cc:1905-1925, 2012): suspended bucket stale remote link_olh
// clobbers newer null delete marker on destination zone.
fun ScriptStaleNullLink(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (sizeof(sc), One(ReqZ(O_PAUSE_SYNC, Z_A())));
  sc += (sizeof(sc), One(ReqZ(O_PUT_VER, Z_A())));  // t1: null object on Zone A
  sc += (sizeof(sc), One(ReqZ(O_DEL_OBJ, Z_B())));  // t2 > t1: null delete marker on Zone B
  sc += (sizeof(sc), One(ReqZ(O_RESUME_SYNC, Z_A())));
  return sc;
}

machine TestMsStaleNullLinkMain {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.staleNullLinkPreservesNewer = false;
      new Driver((cfg = c, init = InitSuspendedNull(), script = ScriptStaleNullLink()));
    }
  }
}

machine TestMsStaleNullLinkFix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitSuspendedNull(), script = ScriptStaleNullLink()));
    }
  }
}

// Bug B (cls_rgw.cc:2206-2295): suspended bucket stale remote unlink_instance
// unlinks newer null delete marker sharing the null instance slot.
fun ScriptStaleNullUnlink(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (sizeof(sc), One(ReqZ(O_PAUSE_SYNC, Z_A())));
  sc += (sizeof(sc), One(ReqArg(O_UNLINK_INST, Z_A(), 0, 0))); // t1: unlink old null on Zone A
  sc += (sizeof(sc), One(ReqZ(O_DEL_OBJ, Z_B())));             // t2 > t1: new null delete marker on Zone B
  sc += (sizeof(sc), One(ReqZ(O_RESUME_SYNC, Z_A())));
  return sc;
}

machine TestMsStaleNullUnlinkMain {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.staleNullUnlinkPreservesNewer = false;
      new Driver((cfg = c, init = InitSuspendedNull(), script = ScriptStaleNullUnlink()));
    }
  }
}

machine TestMsStaleNullUnlinkFix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitSuspendedNull(), script = ScriptStaleNullUnlink()));
    }
  }
}

// Bug C (cls_rgw.cc:2249,2310, PR #67661 regression): local unlink of last null
// delete marker leaves olh.epoch at t1 while logging bilog ver.epoch = t3 > t2,
// deleting Zone A's newer t2 null delete marker while Zone B resurrects t2.
fun ScriptNullUnlinkEpoch(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (sizeof(sc), One(ReqZ(O_PAUSE_SYNC, Z_A())));
  sc += (sizeof(sc), One(ReqZ(O_DEL_OBJ, Z_B())));             // t1: null DM on Zone B
  sc += (sizeof(sc), One(ReqZ(O_DEL_OBJ, Z_A())));             // t2 > t1: null DM on Zone A
  sc += (sizeof(sc), One(ReqArg(O_UNLINK_INST, Z_B(), 0, 0))); // t3 > t2: unlink null DM on Zone B
  sc += (sizeof(sc), One(ReqZ(O_RESUME_SYNC, Z_A())));
  return sc;
}

machine TestMsNullUnlinkEpochMain {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.nullUnlinkLogsEntryEpoch = false;
      new Driver((cfg = c, init = InitSuspendedNull(), script = ScriptNullUnlinkEpoch()));
    }
  }
}

machine TestMsNullUnlinkEpochFix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitSuspendedNull(), script = ScriptNullUnlinkEpoch()));
    }
  }
}

// Bug D (cls_rgw.cc:2500 rgw_bucket_clear_olh): on a versioning-suspended bucket,
// clear_olh deletes BIOLHEntry and resets olh.epoch=0 after unlinking the newer t2
// null delete marker on Zone B, allowing Zone A's stale t1 null delete marker to
// resurrect as a zombie on Zone B while Zone A converges to empty.
fun ScriptClearOlhResurrect(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (sizeof(sc), One(ReqZ(O_PAUSE_SYNC, Z_A())));
  sc += (sizeof(sc), One(ReqZ(O_DEL_OBJ, Z_A())));             // t1: null DM on Zone A
  sc += (sizeof(sc), One(ReqZ(O_DEL_OBJ, Z_B())));             // t2 > t1: null DM on Zone B
  sc += (sizeof(sc), One(ReqArg(O_UNLINK_INST, Z_B(), 0, 0))); // t3 > t2: unlink t2 DM -> clear_olh
  sc += (sizeof(sc), One(ReqZ(O_RESUME_SYNC, Z_A())));
  return sc;
}

machine TestMsClearOlhResurrectMain {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      c.clearOlhPreservesSuspendedEpoch = false;
      new Driver((cfg = c, init = InitSuspendedNull(), script = ScriptClearOlhResurrect()));
    }
  }
}

machine TestMsClearOlhResurrectFix {
  start state S {
    entry {
      var c: tCfg;
      c = DefaultCfg();
      new Driver((cfg = c, init = InitSuspendedNull(), script = ScriptClearOlhResurrect()));
    }
  }
}

// =========================================================================
// 7. Combined end-to-end & active-active stress tests (all fixes enabled)
// =========================================================================

machine TestMsAllFixed {
  start state S {
    entry {
      var c: tCfg;
      var sc: seq[seq[tReq]];
      c = DefaultCfg();
      // Active-active PUTs + master OIDC creation
      sc += (sizeof(sc), Three(ReqZ(O_PUT_VER, Z_A()), ReqZ(O_PUT_VER, Z_B()), ReqArg(O_CREATE_OIDC, Z_A(), 1, 101)));
      // Secondary OIDC forwarded create + STS AssumeRole + forwarded DeleteRole (409 DeleteConflict)
      sc += (sizeof(sc), Three(ReqArg(O_CREATE_OIDC, Z_B(), 2, 202), ReqOut(O_ASSUME_ROLE, Z_B(), 1, 1), ReqArg(O_DELETE_ROLE, Z_B(), 1, 0)));
      // Forwarded STS CreateBucket + non-head unlink on Zone B + forwarded PutBucketPolicy error
      sc += (sizeof(sc), Three(ReqIn(O_STS_CREATE_BUCKET, Z_B(), 10, 1), ReqArg(O_UNLINK_INST, Z_B(), 2, 0), ReqArg(O_PUT_BAD_BUCKET_POLICY, Z_B(), 10, 0)));
      // Concurrent PUT on Zone A vs delete marker on Zone B
      sc += (sizeof(sc), Two(ReqZ(O_PUT_VER, Z_A()), ReqZ(O_DEL_OBJ, Z_B())));
      new Driver((cfg = c, init = InitAllCluster(true, false), script = sc));
    }
  }
}

machine TestMsActiveActiveStress {
  start state S {
    entry {
      var c: tCfg;
      var sc: seq[seq[tReq]];
      c = DefaultCfg();
      // Concurrent active-active PUTs across zones racing non-head unlink V2 on Zone B
      sc += (sizeof(sc), Three(ReqZ(O_PUT_VER, Z_A()), ReqZ(O_PUT_VER, Z_B()), ReqArg(O_UNLINK_INST, Z_B(), 2, 0)));
      // Unlink V3 on Zone A racing delete marker on Zone B and PUT on Zone A
      sc += (sizeof(sc), Three(ReqArg(O_UNLINK_INST, Z_A(), 3, 0), ReqZ(O_DEL_OBJ, Z_B()), ReqZ(O_PUT_VER, Z_A())));
      // Concurrent OIDC create (Zone A & Zone B) and delete (Zone B)
      sc += (sizeof(sc), Three(ReqArg(O_CREATE_OIDC, Z_A(), 2, 202), ReqArg(O_CREATE_OIDC, Z_B(), 3, 303), ReqArg(O_DELETE_OIDC, Z_B(), 1, 0)));
      // STS AssumeRole on Zone B + CreateRole(role 2 with attached policy) on Zone B
      sc += (sizeof(sc), Two(ReqOut(O_ASSUME_ROLE, Z_B(), 1, 1), ReqArg(O_CREATE_ROLE, Z_B(), 2, 1)));
      // Forwarded STS CreateBucket + spoofed STS attempt + forwarded DeleteRole(role 2 -> 409 DeleteConflict)
      sc += (sizeof(sc), Three(ReqIn(O_STS_CREATE_BUCKET, Z_B(), 20, 1), ReqIn(O_STS_SPOOF_BUCKET, Z_A(), 21, 1), ReqArg(O_DELETE_ROLE, Z_B(), 2, 0)));
      new Driver((cfg = c, init = InitAllCluster(false, true), script = sc));
    }
  }
}

// =========================================================================
// 8. Unscripted Nondeterministic P Chaos Exploration Drivers (choose(...))
// =========================================================================

machine MsChaosDriver {
  var cfg: tCfg;
  var store: machine;
  var mode: int; // 0 = data sync focus, 1 = meta/IAM/STS + active-active writes
  var phasesLeft: int;
  var outstanding: int;
  var nextRid: int;
  var syncPaused: bool;
  var slots: map[int, tOut];
  var outSlot: map[int, int];
  var knownInsts: seq[int];

  fun PickZone(): int {
    if ($) {
      return Z_A();
    }
    return Z_B();
  }

  fun PickInst(): int {
    if (sizeof(knownInsts) == 0) {
      return choose(4);
    }
    return knownInsts[choose(sizeof(knownInsts))];
  }

  fun RandDataReq(): tReq {
    var k: int;
    var z: int;
    z = PickZone();
    k = choose(8);
    if (k == 0 || k == 1) {
      return ReqZ(O_PUT_VER, z);
    } else if (k == 2 || k == 3) {
      return ReqZ(O_DEL_OBJ, z);
    } else if (k == 4 || k == 5) {
      return ReqArg(O_UNLINK_INST, z, PickInst(), 0);
    } else if (k == 6) {
      if (!syncPaused) {
        syncPaused = true;
        return ReqZ(O_PAUSE_SYNC, z);
      } else {
        syncPaused = false;
        return ReqZ(O_RESUME_SYNC, z);
      }
    } else {
      if (syncPaused) {
        syncPaused = false;
        return ReqZ(O_RESUME_SYNC, z);
      }
      return ReqZ(O_WAIT_SYNC, z);
    }
  }

  fun RandMetaIamReq(): tReq {
    var k: int;
    var z: int;
    var id: int;
    z = PickZone();
    k = choose(11);
    if (k == 0) {
      id = 1 + choose(3);
      return ReqArg(O_CREATE_OIDC, z, id, 100 + choose(3));
    } else if (k == 1) {
      id = 1 + choose(3);
      return ReqArg(O_DELETE_OIDC, z, id, 0);
    } else if (k == 2) {
      // Role 1 is the persistent STS-authorized role; roles 2..3 undergo full lifecycle churn
      id = 2 + choose(2);
      return ReqArg(O_CREATE_ROLE, z, id, choose(4));
    } else if (k == 3) {
      id = 2 + choose(2);
      return ReqArg(O_ATTACH_ROLE_POLICY, z, id, 0);
    } else if (k == 4) {
      id = 2 + choose(2);
      return ReqArg(O_DETACH_ROLE_POLICY, z, id, 0);
    } else if (k == 5) {
      // DeleteRole on role 1 (seeded with hasPolicies=true) exercises 409 DeleteConflict
      // forwarding (#71098) while never removing role 1; roles 2..3 delete freely.
      id = 1 + choose(3);
      return ReqArg(O_DELETE_ROLE, z, id, 0);
    } else if (k == 6) {
      if ($) {
        return ReqOut(O_ASSUME_ROLE, z, 1, 1);
      }
      // Exercise AssumeRole on dynamic/missing roles 2..3 without overwriting slot 1
      return ReqOut(O_ASSUME_ROLE, z, 2 + choose(2), 0);
    } else if (k == 7) {
      if (1 in slots && slots[1].valid) {
        return ReqIn(O_STS_CREATE_BUCKET, z, 10 + choose(3), 1);
      }
      return ReqOut(O_ASSUME_ROLE, z, 1, 1);
    } else if (k == 8) {
      if (1 in slots && slots[1].valid) {
        return ReqIn(O_STS_SPOOF_BUCKET, Z_A(), 20 + choose(2), 1);
      }
      return ReqArg(O_PUT_BAD_BUCKET_POLICY, z, 10 + choose(3), 0);
    } else if (k == 9) {
      return ReqArg(O_PUT_BAD_BUCKET_POLICY, z, 10 + choose(3), 0);
    } else {
      return RandDataReq();
    }
  }

  fun RandReq(): tReq {
    if (mode == 0) {
      return RandDataReq();
    }
    if ($) {
      return RandMetaIamReq();
    }
    return RandDataReq();
  }

  fun LaunchPhase() {
    var nOps: int;
    var i: int;
    var r: tReq;
    var input: tOut;
    var hasSyncCtrl: bool;

    nOps = 2 + choose(2); // 2..3 concurrent ops per chaos phase
    hasSyncCtrl = false;
    i = 0;
    while (i < nOps) {
      r = RandReq();
      // Emit at most one sync-control op (O_PAUSE_SYNC / O_RESUME_SYNC / O_WAIT_SYNC)
      // per phase so MsChaosDriver.syncPaused stays synchronized with Store.syncPaused
      // and O_WAIT_SYNC can never deadlock behind a concurrent O_PAUSE_SYNC.
      if (r.op == O_PAUSE_SYNC || r.op == O_RESUME_SYNC || r.op == O_WAIT_SYNC) {
        if (hasSyncCtrl) {
          // Undo any speculative flip done by RandDataReq()
          if (r.op == O_PAUSE_SYNC) {
            syncPaused = false;
          } else if (r.op == O_RESUME_SYNC) {
            syncPaused = true;
          }
          r = ReqZ(O_PUT_VER, PickZone());
        } else {
          hasSyncCtrl = true;
        }
      }
      input = default(tOut);
      if (InSlot(r) in slots) {
        input = slots[InSlot(r)];
      }
      outSlot[nextRid] = OutSlot(r);
      announce eLaunch, (rid = nextRid, req = r, input = input);
      new Rgw((cfg = cfg, store = store, driver = this, rid = nextRid, req = r, input = input));
      nextRid = nextRid + 1;
      outstanding = outstanding + 1;
      i = i + 1;
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, init: tInit, mode: int, phases: int)) {
      cfg = p.cfg;
      mode = p.mode;
      phasesLeft = p.phases;
      outstanding = 0;
      nextRid = FirstRid();
      syncPaused = false;

      if (p.init.initVersions == 1) {
        knownInsts += (sizeof(knownInsts), 0);
      } else if (p.init.initVersions == 3) {
        knownInsts += (sizeof(knownInsts), 1);
        knownInsts += (sizeof(knownInsts), 2);
        knownInsts += (sizeof(knownInsts), 3);
      }

      store = new Store((cfg = cfg, init = p.init));
      phasesLeft = phasesLeft - 1;
      LaunchPhase();
    }

    on eDone do (d: (rid: int, crashed: bool, out: tOut)) {
      if (!d.crashed) {
        if (outSlot[d.rid] != 0 && d.out.valid) {
          slots[outSlot[d.rid]] = d.out;
        }
        if (d.out.valid && d.out.inst >= 0 && !(d.out.inst in knownInsts)) {
          knownInsts += (sizeof(knownInsts), d.out.inst);
        }
      }
      outstanding = outstanding - 1;
      if (outstanding == 0) {
        if (phasesLeft > 0) {
          phasesLeft = phasesLeft - 1;
          LaunchPhase();
        } else {
          send store, eQuiesce, this;
        }
      }
    }

    ignore eQuiesced;
  }
}

machine TestMsChaosDataSync {
  start state S {
    entry {
      var c: tCfg;
      var init: tInit;
      c = DefaultCfg();
      if ($) {
        if ($) {
          init = InitThreeVers();
        } else {
          init = InitEmptyVer();
        }
      } else {
        init = InitSuspendedNull();
        if ($) {
          init.initVersions = 0;
        }
      }
      new MsChaosDriver((cfg = c, init = init, mode = 0, phases = 4));
    }
  }
}

machine TestMsChaosMetaIam {
  start state S {
    entry {
      var c: tCfg;
      var init: tInit;
      c = DefaultCfg();
      // Role 1 is seeded with hasPolicies=true & allowsCreateBucket=true so DeleteRole(1)
      // tests 409 DeleteConflict forwarding while role 1 stays live for STS CreateBucket.
      init = InitAllCluster(true, $);
      if ($) {
        init.verStatus = VS_SUSPENDED;
        init.initVersions = 1;
      }
      new MsChaosDriver((cfg = c, init = init, mode = 1, phases = 4));
    }
  }
}
