/*
 * RGW request workers for the multisite active-active sync & forwarding model.
 *
 * Models:
 * - Active-active S3 object PutObject, DeleteObject, and versioned unlink
 *   against either Zone A (metadata master) or Zone B (secondary).
 * - IAM OIDC provider create/delete with secondary-to-master forwarding
 *   (#64431, PR #67536).
 * - STS AssumeRole + secondary-to-master forwarded S3 CreateBucket re-signed
 *   with system-user credentials while preserving x-amz-security-token
 *   (#71112, PR #56576).
 * - Secondary-to-master IAM/S3 error forwarding via forward_iam_request_to_master
 *   and rgw_forward_request_to_master (#71098, PR #62993).
 */
// @ceph-anchor src/rgw/rgw_rest_oidc_provider.cc:RGWCreateOIDCProvider
// @ceph-anchor src/rgw/rgw_rest_conn.cc:RGWRESTConn::forward_iam_request
// @ceph-anchor src/rgw/rgw_rest_iam.cc:forward_iam_request_to_master
// @ceph-anchor src/rgw/rgw_op.cc:rgw_forward_request_to_master

machine Rgw {
  var cfg: tCfg;
  var store: machine;
  var driver: machine;
  var rid: int;
  var req: tReq;
  var input: tOut;

  start state Work {
    entry (p: (cfg: tCfg, store: machine, driver: machine, rid: int, req: tReq, input: tOut)) {
      cfg = p.cfg;
      store = p.store;
      driver = p.driver;
      rid = p.rid;
      req = p.req;
      input = p.input;

      if (req.op == O_PUT_VER) {
        DoPutVer();
      } else if (req.op == O_DEL_OBJ) {
        DoDelObj();
      } else if (req.op == O_UNLINK_INST) {
        DoUnlinkInst();
      } else if (req.op == O_PAUSE_SYNC) {
        DoPauseSync();
      } else if (req.op == O_RESUME_SYNC) {
        DoResumeSync();
      } else if (req.op == O_WAIT_SYNC) {
        DoWaitSync();
      } else if (req.op == O_CREATE_OIDC) {
        DoOidcMutate(true);
      } else if (req.op == O_DELETE_OIDC) {
        DoOidcMutate(false);
      } else if (req.op == O_CREATE_ROLE) {
        DoCreateRole();
      } else if (req.op == O_ATTACH_ROLE_POLICY) {
        DoRolePolicyUpdate(true);
      } else if (req.op == O_DETACH_ROLE_POLICY) {
        DoRolePolicyUpdate(false);
      } else if (req.op == O_DELETE_ROLE) {
        DoDeleteRole();
      } else if (req.op == O_ASSUME_ROLE) {
        DoAssumeRole();
      } else if (req.op == O_STS_CREATE_BUCKET) {
        DoStsCreateBucket(false);
      } else if (req.op == O_STS_SPOOF_BUCKET) {
        DoStsCreateBucket(true);
      } else if (req.op == O_PUT_BAD_BUCKET_POLICY) {
        DoPutBadBucketPolicy();
      } else {
        AnswerDefault();
      }
    }
  }

  fun Answer(out: tOut) {
    send driver, eDone, (rid = rid, crashed = false, out = out);
  }

  fun AnswerDefault() {
    Answer((
      inst = 0,
      stsAccessKey = 0,
      stsSecretKey = 0,
      stsRoleId = 0,
      httpStatus = 200,
      errCode = EC_NONE,
      valid = true
    ));
  }

  // Simulate pre-#62993 rgw_http_error_to_errno() -> S3/IAM error corruption (#71098)
  fun MapForwardedError(masterHttp: int, masterErr: tErrCode): (httpStatus: int, errCode: tErrCode) {
    if (masterHttp < 400) {
      return (httpStatus = masterHttp, errCode = EC_NONE);
    }
    if (cfg.forwardPreservesErrorCode) {
      // PR #62993: parse XML <ErrorResponse>/<Error> body and preserve exact code
      return (httpStatus = masterHttp, errCode = masterErr);
    }
    // Pre-#62993 bug (#71098): discards XML <Error> body and maps HTTP status to
    // raw POSIX errno via rgw_http_error_to_errno() (e.g. 409 -> -ENOTEMPTY -> BucketNotEmpty).
    if (masterHttp == 409) {
      return (httpStatus = 409, errCode = EC_BUCKET_NOT_EMPTY);
    }
    if (masterHttp == 404) {
      return (httpStatus = 404, errCode = EC_NO_SUCH_KEY);
    }
    if (masterHttp == 400) {
      return (httpStatus = 400, errCode = EC_INTERNAL_ERROR);
    }
    return (httpStatus = masterHttp, errCode = EC_INTERNAL_ERROR);
  }

  fun DoPutVer() {
    var out: tOut;
    send store, eLocalPutVer, (reply = this, zone = req.zone, rid = rid);
    receive {
      case eLocalPutVerRes: (r: (inst: int, epoch: int, rc: tRc)) {
        out = (
          inst = r.inst,
          stsAccessKey = 0,
          stsSecretKey = 0,
          stsRoleId = 0,
          httpStatus = 200,
          errCode = EC_NONE,
          valid = (r.rc == OK)
        );
      }
    }
    Answer(out);
  }

  fun DoDelObj() {
    var out: tOut;
    send store, eLocalDelObj, (reply = this, zone = req.zone, rid = rid);
    receive {
      case eLocalDelObjRes: (r: (inst: int, epoch: int, rc: tRc)) {
        out = (
          inst = r.inst,
          stsAccessKey = 0,
          stsSecretKey = 0,
          stsRoleId = 0,
          httpStatus = 200,
          errCode = EC_NONE,
          valid = (r.rc == OK)
        );
      }
    }
    Answer(out);
  }

  fun DoUnlinkInst() {
    var target: int;
    var out: tOut;
    target = req.argId;
    if (target < 0 && input.valid) {
      target = input.inst;
    }
    send store, eLocalUnlinkInst, (reply = this, zone = req.zone, targetInst = target, rid = rid);
    receive {
      case eLocalUnlinkInstRes: (rc: tRc) {
        out = (
          inst = target,
          stsAccessKey = 0,
          stsSecretKey = 0,
          stsRoleId = 0,
          httpStatus = 200,
          errCode = EC_NONE,
          valid = (rc == OK)
        );
      }
    }
    Answer(out);
  }

  fun DoPauseSync() {
    send store, ePauseSync, this;
    receive {
      case eSyncControlAck: {
      }
    }
    AnswerDefault();
  }

  fun DoResumeSync() {
    send store, eResumeSync, this;
    receive {
      case eSyncControlAck: {
      }
    }
    AnswerDefault();
  }

  fun DoWaitSync() {
    send store, eWaitSync, this;
    receive {
      case eSyncDrained: {
      }
    }
    AnswerDefault();
  }

  // RGWCreateOIDCProvider / RGWDeleteOIDCProvider (#64431, PR #67536)
  fun DoOidcMutate(isCreate: bool) {
    var masterHttp: int;
    var masterErr: tErrCode;
    var mapped: (httpStatus: int, errCode: tErrCode);
    var out: tOut;

    if (req.zone == Z_B()) {
      if (cfg.oidcReplicatesMetadata) {
        // PR #67536: secondary zone forwards OIDC mutation to metadata master Zone A;
        // master persists and logs to mdlog so secondary MetaSyncWorker replicates it.
        send store, eOidcMutate, (
          reply = this,
          zone = Z_A(),
          isCreate = isCreate,
          oidcId = req.argId,
          thumbprint = req.argVal,
          forwardedFromSec = true,
          rid = rid
        );
        receive {
          case eOidcMutateRes: (r: (httpStatus: int, errCode: tErrCode)) {
            masterHttp = r.httpStatus;
            masterErr = r.errCode;
          }
        }
        mapped = MapForwardedError(masterHttp, masterErr);
        if (masterHttp >= 400) {
          announce eSpecForwardedIamResult, (
            rid = rid,
            op = req.op,
            masterHttpStatus = masterHttp,
            masterErrCode = masterErr,
            clientHttpStatus = mapped.httpStatus,
            clientErrCode = mapped.errCode
          );
        }
        out = (
          inst = 0,
          stsAccessKey = 0,
          stsSecretKey = 0,
          stsRoleId = 0,
          httpStatus = mapped.httpStatus,
          errCode = mapped.errCode,
          valid = (mapped.httpStatus == 200)
        );
        Answer(out);
        return;
      } else {
        // Pre-#67536 bug (#64431): secondary zone mutates local pool directly without
        // forwarding to metadata master Zone A!
        send store, eOidcMutate, (
          reply = this,
          zone = Z_B(),
          isCreate = isCreate,
          oidcId = req.argId,
          thumbprint = req.argVal,
          forwardedFromSec = false,
          rid = rid
        );
        receive {
          case eOidcMutateRes: (r: (httpStatus: int, errCode: tErrCode)) {
            out = (
              inst = 0,
              stsAccessKey = 0,
              stsSecretKey = 0,
              stsRoleId = 0,
              httpStatus = r.httpStatus,
              errCode = r.errCode,
              valid = (r.httpStatus == 200)
            );
          }
        }
        Answer(out);
        return;
      }
    }

    // Master Zone A handles directly (Store logs to mdlog iff cfg.oidcReplicatesMetadata)
    send store, eOidcMutate, (
      reply = this,
      zone = Z_A(),
      isCreate = isCreate,
      oidcId = req.argId,
      thumbprint = req.argVal,
      forwardedFromSec = false,
      rid = rid
    );
    receive {
      case eOidcMutateRes: (r: (httpStatus: int, errCode: tErrCode)) {
        out = (
          inst = 0,
          stsAccessKey = 0,
          stsSecretKey = 0,
          stsRoleId = 0,
          httpStatus = r.httpStatus,
          errCode = r.errCode,
          valid = (r.httpStatus == 200)
        );
      }
    }
    Answer(out);
  }

  fun DoCreateRole() {
    var hasPol: bool;
    var allowsBkt: bool;
    var masterHttp: int;
    var masterErr: tErrCode;
    var mapped: (httpStatus: int, errCode: tErrCode);
    var out: tOut;

    hasPol = (req.argVal == 1 || req.argVal == 3);
    allowsBkt = (req.argVal == 2 || req.argVal == 3);

    send store, eRoleCreate, (
      reply = this,
      zone = Z_A(),
      roleId = req.argId,
      hasPolicies = hasPol,
      allowsCreateBucket = allowsBkt,
      forwardedFromSec = (req.zone == Z_B()),
      rid = rid
    );
    receive {
      case eIamOpRes: (r: (httpStatus: int, errCode: tErrCode)) {
        masterHttp = r.httpStatus;
        masterErr = r.errCode;
      }
    }

    if (req.zone == Z_B()) {
      mapped = MapForwardedError(masterHttp, masterErr);
      if (masterHttp >= 400) {
        announce eSpecForwardedIamResult, (
          rid = rid,
          op = req.op,
          masterHttpStatus = masterHttp,
          masterErrCode = masterErr,
          clientHttpStatus = mapped.httpStatus,
          clientErrCode = mapped.errCode
        );
      }
    } else {
      mapped = (httpStatus = masterHttp, errCode = masterErr);
    }

    out = (
      inst = 0,
      stsAccessKey = 0,
      stsSecretKey = 0,
      stsRoleId = req.argId,
      httpStatus = mapped.httpStatus,
      errCode = mapped.errCode,
      valid = (mapped.httpStatus == 200)
    );
    Answer(out);
  }

  fun DoRolePolicyUpdate(attach: bool) {
    var masterHttp: int;
    var masterErr: tErrCode;
    var mapped: (httpStatus: int, errCode: tErrCode);
    var out: tOut;

    send store, eRolePolicyUpdate, (
      reply = this,
      zone = Z_A(),
      roleId = req.argId,
      attach = attach,
      forwardedFromSec = (req.zone == Z_B()),
      rid = rid
    );
    receive {
      case eIamOpRes: (r: (httpStatus: int, errCode: tErrCode)) {
        masterHttp = r.httpStatus;
        masterErr = r.errCode;
      }
    }

    if (req.zone == Z_B()) {
      mapped = MapForwardedError(masterHttp, masterErr);
      if (masterHttp >= 400) {
        announce eSpecForwardedIamResult, (
          rid = rid,
          op = req.op,
          masterHttpStatus = masterHttp,
          masterErrCode = masterErr,
          clientHttpStatus = mapped.httpStatus,
          clientErrCode = mapped.errCode
        );
      }
    } else {
      mapped = (httpStatus = masterHttp, errCode = masterErr);
    }

    out = (
      inst = 0,
      stsAccessKey = 0,
      stsSecretKey = 0,
      stsRoleId = req.argId,
      httpStatus = mapped.httpStatus,
      errCode = mapped.errCode,
      valid = (mapped.httpStatus == 200)
    );
    Answer(out);
  }

  fun DoDeleteRole() {
    var masterHttp: int;
    var masterErr: tErrCode;
    var mapped: (httpStatus: int, errCode: tErrCode);
    var out: tOut;

    send store, eRoleDelete, (
      reply = this,
      zone = Z_A(),
      roleId = req.argId,
      forwardedFromSec = (req.zone == Z_B()),
      rid = rid
    );
    receive {
      case eIamOpRes: (r: (httpStatus: int, errCode: tErrCode)) {
        masterHttp = r.httpStatus;
        masterErr = r.errCode;
      }
    }

    if (req.zone == Z_B()) {
      mapped = MapForwardedError(masterHttp, masterErr);
      announce eSpecForwardedIamResult, (
        rid = rid,
        op = req.op,
        masterHttpStatus = masterHttp,
        masterErrCode = masterErr,
        clientHttpStatus = mapped.httpStatus,
        clientErrCode = mapped.errCode
      );
    } else {
      mapped = (httpStatus = masterHttp, errCode = masterErr);
    }

    out = (
      inst = 0,
      stsAccessKey = 0,
      stsSecretKey = 0,
      stsRoleId = req.argId,
      httpStatus = mapped.httpStatus,
      errCode = mapped.errCode,
      valid = (mapped.httpStatus == 200)
    );
    Answer(out);
  }

  fun DoAssumeRole() {
    var out: tOut;
    send store, eAssumeRole, (reply = this, zone = req.zone, roleId = req.argId, rid = rid);
    receive {
      case eAssumeRoleRes: (r: (
        ok: bool,
        stsAccessKey: int,
        stsSecretKey: int,
        stsRoleId: int,
        httpStatus: int,
        errCode: tErrCode
      )) {
        out = (
          inst = 0,
          stsAccessKey = r.stsAccessKey,
          stsSecretKey = r.stsSecretKey,
          stsRoleId = r.stsRoleId,
          httpStatus = r.httpStatus,
          errCode = r.errCode,
          valid = r.ok
        );
      }
    }
    Answer(out);
  }

  fun DoStsCreateBucket(spoofed: bool) {
    var secHttp: int;
    var secErr: tErrCode;
    var masterHttp: int;
    var masterErr: tErrCode;
    var out: tOut;

    if (spoofed) {
      // Negative security test: non-system attacker signs with own key while
      // presenting another principal's x-amz-security-token directly to master Zone A.
      send store, eStsCreateBucket, (
        reply = this,
        zone = Z_A(),
        bucketId = req.argId,
        sigAccessKey = ATTACKER_ACCESS_KEY(),
        sigSecretKey = ATTACKER_SECRET_KEY(),
        hasSecToken = true,
        tokenAccessKey = input.stsAccessKey,
        tokenSecretKey = input.stsSecretKey,
        tokenRoleId = input.stsRoleId,
        rid = rid
      );
      receive {
        case eStsCreateBucketRes: (r: (httpStatus: int, errCode: tErrCode)) {
          masterHttp = r.httpStatus;
          masterErr = r.errCode;
        }
      }
      announce eSpecForwardedS3Result, (
        rid = rid,
        op = req.op,
        zone = Z_A(),
        httpStatus = masterHttp,
        errCode = masterErr,
        validSts = false,
        spoofed = true
      );
      out = (
        inst = 0,
        stsAccessKey = 0,
        stsSecretKey = 0,
        stsRoleId = 0,
        httpStatus = masterHttp,
        errCode = masterErr,
        valid = (masterHttp == 200)
      );
      Answer(out);
      return;
    }

    if (req.zone == Z_B()) {
      // Step 1: Secondary Zone B authenticates client's STS token & signature locally
      send store, eStsCreateBucket, (
        reply = this,
        zone = Z_B(),
        bucketId = req.argId,
        sigAccessKey = input.stsAccessKey,
        sigSecretKey = input.stsSecretKey,
        hasSecToken = input.valid,
        tokenAccessKey = input.stsAccessKey,
        tokenSecretKey = input.stsSecretKey,
        tokenRoleId = input.stsRoleId,
        rid = rid
      );
      receive {
        case eStsCreateBucketRes: (r: (httpStatus: int, errCode: tErrCode)) {
          secHttp = r.httpStatus;
          secErr = r.errCode;
        }
      }
      if (secHttp != 200) {
        announce eSpecForwardedS3Result, (
          rid = rid,
          op = req.op,
          zone = Z_B(),
          httpStatus = secHttp,
          errCode = secErr,
          validSts = input.valid,
          spoofed = false
        );
        out = (
          inst = 0,
          stsAccessKey = 0,
          stsSecretKey = 0,
          stsRoleId = 0,
          httpStatus = secHttp,
          errCode = secErr,
          valid = false
        );
        Answer(out);
        return;
      }

      // Step 2: Secondary Zone B forwards CreateBucket to master Zone A re-signed
      // with system user credentials while preserving x-amz-security-token (#71112)
      send store, eStsCreateBucket, (
        reply = this,
        zone = Z_A(),
        bucketId = req.argId,
        sigAccessKey = SYS_ACCESS_KEY(),
        sigSecretKey = SYS_SECRET_KEY(),
        hasSecToken = input.valid,
        tokenAccessKey = input.stsAccessKey,
        tokenSecretKey = input.stsSecretKey,
        tokenRoleId = input.stsRoleId,
        rid = rid
      );
      receive {
        case eStsCreateBucketRes: (r: (httpStatus: int, errCode: tErrCode)) {
          masterHttp = r.httpStatus;
          masterErr = r.errCode;
        }
      }
      announce eSpecForwardedS3Result, (
        rid = rid,
        op = req.op,
        zone = Z_B(),
        httpStatus = masterHttp,
        errCode = masterErr,
        validSts = input.valid,
        spoofed = false
      );
      out = (
        inst = 0,
        stsAccessKey = 0,
        stsSecretKey = 0,
        stsRoleId = 0,
        httpStatus = masterHttp,
        errCode = masterErr,
        valid = (masterHttp == 200)
      );
      Answer(out);
      return;
    }

    // Direct STS CreateBucket on master Zone A
    send store, eStsCreateBucket, (
      reply = this,
      zone = Z_A(),
      bucketId = req.argId,
      sigAccessKey = input.stsAccessKey,
      sigSecretKey = input.stsSecretKey,
      hasSecToken = input.valid,
      tokenAccessKey = input.stsAccessKey,
      tokenSecretKey = input.stsSecretKey,
      tokenRoleId = input.stsRoleId,
      rid = rid
    );
    receive {
      case eStsCreateBucketRes: (r: (httpStatus: int, errCode: tErrCode)) {
        masterHttp = r.httpStatus;
        masterErr = r.errCode;
      }
    }
    announce eSpecForwardedS3Result, (
      rid = rid,
      op = req.op,
      zone = Z_A(),
      httpStatus = masterHttp,
      errCode = masterErr,
      validSts = input.valid,
      spoofed = false
    );
    out = (
      inst = 0,
      stsAccessKey = 0,
      stsSecretKey = 0,
      stsRoleId = 0,
      httpStatus = masterHttp,
      errCode = masterErr,
      valid = (masterHttp == 200)
    );
    Answer(out);
  }

  fun DoPutBadBucketPolicy() {
    var masterHttp: int;
    var masterErr: tErrCode;
    var mapped: (httpStatus: int, errCode: tErrCode);
    var out: tOut;

    send store, ePutBadBucketPolicy, (
      reply = this,
      zone = Z_A(),
      bucketId = req.argId,
      forwardedFromSec = (req.zone == Z_B()),
      rid = rid
    );
    receive {
      case eIamOpRes: (r: (httpStatus: int, errCode: tErrCode)) {
        masterHttp = r.httpStatus;
        masterErr = r.errCode;
      }
    }

    if (req.zone == Z_B()) {
      mapped = MapForwardedError(masterHttp, masterErr);
      announce eSpecForwardedIamResult, (
        rid = rid,
        op = req.op,
        masterHttpStatus = masterHttp,
        masterErrCode = masterErr,
        clientHttpStatus = mapped.httpStatus,
        clientErrCode = mapped.errCode
      );
    } else {
      mapped = (httpStatus = masterHttp, errCode = masterErr);
    }

    out = (
      inst = 0,
      stsAccessKey = 0,
      stsSecretKey = 0,
      stsRoleId = 0,
      httpStatus = mapped.httpStatus,
      errCode = mapped.errCode,
      valid = (mapped.httpStatus == 200)
    );
    Answer(out);
  }
}
