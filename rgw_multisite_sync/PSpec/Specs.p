/*
 * Safety specifications for the RGW multisite active-active sync & forwarding model.
 *
 * 1. OlhZonesConverge: at quiesce (after all async bidirectional data-sync ops
 *    drain), Zone A and Zone B have identical current OLH target, delete-marker
 *    state, null-version delete-marker representation, surviving version set,
 *    and chronological latest version (#68466, #75340, #73540).
 * 2. MetadataZonesConverge: at quiesce (after all async mdlog sync ops drain),
 *    Zone A and Zone B have identical OIDC provider, role, and bucket metadata
 *    (#64431, #71112, #71098).
 * 3. ForwardedS3IamContract: forwarded STS-authenticated S3 writes succeed
 *    (never falsely 403 AccessDenied), spoofed non-system STS requests are
 *    still rejected with 403, and forwarded IAM/S3 errors preserve exact
 *    error codes (e.g. DeleteConflict, never BucketNotEmpty) (#71112, #71098).
 */

spec OlhZonesConverge observes eSpecOlhQuiesce {
  start state Watch {
    on eSpecOlhQuiesce do (p: (zA: tZoneState, zB: tZoneState)) {
      var zA: tZoneState;
      var zB: tZoneState;
      var k: int;
      var cur: tVerEntry;
      var ent: tVerEntry;

      zA = p.zA;
      zB = p.zB;

      // Suspended-bucket delete markers MUST remain null (inst == 0) on both zones (#73540)
      if (zA.verStatus == VS_SUSPENDED && (zA.headDeleteMarker || zB.headDeleteMarker)) {
        assert zA.headTargetInst == 0 && zB.headTargetInst == 0 &&
               zA.headDeleteMarker && zB.headDeleteMarker,
          format("OLH convergence failed: suspended bucket null delete marker diverged (Zone A: inst={0}, dm={1}; Zone B: inst={2}, dm={3})",
                 zA.headTargetInst, zA.headDeleteMarker, zB.headTargetInst, zB.headDeleteMarker);
      }

      // OLH head existence must match between Zone A and Zone B
      assert zA.headPresent == zB.headPresent,
        format("OLH convergence failed: Zone A headPresent={0} != Zone B headPresent={1}",
               zA.headPresent, zB.headPresent);

      // Current OLH head target must match between Zone A and Zone B (#68466, #75340)
      assert zA.headTargetInst == zB.headTargetInst,
        format("OLH convergence failed: Zone A and Zone B head targets diverged (Zone A={0}, Zone B={1})",
               zA.headTargetInst, zB.headTargetInst);

      // Each zone's applied OLH head object must match its bucket-index BIOLHEntry
      assert zA.headTargetInst == zA.olhTargetInst,
        format("OLH convergence failed: Zone A head target ({0}) diverged from bucket-index OLH ({1})",
               zA.headTargetInst, zA.olhTargetInst);
      assert zB.headTargetInst == zB.olhTargetInst,
        format("OLH convergence failed: Zone B head target ({0}) diverged from bucket-index OLH ({1})",
               zB.headTargetInst, zB.olhTargetInst);

      // Delete-marker state and null-DM representation must match between Zone A and Zone B
      assert zA.headDeleteMarker == zB.headDeleteMarker,
        format("OLH convergence failed: Zone A deleteMarker={0} != Zone B deleteMarker={1}",
               zA.headDeleteMarker, zB.headDeleteMarker);
      if (zA.headDeleteMarker || zB.headDeleteMarker) {
        assert (zA.headTargetInst == 0) == (zB.headTargetInst == 0),
          format("OLH convergence failed: null delete-marker representation diverged (Zone A={0}, Zone B={1})",
                 zA.headTargetInst, zB.headTargetInst);
      }

      // Surviving version sets must match across Zone A and Zone B
      assert sizeof(zA.versions) == sizeof(zB.versions),
        format("OLH convergence failed: surviving version count diverged (Zone A={0}, Zone B={1})",
               sizeof(zA.versions), sizeof(zB.versions));
      foreach (k in keys(zA.versions)) {
        assert k in zB.versions,
          format("OLH convergence failed: version {0} present on Zone A but missing on Zone B", k);
        assert zA.versions[k].isDm == zB.versions[k].isDm,
          format("OLH convergence failed: version {0} delete-marker flag diverged across zones", k);
      }

      // Current OLH target must be the chronologically newest surviving version (#68466)
      if (zA.headPresent && (zA.headTargetInst in zA.versions)) {
        cur = zA.versions[zA.headTargetInst];
        foreach (k in keys(zA.versions)) {
          ent = zA.versions[k];
          assert ent.mtime <= cur.mtime,
            format("OLH convergence failed: chronological order inverted (current inst={0} mtime={1} < surviving inst={2} mtime={3})",
                   cur.inst, cur.mtime, ent.inst, ent.mtime);
        }
      }
    }
  }
}

spec MetadataZonesConverge observes eSpecMetaQuiesce {
  start state Watch {
    on eSpecMetaQuiesce do (p: (zA: tZoneState, zB: tZoneState)) {
      var zA: tZoneState;
      var zB: tZoneState;
      var k: int;

      zA = p.zA;
      zB = p.zB;

      // OIDC provider metadata must converge across Zone A and Zone B (#64431)
      assert sizeof(zA.oidcProviders) == sizeof(zB.oidcProviders),
        format("OIDC provider metadata diverged between Zone A ({0} providers) and Zone B ({1} providers)",
               sizeof(zA.oidcProviders), sizeof(zB.oidcProviders));
      foreach (k in keys(zA.oidcProviders)) {
        assert k in zB.oidcProviders,
          format("OIDC provider metadata diverged: provider {0} on Zone A missing on Zone B", k);
        assert zA.oidcProviders[k].thumbprint == zB.oidcProviders[k].thumbprint,
          format("OIDC provider metadata diverged: provider {0} thumbprint mismatch (Zone A={1}, Zone B={2})",
                 k, zA.oidcProviders[k].thumbprint, zB.oidcProviders[k].thumbprint);
      }

      // IAM Role metadata must converge across Zone A and Zone B
      assert sizeof(zA.roles) == sizeof(zB.roles),
        format("IAM role metadata diverged between Zone A ({0} roles) and Zone B ({1} roles)",
               sizeof(zA.roles), sizeof(zB.roles));
      foreach (k in keys(zA.roles)) {
        assert k in zB.roles,
          format("IAM role metadata diverged: role {0} on Zone A missing on Zone B", k);
        assert zA.roles[k].hasPolicies == zB.roles[k].hasPolicies &&
               zA.roles[k].allowsCreateBucket == zB.roles[k].allowsCreateBucket,
          format("IAM role metadata diverged: role {0} attributes mismatch across zones", k);
      }

      // Bucket metadata must converge across Zone A and Zone B
      assert sizeof(zA.buckets) == sizeof(zB.buckets),
        format("Bucket metadata diverged between Zone A ({0} buckets) and Zone B ({1} buckets)",
               sizeof(zA.buckets), sizeof(zB.buckets));
      foreach (k in zA.buckets) {
        assert k in zB.buckets,
          format("Bucket metadata diverged: bucket {0} on Zone A missing on Zone B", k);
      }
    }
  }
}

spec ForwardedS3IamContract observes eSpecForwardedS3Result, eSpecForwardedIamResult {
  start state Watch {
    on eSpecForwardedS3Result do (p: (
      rid: int,
      op: tOp,
      zone: int,
      httpStatus: int,
      errCode: tErrCode,
      validSts: bool,
      spoofed: bool
    )) {
      // Legitimate STS-authenticated S3 writes forwarded from secondary to master
      // must succeed (never falsely rejected with 403 AccessDenied, #71112)
      if (p.validSts && !p.spoofed) {
        assert p.httpStatus == 200 && p.errCode == EC_NONE,
          format("forwarded STS S3 write (rid={0}, op={1}, zone={2}) falsely rejected with HTTP {3} ({4})",
                 p.rid, p.op, p.zone, p.httpStatus, ErrName(p.errCode));
      }

      // Spoofed non-system requests presenting another principal's STS security token
      // must still be rejected with 403 AccessDenied
      if (p.spoofed) {
        assert p.httpStatus == 403 && p.errCode == EC_ACCESS_DENIED,
          format("spoofed STS request (rid={0}) was not rejected with HTTP 403 AccessDenied (got HTTP {1} {2})",
                 p.rid, p.httpStatus, ErrName(p.errCode));
      }
    }

    on eSpecForwardedIamResult do (p: (
      rid: int,
      op: tOp,
      masterHttpStatus: int,
      masterErrCode: tErrCode,
      clientHttpStatus: int,
      clientErrCode: tErrCode
    )) {
      // Forwarded IAM / S3 error responses must preserve exact master error codes
      // (e.g. 409 DeleteConflict, never corrupted to BucketNotEmpty via -ENOTEMPTY, #71098)
      if (p.masterHttpStatus >= 400) {
        assert p.clientHttpStatus == p.masterHttpStatus && p.clientErrCode == p.masterErrCode,
          format("forwarded IAM/S3 error corrupted (rid={0}, op={1}): master returned HTTP {2} ({3}), client received HTTP {4} ({5})",
                 p.rid, p.op, p.masterHttpStatus, ErrName(p.masterErrCode), p.clientHttpStatus, ErrName(p.clientErrCode));
      }
    }
  }
}
