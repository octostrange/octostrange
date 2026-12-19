/*
 * Test cases for the RGW multisite active-active sync & forwarding model.
 * No test case name may be a prefix of another (p check -tc matches by prefix).
 */

module System = { Driver, MsChaosDriver, Store, Rgw, DataSyncWorker, MetaSyncWorker };

// Combined end-to-end and active-active stress tests
test tcMsAllFixed [main=TestMsAllFixed]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsAllFixed });

test tcMsActiveActiveStress [main=TestMsActiveActiveStress]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsActiveActiveStress });

// #68466 (PR #3526 -> PR #62469): active-active OLH epoch collisions
test tcMs68466Post [main=TestMs68466Post]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs68466Post });

test tcMs68466Fix [main=TestMs68466Fix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs68466Fix });

// #75340 (PR #62469 -> PR #67661): local unlink_instance(olh_epoch=0) bumps olh.epoch
test tcMs75340Pre [main=TestMs75340Pre]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs75340Pre });

test tcMs75340Post [main=TestMs75340Post]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs75340Post });

test tcMs75340Fix [main=TestMs75340Fix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs75340Fix });

test tcMs75340HeadPost [main=TestMs75340HeadPost]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs75340HeadPost });

test tcMs75340HeadFix [main=TestMs75340HeadFix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs75340HeadFix });

// #73540 (PR #7709 -> PR #65948): RGWAsyncRemoveObj drops BUCKET_VERSIONS_SUSPENDED
test tcMs73540Post [main=TestMs73540Post]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs73540Post });

test tcMs73540Fix [main=TestMs73540Fix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs73540Fix });

// #64431 (PR #34275 -> PR #67536): OIDC provider lacks mdlog handler & sec->master forwarding
test tcMs64431Post [main=TestMs64431Post]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs64431Post });

test tcMs64431SecPost [main=TestMs64431SecPost]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs64431SecPost });

test tcMs64431Fix [main=TestMs64431Fix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs64431Fix });

// #71112 (PR #23504 -> PR #56576): STSEngine rejects forwarded system-user-signed S3 writes
test tcMs71112Post [main=TestMs71112Post]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs71112Post });

test tcMs71112Fix [main=TestMs71112Fix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs71112Fix });

// #71098 (PR #415 -> PR #62993): forward_iam_request_to_master discards XML <Error> code
test tcMs71098Post [main=TestMs71098Post]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs71098Post });

test tcMs71098Fix [main=TestMs71098Fix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMs71098Fix });

// Chaos-discovered cls_rgw.cc suspended-bucket stale null link_olh / unlink_instance bugs
test tcMsStaleNullLinkMain [main=TestMsStaleNullLinkMain]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsStaleNullLinkMain });

test tcMsStaleNullLinkFix [main=TestMsStaleNullLinkFix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsStaleNullLinkFix });

test tcMsStaleNullUnlinkMain [main=TestMsStaleNullUnlinkMain]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsStaleNullUnlinkMain });

test tcMsStaleNullUnlinkFix [main=TestMsStaleNullUnlinkFix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsStaleNullUnlinkFix });

test tcMsNullUnlinkEpochMain [main=TestMsNullUnlinkEpochMain]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsNullUnlinkEpochMain });

test tcMsNullUnlinkEpochFix [main=TestMsNullUnlinkEpochFix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsNullUnlinkEpochFix });

test tcMsClearOlhResurrectMain [main=TestMsClearOlhResurrectMain]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsClearOlhResurrectMain });

test tcMsClearOlhResurrectFix [main=TestMsClearOlhResurrectFix]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsClearOlhResurrectFix });

// Unscripted nondeterministic P chaos exploration (choose(...))
test tcMsChaosDataSync [main=TestMsChaosDataSync]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsChaosDataSync });

test tcMsChaosMetaIam [main=TestMsChaosMetaIam]:
  assert OlhZonesConverge, MetadataZonesConverge, ForwardedS3IamContract in (union System, { TestMsChaosMetaIam });
