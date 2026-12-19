// Test cases for Ceph librbd ExclusiveLock / Watcher / ImageState / Operations model
// Every test name is strictly non-prefix of every other test name.

module System = { RbdLockCluster, RbdWorker, RbdDriver, RbdChaosDriver };

test tcRbdLockRpcCompleteHangMain [main=TestRbdLockRpcCompleteHangMain]:
  assert RbdLockSafety in (union System, { TestRbdLockRpcCompleteHangMain });
test tcRbdLockRpcCompleteHangFix [main=TestRbdLockRpcCompleteHangFix]:
  assert RbdLockSafety in (union System, { TestRbdLockRpcCompleteHangFix });

test tcRbdLockStateQueueDeadlockMain [main=TestRbdLockStateQueueDeadlockMain]:
  assert RbdLockSafety in (union System, { TestRbdLockStateQueueDeadlockMain });
test tcRbdLockStateQueueDeadlockFix [main=TestRbdLockStateQueueDeadlockFix]:
  assert RbdLockSafety in (union System, { TestRbdLockStateQueueDeadlockFix });

test tcRbdLockOwnerIdDeadlockMain [main=TestRbdLockOwnerIdDeadlockMain]:
  assert RbdLockSafety in (union System, { TestRbdLockOwnerIdDeadlockMain });
test tcRbdLockOwnerIdDeadlockFix [main=TestRbdLockOwnerIdDeadlockFix]:
  assert RbdLockSafety in (union System, { TestRbdLockOwnerIdDeadlockFix });

test tcRbdLockOwnerLockDeadlockMain [main=TestRbdLockOwnerLockDeadlockMain]:
  assert RbdLockSafety in (union System, { TestRbdLockOwnerLockDeadlockMain });
test tcRbdLockOwnerLockDeadlockFix [main=TestRbdLockOwnerLockDeadlockFix]:
  assert RbdLockSafety in (union System, { TestRbdLockOwnerLockDeadlockFix });

test tcRbdLockDispatchUafMain [main=TestRbdLockDispatchUafMain]:
  assert RbdLockSafety in (union System, { TestRbdLockDispatchUafMain });
test tcRbdLockDispatchUafFix [main=TestRbdLockDispatchUafFix]:
  assert RbdLockSafety in (union System, { TestRbdLockDispatchUafFix });

test tcRbdLockRewatchDropMain [main=TestRbdLockRewatchDropMain]:
  assert RbdLockSafety in (union System, { TestRbdLockRewatchDropMain });
test tcRbdLockRewatchDropFix [main=TestRbdLockRewatchDropFix]:
  assert RbdLockSafety in (union System, { TestRbdLockRewatchDropFix });

test tcRbdLockCookieReuseMain [main=TestRbdLockCookieReuseMain]:
  assert RbdLockSafety in (union System, { TestRbdLockCookieReuseMain });
test tcRbdLockCookieReuseFix [main=TestRbdLockCookieReuseFix]:
  assert RbdLockSafety in (union System, { TestRbdLockCookieReuseFix });

test tcRbdLockUnwatchUafMain [main=TestRbdLockUnwatchUafMain]:
  assert RbdLockSafety in (union System, { TestRbdLockUnwatchUafMain });
test tcRbdLockUnwatchUafFix [main=TestRbdLockUnwatchUafFix]:
  assert RbdLockSafety in (union System, { TestRbdLockUnwatchUafFix });

test tcRbdLockPostAcquireRevertMain [main=TestRbdLockPostAcquireRevertMain]:
  assert RbdLockSafety in (union System, { TestRbdLockPostAcquireRevertMain });
test tcRbdLockPostAcquireRevertFix [main=TestRbdLockPostAcquireRevertFix]:
  assert RbdLockSafety in (union System, { TestRbdLockPostAcquireRevertFix });

test tcRbdLockPreReleaseCrashMain [main=TestRbdLockPreReleaseCrashMain]:
  assert RbdLockSafety in (union System, { TestRbdLockPreReleaseCrashMain });
test tcRbdLockPreReleaseCrashFix [main=TestRbdLockPreReleaseCrashFix]:
  assert RbdLockSafety in (union System, { TestRbdLockPreReleaseCrashFix });

test tcRbdLockCloseNotifyUafMain [main=TestRbdLockCloseNotifyUafMain]:
  assert RbdLockSafety in (union System, { TestRbdLockCloseNotifyUafMain });
test tcRbdLockCloseNotifyUafFix [main=TestRbdLockCloseNotifyUafFix]:
  assert RbdLockSafety in (union System, { TestRbdLockCloseNotifyUafFix });

test tcRbdLockWaitRegHangMain [main=TestRbdLockWaitRegHangMain]:
  assert RbdLockSafety in (union System, { TestRbdLockWaitRegHangMain });
test tcRbdLockWaitRegHangFix [main=TestRbdLockWaitRegHangFix]:
  assert RbdLockSafety in (union System, { TestRbdLockWaitRegHangFix });

test tcRbdLockRefreshReopenMain [main=TestRbdLockRefreshReopenMain]:
  assert RbdLockSafety in (union System, { TestRbdLockRefreshReopenMain });
test tcRbdLockRefreshReopenFix [main=TestRbdLockRefreshReopenFix]:
  assert RbdLockSafety in (union System, { TestRbdLockRefreshReopenFix });

test tcRbdLockPreReleaseUnlockMain [main=TestRbdLockPreReleaseUnlockMain]:
  assert RbdLockSafety in (union System, { TestRbdLockPreReleaseUnlockMain });
test tcRbdLockPreReleaseUnlockFix [main=TestRbdLockPreReleaseUnlockFix]:
  assert RbdLockSafety in (union System, { TestRbdLockPreReleaseUnlockFix });

test tcRbdLockPreAcquireCloseMain [main=TestRbdLockPreAcquireCloseMain]:
  assert RbdLockSafety in (union System, { TestRbdLockPreAcquireCloseMain });
test tcRbdLockPreAcquireCloseFix [main=TestRbdLockPreAcquireCloseFix]:
  assert RbdLockSafety in (union System, { TestRbdLockPreAcquireCloseFix });

test tcRbdLockFeatPrepDeadlockMain [main=TestRbdLockFeatPrepDeadlockMain]:
  assert RbdLockSafety in (union System, { TestRbdLockFeatPrepDeadlockMain });
test tcRbdLockFeatPrepDeadlockFix [main=TestRbdLockFeatPrepDeadlockFix]:
  assert RbdLockSafety in (union System, { TestRbdLockFeatPrepDeadlockFix });

test tcRbdLockAllFixedStress [main=TestRbdLockAllFixedStress]:
  assert RbdLockSafety in (union System, { TestRbdLockAllFixedStress });

test tcRbdLockChaosSingle [main=TestRbdLockChaosSingle]:
  assert RbdLockSafety in (union System, { TestRbdLockChaosSingle });

test tcRbdLockChaosMulti [main=TestRbdLockChaosMulti]:
  assert RbdLockSafety in (union System, { TestRbdLockChaosMulti });
