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

test tcRbdLockAllFixedStress [main=TestRbdLockAllFixedStress]:
  assert RbdLockSafety in (union System, { TestRbdLockAllFixedStress });

test tcRbdLockChaosSingle [main=TestRbdLockChaosSingle]:
  assert RbdLockSafety in (union System, { TestRbdLockChaosSingle });

test tcRbdLockChaosMulti [main=TestRbdLockChaosMulti]:
  assert RbdLockSafety in (union System, { TestRbdLockChaosMulti });
