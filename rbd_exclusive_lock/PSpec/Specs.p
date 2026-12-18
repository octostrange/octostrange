// Safety and liveness specifications for Ceph librbd ExclusiveLock / Watcher / ImageState / Operations model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

spec RbdLockSafety observes
  eRbdSpecDeadlock,
  eRbdSpecLiveness,
  eRbdSpecUaf,
  eRbdSpecSplitBrain,
  eRbdSpecAbort,
  eRbdSpecContract
{
  start state Monitor {
    on eRbdSpecDeadlock do (msg: string) {
      assert false, format("librbd deadlock violation: {0}", msg);
    }

    on eRbdSpecLiveness do (msg: string) {
      assert false, format("librbd liveness/hang violation: {0}", msg);
    }

    on eRbdSpecUaf do (msg: string) {
      assert false, format("librbd UAF/double-free violation: {0}", msg);
    }

    on eRbdSpecSplitBrain do (msg: string) {
      assert false, format("librbd exclusive-lock split-brain/fencing violation: {0}", msg);
    }

    on eRbdSpecAbort do (msg: string) {
      assert false, format("librbd fatal ceph_assert/SIGABRT violation: {0}", msg);
    }

    on eRbdSpecContract do (msg: string) {
      assert false, format("librbd lock/watcher contract violation: {0}", msg);
    }
  }
}
