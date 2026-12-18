// Safety and liveness specifications for Ceph librbd + cls_rbd layering & snapshot model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

spec RbdLayeringSafety observes
  eRbdSpecDataCorruption,
  eRbdSpecFastDiff,
  eRbdSpecLayering,
  eRbdSpecMemory,
  eRbdSpecLiveness,
  eRbdSpecMetadata,
  eRbdSpecSafety
{
  start state Monitor {
    on eRbdSpecDataCorruption do (msg: string) {
      assert false, format("RBD data corruption violation: {0}", msg);
    }

    on eRbdSpecFastDiff do (msg: string) {
      assert false, format("RBD ObjectMap/FAST_DIFF violation: {0}", msg);
    }

    on eRbdSpecLayering do (msg: string) {
      assert false, format("RBD layering/parent-child violation: {0}", msg);
    }

    on eRbdSpecMemory do (msg: string) {
      assert false, format("RBD memory/UAF violation: {0}", msg);
    }

    on eRbdSpecLiveness do (msg: string) {
      assert false, format("RBD liveness/deadlock violation: {0}", msg);
    }

    on eRbdSpecMetadata do (msg: string) {
      assert false, format("RBD metadata/pool violation: {0}", msg);
    }

    on eRbdSpecSafety do (msg: string) {
      assert false, format("RBD protocol/API safety violation: {0}", msg);
    }
  }
}
