// Safety and liveness specifications for Ceph RADOS Objecter client model
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

spec ObjecterSafety observes
  eObjSpecAbort,
  eObjSpecDataRace,
  eObjSpecAccounting,
  eObjSpecSafety,
  eObjSpecLiveness,
  eObjSpecCallback
{
  start state Monitor {
    on eObjSpecAbort do (msg: string) {
      assert false, format("Objecter fatal abort/crash: {0}", msg);
    }

    on eObjSpecDataRace do (msg: string) {
      assert false, format("Objecter data race/UAF: {0}", msg);
    }

    on eObjSpecAccounting do (msg: string) {
      assert false, format("Objecter inflight accounting violation: {0}", msg);
    }

    on eObjSpecSafety do (msg: string) {
      assert false, format("Objecter protocol safety violation: {0}", msg);
    }

    on eObjSpecLiveness do (msg: string) {
      assert false, format("Objecter liveness/deadlock violation: {0}", msg);
    }

    on eObjSpecCallback do (msg: string) {
      assert false, format("Objecter callback/linger contract violation: {0}", msg);
    }
  }
}
