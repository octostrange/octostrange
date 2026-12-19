// Safety and liveness specifications for CephFS Multi-Rank MDS
// (MDCache / Locker / Migrator / Server / up:rejoin)
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

spec NoSplitBrainAuth observes eSpecSplitBrainAuth {
  start state Monitor {
    on eSpecSplitBrainAuth do (msg: string) {
      assert false, format("CephFS MDS split-brain/subtree auth violation: {0}", msg);
    }
  }
}

spec ClientCapsValid observes eSpecClientCaps {
  start state Monitor {
    on eSpecClientCaps do (msg: string) {
      assert false, format("CephFS MDS client capability invariant violation: {0}", msg);
    }
  }
}

spec DirfragVersionMatches observes eSpecDirfragVersion {
  start state Monitor {
    on eSpecDirfragVersion do (msg: string) {
      assert false, format("CephFS MDS dirfrag version/completeness/ref violation: {0}", msg);
    }
  }
}

spec RefCountsBalanced observes eSpecRefCounts {
  start state Monitor {
    on eSpecRefCounts do (msg: string) {
      assert false, format("CephFS MDS refcount/pin/session-import leak or underflow: {0}", msg);
    }
  }
}

spec StrayFirstValid observes eSpecStrayFirst {
  start state Monitor {
    on eSpecStrayFirst do (msg: string) {
      assert false, format("CephFS MDS stray snap first invariant violation: {0}", msg);
    }
  }
}

spec LockStateValid observes eSpecLockState {
  start state Monitor {
    on eSpecLockState do (msg: string) {
      assert false, format("CephFS MDS distributed lock/lock_cache state violation: {0}", msg);
    }
  }
}

spec NoMdsAssertCrash observes eSpecMdsAssertCrash {
  start state Monitor {
    on eSpecMdsAssertCrash do (msg: string) {
      assert false, format("CephFS MDS fatal ceph_assert/abort/SIGSEGV/livelock violation: {0}", msg);
    }
  }
}
