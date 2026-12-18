// Safety specifications for CephFS "RADOS fsync" (PR #70356)

spec RadosFsyncInvariants observes eSpecFsyncCommitted, eSpecPostCrashRecovered, eSpecClientCrashBug {
  var hasSynced: bool;
  var syncedSize: int;
  var syncedMtime: int;
  var syncedCattr: int;
  var syncedMode: int;

  start state Monitor {
    entry {
      hasSynced = false;
      syncedSize = 0;
      syncedMtime = 0;
      syncedCattr = 0;
      syncedMode = 644;
    }

    on eSpecClientCrashBug do (msg: string) {
      assert false, format("client crash bug: {0}", msg);
    }

    on eSpecFsyncCommitted do (s: tDurableSnap) {
      if (hasSynced) {
        assert s.cattr >= syncedCattr,
          format("change_attr regressed across fsyncs: {0} -> {1}", syncedCattr, s.cattr);
      }
      hasSynced = true;
      syncedSize = s.size;
      syncedMtime = s.mtime;
      syncedCattr = s.cattr;
      syncedMode = s.mode;
    }

    on eSpecPostCrashRecovered do (rec: tDurableSnap) {
      if (hasSynced) {
        assert rec.size >= syncedSize,
          format("file size regressed after crash recovery: synced={0}, recovered={1}",
                 syncedSize, rec.size);
        assert rec.mtime >= syncedMtime,
          format("mtime regressed after crash recovery: synced={0}, recovered={1}",
                 syncedMtime, rec.mtime);
        assert rec.cattr >= syncedCattr,
          format("change_attr regressed after crash recovery: synced={0}, recovered={1} (NFS stale-cache collision)",
                 syncedCattr, rec.cattr);
        assert rec.mode == syncedMode,
          format("chmod/chown mode lost after fsync + crash: synced={0}, recovered={1}",
                 syncedMode, rec.mode);
      }
    }
  }
}
