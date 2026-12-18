// Phase driver and scenario machines for CephFS RADOS fsync (PR #70356)

machine Driver {
  var client: Client;
  var phases: seq[seq[tReq]];
  var curPhase: int;
  var pendingOps: int;
  var nextRid: int;

  fun LaunchPhase() {
    var i: int;
    var reqs: seq[tReq];
    if (curPhase >= sizeof(phases)) {
      return;
    }
    reqs = phases[curPhase];
    pendingOps = sizeof(reqs);
    i = 0;
    while (i < sizeof(reqs)) {
      nextRid = nextRid + 1;
      send client, eRunOp, (reply = this, rid = nextRid, req = reqs[i]);
      i = i + 1;
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, script: seq[seq[tReq]])) {
      var osds: RadosOsds;
      var mds: Mds;

      osds = new RadosOsds(p.cfg);
      mds = new Mds((cfg = p.cfg, osds = osds));
      client = new Client((cfg = p.cfg, osds = osds, mds = mds));

      phases = p.script;
      curPhase = 0;
      pendingOps = 0;
      nextRid = 0;
      LaunchPhase();
    }

    on eOpDone do (res: (rid: int, ok: bool)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        curPhase = curPhase + 1;
        LaunchPhase();
      }
    }
  }
}

fun One(r: tReq): seq[tReq] {
  var s: seq[tReq];
  s += (0, r);
  return s;
}

fun Two(a: tReq, b: tReq): seq[tReq] {
  var s: seq[tReq];
  s += (0, a);
  s += (1, b);
  return s;
}

fun Pr70356Cfg(): tCfg {
  return (
    preIncrementCattr = false,
    ocMergePreservesCattr = false,
    ocSplitPreservesMeta = false,
    osdMonotonicCattrMtime = false,
    lockerChecksCattrInUpdate = false,
    dirtySetattrTracksAuthXattr = false,
    fsyncWaitsFlushingWhenClean = false,
    confChangeSafeRankLookup = false,
    perMdsFeatureCheck = false,
    mixedMdsCluster = false,
    onlyRank1Session = false,
    initSize = 0,
    initMtime = 100,
    initCattr = 0
  );
}

fun AllFixedCfg(): tCfg {
  return (
    preIncrementCattr = true,
    ocMergePreservesCattr = true,
    ocSplitPreservesMeta = true,
    osdMonotonicCattrMtime = true,
    lockerChecksCattrInUpdate = true,
    dirtySetattrTracksAuthXattr = true,
    fsyncWaitsFlushingWhenClean = true,
    confChangeSafeRankLookup = true,
    perMdsFeatureCheck = true,
    mixedMdsCluster = false,
    onlyRank1Session = false,
    initSize = 0,
    initMtime = 100,
    initCattr = 0
  );
}

fun ReqDirect(oid: int, endSize: int, opMtime: int): tReq {
  return (kind = OP_WRITE_DIRECT, oid = oid, endSize = endSize, opMtime = opMtime, newMode = 0);
}
fun ReqBuf(seg: int, endSize: int, opMtime: int): tReq {
  return (kind = OP_WRITE_BUFFERED, oid = seg, endSize = endSize, opMtime = opMtime, newMode = 0);
}
fun ReqSplit(endSize: int, opMtime: int): tReq {
  return (kind = OP_WRITE_SPLIT_OVERLAP, oid = 0, endSize = endSize, opMtime = opMtime, newMode = 0);
}
fun ReqSetattrFile(endSize: int, opMtime: int): tReq {
  return (kind = OP_SETATTR_FILE, oid = 0, endSize = endSize, opMtime = opMtime, newMode = 0);
}
fun ReqSetattrAuth(mode: int): tReq {
  return (kind = OP_SETATTR_AUTH, oid = 0, endSize = 0, opMtime = 0, newMode = mode);
}
fun ReqBgFlush(): tReq {
  return (kind = OP_BG_CAP_FLUSH, oid = 0, endSize = 0, opMtime = 0, newMode = 0);
}
fun ReqFsync(): tReq {
  return (kind = OP_FSYNC, oid = 0, endSize = 0, opMtime = 0, newMode = 0);
}
fun ReqConfChangeRank1(): tReq {
  return (kind = OP_CONF_CHANGE_RANK1, oid = 0, endSize = 0, opMtime = 0, newMode = 0);
}
fun ReqCrash(): tReq {
  return (kind = OP_CRASH_AND_RECOVER, oid = 0, endSize = 0, opMtime = 0, newMode = 0);
}

// --- Bug 1: Off-by-one change_attr persistence (brand-new file & subsequent writes) ---
fun ScriptOffByOne(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqDirect(0, 4096, 110)));
  sc += (1, One(ReqFsync()));
  sc += (2, One(ReqCrash()));
  return sc;
}

machine TestRfOffByOnePr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.preIncrementCattr = false; new Driver((cfg = c, script = ScriptOffByOne())); } }
}
machine TestRfOffByOneFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); new Driver((cfg = c, script = ScriptOffByOne())); } }
}

// --- Bug 2: ObjectCacher::Object::merge_left drops right->change_attr ---
fun ScriptOcMerge(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqBuf(0, 4096, 110)));
  sc += (1, One(ReqBuf(1, 8192, 120)));
  sc += (2, One(ReqFsync()));
  sc += (3, One(ReqCrash()));
  return sc;
}

machine TestRfOcMergePr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.ocMergePreservesCattr = false; new Driver((cfg = c, script = ScriptOcMerge())); } }
}
machine TestRfOcMergeFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); new Driver((cfg = c, script = ScriptOcMerge())); } }
}

// --- Bug 3: ObjectCacher::Object::split drops right->change_attr & right->last_write (mtime=0) ---
fun ScriptOcSplit(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqBuf(0, 8192, 110)));
  sc += (1, One(ReqSplit(4096, 120)));
  sc += (2, One(ReqFsync()));
  sc += (3, One(ReqCrash()));
  return sc;
}

machine TestRfOcSplitPr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.ocSplitPreservesMeta = false; c.osdMonotonicCattrMtime = false; new Driver((cfg = c, script = ScriptOcSplit())); } }
}
machine TestRfOcSplitFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); new Driver((cfg = c, script = ScriptOcSplit())); } }
}

// --- Bug 4: Out-of-order concurrent O_DIRECT writes overwrite OSD mtime & cattr backwards ---
fun ScriptOooWrites(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, Two(ReqDirect(0, 4096, 110), ReqDirect(0, 4096, 120)));
  sc += (1, One(ReqFsync()));
  sc += (2, One(ReqCrash()));
  return sc;
}

machine TestRfOooWritePr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.osdMonotonicCattrMtime = false; new Driver((cfg = c, script = ScriptOooWrites())); } }
}
machine TestRfOooWriteFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); new Driver((cfg = c, script = ScriptOooWrites())); } }
}

// --- Bug 5: Locker::check_inode_max_size skips change_attr update when size & mtime unchanged ---
fun ScriptLockerSameSizeMtime(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  // Existing 4096-byte file with mtime=200 (e.g. same tick or future utimensat); in-place overwrite at mtime=200
  sc += (0, One(ReqDirect(0, 4096, 200)));
  sc += (1, One(ReqFsync()));
  sc += (2, One(ReqCrash()));
  return sc;
}

machine TestRfLockerCattrPr70356 {
  start state S {
    entry {
      var c: tCfg;
      c = AllFixedCfg();
      c.initSize = 4096;
      c.initMtime = 200;
      c.initCattr = 1;
      c.lockerChecksCattrInUpdate = false;
      new Driver((cfg = c, script = ScriptLockerSameSizeMtime()));
    }
  }
}
machine TestRfLockerCattrFix {
  start state S {
    entry {
      var c: tCfg;
      c = AllFixedCfg();
      c.initSize = 4096;
      c.initMtime = 200;
      c.initCattr = 1;
      new Driver((cfg = c, script = ScriptLockerSameSizeMtime()));
    }
  }
}

// --- Bug 6: AUTH_EXCL (chmod/chown) moved to flushing_cap_tids + write + fsync skips waiting ---
fun ScriptAuthFlushRace(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqSetattrAuth(600)));
  sc += (1, One(ReqBgFlush()));
  sc += (2, One(ReqDirect(0, 4096, 110)));
  sc += (3, One(ReqFsync()));
  sc += (4, One(ReqCrash()));
  return sc;
}

machine TestRfAuthFlushPr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.dirtySetattrTracksAuthXattr = false; new Driver((cfg = c, script = ScriptAuthFlushRace())); } }
}
machine TestRfAuthFlushFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); new Driver((cfg = c, script = ScriptAuthFlushRace())); } }
}

// --- Bug 7: dirty_setattr moved to flushing_cap_tids (dirty_caps==0) -> fsync skips wait_sync_caps ---
fun ScriptCleanFlushingSetattr(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqSetattrFile(8192, 150)));
  sc += (1, One(ReqBgFlush()));
  sc += (2, One(ReqFsync()));
  sc += (3, One(ReqCrash()));
  return sc;
}

machine TestRfCleanFlushPr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.fsyncWaitsFlushingWhenClean = false; new Driver((cfg = c, script = ScriptCleanFlushingSetattr())); } }
}
machine TestRfCleanFlushFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); new Driver((cfg = c, script = ScriptCleanFlushingSetattr())); } }
}

// --- Bug 8: handle_conf_change calls mds_sessions.at(0) -> std::out_of_range crash ---
fun ScriptConfChangeRank1(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqConfChangeRank1()));
  return sc;
}

machine TestRfConfCrashPr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.onlyRank1Session = true; c.confChangeSafeRankLookup = false; new Driver((cfg = c, script = ScriptConfChangeRank1())); } }
}
machine TestRfConfCrashFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.onlyRank1Session = true; new Driver((cfg = c, script = ScriptConfChangeRank1())); } }
}

// --- Bug 9: Mixed-version multi-MDS cluster sets global do_rados_fsync from rank 0 ---
machine TestRfMixedMdsPr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.mixedMdsCluster = true; c.perMdsFeatureCheck = false; new Driver((cfg = c, script = ScriptOffByOne())); } }
}
machine TestRfMixedMdsFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.mixedMdsCluster = true; new Driver((cfg = c, script = ScriptOffByOne())); } }
}

// --- Full unmodified PR #70356 vs Full All-Fixed multi-op stress ---
fun ScriptCombinedStress(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqSetattrAuth(600)));
  sc += (1, One(ReqBgFlush()));
  sc += (2, Two(ReqDirect(0, 4096, 110), ReqDirect(1, 8192, 120)));
  sc += (3, One(ReqBuf(0, 4096, 130)));
  sc += (4, One(ReqBuf(1, 8192, 140)));
  sc += (5, One(ReqSplit(4096, 150)));
  sc += (6, One(ReqFsync()));
  sc += (7, One(ReqCrash()));
  return sc;
}

machine TestRfFullPr70356 {
  start state S { entry { var c: tCfg; c = Pr70356Cfg(); new Driver((cfg = c, script = ScriptCombinedStress())); } }
}
machine TestRfAllFixedStress {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); new Driver((cfg = c, script = ScriptCombinedStress())); } }
}
