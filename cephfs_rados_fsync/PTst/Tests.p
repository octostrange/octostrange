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
    fsyncWaitsFlushingWhenNoRados = false,
    trackNonRadosDirtyWrites = false,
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
    fsyncWaitsFlushingWhenNoRados = true,
    trackNonRadosDirtyWrites = true,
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

// --- Bug 10 (chaos-discovered): !doRadosFsync + background check_caps leaves dirty_caps==0 -> fsync skips waiting on flushing CAP_FW ---
fun ScriptNoRadosBgFlush(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqDirect(0, 4096, 110)));
  sc += (1, One(ReqBgFlush()));
  sc += (2, One(ReqFsync()));
  sc += (3, One(ReqCrash()));
  return sc;
}

machine TestRfNoRadosBgFlushPr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.mixedMdsCluster = true; c.fsyncWaitsFlushingWhenNoRados = false; new Driver((cfg = c, script = ScriptNoRadosBgFlush())); } }
}
machine TestRfNoRadosBgFlushFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.mixedMdsCluster = true; new Driver((cfg = c, script = ScriptNoRadosBgFlush())); } }
}

// --- Bug 11 (chaos-discovered): runtime doRadosFsync false->true flip skips MDS flush for prior dirty writes issued with cattr==0 ---
fun ScriptConfFlip(): seq[seq[tReq]] {
  var sc: seq[seq[tReq]];
  sc += (0, One(ReqConfSetRadosFsync(0)));
  sc += (1, One(ReqDirect(0, 4096, 110)));
  sc += (2, One(ReqConfSetRadosFsync(1)));
  sc += (3, One(ReqFsync()));
  sc += (4, One(ReqCrash()));
  return sc;
}

machine TestRfConfFlipPr70356 {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); c.trackNonRadosDirtyWrites = false; new Driver((cfg = c, script = ScriptConfFlip())); } }
}
machine TestRfConfFlipFix {
  start state S { entry { var c: tCfg; c = AllFixedCfg(); new Driver((cfg = c, script = ScriptConfFlip())); } }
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

// ============================================================================
// Unscripted Nondeterministic P Chaos Drivers (choose(...))
// ============================================================================
event eRfChaosTick;

fun ReqConfSetRadosFsync(enable: int): tReq {
  return (kind = OP_CONF_SET_RADOS_FSYNC, oid = enable, endSize = 0, opMtime = 0, newMode = 0);
}
fun ReqMdsHandshake(which: int): tReq {
  return (kind = OP_MDS_HANDSHAKE, oid = which, endSize = 0, opMtime = 0, newMode = 0);
}

// Asynchronous MDS journal committer: lets delayed in-flight cap flushes
// nondeterministically commit at arbitrary interleavings (or stay unacked until crash).
machine MdsAsyncCommitter {
  var mds: Mds;
  var ticksLeft: int;

  start state Pump {
    entry (p: (mds: Mds, ticks: int)) {
      mds = p.mds;
      ticksLeft = p.ticks;
      send this, eRfChaosTick;
    }

    on eRfChaosTick do {
      if (ticksLeft <= 0) {
        goto Done;
      }
      ticksLeft = ticksLeft - 1;
      send mds, eMdsFlushPending;
      send this, eRfChaosTick;
    }
  }

  state Done {
    ignore eRfChaosTick;
  }
}

machine RfChaosDriver {
  var client: Client;
  var mds: Mds;
  var multiMdsMode: bool;
  var roundsLeft: int;
  var pendingOps: int;
  var nextRid: int;
  var curTime: int;
  var hasFsynced: bool;
  var authChangedSinceFsync: bool;
  var finalStage: int; // 0 = random ops, 1 = final fsync, 2 = final crash, 3 = done

  fun PickSize(): int {
    var k: int;
    k = choose(3);
    if (k == 0) { return 4096; }
    if (k == 1) { return 8192; }
    return 12288;
  }

  fun PickMode(): int {
    var k: int;
    k = choose(4);
    if (k == 0) { return 600; }
    if (k == 1) { return 640; }
    if (k == 2) { return 644; }
    return 755;
  }

  fun TickTime(): int {
    // Nondeterministically keep same tick (exercises Locker same-size/same-mtime!) or advance
    if ($) {
      curTime = curTime + 10;
    }
    return curTime;
  }

  fun DispatchOne(r: tReq) {
    nextRid = nextRid + 1;
    pendingOps = pendingOps + 1;
    send client, eRunOp, (reply = this, rid = nextRid, req = r);
  }

  fun LaunchNextRound() {
    var act: int;
    var nChoices: int;
    var oid1: int;
    var oid2: int;
    var sz1: int;
    var sz2: int;
    var t1: int;
    var t2: int;

    if (finalStage == 1) {
      finalStage = 2;
      DispatchOne(ReqFsync());
      return;
    }
    if (finalStage == 2) {
      finalStage = 3;
      DispatchOne(ReqCrash());
      return;
    }
    if (finalStage >= 3) {
      return;
    }

    // Sudden mid-run client crash after at least one fsync (or proceed to final fsync + crash).
    // Only skip the final fsync if no newer chmod/chown happened since the last fsync, because
    // Specs.p checks rec.mode == syncedMode (a newer background-flushed chmod legitimately updates mode).
    if (roundsLeft <= 0) {
      if (hasFsynced && !authChangedSinceFsync && $) {
        finalStage = 3;
        DispatchOne(ReqCrash());
      } else {
        finalStage = 2;
        authChangedSinceFsync = false;
        DispatchOne(ReqFsync());
      }
      return;
    }

    roundsLeft = roundsLeft - 1;
    if (multiMdsMode) {
      nChoices = 13;
    } else {
      nChoices = 10;
    }
    act = choose(nChoices);

    if (act == 0) {
      // Single O_DIRECT write
      oid1 = choose(2);
      sz1 = PickSize();
      t1 = TickTime();
      DispatchOne(ReqDirect(oid1, sz1, t1));
    } else if (act == 1) {
      // Concurrent out-of-order O_DIRECT FwFx writebacks (2 concurrent DirectWriteWorkers!)
      oid1 = choose(2);
      oid2 = choose(2);
      sz1 = PickSize();
      sz2 = PickSize();
      t1 = TickTime();
      t2 = TickTime();
      DispatchOne(ReqDirect(oid1, sz1, t1));
      DispatchOne(ReqDirect(oid2, sz2, t2));
    } else if (act == 2) {
      // Buffered write on segment 0 or 1 (triggers ObjectCacher::Object::merge_left)
      oid1 = choose(2);
      if (oid1 == 0) { sz1 = 4096; } else { sz1 = 8192; }
      t1 = TickTime();
      DispatchOne(ReqBuf(oid1, sz1, t1));
    } else if (act == 3) {
      // Partial buffered overwrite triggering ObjectCacher::Object::split
      t1 = TickTime();
      DispatchOne(ReqSplit(4096, t1));
    } else if (act == 4) {
      // _do_setattr file metadata (truncate extend / utimensat, including future mtime!)
      if ($) { sz1 = PickSize(); } else { sz1 = 0; }
      if ($) {
        curTime = curTime + 50;
        t1 = curTime;
      } else {
        t1 = TickTime();
      }
      DispatchOne(ReqSetattrFile(sz1, t1));
    } else if (act == 5) {
      // _do_setattr chmod/chown under CEPH_CAP_AUTH_EXCL
      authChangedSinceFsync = true;
      DispatchOne(ReqSetattrAuth(PickMode()));
    } else if (act == 6) {
      // Background check_caps -> mark_caps_flushing
      DispatchOne(ReqBgFlush());
    } else if (act == 7) {
      // Mid-run fsync
      hasFsynced = true;
      authChangedSinceFsync = false;
      DispatchOne(ReqFsync());
    } else if (act == 8) {
      // Sudden crash if already fsynced (without newer chmod), else another buffered write
      if (hasFsynced && !authChangedSinceFsync && $) {
        finalStage = 3;
        DispatchOne(ReqCrash());
      } else {
        t1 = TickTime();
        DispatchOne(ReqBuf(choose(2), PickSize(), t1));
      }
    } else if (act == 9) {
      // Concurrent O_DIRECT write racing with background check_caps OR buffered write!
      oid1 = choose(2);
      sz1 = PickSize();
      t1 = TickTime();
      DispatchOne(ReqDirect(oid1, sz1, t1));
      if ($) {
        DispatchOne(ReqBgFlush());
      } else {
        t2 = TickTime();
        DispatchOne(ReqBuf(choose(2), PickSize(), t2));
      }
    } else if (act == 10) {
      // Runtime handle_conf_change("client_fsync_to_rados") flip off/on (plus rank-0 absence check!)
      DispatchOne(ReqConfSetRadosFsync(choose(2)));
    } else if (act == 11) {
      // Multi-MDS session handshake (rank 0, rank 1, or rank 1 rolling upgrade)
      DispatchOne(ReqMdsHandshake(choose(3)));
    } else {
      // Concurrent O_DIRECT write racing with mid-I/O config flip or MDS rolling upgrade!
      oid1 = choose(2);
      sz1 = PickSize();
      t1 = TickTime();
      DispatchOne(ReqDirect(oid1, sz1, t1));
      if ($) {
        DispatchOne(ReqConfSetRadosFsync(choose(2)));
      } else {
        DispatchOne(ReqMdsHandshake(choose(3)));
      }
    }
  }

  start state Run {
    entry (p: (cfg: tCfg, multiMdsMode: bool, rounds: int)) {
      var osds: RadosOsds;

      osds = new RadosOsds(p.cfg);
      mds = new Mds((cfg = p.cfg, osds = osds));
      client = new Client((cfg = p.cfg, osds = osds, mds = mds));
      new MdsAsyncCommitter((mds = mds, ticks = 12));

      multiMdsMode = p.multiMdsMode;
      roundsLeft = p.rounds;
      pendingOps = 0;
      nextRid = 0;
      curTime = p.cfg.initMtime;
      hasFsynced = false;
      authChangedSinceFsync = false;
      finalStage = 0;
      LaunchNextRound();
    }

    on eOpDone do (res: (rid: int, ok: bool)) {
      pendingOps = pendingOps - 1;
      if (pendingOps == 0) {
        LaunchNextRound();
      }
    }
  }
}

machine TestRfChaosClientCrash {
  start state S {
    entry {
      var c: tCfg;
      c = AllFixedCfg();
      if ($) {
        // Existing inode (exercises same-size/same-tick Locker recovery + existing OSD state)
        c.initSize = 4096;
        c.initMtime = 200;
        c.initCattr = 1;
      }
      new RfChaosDriver((cfg = c, multiMdsMode = false, rounds = 4 + choose(3)));
    }
  }
}

machine TestRfChaosMultiMds {
  start state S {
    entry {
      var c: tCfg;
      c = AllFixedCfg();
      c.mixedMdsCluster = $;
      c.onlyRank1Session = $;
      if ($) {
        c.initSize = 4096;
        c.initMtime = 200;
        c.initCattr = 1;
      }
      new RfChaosDriver((cfg = c, multiMdsMode = true, rounds = 4 + choose(3)));
    }
  }
}
