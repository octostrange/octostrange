// CephFS MDS Locker + RecoveryQueue abstraction for RADOS fsync (PR #70356)
// @ceph-anchor src/mds/Locker.cc:Locker::check_inode_max_size
// @ceph-anchor src/mds/RecoveryQueue.cc:RecoveryQueue::_start
// @ceph-anchor src/mds/RecoveryQueue.cc:RecoveryQueue::_recovered

// Cap bitmasks
fun CAP_FW(): int { return 1; }
fun CAP_FX(): int { return 2; }
fun CAP_AX(): int { return 4; } // CEPH_CAP_AUTH_EXCL (chmod/chown)

machine Mds {
  var cfg: tCfg;
  var osds: RadosOsds;

  // Durable journaled inode metadata on auth MDS (rank 1 if mixedMdsCluster, else rank 0)
  var jSize: int;
  var jMtime: int;
  var jCattr: int;
  var jMode: int;
  var authSupportsRadosFsync: bool;

  // Delayed/in-flight cap flush queue (models async network + journal commit)
  var pendingFlushReply: seq[machine];
  var pendingFlushTid: seq[int];
  var pendingFlushMask: seq[int];
  var pendingFlushSize: seq[int];
  var pendingFlushMtime: seq[int];
  var pendingFlushCattr: seq[int];
  var pendingFlushMode: seq[int];

  var crashed: bool;
  var recoverReply: machine;

  fun ApplyOnePendingFlush() {
    var r: machine;
    var tid: int;
    var mask: int;
    var sz: int;
    var mt: int;
    var ca: int;
    var md: int;

    r = pendingFlushReply[0];
    tid = pendingFlushTid[0];
    mask = pendingFlushMask[0];
    sz = pendingFlushSize[0];
    mt = pendingFlushMtime[0];
    ca = pendingFlushCattr[0];
    md = pendingFlushMode[0];

    pendingFlushReply -= (0);
    pendingFlushTid -= (0);
    pendingFlushMask -= (0);
    pendingFlushSize -= (0);
    pendingFlushMtime -= (0);
    pendingFlushCattr -= (0);
    pendingFlushMode -= (0);

    if ((mask == CAP_FW() || mask == CAP_FX() || mask == (CAP_FW() + CAP_FX()) ||
         mask == (CAP_FW() + CAP_AX()) || mask == (CAP_FX() + CAP_AX()) ||
         mask == (CAP_FW() + CAP_FX() + CAP_AX()))) {
      if (sz > jSize) { jSize = sz; }
      if (mt > jMtime) { jMtime = mt; }
      if (ca > jCattr) { jCattr = ca; }
    }
    if (mask == CAP_AX() || mask == (CAP_FW() + CAP_AX()) ||
        mask == (CAP_FX() + CAP_AX()) || mask == (CAP_FW() + CAP_FX() + CAP_AX())) {
      jMode = md;
      if (ca > jCattr) { jCattr = ca; }
    }
    send r, eMdsCapFlushAck, tid;
  }

  start state Serving {
    entry (p: (cfg: tCfg, osds: RadosOsds)) {
      cfg = p.cfg;
      osds = p.osds;
      jSize = cfg.initSize;
      jMtime = cfg.initMtime;
      jCattr = cfg.initCattr;
      jMode = 644;
      // In a mixed-version cluster, rank 0 has RADOS_FSYNC, auth rank 1 does NOT
      authSupportsRadosFsync = !cfg.mixedMdsCluster;
      crashed = false;
    }

    on eMdsCapFlush do (p: (reply: machine, tid: int, capsMask: int, size: int, mtime: int, cattr: int, mode: int)) {
      if (crashed) {
        return;
      }
      // Enqueue flush; may commit immediately or stay in flight (nondeterministically!)
      pendingFlushReply += (sizeof(pendingFlushReply), p.reply);
      pendingFlushTid += (sizeof(pendingFlushTid), p.tid);
      pendingFlushMask += (sizeof(pendingFlushMask), p.capsMask);
      pendingFlushSize += (sizeof(pendingFlushSize), p.size);
      pendingFlushMtime += (sizeof(pendingFlushMtime), p.mtime);
      pendingFlushCattr += (sizeof(pendingFlushCattr), p.cattr);
      pendingFlushMode += (sizeof(pendingFlushMode), p.mode);

      // Nondeterministically either process immediately or leave pending in flight
      if ($) {
        ApplyOnePendingFlush();
      }
    }

    on eMdsFlushPending do {
      if (!crashed && sizeof(pendingFlushTid) > 0 && $) {
        ApplyOnePendingFlush();
      }
    }

    on eMdsUpgradeRadosFsync do {
      authSupportsRadosFsync = true;
    }

    on eMdsClientCrash do (reply: machine) {
      // Client crashed! Any unacked pending cap flushes from the crashed client are dropped
      // (or may have failed to reach MDS before crash).
      crashed = true;
      recoverReply = reply;
      while (sizeof(pendingFlushTid) > 0) {
        // Nondeterministically drop in-flight unacked flushes (worst-case crash)
        pendingFlushReply -= (0);
        pendingFlushTid -= (0);
        pendingFlushMask -= (0);
        pendingFlushSize -= (0);
        pendingFlushMtime -= (0);
        pendingFlushCattr -= (0);
        pendingFlushMode -= (0);
      }
      // RecoveryQueue::_start -> Filer::probe(..., &fin->size, &fin->mtime, &fin->change_attr, false)
      send osds, eOsdProbe, (reply = this, maxObj = 1, probeCattr = authSupportsRadosFsync);
      goto Recovering;
    }
  }

  state Recovering {
    on eMdsCapFlush do (p: (reply: machine, tid: int, capsMask: int, size: int, mtime: int, cattr: int, mode: int)) {
      // Crashed client's late messages ignored
    }
    ignore eMdsFlushPending, eMdsUpgradeRadosFsync;

    on eOsdProbeDone do (res: (size: int, mtime: int, cattr: int)) {
      // Models Locker::check_inode_max_size(in, true, 0, size, mtime, change_attr)
      var updateSize: bool;
      var newSize: int;
      var newMtime: int;
      var newCattr: int;

      updateSize = res.size > 0;
      newSize = jSize;
      newMtime = jMtime;
      newCattr = jCattr;

      if (updateSize) {
        if (res.size > newSize) { newSize = res.size; }
        if (res.mtime > newMtime) { newMtime = res.mtime; }
        if (res.cattr > newCattr) { newCattr = res.cattr; }

        if (cfg.lockerChecksCattrInUpdate) {
          // Fix: also check latest->change_attr == new_change_attr!
          if (jSize == newSize && jMtime == newMtime && jCattr == newCattr) {
            updateSize = false;
          }
        } else {
          // PR #70356 Locker.cc:3106: omits change_attr check!
          if (jSize == newSize && jMtime == newMtime) {
            updateSize = false;
          }
        }
      }

      if (updateSize) {
        jSize = newSize;
        jMtime = newMtime;
        jCattr = newCattr;
      }

      send recoverReply, eMdsRecovered, (
        size = jSize,
        mtime = jMtime,
        cattr = jCattr,
        mode = jMode
      );
      goto Recovered;
    }
  }

  state Recovered {
    on eMdsCapFlush do (p: (reply: machine, tid: int, capsMask: int, size: int, mtime: int, cattr: int, mode: int)) {}
    ignore eMdsFlushPending, eMdsUpgradeRadosFsync;
  }
}
