// CephFS Client + ObjectCacher abstraction for RADOS fsync (PR #70356)
// @ceph-anchor src/client/Client.cc:Client::_write
// @ceph-anchor src/client/Client.cc:Client::_write_success
// @ceph-anchor src/client/Client.cc:Client::_fsync
// @ceph-anchor src/client/Client.cc:Client::_do_setattr
// @ceph-anchor src/client/Client.cc:Client::mark_caps_flushing
// @ceph-anchor src/client/Client.cc:Client::handle_conf_change
// @ceph-anchor src/client/Client.cc:Client::reinit_mds_features
// @ceph-anchor src/osdc/ObjectCacher.cc:ObjectCacher::Object::merge_left
// @ceph-anchor src/osdc/ObjectCacher.cc:ObjectCacher::Object::split

// Helper worker that dispatches an async OSD write and allows interleaving
// between multiple concurrent O_DIRECT writes (e.g. Ganesha worker threads)
machine DirectWriteWorker {
  start state Run {
    entry (p: (
      client: Client,
      osds: RadosOsds,
      reply: machine,
      rid: int,
      oid: int,
      endSize: int,
      opMtime: int,
      sentCattr: int,
      usedRadosFsync: bool
    )) {
      send p.osds, eOsdWrite, (
        reply = this,
        rid = p.rid,
        oid = p.oid,
        endSize = p.endSize,
        mtime = p.opMtime,
        cattr = p.sentCattr
      );
      receive {
        case eOsdWriteAck: (ack: (rid: int, ok: bool)) {
          send p.client, eDirectWriteComplete, (
            reply = p.reply,
            rid = p.rid,
            endSize = p.endSize,
            opMtime = p.opMtime,
            usedRadosFsync = p.usedRadosFsync
          );
        }
      }
    }
  }
}

event eDirectWriteComplete: (reply: machine, rid: int, endSize: int, opMtime: int, usedRadosFsync: bool);

machine Client {
  var cfg: tCfg;
  var osds: RadosOsds;
  var mds: Mds;

  // In-memory inode state
  var inSize: int;
  var inMtime: int;
  var inCattr: int;
  var inMode: int;

  // Cap dirty/flushing state (exact PR #70356 fields)
  var dirtyFw: bool;
  var dirtyFx: bool;
  var dirtyAx: bool;
  var dirtySetattr: bool;
  var dirtyNonRadosWrite: bool;
  var unflushedSetattrTid: int;
  var unflushedNonRadosTid: int;
  var lastFlushTid: int;
  var flushingTids: seq[int];
  var flushingHadAuth: seq[bool];
  var confRadosFsync: bool;
  var authMdsSupportsRadosFsync: bool;
  var lastHandshakeHasRadosFsync: bool;
  var doRadosFsync: bool;

  // ObjectCacher 2-segment BufferHeads on oid=0 (models merge_left & split)
  var bh0: tBh;
  var bh1: tBh;
  var bhMerged: bool;

  // Pending fsync waiter state
  var fsyncWaiting: bool;
  var fsyncReply: machine;
  var fsyncRid: int;
  var fsyncWaitOsdWrites: int;
  var fsyncWaitFlushTid: int;
  var inflightDirectWrites: int;

  // Pending crash reply
  var crashReply: machine;
  var crashRid: int;

  fun HasDirtyCaps(): bool {
    return dirtyFw || dirtyFx || dirtyAx;
  }

  fun DirtyMask(): int {
    var m: int;
    m = 0;
    if (dirtyFw) { m = m + CAP_FW(); }
    if (dirtyFx) { m = m + CAP_FX(); }
    if (dirtyAx) { m = m + CAP_AX(); }
    return m;
  }

  // Models Client::mark_caps_flushing() + check_caps()
  fun StartCapFlush(): int {
    var mask: int;
    var tid: int;
    if (!HasDirtyCaps()) {
      return 0;
    }
    mask = DirtyMask();
    lastFlushTid = lastFlushTid + 1;
    tid = lastFlushTid;
    flushingTids += (sizeof(flushingTids), tid);
    flushingHadAuth += (sizeof(flushingHadAuth), dirtyAx);
    if (dirtySetattr) {
      dirtySetattr = false;
      unflushedSetattrTid = tid;
    }
    if (dirtyNonRadosWrite) {
      dirtyNonRadosWrite = false;
      unflushedNonRadosTid = tid;
    }
    dirtyFw = false;
    dirtyFx = false;
    dirtyAx = false;
    send mds, eMdsCapFlush, (
      reply = this,
      tid = tid,
      capsMask = mask,
      size = inSize,
      mtime = inMtime,
      cattr = inCattr,
      mode = inMode
    );
    return tid;
  }

  fun HasUnackedTid(targetTid: int): bool {
    var i: int;
    if (targetTid <= 0) {
      return false;
    }
    i = 0;
    while (i < sizeof(flushingTids)) {
      if (flushingTids[i] <= targetTid) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  fun TryFinishFsync() {
    if (!fsyncWaiting) {
      return;
    }
    if (fsyncWaitOsdWrites > 0 || inflightDirectWrites > 0) {
      return;
    }
    if (HasUnackedTid(fsyncWaitFlushTid)) {
      return;
    }
    fsyncWaiting = false;
    // Application / NFS server now observes statx() after fsync() returned 0!
    announce eSpecFsyncCommitted, (
      size = inSize,
      mtime = inMtime,
      cattr = inCattr,
      mode = inMode
    );
    send fsyncReply, eOpDone, (rid = fsyncRid, ok = true);
  }

  start state Active {
    entry (p: (cfg: tCfg, osds: RadosOsds, mds: Mds)) {
      cfg = p.cfg;
      osds = p.osds;
      mds = p.mds;

      inSize = cfg.initSize;
      inMtime = cfg.initMtime;
      inCattr = cfg.initCattr;
      inMode = 644;

      dirtyFw = false;
      dirtyFx = false;
      dirtyAx = false;
      dirtySetattr = false;
      dirtyNonRadosWrite = false;
      unflushedSetattrTid = 0;
      unflushedNonRadosTid = 0;
      lastFlushTid = 0;

      // Models Client::reinit_mds_features():
      // In mixedMdsCluster (rank 0 has feature, rank 1 lacks it):
      // - PR #70356 sets single global do_rados_fsync from rank 0 handshake -> true!
      // - Fix intersects across all active MDS sessions / checks auth MDS -> false!
      confRadosFsync = true;
      authMdsSupportsRadosFsync = !cfg.mixedMdsCluster;
      lastHandshakeHasRadosFsync = true;
      if (cfg.mixedMdsCluster && cfg.perMdsFeatureCheck) {
        doRadosFsync = false;
      } else {
        doRadosFsync = true;
      }

      bh0 = (present = false, dirty = false, endSize = 0, lastWrite = 0, cattr = 0);
      bh1 = (present = false, dirty = false, endSize = 0, lastWrite = 0, cattr = 0);
      bhMerged = false;

      fsyncWaiting = false;
      fsyncWaitOsdWrites = 0;
      fsyncWaitFlushTid = 0;
      inflightDirectWrites = 0;
    }

    on eRunOp do (p: (reply: machine, rid: int, req: tReq)) {
      var req: tReq;
      var sentCattr: int;
      var mdsFlush: bool;
      var maxFlushingTid: int;
      var i: int;

      req = p.req;

      if (req.kind == OP_WRITE_DIRECT) {
        // Models Client::_write() -> WriteEncMgr_NotBuffered::do_write()
        if (cfg.preIncrementCattr) {
          inCattr = inCattr + 1;
        }
        // PR #70356 (!preIncrementCattr): passes PRE-write in->change_attr (off by 1, and 0 on brand-new file!)
        if (doRadosFsync) { sentCattr = inCattr; } else { sentCattr = 0; }
        inflightDirectWrites = inflightDirectWrites + 1;
        new DirectWriteWorker((
          client = this,
          osds = osds,
          reply = p.reply,
          rid = p.rid,
          oid = req.oid,
          endSize = req.endSize,
          opMtime = req.opMtime,
          sentCattr = sentCattr,
          usedRadosFsync = doRadosFsync
        ));
        return;
      }

      if (req.kind == OP_WRITE_BUFFERED) {
        // Models WriteEncMgr_Buffered::do_write() -> ObjectCacher::writex() -> try_merge_bh()
        if (cfg.preIncrementCattr) {
          inCattr = inCattr + 1;
        }
        if (doRadosFsync) { sentCattr = inCattr; } else { sentCattr = 0; }

        if (req.oid == 0) {
          if (bh0.present && bh0.dirty) {
            // Preserve existing dirty BH extent/metadata on in-place rewrite
            if (req.endSize > bh0.endSize) { bh0.endSize = req.endSize; }
            if (req.opMtime > bh0.lastWrite) { bh0.lastWrite = req.opMtime; }
            if (sentCattr > bh0.cattr) { bh0.cattr = sentCattr; }
          } else {
            bh0 = (present = true, dirty = true, endSize = req.endSize, lastWrite = req.opMtime, cattr = sentCattr);
          }
        } else {
          if (bh1.present && bh1.dirty) {
            if (req.endSize > bh1.endSize) { bh1.endSize = req.endSize; }
            if (req.opMtime > bh1.lastWrite) { bh1.lastWrite = req.opMtime; }
            if (sentCattr > bh1.cattr) { bh1.cattr = sentCattr; }
          } else {
            bh1 = (present = true, dirty = true, endSize = req.endSize, lastWrite = req.opMtime, cattr = sentCattr);
          }
        }

        // Object::try_merge_bh() -> Object::merge_left(bh0, bh1) when adjacent dirty BHs exist!
        if (bh0.present && bh0.dirty && bh1.present && bh1.dirty && !bhMerged) {
          bhMerged = true;
          if (bh1.endSize > bh0.endSize) { bh0.endSize = bh1.endSize; }
          if (bh1.lastWrite > bh0.lastWrite) { bh0.lastWrite = bh1.lastWrite; }
          if (cfg.ocMergePreservesCattr) {
            if (bh1.cattr > bh0.cattr) { bh0.cattr = bh1.cattr; }
          }
          // PR #70356 ObjectCacher.cc:177 merge_left() does NOT update bh0.cattr -> bh1.cattr is lost!
          bh1.present = false;
          bh1.dirty = false;
        }

        // Immediate _write_success() for buffered write
        if (req.endSize > inSize) { inSize = req.endSize; }
        if (req.opMtime > inMtime) { inMtime = req.opMtime; }
        if (!cfg.preIncrementCattr) {
          inCattr = inCattr + 1;
        }
        dirtyFw = true;
        if (!doRadosFsync) {
          dirtyNonRadosWrite = true;
        }
        send p.reply, eOpDone, (rid = p.rid, ok = true);
        return;
      }

      if (req.kind == OP_WRITE_SPLIT_OVERLAP) {
        // Models partial buffered overwrite triggering Object::split(left, off) on dirty bh0
        // creating right BH (bh1) before overwriting left BH (bh0).
        if (cfg.preIncrementCattr) {
          inCattr = inCattr + 1;
        }
        if (doRadosFsync) { sentCattr = inCattr; } else { sentCattr = 0; }
        if (bh0.present && bh0.dirty) {
          if (cfg.ocSplitPreservesMeta) {
            if (bh1.present && bh1.dirty) {
              if (bh0.endSize > bh1.endSize) { bh1.endSize = bh0.endSize; }
              if (bh0.lastWrite > bh1.lastWrite) { bh1.lastWrite = bh0.lastWrite; }
              if (bh0.cattr > bh1.cattr) { bh1.cattr = bh0.cattr; }
            } else {
              bh1 = (present = true, dirty = true, endSize = bh0.endSize, lastWrite = bh0.lastWrite, cattr = bh0.cattr);
            }
          } else {
            // PR #70356 ObjectCacher.cc:115 split() omits copying last_write and change_attr!
            if (bh1.present && bh1.dirty) {
              if (bh0.endSize > bh1.endSize) { bh1.endSize = bh0.endSize; }
            } else {
              bh1 = (present = true, dirty = true, endSize = bh0.endSize, lastWrite = 0, cattr = 0);
            }
          }
          bhMerged = false;
        }
        // Overwrite left half with newer write
        bh0 = (present = true, dirty = true, endSize = req.endSize, lastWrite = req.opMtime, cattr = sentCattr);
        if (req.endSize > inSize) { inSize = req.endSize; }
        if (req.opMtime > inMtime) { inMtime = req.opMtime; }
        if (!cfg.preIncrementCattr) {
          inCattr = inCattr + 1;
        }
        dirtyFw = true;
        if (!doRadosFsync) {
          dirtyNonRadosWrite = true;
        }
        send p.reply, eOpDone, (rid = p.rid, ok = true);
        return;
      }

      if (req.kind == OP_SETATTR_FILE) {
        if (req.endSize > inSize) { inSize = req.endSize; }
        if (req.opMtime > 0) { inMtime = req.opMtime; }
        inCattr = inCattr + 1;
        dirtyFx = true;
        dirtySetattr = true;
        send p.reply, eOpDone, (rid = p.rid, ok = true);
        return;
      }

      if (req.kind == OP_SETATTR_AUTH) {
        // Models Client::_do_setattr() chmod/chown under CEPH_CAP_AUTH_EXCL
        inMode = req.newMode;
        inCattr = inCattr + 1;
        dirtyAx = true;
        if (cfg.dirtySetattrTracksAuthXattr) {
          dirtySetattr = true;
        }
        // PR #70356 Client.cc:8869/8905 does NOT set dirty_setattr = true for AUTH_EXCL!
        send p.reply, eOpDone, (rid = p.rid, ok = true);
        return;
      }

      if (req.kind == OP_BG_CAP_FLUSH) {
        StartCapFlush();
        send p.reply, eOpDone, (rid = p.rid, ok = true);
        return;
      }

      if (req.kind == OP_CONF_CHANGE_RANK1) {
        // Models Client::handle_conf_change("client_fsync_to_rados")
        if (cfg.onlyRank1Session && !cfg.confChangeSafeRankLookup) {
          // PR #70356 Client.cc:19184: mds_sessions.at(0) throws std::out_of_range!
          announce eSpecClientCrashBug, "Client::handle_conf_change() called mds_sessions.at(0) when rank 0 absent -> std::out_of_range abort";
          send p.reply, eOpDone, (rid = p.rid, ok = false);
          return;
        }
        send p.reply, eOpDone, (rid = p.rid, ok = true);
        return;
      }

      if (req.kind == OP_CONF_SET_RADOS_FSYNC) {
        // Models runtime Client::handle_conf_change("client_fsync_to_rados") flipping on/off
        if (cfg.onlyRank1Session && !cfg.confChangeSafeRankLookup) {
          announce eSpecClientCrashBug, "Client::handle_conf_change() called mds_sessions.at(0) when rank 0 absent -> std::out_of_range abort";
          send p.reply, eOpDone, (rid = p.rid, ok = false);
          return;
        }
        confRadosFsync = (req.oid != 0);
        if (cfg.perMdsFeatureCheck) {
          doRadosFsync = confRadosFsync && authMdsSupportsRadosFsync;
        } else {
          doRadosFsync = confRadosFsync && lastHandshakeHasRadosFsync;
        }
        send p.reply, eOpDone, (rid = p.rid, ok = true);
        return;
      }

      if (req.kind == OP_MDS_HANDSHAKE) {
        // Models Client::reinit_mds_features() on multi-MDS session connect / rolling upgrade:
        // oid=0: rank 0 handshake (supports RADOS_FSYNC)
        // oid=1: rank 1 auth handshake (supports iff authMdsSupportsRadosFsync)
        // oid=2: rank 1 rolling upgrade reconnect (now supports RADOS_FSYNC!)
        if (req.oid == 0) {
          lastHandshakeHasRadosFsync = true;
        } else if (req.oid == 1) {
          lastHandshakeHasRadosFsync = authMdsSupportsRadosFsync;
        } else {
          authMdsSupportsRadosFsync = true;
          lastHandshakeHasRadosFsync = true;
          send mds, eMdsUpgradeRadosFsync;
        }
        if (cfg.perMdsFeatureCheck) {
          doRadosFsync = confRadosFsync && authMdsSupportsRadosFsync;
        } else {
          doRadosFsync = confRadosFsync && lastHandshakeHasRadosFsync;
        }
        send p.reply, eOpDone, (rid = p.rid, ok = true);
        return;
      }

      if (req.kind == OP_FSYNC) {
        // Models Client::_fsync(in, false)
        fsyncWaiting = true;
        fsyncReply = p.reply;
        fsyncRid = p.rid;
        fsyncWaitOsdWrites = 0;
        fsyncWaitFlushTid = 0;

        // 1. Flush dirty ObjectCacher BHs to OSDs (can flush in either order if split!)
        if (bh0.present && bh0.dirty && bh1.present && bh1.dirty) {
          // Two separate dirty BHs (e.g. after split): OSD write order is nondeterministic!
          if ($) {
            send osds, eOsdWrite, (reply = this, rid = 900, oid = 0, endSize = bh0.endSize, mtime = bh0.lastWrite, cattr = bh0.cattr);
            send osds, eOsdWrite, (reply = this, rid = 901, oid = 0, endSize = bh1.endSize, mtime = bh1.lastWrite, cattr = bh1.cattr);
          } else {
            send osds, eOsdWrite, (reply = this, rid = 901, oid = 0, endSize = bh1.endSize, mtime = bh1.lastWrite, cattr = bh1.cattr);
            send osds, eOsdWrite, (reply = this, rid = 900, oid = 0, endSize = bh0.endSize, mtime = bh0.lastWrite, cattr = bh0.cattr);
          }
          fsyncWaitOsdWrites = 2;
          bh0.dirty = false;
          bh1.dirty = false;
          bhMerged = false;
        } else if (bh0.present && bh0.dirty) {
          send osds, eOsdWrite, (reply = this, rid = 900, oid = 0, endSize = bh0.endSize, mtime = bh0.lastWrite, cattr = bh0.cattr);
          fsyncWaitOsdWrites = 1;
          bh0.dirty = false;
          bhMerged = false;
        } else if (bh1.present && bh1.dirty) {
          send osds, eOsdWrite, (reply = this, rid = 901, oid = 0, endSize = bh1.endSize, mtime = bh1.lastWrite, cattr = bh1.cattr);
          fsyncWaitOsdWrites = 1;
          bh1.dirty = false;
          bhMerged = false;
        }

        // 2. Decide whether to flush/wait on MDS caps (PR #70356 Client.cc:13456)
        mdsFlush = false;
        if (HasDirtyCaps()) {
          if (doRadosFsync &&
              !dirtyAx &&
              !dirtySetattr &&
              (!cfg.trackNonRadosDirtyWrites || !dirtyNonRadosWrite) &&
              (sizeof(flushingTids) == 0 ||
               (unflushedSetattrTid < flushingTids[0] &&
                (!cfg.trackNonRadosDirtyWrites || unflushedNonRadosTid < flushingTids[0])))) {
            mdsFlush = false;
          } else {
            mdsFlush = true;
          }
        }

        if (mdsFlush) {
          fsyncWaitFlushTid = StartCapFlush();
        } else if (cfg.fsyncWaitsFlushingWhenClean && sizeof(flushingTids) > 0) {
          // Fix: if any non-write cap / setattr tid is still flushing, OR !doRadosFsync / non-RADOS write tid is flushing, wait for it!
          maxFlushingTid = 0;
          i = 0;
          while (i < sizeof(flushingTids)) {
            if (flushingTids[i] <= unflushedSetattrTid ||
                (cfg.dirtySetattrTracksAuthXattr && flushingHadAuth[i]) ||
                (cfg.fsyncWaitsFlushingWhenNoRados &&
                 (!doRadosFsync || (cfg.trackNonRadosDirtyWrites && flushingTids[i] <= unflushedNonRadosTid)))) {
              if (flushingTids[i] > maxFlushingTid) {
                maxFlushingTid = flushingTids[i];
              }
            }
            i = i + 1;
          }
          fsyncWaitFlushTid = maxFlushingTid;
        }

        TryFinishFsync();
        return;
      }

      if (req.kind == OP_CRASH_AND_RECOVER) {
        crashReply = p.reply;
        crashRid = p.rid;
        send mds, eMdsClientCrash, this;
        goto Crashed;
      }
    }

    on eDirectWriteComplete do (w: (reply: machine, rid: int, endSize: int, opMtime: int, usedRadosFsync: bool)) {
      inflightDirectWrites = inflightDirectWrites - 1;
      // Models Client::_write_success() (PR #70356 Client.cc:12397)
      if (w.endSize > inSize) { inSize = w.endSize; }
      if (w.opMtime > inMtime) { inMtime = w.opMtime; }
      if (!cfg.preIncrementCattr) {
        inCattr = inCattr + 1;
      }
      dirtyFw = true;
      if (!w.usedRadosFsync) {
        dirtyNonRadosWrite = true;
      }
      send w.reply, eOpDone, (rid = w.rid, ok = true);
      TryFinishFsync();
    }

    on eOsdWriteAck do (ack: (rid: int, ok: bool)) {
      if (fsyncWaitOsdWrites > 0) {
        fsyncWaitOsdWrites = fsyncWaitOsdWrites - 1;
      }
      TryFinishFsync();
    }

    on eMdsCapFlushAck do (tid: int) {
      // Models Client::handle_cap_flush_ack() erasing <= tid
      while (sizeof(flushingTids) > 0 && flushingTids[0] <= tid) {
        flushingTids -= (0);
        flushingHadAuth -= (0);
      }
      TryFinishFsync();
    }
  }

  state Crashed {
    on eDirectWriteComplete do (w: (reply: machine, rid: int, endSize: int, opMtime: int, usedRadosFsync: bool)) {}
    on eOsdWriteAck do (ack: (rid: int, ok: bool)) {}
    on eMdsCapFlushAck do (tid: int) {}
    on eMdsRecovered do (snap: tDurableSnap) {
      announce eSpecPostCrashRecovered, snap;
      send crashReply, eOpDone, (rid = crashRid, ok = true);
    }
  }
}
