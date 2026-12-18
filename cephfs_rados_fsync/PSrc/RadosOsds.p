// RADOS OSD object store abstraction for CephFS RADOS fsync (PR #70356)
// @ceph-anchor src/osdc/Filer.cc:Filer::write_trunc
// @ceph-anchor src/osdc/Filer.cc:Filer::_probed
// @ceph-anchor src/client/ObjecterWriteback.h:ObjecterWriteback::write

machine RadosOsds {
  var cfg: tCfg;
  var objs: map[int, tObjState];

  start state Ready {
    entry (c: tCfg) {
      cfg = c;
      if (c.initSize > 0) {
        objs[0] = (present = true, size = c.initSize, mtime = c.initMtime, cattr = c.initCattr);
      }
    }

    on eOsdWrite do (p: (reply: machine, rid: int, oid: int, endSize: int, mtime: int, cattr: int)) {
      var o: tObjState;
      if (p.oid in objs) {
        o = objs[p.oid];
      } else {
        o = (present = true, size = 0, mtime = 0, cattr = 0);
      }
      o.present = true;
      if (p.endSize > o.size) {
        o.size = p.endSize;
      }

      if (cfg.osdMonotonicCattrMtime) {
        // Guarded/monotonic persistence: never regress object mtime or cattr on out-of-order writes
        if (p.mtime > o.mtime) {
          o.mtime = p.mtime;
        }
        if (p.cattr > o.cattr) {
          o.cattr = p.cattr;
        }
      } else {
        // PR #70356: unconditional write_trunc mtime + setxattr("cattr", change_attr) when change_attr > 0
        o.mtime = p.mtime;
        if (p.cattr > 0) {
          o.cattr = p.cattr;
        }
      }
      objs[p.oid] = o;
      send p.reply, eOsdWriteAck, (rid = p.rid, ok = true);
    }

    on eOsdProbe do (p: (reply: machine, maxObj: int, probeCattr: bool)) {
      // Models Filer::probe(..., fwd=false) scanning from maxObj down to 0 when pmtime != nullptr
      var maxSize: int;
      var maxMtime: int;
      var maxCattr: int;
      var i: int;
      var o: tObjState;

      maxSize = 0;
      maxMtime = 0;
      maxCattr = 0;
      i = p.maxObj;
      while (i >= 0) {
        if (i in objs) {
          o = objs[i];
          if (o.present) {
            if (o.size > maxSize) {
              maxSize = o.size;
            }
            if (o.mtime > maxMtime) {
              maxMtime = o.mtime;
            }
            if (p.probeCattr && o.cattr > maxCattr) {
              maxCattr = o.cattr;
            }
          }
        }
        i = i - 1;
      }
      send p.reply, eOsdProbeDone, (size = maxSize, mtime = maxMtime, cattr = maxCattr);
    }
  }
}
