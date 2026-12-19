// Safety specifications for Crimson SeaStore RBM + CBJ powerloss & concurrency model

type tExtSnap = (
  present: bool,
  blk0: int,
  blk1: int
);

spec SeastoreRbmSafety observes
  eSpecQueueExt,
  eSpecCommitExt,
  eSpecFlushDone,
  eSpecReadResult,
  eSpecPostCrashExt,
  eSpecAbort,
  eSpecAllocTailOverwritten
{
  // All valid in-flight (queued, not yet acked/flushed) candidate states per extent
  var inflight0: seq[tExtSnap];
  var inflight1: seq[tExtSnap];

  // Ground-truth committed logical state of extents 0..1
  var expPresent: seq[bool];
  var expBlk0: seq[int];
  var expBlk1: seq[int];

  // Ground-truth acked/flushed durable logical state (MUST survive powerloss)
  var durPresent: seq[bool];
  var durBlk0: seq[int];
  var durBlk1: seq[int];

  fun SnapEq(a: tExtSnap, present: bool, blk0: int, blk1: int): bool {
    if (a.present != present) { return false; }
    if (!present) { return true; }
    return a.blk0 == blk0 && a.blk1 == blk1;
  }

  start state Monitor {
    entry {
      inflight0 = default(seq[tExtSnap]);
      inflight1 = default(seq[tExtSnap]);
      expPresent = default(seq[bool]);
      expBlk0 = default(seq[int]);
      expBlk1 = default(seq[int]);
      durPresent = default(seq[bool]);
      durBlk0 = default(seq[int]);
      durBlk1 = default(seq[int]);

      expPresent += (0, false); expPresent += (1, false);
      expBlk0 += (0, 0); expBlk0 += (1, 0);
      expBlk1 += (0, 0); expBlk1 += (1, 0);

      durPresent += (0, false); durPresent += (1, false);
      durBlk0 += (0, 0); durBlk0 += (1, 0);
      durBlk1 += (0, 0); durBlk1 += (1, 0);
    }

    on eSpecAbort do (msg: string) {
      assert false, format("SeaStore RBM fatal abort: {0}", msg);
    }

    on eSpecAllocTailOverwritten do (msg: string) {
      assert false, format("CBJ alloc_tail violated: {0}", msg);
    }

    on eSpecQueueExt do (c: (extId: int, present: bool, blk0: int, blk1: int)) {
      var s: tExtSnap;
      s = (present = c.present, blk0 = c.blk0, blk1 = c.blk1);
      if (c.extId == 0) {
        inflight0 += (sizeof(inflight0), s);
      } else {
        inflight1 += (sizeof(inflight1), s);
      }
    }

    on eSpecCommitExt do (c: (extId: int, present: bool, blk0: int, blk1: int)) {
      var s: tExtSnap;
      var i: int;
      expPresent[c.extId] = c.present;
      expBlk0[c.extId] = c.blk0;
      expBlk1[c.extId] = c.blk1;
      durPresent[c.extId] = c.present;
      durBlk0[c.extId] = c.blk0;
      durBlk1[c.extId] = c.blk1;
      // Remove matching queued snapshot (preserving any OTHER still-in-flight writes on same extent!)
      if (c.extId == 0) {
        i = 0;
        while (i < sizeof(inflight0)) {
          s = inflight0[i];
          if (SnapEq(s, c.present, c.blk0, c.blk1)) {
            inflight0 -= (i);
            break;
          }
          i = i + 1;
        }
      } else {
        i = 0;
        while (i < sizeof(inflight1)) {
          s = inflight1[i];
          if (SnapEq(s, c.present, c.blk0, c.blk1)) {
            inflight1 -= (i);
            break;
          }
          i = i + 1;
        }
      }
    }

    on eSpecFlushDone do (ok: bool) {
      var s: tExtSnap;
      if (sizeof(inflight0) > 0) {
        s = inflight0[sizeof(inflight0) - 1];
        durPresent[0] = s.present;
        durBlk0[0] = s.blk0;
        durBlk1[0] = s.blk1;
        inflight0 = default(seq[tExtSnap]);
      }
      if (sizeof(inflight1) > 0) {
        s = inflight1[sizeof(inflight1) - 1];
        durPresent[1] = s.present;
        durBlk0[1] = s.blk0;
        durBlk1[1] = s.blk1;
        inflight1 = default(seq[tExtSnap]);
      }
    }

    on eSpecReadResult do (r: (extId: int, present: bool, blk0: int, blk1: int, torn: bool)) {
      assert !r.torn,
        format("Live read returned torn block on ext {0}", r.extId);
      assert r.present == expPresent[r.extId],
        format("Live read presence mismatch on ext {0}: expected={1}, got={2}",
               r.extId, expPresent[r.extId], r.present);
      if (r.present) {
        assert r.blk0 == expBlk0[r.extId] && r.blk1 == expBlk1[r.extId],
          format("Live data corruption on ext {0}: expected=({1},{2}), got=({3},{4})",
                 r.extId, expBlk0[r.extId], expBlk1[r.extId], r.blk0, r.blk1);
      }
    }

    on eSpecPostCrashExt do (r: (extId: int, present: bool, blk0: int, blk1: int, torn: bool)) {
      var matchOk: bool;
      var i: int;

      assert !r.torn,
        format("Post-powerloss replay recovered torn block on ext {0}", r.extId);

      matchOk = (r.present == durPresent[r.extId]) &&
        (!r.present || (r.blk0 == durBlk0[r.extId] && r.blk1 == durBlk1[r.extId]));

      if (!matchOk) {
        if (r.extId == 0) {
          i = 0;
          while (i < sizeof(inflight0)) {
            if (SnapEq(inflight0[i], r.present, r.blk0, r.blk1)) {
              matchOk = true;
            }
            i = i + 1;
          }
        } else {
          i = 0;
          while (i < sizeof(inflight1)) {
            if (SnapEq(inflight1[i], r.present, r.blk0, r.blk1)) {
              matchOk = true;
            }
            i = i + 1;
          }
        }
      }

      assert matchOk,
        format("Post-powerloss durability violation on ext {0}: dur=({1},{2},{3}), got=({4},{5},{6})",
               r.extId, durPresent[r.extId], durBlk0[r.extId], durBlk1[r.extId],
               r.present, r.blk0, r.blk1);

      // Sync expected state to recovered state after crash
      if (r.extId == 0) { inflight0 = default(seq[tExtSnap]); }
      else { inflight1 = default(seq[tExtSnap]); }
      expPresent[r.extId] = r.present;
      expBlk0[r.extId] = r.blk0;
      expBlk1[r.extId] = r.blk1;
      durPresent[r.extId] = r.present;
      durBlk0[r.extId] = r.blk0;
      durBlk1[r.extId] = r.blk1;
    }
  }
}

spec SeastoreCacheSafety observes
  eCacheAbort,
  eCacheReadCheck
{
  start state Monitor {
    on eCacheAbort do (msg: string) {
      assert false, format("SeaStore Cache fatal abort: {0}", msg);
    }

    on eCacheReadCheck do (r: (laddr: int, expVal: int, gotVal: int)) {
      assert r.gotVal == r.expVal,
        format("SeaStore Cache live read corruption at laddr {0}: expected={1}, got={2}",
               r.laddr, r.expVal, r.gotVal);
    }
  }
}
