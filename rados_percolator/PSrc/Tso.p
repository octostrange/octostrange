/*
 * Mon/Mgr Timestamp Oracle (TSO): issues strictly monotonically increasing
 * logical timestamps across all clients and OSD PG activations.
 */
machine Tso {
  var nextTs: int;

  start state Ready {
    entry {
      nextTs = 1;
    }

    on eAllocTs do (req: (replyTo: machine, tag: int)) {
      var ts: int;
      ts = nextTs;
      nextTs = nextTs + 1;
      send req.replyTo, eAllocTsResp, (ts = ts, tag = req.tag);
    }

    on eSyncMaxTs do (osd: machine) {
      var ts: int;
      ts = nextTs;
      nextTs = nextTs + 1;
      send osd, eSyncMaxTsResp, ts;
    }

    // In TiKV, Async Commit / 1PC enforces commit_ts <= max_commit_ts <= TSO physical clock
    // (falling back to 2PC otherwise), ensuring any subsequent GetTS() after ack returns >= commit_ts.
    on eTsoAdvanceTo do (req: (replyTo: machine, minTs: int)) {
      if (req.minTs >= nextTs) {
        nextTs = req.minTs;
      }
      send req.replyTo, eTsoAdvanceToResp;
    }
  }
}
