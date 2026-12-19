fun Base(): tCfg {
  var c: tCfg;
  c = (nOsds = 3, crush = default(seq[int]), size = 2, minSize = 1, nObjects = 2, maxLog = 1,
       maxBackfills = 1, maxRecoveryOps = 1, asyncMinCost = 100, writes = 2, chaos = 3,
       crash = true, falseDown = true, outs = false, lost = false, minSizeChange = false,
       batchMaps = true, full = false, preempt = false, commands = false,
       maxPgs = 0, others = 0, pgChurn = false, partitions = false, minReporters = 2, maxMarkdowns = 5,
       keepCuts = false,
       script = default(seq[tStep]),
       upThruGate = true, historyLes = true, staleFilter = true,
       getInfoKeepsRequest = false, advMapFullCheck = false, resetIgnoresCommands = false,
       grantFromCheck = false, deferWhileWaiting = false, pendingKeepsUp = false, twiddleFix = false,
       slotCheck = true,
       bug76751NoRepBfTooFull = false, bug71493RevokeRace = false, bug71010DeferRace = false,
       bug44248NoWaitLocalRbr = false, bug41255RevokeSetsTooFull = false,
       leases = false, fixLeaseResetFromPrimary = true, fixLeaseResetWedge = true,
       fixLeaseUpFromCheck = false, leaseStaleHb = false,
       leaseRealClock = false, leaseHbPing = false, leasePruub = false, leaseChaos = false,
       fixLeaseSentPingUpFrom = false, fixLeasePruubMerge = false, fixLeaseBootPruub = false,
       fixLeaseDeferClearPruub = false,
       poolMigrationTarget = false, poolMigrationSource = false, pmChaos = false, pmAllowRetryLeak = false,
       leaseInitZeroInterval = false, fixLeaseInitInterval = false,
       pendingMerge = false, minRecoveryPriority = 0, fix81632PremergePrio = false,
       fix84777RepWaitPmRevoked = false, fix77096WaitLocalBfTooFull = false, fix77753WaitDelInterrupted = false,
       fixWaitLocalBfRbr = false, fixPmActiveReserved = false, fixPmRetryStopLeak = false,
       fixPmClearTargetReq = false, fixPmActiveDoMigration = false, fixPmReplicaStale = false,
       fixPmOnChangeUnreserve = false, fixPmEmptyTargetRelease = false, asyncFinisher = false);
  return c;
}

// the proposed fixes for the issues found so far: the random configurations
// run with them, so a failure there is something new
fun Fixed(c: tCfg): tCfg {
  c.resetIgnoresCommands = true;
  c.grantFromCheck = true;
  c.deferWhileWaiting = true;
  return c;
}

fun Crush(n: int): seq[int] {
  var s: seq[int];
  var i: int;
  while (i < n) {
    s += (i, i);
    i = i + 1;
  }
  return s;
}

machine Main {
  start state Init {
    entry (c: tCfg) {
      var mon: machine;
      var osds: map[int, machine];
      var client: machine;
      var o: int;
      var m1: tMap;
      var env: machine;
      if (sizeof(c.crush) == 0) {
        c.crush = Crush(c.nOsds);
      }
      mon = new Mon(c);
      m1 = InitialMap(c);
      while (o < c.nOsds) {
        osds[o] = new Osd((cfg = c, me = o, m = m1));
        o = o + 1;
      }
      client = new Client(c);
      env = new Env((cfg = c, mon = mon, osds = osds, client = client));
      send mon, eSetup, (mon = mon, osds = osds, client = client, env = env);
      o = 0;
      while (o < c.nOsds) {
        send osds[o], eSetup, (mon = mon, osds = osds, client = client, env = env);
        o = o + 1;
      }
      send client, eSetup, (mon = mon, osds = osds, client = client, env = env);
    }
  }
}

// the map the monitor starts from (Mon's Init builds the same one)
fun InitialMap(c: tCfg): tMap {
  var m: tMap;
  var o: int;
  m = (epoch = 1, crush = c.crush, up = default(map[int, bool]), inn = default(map[int, bool]),
       upFrom = default(map[int, int]), addr = default(map[int, int]), upThru = default(map[int, int]),
       downAt = default(map[int, int]), lostAt = default(map[int, int]), fullOsds = default(set[int]),
       pgTemp = default(seq[int]), size = c.size, minSize = c.minSize,
       realTime = 1000, upStart = default(map[int, int]), deadAt = default(map[int, int]));
  while (o < c.nOsds) {
    m.up[o] = true;
    m.inn[o] = true;
    m.upFrom[o] = 1;
    m.addr[o] = 1;
    m.upThru[o] = 1;
    m.downAt[o] = 0;
    m.lostAt[o] = 0;
    m.upStart[o] = 0;
    m.deadAt[o] = 0;
    o = o + 1;
  }
  return m;
}

fun Step(op: tOp, o: int): tStep {
  return (op = op, osd = o, st = S_NONE, peer = -1);
}
// wait until osd.o's PG enters state st
fun WaitState(o: int, st: tS): tStep {
  return (op = OP_WAIT_STATE, osd = o, st = st, peer = -1);
}

// crashes, restarts and false mark-downs: log recovery, and backfill once
// the log is trimmed past a peer
machine TestCrash { start state Init { entry { new Main(Fixed(Base())); } } }
// size 3 / min_size 2
machine TestCrash3 {
  start state Init { entry { var c: tCfg; c = Base(); c.size = 3; c.minSize = 2; new Main(Fixed(c)); } }
}
// OSDs marked out and in: the PG moves, and backfills its new OSDs
machine TestRemap {
  start state Init {
    entry { var c: tCfg; c = Base(); c.outs = true; c.crash = false; c.chaos = 4; new Main(Fixed(c)); }
  }
}
// OSDs go (backfill)full and back
machine TestFull {
  start state Init {
    entry { var c: tCfg; c = Base(); c.outs = true; c.full = true; c.crash = false; c.chaos = 5; new Main(Fixed(c)); }
  }
}
// other PGs' reservations preempt ours
machine TestPreempt {
  start state Init {
    entry { var c: tCfg; c = Base(); c.outs = true; c.preempt = true; c.crash = false; c.chaos = 5; new Main(Fixed(c)); }
  }
}
// async recovery: a peer behind by any write recovers outside the acting set
machine TestAsync {
  start state Init {
    entry { var c: tCfg; c = Base(); c.size = 3; c.minSize = 1; c.asyncMinCost = 0; c.maxLog = 4; new Main(Fixed(c)); }
  }
}
// the mgr's force-recovery and scrub requests
machine TestCommands {
  start state Init {
    entry { var c: tCfg; c = Base(); c.commands = true; c.chaos = 4; new Main(c); }
  }
}
// a crashed OSD may be marked lost and never return
machine TestLost {
  start state Init {
    entry {
      var c: tCfg;
      c = Base(); c.nOsds = 4; c.lost = true; c.outs = true; c.chaos = 5;
      new Main(Fixed(c));
    }
  }
}
// ------------------------------------------------ scripted setups, then chaos

// size 2 / min_size 1 on 3 OSDs: two writes (the log trims to one entry),
// then osd.1 is marked out; empty osd.2 is backfilled while osd.1 stays
// in the acting set by pg_temp
fun BackfillSetup(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_OUT, 1));
  return s;
}
// size 2 / min_size 1 on 3 OSDs: a write, then osd.1 fails and is marked
// out; osd.2 takes its place and recovers the object from the log
fun RecoverySetup(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_DETECT, 1));
  s += (sizeof(s), Step(OP_OUT, 1));
  return s;
}
// size 3 / min_size 1 on 3 OSDs: osd.1 and osd.2 are down for two writes
// (the log trims past them), then return as two backfill targets
fun TwoBackfillSetup(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_DETECT, 1));
  s += (sizeof(s), Step(OP_CRASH, 2));
  s += (sizeof(s), Step(OP_DETECT, 2));
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_RESTART, 1));
  s += (sizeof(s), Step(OP_RESTART, 2));
  return s;
}

fun Scenario(setup: seq[tStep], what: int): tCfg {
  var c: tCfg;
  c = Fixed(Base());
  c.script = setup;
  c.chaos = 3;
  c.writes = 1;
  c.crash = false;
  c.falseDown = false;
  if (what == 0) {
    c.full = true;
  } else if (what == 1) {
    c.preempt = true;
  } else {
    c.crash = true;
    c.falseDown = true;
    c.chaos = 2;
  }
  return c;
}

machine TestBfFull { start state Init { entry { new Main(Scenario(BackfillSetup(), 0)); } } }
machine TestBfPreempt { start state Init { entry { new Main(Scenario(BackfillSetup(), 1)); } } }
machine TestBfCrash { start state Init { entry { new Main(Scenario(BackfillSetup(), 2)); } } }
machine TestRecFull { start state Init { entry { new Main(Scenario(RecoverySetup(), 0)); } } }
machine TestRecPreempt { start state Init { entry { new Main(Scenario(RecoverySetup(), 1)); } } }
machine TestRecCrash { start state Init { entry { new Main(Scenario(RecoverySetup(), 2)); } } }
machine TestBf2Full {
  start state Init { entry { var c: tCfg; c = Scenario(TwoBackfillSetup(), 0); c.size = 3; new Main(c); } }
}
machine TestBf2Preempt {
  start state Init { entry { var c: tCfg; c = Scenario(TwoBackfillSetup(), 1); c.size = 3; new Main(c); } }
}

// The mgr's force-recovery reaches a primary that has restarted and not yet
// seen a new map: its PGs are still in Reset (scripted)
fun CommandInResetScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_CRASH, 0));
  s += (sizeof(s), Step(OP_HOLD_MAPS, 0));
  s += (sizeof(s), Step(OP_RESTART, 0));
  s += (sizeof(s), Step(OP_FORCE, 0));
  s += (sizeof(s), Step(OP_RELEASE_MAPS, 0));
  return s;
}
machine TestCmdReset {
  start state Init {
    entry { var c: tCfg; c = Base(); c.chaos = 0; c.writes = 0; c.script = CommandInResetScript(); new Main(c); }
  }
}
machine TestFixCmdReset {
  start state Init {
    entry {
      var c: tCfg;
      c = Base(); c.chaos = 0; c.writes = 0; c.script = CommandInResetScript(); c.resetIgnoresCommands = true;
      new Main(c);
    }
  }
}
machine TestFixCommands {
  start state Init {
    entry { var c: tCfg; c = Base(); c.commands = true; c.chaos = 4; c.resetIgnoresCommands = true; new Main(c); }
  }
}

// ------------------------------------------------ reservations and full OSDs

// The primary's local slot is busy with another PG's work when recovery
// starts, so the PG waits in WaitLocalRecoveryReserved; then the new
// recovery target (osd.2) is marked full.
fun RecWaitLocalFullScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_BUSY, 0));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_DETECT, 1));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(0, S_WaitLocalRecoveryReserved));
  s += (sizeof(s), Step(OP_FULL, 2));
  return s;
}
// ... osd.2's remote slot is busy, so the PG waits in WaitRemoteRecoveryReserved
fun RecWaitRemoteFullScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_BUSY, 2));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_DETECT, 1));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(0, S_WaitRemoteRecoveryReserved));
  s += (sizeof(s), Step(OP_FULL, 2));
  return s;
}
fun Scripted(script: seq[tStep]): tCfg {
  var c: tCfg;
  c = Base();
  c.script = script;
  c.chaos = 0;
  c.writes = 0;
  return c;
}
machine TestRecWaitLocalFull { start state Init { entry { new Main(Scripted(RecWaitLocalFullScript())); } } }
machine TestRecWaitRemoteFull { start state Init { entry { new Main(Scripted(RecWaitRemoteFullScript())); } } }
machine TestFixRecWaitLocalFull {
  start state Init {
    entry { var c: tCfg; c = Scripted(RecWaitLocalFullScript()); c.advMapFullCheck = true; new Main(c); }
  }
}
machine TestFixRecWaitRemoteFull {
  start state Init {
    entry { var c: tCfg; c = Scripted(RecWaitRemoteFullScript()); c.advMapFullCheck = true; new Main(c); }
  }
}

// Two backfill targets: osd.2's remote slot is busy, so osd.1 grants and
// osd.2's request waits; osd.1's reservation is then preempted (REVOKE), the
// primary retries, and osd.2's slot frees up.
fun Bf2StaleGrantScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_DETECT, 1));
  s += (sizeof(s), Step(OP_CRASH, 2));
  s += (sizeof(s), Step(OP_DETECT, 2));
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_RESTART, 1));
  s += (sizeof(s), Step(OP_RESTART, 2));
  s += (sizeof(s), Step(OP_WAIT_UP, 2));
  s += (sizeof(s), Step(OP_BUSY, 2));
  s += (sizeof(s), WaitState(1, S_RepRecovering));
  s += (sizeof(s), Step(OP_PREEMPT, 1));
  s += (sizeof(s), Step(OP_IDLE, 2));
  return s;
}
machine TestBf2StaleGrant {
  start state Init { entry { var c: tCfg; c = Scripted(Bf2StaleGrantScript()); c.size = 3; new Main(c); } }
}

// ------------------------------------------------ preemption while waiting

// osd.2's remote slot is busy, so the primary waits in
// WaitRemoteRecoveryReserved holding its local slot; a higher-priority
// reservation preempts that local slot; osd.2's slot then frees up.
fun RecSlotLostScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_BUSY, 2));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_DETECT, 1));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(0, S_WaitRemoteRecoveryReserved));
  s += (sizeof(s), Step(OP_PREEMPT, 0));
  s += (sizeof(s), Step(OP_IDLE, 2));
  return s;
}
// the same for backfill: osd.2 is backfilled while osd.1 stays in acting
fun BfSlotLostScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_BUSY, 2));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(0, S_WaitRemoteBackfillReserved));
  s += (sizeof(s), Step(OP_PREEMPT, 0));
  s += (sizeof(s), Step(OP_IDLE, 2));
  return s;
}
machine TestRecSlotLost { start state Init { entry { new Main(Scripted(RecSlotLostScript())); } } }
machine TestBfSlotLost { start state Init { entry { new Main(Scripted(BfSlotLostScript())); } } }

// the proposed fixes
machine TestFixBf2StaleGrant {
  start state Init {
    entry { var c: tCfg; c = Scripted(Bf2StaleGrantScript()); c.size = 3; c.grantFromCheck = true; new Main(c); }
  }
}
// giving up on a preemption while waiting releases grants still on their way
machine TestHalfFixRecSlotLost {
  start state Init {
    entry { var c: tCfg; c = Scripted(RecSlotLostScript()); c.deferWhileWaiting = true; new Main(c); }
  }
}
machine TestHalfFixBfSlotLost {
  start state Init {
    entry { var c: tCfg; c = Scripted(BfSlotLostScript()); c.deferWhileWaiting = true; new Main(c); }
  }
}
machine TestFixRecSlotLost {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(RecSlotLostScript()); c.deferWhileWaiting = true; c.grantFromCheck = true;
      new Main(c);
    }
  }
}
machine TestFixBfSlotLost {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(BfSlotLostScript()); c.deferWhileWaiting = true; c.grantFromCheck = true;
      new Main(c);
    }
  }
}
// both fixes, random preemption and full OSDs during recovery
machine TestFixRecChaos {
  start state Init {
    entry {
      var c: tCfg;
      c = Scenario(RecoverySetup(), 1); c.full = true; c.chaos = 4;
      c.grantFromCheck = true; c.deferWhileWaiting = true;
      new Main(c);
    }
  }
}
// both, with random preemption and full OSDs over two backfill targets
machine TestFixBf2Chaos {
  start state Init {
    entry {
      var c: tCfg;
      c = Scenario(TwoBackfillSetup(), 1); c.size = 3; c.full = true; c.chaos = 4;
      c.grantFromCheck = true; c.deferWhileWaiting = true;
      new Main(c);
    }
  }
}

// ------------------------------------------------ deletion

// osd.1 is marked out; once the PG is clean on osd.0 and osd.2 the primary
// purges it. osd.1's local slot is busy, so its PG waits in
// WaitDeleteReserved; the slot frees up (the grant is queued) and osd.1 goes
// full, which changes the delete priority at the next ActMap.
fun DeleteRePriorityScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_BUSY, 1));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(1, S_WaitDeleteReserved));
  s += (sizeof(s), Step(OP_IDLE, 1));
  s += (sizeof(s), Step(OP_FULL, 1));
  return s;
}
machine TestDeleteRePriority { start state Init { entry { new Main(Scripted(DeleteRePriorityScript())); } } }
machine TestFixDeleteRePriority {
  start state Init {
    entry { var c: tCfg; c = Scripted(DeleteRePriorityScript()); c.grantFromCheck = true; new Main(c); }
  }
}

// ------------------------------------------------ PGs per OSD

// As BackfillSetup, but osd.2 already holds the most PGs it may: when osd.1
// is marked out, the primary activates with osd.2 as its backfill target and
// osd.2 withholds creating the PG. Then osd.2 has room again.
fun MaxPgBackfillScript(mapBetween: bool): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_PG_ADD, 2));
  s += (sizeof(s), Step(OP_PG_ADD, 2));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(0, S_Activating));
  if (mapBetween) {
    // any new epoch (here osd.1 crossing a full ratio and back)
    s += (sizeof(s), Step(OP_FULL, 1));
    s += (sizeof(s), Step(OP_NOT_FULL, 1));
  }
  s += (sizeof(s), Step(OP_PG_DEL, 2));
  return s;
}
fun MaxPg(c: tCfg): tCfg {
  c.maxPgs = 2;
  return c;
}
machine TestMaxPgResume {
  start state Init { entry { new Main(MaxPg(Scripted(MaxPgBackfillScript(false)))); } }
}
machine TestMaxPgBackfillTarget {
  start state Init { entry { new Main(MaxPg(Scripted(MaxPgBackfillScript(true)))); } }
}
machine TestFixMaxPgBackfillTarget {
  start state Init {
    entry { var c: tCfg; c = MaxPg(Scripted(MaxPgBackfillScript(true))); c.pendingKeepsUp = true; new Main(c); }
  }
}
// ------------------------------------------------ the cluster network

fun CutStep(op: tOp, a: int, b: int): tStep {
  return (op = op, osd = a, st = S_NONE, peer = b);
}
// links fail and heal at random, with crashes
machine TestCuts {
  start state Init {
    entry { var c: tCfg; c = Fixed(Base()); c.partitions = true; c.chaos = 4; new Main(c); }
  }
}
// ... with mon_osd_min_down_reporters 1
machine TestCuts1 {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base()); c.partitions = true; c.chaos = 4; c.minReporters = 1; c.maxMarkdowns = 1;
      new Main(c);
    }
  }
}

// The cluster link between the two acting OSDs fails and stays down; a
// client writes, and min_size goes to 2, so the PG peers again across the
// dead link. Each OSD's heartbeats to the other fail, and each reports the
// other.
fun CutPeeringScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), CutStep(OP_CUT, 0, 1));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_MIN_SIZE, 2));
  return s;
}
machine TestCutPersist2 {
  start state Init {
    entry { var c: tCfg; c = Fixed(Scripted(CutPeeringScript())); c.keepCuts = true; new Main(c); }
  }
}
machine TestCutPersist1 {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(CutPeeringScript())); c.keepCuts = true; c.minReporters = 1; c.maxMarkdowns = 2;
      new Main(c);
    }
  }
}

// osd.1 fails and is marked lost: osd.0 alone has the PG, and backfills
// osd.2, which holds as many PGs as it may. osd.2 withholds creating the PG;
// then it has room, before any new map, and twiddles the acting set [0].
fun MaxPgSingleScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_PG_ADD, 2));
  s += (sizeof(s), Step(OP_PG_ADD, 2));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_DETECT, 1));
  s += (sizeof(s), Step(OP_LOST, 1));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(0, S_Activating));
  s += (sizeof(s), Step(OP_PG_DEL, 2));
  return s;
}
machine TestMaxPgSingle {
  start state Init {
    entry { var c: tCfg; c = MaxPg(Scripted(MaxPgSingleScript())); c.pendingKeepsUp = true; new Main(c); }
  }
}
machine TestFixMaxPgSingle {
  start state Init {
    entry {
      var c: tCfg;
      c = MaxPg(Scripted(MaxPgSingleScript())); c.pendingKeepsUp = true; c.twiddleFix = true;
      new Main(c);
    }
  }
}
// both fixes, other PGs coming and going
machine TestFixMaxPgChurn {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base()); c.maxPgs = 2; c.others = 1; c.pgChurn = true; c.outs = true; c.crash = false;
      c.chaos = 5; c.pendingKeepsUp = true; c.twiddleFix = true;
      new Main(c);
    }
  }
}

// ------------------------------------------------ historical Redmine peering regressions
// #76751 (PR #69048, May 2026): BackfillTooFull arrives on replica in RepNotRecovering / RepWaitBackfillReserved
fun Bf76751Script(): seq[tStep] {
  var s: seq[tStep];
  s = BackfillSetup();
  s += (sizeof(s), WaitState(0, S_Backfilling));
  s += (sizeof(s), Step(OP_PREEMPT, 2));
  s += (sizeof(s), Step(OP_FULL, 2));
  s += (sizeof(s), WaitState(2, S_RepNotRecovering));
  s += (sizeof(s), Step(OP_NOT_FULL, 2));
  return s;
}
machine TestPgT_76751_Pre {
  start state Init {
    entry { var c: tCfg; c = Scripted(Bf76751Script()); c.preempt = true; c.bug76751NoRepBfTooFull = true; new Main(c); }
  }
}
machine TestPgT_76751_Fix {
  start state Init {
    entry { var c: tCfg; c = Scripted(Bf76751Script()); c.preempt = true; new Main(c); }
  }
}

// #71493 (PR #67122, Jan 2026): Backfilling::react(RemoteReservationRevoked) races with OP_BACKFILL_FINISH
fun Bf71493Script(): seq[tStep] {
  var s: seq[tStep];
  s = BackfillSetup();
  s += (sizeof(s), WaitState(0, S_Backfilling));
  s += (sizeof(s), Step(OP_PREEMPT, 2));
  return s;
}
machine TestPgT_71493_Pre {
  start state Init {
    entry { var c: tCfg; c = Scripted(Bf71493Script()); c.preempt = true; c.bug71493RevokeRace = true; new Main(c); }
  }
}
machine TestPgT_71493_Fix {
  start state Init {
    entry { var c: tCfg; c = Scripted(Bf71493Script()); c.preempt = true; new Main(c); }
  }
}

// #71010 (PR #60185 -> PR #63572, May 2025): Backfilling::react(DeferBackfill) races with OP_BACKFILL_FINISH
fun Bf71010Script(): seq[tStep] {
  var s: seq[tStep];
  s = BackfillSetup();
  s += (sizeof(s), WaitState(0, S_Backfilling));
  s += (sizeof(s), Step(OP_PREEMPT, 0));
  return s;
}
machine TestPgT_71010_Pre {
  start state Init {
    entry { var c: tCfg; c = Scripted(Bf71010Script()); c.preempt = true; c.bug71010DeferRace = true; new Main(c); }
  }
}
machine TestPgT_71010_Fix {
  start state Init {
    entry { var c: tCfg; c = Scripted(Bf71010Script()); c.preempt = true; new Main(c); }
  }
}

// #44248 (PR #33525, Feb 2020): stale RemoteBackfillReserved arrives in WaitLocalBackfillReserved
machine TestPgT_44248_Pre {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(Bf2StaleGrantScript()); c.size = 3; c.bug44248NoWaitLocalRbr = true;
      new Main(c);
    }
  }
}
machine TestPgT_44248_Fix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(Bf2StaleGrantScript())); c.size = 3;
      new Main(c);
    }
  }
}

// #41255 (PR #29857, Aug 2019): WaitRemoteBackfillReserved::retry() sets backfill_toofull on non-full revoke
machine TestPgT_41255_Pre {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(Bf2StaleGrantScript())); c.size = 3; c.bug41255RevokeSetsTooFull = true;
      new Main(c);
    }
  }
}
machine TestPgT_41255_Fix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(Bf2StaleGrantScript())); c.size = 3;
      new Main(c);
    }
  }
}

// ------------------------------------------------ PG read leases (#54932 + live main stale delta)

// Historical #54932 era (19d77083): replica never resets readable_until_ub_from_primary across
// intervals / primary restart; primary proc_lease_ack accepts stale larger timestamp unvalidated
// -> primary self-renews read lease beyond replica's local readable_until_ub.
fun LeaseStaleAckScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_WAIT_LEASE, 0));
  s += (sizeof(s), Step(OP_CRASH, 0));
  s += (sizeof(s), Step(OP_DETECT, 0));
  s += (sizeof(s), Step(OP_RESTART, 0));
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  return s;
}
machine TestPgT_54932_StaleAckPost {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseStaleAckScript()));
      c.leases = true;
      c.fixLeaseResetFromPrimary = false;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      new Main(c);
    }
  }
}
machine TestPgT_54932_StaleAckFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseStaleAckScript()));
      c.leases = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      new Main(c);
    }
  }
}

// Historical #54932 era (19d77083): replica proc_lease leaves readable_until_ub > readable_until > 0;
// when that former replica becomes primary in the next interval, renew_lease checks
// readable_until_ub == readable_until (false) and proc_lease_ack checks
// acting_readable_until_ub[i] == readable_until (0 == old > 0, false), permanently wedging
// readable_until at the expired interval-1 timestamp.
fun LeaseWedgeScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_WAIT_REP_LEASE, 0));
  s += (sizeof(s), Step(OP_CRASH, 0));
  s += (sizeof(s), Step(OP_DETECT, 0));
  s += (sizeof(s), Step(OP_OUT, 0));
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  return s;
}
machine TestPgT_54932_WedgePost {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseWedgeScript()));
      c.leases = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = false;
      c.fixLeaseUpFromCheck = true;
      new Main(c);
    }
  }
}
machine TestPgT_54932_WedgeFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseWedgeScript()));
      c.leases = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      new Main(c);
    }
  }
}

// Live main @ 270313dc217 bug: HeartbeatStamps::get_peer_clock_delta() / PeeringState::proc_lease
// ignores hb_stamps[0]->up_from across primary OSD restart; subtracting the previous incarnation's
// peer_clock_delta_lb from the restarted primary's smaller mnow yields a local readable_until_ub
// far in the past while still acking the primary's live read lease!
machine TestPgLeaseStaleDeltaMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseStaleAckScript()));
      c.leases = true;
      c.leaseStaleHb = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = false;
      new Main(c);
    }
  }
}
machine TestPgLeaseStaleDeltaFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseStaleAckScript()));
      c.leases = true;
      c.leaseStaleHb = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      new Main(c);
    }
  }
}

// ------------------------------------------------ newly-discovered live main read-lease bugs

// Live main @ 270313dc217 bug (discovered by unscripted chaos):
// HeartbeatStamps::sent_ping (PeeringState.h:176-185, OSD.cc:6366) emits stale
// delta_ub = -*peer_clock_delta_lb from a restarted replica's previous incarnation.
// Restarted replica's got_ping stores peer_clock_delta_ub < peer_clock_delta_lb with
// primary's current up_from (bypassing #84704 up_from check), inflating replica's
// readable_until by its entire prior uptime past readable_until_ub.
fun LeaseSentPingScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_WAIT_LEASE, 0));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_DETECT, 1));
  s += (sizeof(s), Step(OP_RESTART, 1));
  s += (sizeof(s), Step(OP_WAIT_UP, 1));
  s += (sizeof(s), CutStep(OP_HB_PING, 0, 1));
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_RENEW_LEASE, 0));
  return s;
}
machine TestPgLeaseSentPingMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseSentPingScript()));
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = false;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}
machine TestPgLeaseSentPingFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseSentPingScript()));
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}

// Live main @ 270313dc217 bug (discovered by unscripted chaos, ZERO crashes):
// PeeringState::init() copies info.history (with lis=1, pruub>0) and calls
// on_new_interval() which zeroes info.history.prior_readable_until_ub while keeping lis=1;
// pg_history_t::merge() (osd_types.h:3111-3117) then takes min on equal lis, refusing
// osd.1's non-zero pruub and wiping osd.1's pruub to 0 on MQuery/fulfill_query.
// New primary osd.2 skips PG_STATE_WAIT while partitioned osd.0 holds a live read lease.
fun LeasePruubClobberScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_WAIT_LEASE, 0));
  s += (sizeof(s), Step(OP_WAIT_REP_LEASE, 0));
  s += (sizeof(s), Step(OP_HOLD_MAPS, 0));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), Step(OP_FALSE_DOWN, 0));
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_RELEASE_MAPS, 0));
  return s;
}
machine TestPgLeasePruubClobberMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeasePruubClobberScript()));
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = false;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}
machine TestPgLeasePruubClobberFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeasePruubClobberScript()));
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}

// Live main @ 270313dc217 bug (discovered by unscripted chaos):
// Replica readable_until_ub is RAM-only (never persisted) and init_from_disk_state()
// initializes prior_readable_until_ub = 0. If the sole surviving replica crashes and
// restarts faster than readable_interval while the prior primary is partitioned
// (!prior_readable_down_osds.empty(), not is_dead), it skips PG_STATE_WAIT and
// becomes writable while the partitioned prior primary holds an unexpired read lease.
fun LeaseBootWaitScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_WAIT_LEASE, 0));
  s += (sizeof(s), Step(OP_HOLD_MAPS, 0));
  s += (sizeof(s), Step(OP_CRASH, 1));
  s += (sizeof(s), Step(OP_FALSE_DOWN, 0));
  s += (sizeof(s), Step(OP_RESTART, 1));
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_RELEASE_MAPS, 0));
  return s;
}
machine TestPgLeaseBootWaitMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseBootWaitScript()));
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = false;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}
machine TestPgLeaseBootWaitFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseBootWaitScript()));
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}

// Live main @ 270313dc217 bug (discovered by unscripted chaos; incomplete #53326 fix):
// GetInfo::get_infos (PeeringState.cc:8911) and Peering::react(AdvMap) (line 6164)
// call check_prior_readable_down_osds() (line 1470) during peering BEFORE probe peers
// reply. Erasing an already-dead OSD (osd.0) empties prior_readable_down_osds and
// prematurely calls clear_prior_readable_until_ub(), wiping prior_readable_until_ub to 0
// while live osd.1 has not answered MQuery. When osd.1 is then marked down (!is_dead),
// osd.2 re-peers and activates without PG_STATE_WAIT while live osd.1 still holds a lease.
fun LeaseEarlyClearScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_BUSY, 1));
  s += (sizeof(s), Step(OP_CRASH, 0));
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WAIT_LEASE, 0));
  s += (sizeof(s), Step(OP_WAIT_REP_LEASE, 0));
  s += (sizeof(s), Step(OP_HOLD_MAPS, 1));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(2, S_GetInfo));
  s += (sizeof(s), Step(OP_FALSE_DOWN, 1));
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_RELEASE_MAPS, 1));
  return s;
}
machine TestPgLeaseEarlyClearMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseEarlyClearScript()));
      c.nOsds = 4;
      c.size = 3;
      c.minSize = 2;
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = false;
      new Main(c);
    }
  }
}
machine TestPgLeaseEarlyClearFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(LeaseEarlyClearScript()));
      c.nOsds = 4;
      c.size = 3;
      c.minSize = 2;
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}

// ------------------------------------------------ unscripted choose(...) PG read-lease chaos

// Unscripted read-lease chaos (3 OSDs, size 2 / min_size 1):
// randomly interleaves crashes/restarts (up_from changes), false mark-downs,
// out/in acting-set swaps, writes, clock ticks/jumps, HeartbeatStamps ping/pong,
// RenewLease/MLease/MLeaseAck, and delayed/reordered lease & hb messages.
machine TestPgLeaseChaosAllFixed {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base());
      c.nOsds = 3;
      c.size = 2;
      c.minSize = 1;
      c.writes = 2;
      c.chaos = 6;
      c.crash = true;
      c.falseDown = true;
      c.outs = true;
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.leaseChaos = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}

// Unscripted multi-interval read-lease chaos (4 OSDs, size 3 / min_size 2):
// adds multi-replica acting sets, backfill/recovery targets, min_size changes,
// cluster network partitions/heals, and repeated acting-set primary swaps.
machine TestPgLeaseChaosMultiInterval {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base());
      c.nOsds = 4;
      c.size = 3;
      c.minSize = 2;
      c.writes = 2;
      c.chaos = 7;
      c.crash = true;
      c.falseDown = true;
      c.outs = true;
      c.minSizeChange = true;
      c.partitions = true;
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.leaseChaos = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}

// ------------------------------------------------ mined open Ceph trackers (#84777, #77096, #77753, #84289, #81632)

// #84777 (live main @ 270313dc217): pool migration replica aborts on RemotePoolMigrationRevoked
// in RepWaitPoolMigrationReserved after stale reserver preempt races with RELEASE + re-REQUEST.
// @ceph-anchor src/osd/PeeringState.h:RepWaitPoolMigrationReserved
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::RepNotRecovering::react
fun Pm84777Script(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), WaitState(0, S_MigratingTarget));
  s += (sizeof(s), Step(OP_PREEMPT, 1));
  s += (sizeof(s), Step(OP_PM_TARGET_STOP, 0));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), Step(OP_BUSY, 1));
  s += (sizeof(s), WaitState(1, S_RepWaitPoolMigrationReserved));
  s += (sizeof(s), Step(OP_IDLE, 1));
  s += (sizeof(s), WaitState(0, S_MigratingTarget));
  s += (sizeof(s), Step(OP_PM_TARGET_STOP, 0));
  return s;
}
machine TestPgT_84777_Main {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(Pm84777Script());
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.asyncFinisher = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmReplicaStale = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmEmptyTargetRelease = true;
      c.fix84777RepWaitPmRevoked = false;
      new Main(c);
    }
  }
}
machine TestPgT_84777_Fix {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(Pm84777Script());
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.asyncFinisher = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmReplicaStale = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmEmptyTargetRelease = true;
      c.fix84777RepWaitPmRevoked = true;
      new Main(c);
    }
  }
}

// #77096 (live main @ 270313dc217): RemoteReservationRejectedTooFull arrives in
// WaitLocalBackfillReserved -> Crashed (neither WaitLocalBackfillReserved nor Active handles it).
// @ceph-anchor src/osd/PeeringState.h:WaitLocalBackfillReserved
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::WaitRemoteBackfillReserved::react
fun Bf77096Script(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(2, S_RepNotRecovering));
  s += (sizeof(s), Step(OP_FULL, 2));
  s += (sizeof(s), WaitState(0, S_WaitRemoteBackfillReserved));
  s += (sizeof(s), Step(OP_BUSY, 0));
  s += (sizeof(s), WaitState(0, S_WaitLocalBackfillReserved));
  s += (sizeof(s), Step(OP_NOT_FULL, 2));
  s += (sizeof(s), Step(OP_IDLE, 0));
  return s;
}
machine TestPgT_77096_Main {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(Bf77096Script()));
      c.full = true;
      c.preempt = true;
      c.fixWaitLocalBfRbr = true;
      c.fix77096WaitLocalBfTooFull = false;
      new Main(c);
    }
  }
}
machine TestPgT_77096_Fix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(Bf77096Script()));
      c.full = true;
      c.preempt = true;
      c.fixWaitLocalBfRbr = true;
      c.fix77096WaitLocalBfTooFull = true;
      new Main(c);
    }
  }
}

// #77753 (live main @ 270313dc217): DeleteInterrupted received in WaitDeleteReserved -> Crashed
// when preempt callback races with ToDelete::react(ActMap) reprioritization back to WaitDeleteReserved.
// @ceph-anchor src/osd/PeeringState.h:WaitDeleteReserved
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::ToDelete::react
fun Del77753Script(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), WaitState(1, S_Deleting));
  s += (sizeof(s), Step(OP_FULL, 1));
  s += (sizeof(s), Step(OP_BUSY, 1));
  s += (sizeof(s), WaitState(1, S_WaitDeleteReserved));
  s += (sizeof(s), WaitState(1, S_Deleting));
  return s;
}
machine TestPgT_77753_Main {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(Del77753Script());
      c.nObjects = 6;
      c.preempt = true;
      c.full = true;
      c.asyncFinisher = true;
      c.fix77753WaitDelInterrupted = false;
      new Main(c);
    }
  }
}
machine TestPgT_77753_Fix {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(Del77753Script());
      c.nObjects = 6;
      c.preempt = true;
      c.full = true;
      c.asyncFinisher = true;
      c.fix77753WaitDelInterrupted = true;
      new Main(c);
    }
  }
}

// #84289 (live main @ 270313dc217): PG created in current epoch never calls advance_map(),
// leaving PeeringState::readable_interval == 0 (PeeringState.h:1722, only set at PeeringState.cc:614):
// zero-length read lease causes ops to hang (LAGGY) and primary never obtains a live read lease.
// @ceph-anchor src/osd/PeeringState.h:readable_interval
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::advance_map
machine TestPgT_84289_Main {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base());
      c.chaos = 0;
      c.writes = 0;
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.leaseInitZeroInterval = true;
      c.fixLeaseInitInterval = false;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}
machine TestPgT_84289_Fix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base());
      c.chaos = 0;
      c.writes = 0;
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.leaseInitZeroInterval = true;
      c.fixLeaseInitInterval = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}

// #81632 (live main @ 270313dc217): merge-pending PG (PG_STATE_PEERED|PG_STATE_PREMERGE, IO blocked)
// needing backfill with full-size acting set (pg_temp) only requests OSD_BACKFILL_PRIORITY_BASE (100)
// instead of OSD_BACKFILL_INACTIVE_PRIORITY_BASE (220); under osd_min_recovery_priority > 100 it
// cannot acquire backfill reservations and wedges permanently.
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::get_backfill_priority
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::Active::react
fun Merge81632Script(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_WRITE, 0));
  s += (sizeof(s), Step(OP_WAIT_ACKED, 0));
  s += (sizeof(s), Step(OP_PENDING_MERGE, 0));
  s += (sizeof(s), Step(OP_OUT, 1));
  return s;
}
machine TestPgT_81632_Main {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(Merge81632Script()));
      c.minRecoveryPriority = 150;
      c.fix81632PremergePrio = false;
      new Main(c);
    }
  }
}
machine TestPgT_81632_Fix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(Merge81632Script()));
      c.minRecoveryPriority = 150;
      c.fix81632PremergePrio = true;
      new Main(c);
    }
  }
}

// ------------------------------------------------ brand-new live main @ 270313dc217 bugs

// NEW BUG 1 (live main @ 270313dc217): commit 899f7e6d97e ("osd: pool migration peering state
// machine") accidentally removed custom_reaction<RemoteBackfillReserved> from
// WaitLocalBackfillReserved::reactions (PeeringState.h:1118-1120) while leaving the dead react()
// method at lines 1122-1125 — silently regressing #44248 on main.
// @ceph-anchor src/osd/PeeringState.h:WaitLocalBackfillReserved
fun WaitLocalBfRbrRegrScript(): seq[tStep] {
  var s: seq[tStep];
  s = BackfillSetup();
  s += (sizeof(s), WaitState(0, S_WaitRemoteBackfillReserved));
  s += (sizeof(s), Step(OP_BUSY, 0));
  s += (sizeof(s), WaitState(0, S_WaitLocalBackfillReserved));
  s += (sizeof(s), WaitState(2, S_RepNotRecovering));
  s += (sizeof(s), Step(OP_IDLE, 0));
  return s;
}
machine TestPgWaitLocalBfRbrRegrMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(WaitLocalBfRbrRegrScript());
      c.preempt = true;
      c.deferWhileWaiting = true;
      c.fixWaitLocalBfRbr = false;
      new Main(c);
    }
  }
}
machine TestPgWaitLocalBfRbrRegrFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(WaitLocalBfRbrRegrScript()));
      c.preempt = true;
      c.fixWaitLocalBfRbr = true;
      new Main(c);
    }
  }
}

// NEW BUG 2 (live main @ 270313dc217): duplicate DoPoolMigration crashes WaitLocalPoolMigrationReserved
// or MigratingSource because Active omits DoPoolMigration (PeeringState.h:927-961, 1129-1137, 1169-1175).
// Triggered when PoolMigrationStoppedTooFull/DeferPoolMigration schedules a DoPoolMigration retry timer
// while a draining copy signals PoolMigrationStoppedUnfound (PrimaryLogPG.cc:16839-16853) and
// mark_unfound_lost queues a second DoPoolMigration (PrimaryLogPG.cc:13755-13761).
// @ceph-anchor src/osd/PeeringState.h:MigratingSource
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::Active::react
// @ceph-anchor src/osd/PrimaryLogPG.cc:PrimaryLogPG::stop_pool_migration_unfound
fun PmSourceDupDoScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_ACTIVE, 0));
  s += (sizeof(s), WaitState(0, S_MigratingSource));
  s += (sizeof(s), Step(OP_PM_SRC_TOOFULL, 0));
  s += (sizeof(s), WaitState(0, S_NotMigrating));
  s += (sizeof(s), Step(OP_PM_SRC_UNFOUND, 0));
  s += (sizeof(s), Step(OP_PM_SRC_MARK_LOST, 0));
  s += (sizeof(s), WaitState(0, S_MigratingSource));
  s += (sizeof(s), Step(OP_PM_SRC_DONE, 0));
  return s;
}
machine TestPgPmSourceDupDoMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmSourceDupDoScript()));
      c.poolMigrationSource = true;
      c.fixPmActiveDoMigration = false;
      new Main(c);
    }
  }
}
machine TestPgPmSourceDupDoFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmSourceDupDoScript()));
      c.poolMigrationSource = true;
      c.fixPmActiveDoMigration = true;
      new Main(c);
    }
  }
}

// NEW BUG 3 (live main @ 270313dc217): stale RemotePoolMigrationReserved callback on replica crashes
// RepRecovering (or RepWaitRecoveryReserved) because ReplicaActive and RepRecovering lack reactions
// for RemotePoolMigrationReserved (PeeringState.h:1246-1266, 1303-1315; PeeringState.cc:7224-7243, 7376-7388).
// @ceph-anchor src/osd/PeeringState.h:RepRecovering
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::RepWaitPoolMigrationReserved::react
fun PmRepStaleGrantScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), Step(OP_PREEMPT, 0));
  s += (sizeof(s), WaitState(0, S_MigratingTarget));
  s += (sizeof(s), Step(OP_PM_TARGET_STOP, 0));
  return s;
}
machine TestPgPmRepStaleGrantMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(PmRepStaleGrantScript());
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmReplicaStale = false;
      new Main(c);
    }
  }
}
machine TestPgPmRepStaleGrantFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(PmRepStaleGrantScript());
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmReplicaStale = true;
      new Main(c);
    }
  }
}

// NEW BUG 4 (live main @ 270313dc217): stale RemotePoolMigrationReserved on primary crashes
// MigratingTarget or WaitLocalRecoveryReserved because only Clean and WaitRemotePoolMigrationReserved
// handle it (not Active), and WaitRemotePoolMigrationReserved does not verify the sender shard
// (PeeringState.h:927-961, 1150-1157; PeeringState.cc:6949-6991, 7894-7902).
// @ceph-anchor src/osd/PeeringState.h:MigratingTarget
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::WaitRemotePoolMigrationReserved::react
fun PmTargetStaleGrantScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), WaitState(1, S_RepWaitPoolMigrationReserved));
  s += (sizeof(s), Step(OP_PREEMPT, 0));
  s += (sizeof(s), WaitState(0, S_Clean));
  s += (sizeof(s), Step(OP_DO_RECOVERY, 0));
  s += (sizeof(s), WaitState(0, S_MigratingTarget));
  s += (sizeof(s), Step(OP_PM_TARGET_STOP, 0));
  return s;
}
machine TestPgPmTargetStaleGrantMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmTargetStaleGrantScript()));
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmActiveReserved = false;
      new Main(c);
    }
  }
}
machine TestPgPmTargetStaleGrantFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmTargetStaleGrantScript()));
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmActiveReserved = true;
      new Main(c);
    }
  }
}

// NEW BUG 5 (live main @ 270313dc217): uncancelled WaitRemotePoolMigrationReserved::retry() timer
// (PeeringState.cc:7029-7041) fires in Clean after DoRecovery -> Recovered (PeeringState.cc:7844-7848)
// already fulfilled the reservation and StopTargetPoolMigration released it; Clean::react(StartTargetPoolMigration)
// (PeeringState.cc:7885-7891) re-enters MigratingTarget with empty pending_pool_migration_reservation_ops
// (PrimaryLogPG.cc:16939), permanently leaking remote_reserver + recovery_space on all acting OSDs.
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::WaitRemotePoolMigrationReserved::retry
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::Clean::react
fun PmRetryStopLeakScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_BUSY, 1));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), WaitState(1, S_RepWaitPoolMigrationReserved));
  s += (sizeof(s), Step(OP_PREEMPT, 0));
  s += (sizeof(s), WaitState(0, S_Clean));
  s += (sizeof(s), Step(OP_IDLE, 1));
  s += (sizeof(s), Step(OP_DO_RECOVERY, 0));
  s += (sizeof(s), WaitState(0, S_MigratingTarget));
  s += (sizeof(s), Step(OP_PM_TARGET_STOP, 0));
  return s;
}
machine TestPgPmRetryStopLeakMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmRetryStopLeakScript()));
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmActiveReserved = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmRetryStopLeak = false;
      new Main(c);
    }
  }
}
machine TestPgPmRetryStopLeakFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmRetryStopLeakScript()));
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmActiveReserved = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmRetryStopLeak = true;
      new Main(c);
    }
  }
}

// NEW BUG 6 (live main @ 270313dc217): MigratingTarget::react(DoRecovery / Revoked / RejectedTooFull /
// RevokedTooFull) and WaitRemotePoolMigrationReserved::react(RejectedTooFull / RevokedTooFull) call
// on_pool_migration_target_suspended() (replying -ECANCELED/-ENOSPC and clearing pending ops) WITHOUT
// clearing Active::pool_migration_target_reservation_requested (PeeringState.cc:6882-6916, 7044-7092).
// Next Recovered entry (PeeringState.cc:7844-7848) spuriously re-enters MigratingTarget with empty
// pending ops, leaving pool_migration_reservations_granted_target = false and permanently leaking
// remote_reserver + recovery_space on every acting OSD while wedging future RESERVE ops.
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::MigratingTarget::react
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::Recovered::Recovered
// @ceph-anchor src/osd/PrimaryLogPG.cc:PrimaryLogPG::on_pool_migration_target_reserved
fun PmSuspendReqLeakScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), WaitState(0, S_MigratingTarget));
  s += (sizeof(s), Step(OP_DO_RECOVERY, 0));
  return s;
}
machine TestPgPmSuspendReqLeakMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmSuspendReqLeakScript()));
      c.poolMigrationTarget = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmClearTargetReq = false;
      new Main(c);
    }
  }
}
machine TestPgPmSuspendReqLeakFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmSuspendReqLeakScript()));
      c.poolMigrationTarget = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmClearTargetReq = true;
      new Main(c);
    }
  }
}

// NEW BUG 7 (live main @ 270313dc217): PrimaryLogPG::on_change() (PrimaryLogPG.cc:14372-14376) only
// calls unreserve_recovery_space() if pool_migration_reservations_granted_target is true, even though
// WaitRemotePoolMigrationReserved::react(RemotePoolMigrationReserved) already called
// try_reserve_recovery_space() (PeeringState.cc:6959). An interval change during
// WaitRemotePoolMigrationReserved permanently leaks PG::primary_num_bytes on the target primary.
// @ceph-anchor src/osd/PrimaryLogPG.cc:PrimaryLogPG::on_change
// @ceph-anchor src/osd/PeeringState.cc:PeeringState::WaitRemotePoolMigrationReserved::react
fun PmOnChangeSpaceLeakScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_BUSY, 1));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), WaitState(1, S_RepWaitPoolMigrationReserved));
  s += (sizeof(s), Step(OP_OUT, 1));
  s += (sizeof(s), Step(OP_IDLE, 1));
  return s;
}
machine TestPgPmOnChangeSpaceLeakMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmOnChangeSpaceLeakScript()));
      c.poolMigrationTarget = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = false;
      new Main(c);
    }
  }
}
machine TestPgPmOnChangeSpaceLeakFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Scripted(PmOnChangeSpaceLeakScript()));
      c.poolMigrationTarget = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      new Main(c);
    }
  }
}

// NEW BUG 8 (live main @ 270313dc217): RELEASE + RESERVE queued behind a concurrent
// RemotePoolMigrationRevoked in MigratingTarget: on_pool_migration_target_suspended()
// (PrimaryLogPG.cc:16969-16986) cancels and clears pending_pool_migration_reservation_ops,
// then the queued StartTargetPoolMigration still enters MigratingTarget where
// on_pool_migration_target_reserved() (PrimaryLogPG.cc:16939-16942) returns early without
// setting pool_migration_reservations_granted_target or releasing reservations -> permanent
// remote_reserver + recovery_space leak and wedge on all acting OSDs.
// @ceph-anchor src/osd/PrimaryLogPG.cc:PrimaryLogPG::on_pool_migration_target_reserved
// @ceph-anchor src/osd/PrimaryLogPG.cc:PrimaryLogPG::on_pool_migration_target_suspended
fun PmSuspendQueueLeakScript(): seq[tStep] {
  var s: seq[tStep];
  s += (sizeof(s), Step(OP_WAIT_CLEAN, 0));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), WaitState(0, S_MigratingTarget));
  s += (sizeof(s), Step(OP_PM_TARGET_STOP, 0));
  s += (sizeof(s), Step(OP_PM_TARGET_START, 0));
  s += (sizeof(s), Step(OP_BUSY, 1));
  s += (sizeof(s), WaitState(1, S_RepWaitPoolMigrationReserved));
  s += (sizeof(s), Step(OP_IDLE, 1));
  s += (sizeof(s), WaitState(0, S_MigratingTarget));
  s += (sizeof(s), Step(OP_PM_TARGET_STOP, 0));
  return s;
}
machine TestPgPmSuspendQueueLeakMain {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(PmSuspendQueueLeakScript());
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmEmptyTargetRelease = false;
      new Main(c);
    }
  }
}
machine TestPgPmSuspendQueueLeakFix {
  start state Init {
    entry {
      var c: tCfg;
      c = Scripted(PmSuspendQueueLeakScript());
      c.poolMigrationTarget = true;
      c.preempt = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fixPmReplicaStale = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmEmptyTargetRelease = true;
      new Main(c);
    }
  }
}

// ------------------------------------------------ unscripted pool-migration + peering chaos

// Unscripted target pool-migration chaos with ALL fixes enabled (residual bug hunter!)
machine TestPgPmChaosTargetFixed {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base());
      c.nOsds = 4;
      c.size = 3;
      c.minSize = 1;
      c.writes = 2;
      c.chaos = 8;
      c.crash = true;
      c.falseDown = true;
      c.outs = true;
      c.full = true;
      c.preempt = true;
      c.commands = true;
      c.poolMigrationTarget = true;
      c.pmChaos = true;
      c.asyncFinisher = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fix77096WaitLocalBfTooFull = true;
      c.fix77753WaitDelInterrupted = true;
      c.fixWaitLocalBfRbr = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmActiveDoMigration = true;
      c.fixPmReplicaStale = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmEmptyTargetRelease = true;
      new Main(c);
    }
  }
}

// Unscripted source pool-migration chaos with ALL fixes enabled (residual bug hunter!)
machine TestPgPmChaosSourceFixed {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base());
      c.nOsds = 3;
      c.size = 2;
      c.minSize = 1;
      c.writes = 2;
      c.chaos = 8;
      c.crash = true;
      c.falseDown = true;
      c.outs = true;
      c.full = true;
      c.preempt = true;
      c.commands = true;
      c.poolMigrationSource = true;
      c.pmChaos = true;
      c.asyncFinisher = true;
      c.fix84777RepWaitPmRevoked = true;
      c.fix77096WaitLocalBfTooFull = true;
      c.fix77753WaitDelInterrupted = true;
      c.fixWaitLocalBfRbr = true;
      c.fixPmActiveReserved = true;
      c.fixPmRetryStopLeak = true;
      c.fixPmClearTargetReq = true;
      c.fixPmActiveDoMigration = true;
      c.fixPmReplicaStale = true;
      c.fixPmOnChangeUnreserve = true;
      c.fixPmEmptyTargetRelease = true;
      new Main(c);
    }
  }
}

// Unscripted read-lease chaos with #84289 zero-length lease init check enabled & fixed
machine TestPgLeaseChaosZeroInitFixed {
  start state Init {
    entry {
      var c: tCfg;
      c = Fixed(Base());
      c.nOsds = 4;
      c.size = 3;
      c.minSize = 2;
      c.writes = 2;
      c.chaos = 7;
      c.crash = true;
      c.falseDown = true;
      c.outs = true;
      c.minSizeChange = true;
      c.partitions = true;
      c.leases = true;
      c.leaseRealClock = true;
      c.leaseHbPing = true;
      c.leasePruub = true;
      c.leaseChaos = true;
      c.leaseInitZeroInterval = true;
      c.fixLeaseInitInterval = true;
      c.fixLeaseResetFromPrimary = true;
      c.fixLeaseResetWedge = true;
      c.fixLeaseUpFromCheck = true;
      c.fixLeaseSentPingUpFrom = true;
      c.fixLeasePruubMerge = true;
      c.fixLeaseBootPruub = true;
      c.fixLeaseDeferClearPruub = true;
      new Main(c);
    }
  }
}
