// Core CephFS Multi-Rank MDS formal protocol machine:
// Models MDCache, Migrator, Locker, Server, CDir, CInode, MDSRank, and Journal Replay
// across 2-3 MDS ranks and 1-2 clients with an async per-link FIFO message & journal bus.
// Synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472

machine MdsCluster {
  var cfg: tMdsCfg;
  var ranks: seq[tMdsRank];
  var clients: seq[tClientRec];
  var bus: seq[tAsyncMsg];
  var nextMsgId: int;
  var nextTid: int;
  var nextCapId: int;
  var nextSessSeq: int;
  var snapServerSeq: int;

  // Active phase driver bookkeeping
  var phaseReply: machine;
  var phasePending: int;
  var phaseDrain: bool;
  var phaseCheckQuiescent: bool;

  // =========================================================================
  // Initialization helpers
  // =========================================================================

  fun MakeEmptyDir(authR: int, isSub: bool, presentInit: bool): tDirCache {
    var emptySet: set[int];
    return (
      present = presentInit,
      authFirst = authR,
      authSecond = -1,
      isSubtreeRoot = isSub,
      isComplete = true,
      version = 10,
      projectedVersion = 10,
      isFrozenTree = false,
      isFrozenDir = false,
      isFragmenting = false,
      isSplit = false,
      replicas = emptySet,
      pinImporting = 0,
      pinRequest = 0,
      pinPtrWaiter = 0,
      authPins = 0,
      lockCacheActive = false,
      lockCacheOp = 0
    );
  }

  fun MakeEmptyInode(isAuthInit: bool, authR: int, pDir: int, presentInit: bool): tInodeCache {
    var emptySet: set[int];
    return (
      present = presentInit,
      isAuth = isAuthInit,
      ambiguousAuth = false,
      authRank = authR,
      isRejoining = false,
      isFrozenInode = false,
      isFrozenAuthPin = false,
      isExportingCaps = false,
      firstSnap = 1,
      parentDir = pDir,
      isRemoteLink = false,
      pinImportingCaps = 0,
      pinExportingCaps = 0,
      pinTempExporting = 0,
      pinFrozen = 0,
      pinImporting = 0,
      fileLock = LS_SYNC,
      fileGather = emptySet,
      snapLock = LS_SYNC,
      snapGather = emptySet,
      snapEvalPending = false,
      policyLock = LS_SYNC,
      policyEvalPending = false,
      replicas = emptySet,
      c0CapId = 0,
      c0Importing = false,
      c1CapId = 0,
      c1Importing = false
    );
  }

  fun MakeEmptySess(st: tSessState, nonce: int): tSessionRec {
    return (
      st = st,
      stateSeq = 1,
      instNonce = nonce,
      importingCount = 0,
      clientOpened = (st == SS_OPEN)
    );
  }

  fun MakeEmptyExport(): tExportRec {
    var emptySet: set[int];
    return (
      st = EX_NONE,
      peer = -1,
      tid = 0,
      peerCapId = 0,
      hasC0Cap = false,
      warningWaiting = emptySet,
      notifyWaiting = emptySet
    );
  }

  fun MakeEmptyImport(): tImportRec {
    var emptySet: set[int];
    return (
      st = IM_NONE,
      peer = -1,
      tid = 0,
      bystanders = emptySet,
      hasPeerExports = false,
      c0InStatMap = false,
      c0StatSseq = 0,
      c1InStatMap = false,
      c1StatSseq = 0
    );
  }

  fun MakeEmptyPeerRename(): tPeerRenameRec {
    return (
      active = false,
      leader = -1,
      srcAuth = -1,
      isInodeExporter = false,
      isAmbiguousAuth = false,
      isAmbiguousPeerUpdate = false,
      hasRollbackBl = false,
      peerUpdateJournaled = false,
      srcdnPresent = true,
      aborted = false
    );
  }

  fun MakeEmptyOpenIno(): tOpenInoRec {
    var emptySet: set[int];
    return (
      active = false,
      wantReplica = false,
      discover = false,
      authHint = -1,
      checked = emptySet,
      retries = 0
    );
  }

  fun InitCluster(c: tMdsCfg) {
    var r: int;
    var d: int;
    var ci: int;
    var k: int;
    var rk: tMdsRank;
    var dirsSeq: seq[tDirCache];
    var inosSeq: seq[tInodeCache];
    var sessSeq: seq[tSessionRec];
    var expSeq: seq[tExportRec];
    var impSeq: seq[tImportRec];
    var renSeq: seq[tPeerRenameRec];
    var oiSeq: seq[tOpenInoRec];
    var jSeq: seq[tJournalRec];
    var emptySet: set[int];
    var emptyMap: map[int, int];
    var dirObj: tDirCache;
    var inoObj: tInodeCache;
    var cl: tClientRec;
    var capVec: seq[int];
    var ownerRank: int;
    var isPresent: bool;

    cfg = c;
    nextMsgId = 1;
    nextTid = 1;
    nextCapId = 100;
    nextSessSeq = 10;
    snapServerSeq = 1;
    phasePending = 0;
    phaseDrain = false;
    phaseCheckQuiescent = false;

    // Initialize clients (always 2 slots indexed 0..1)
    ci = 0;
    while (ci < 2) {
      capVec = default(seq[int]);
      k = 0;
      while (k < 9) {
        capVec += (sizeof(capVec), 0);
        k = k + 1;
      }
      cl = (instNonce = 1, capIds = capVec, droppedCaps = 0);
      clients += (sizeof(clients), cl);
      ci = ci + 1;
    }

    // Initialize MDS ranks (always 3 slots indexed 0..2; active up to cfg.numRanks)
    r = 0;
    while (r < 3) {
      dirsSeq = default(seq[tDirCache]);
      inosSeq = default(seq[tInodeCache]);
      sessSeq = default(seq[tSessionRec]);
      expSeq = default(seq[tExportRec]);
      impSeq = default(seq[tImportRec]);
      renSeq = default(seq[tPeerRenameRec]);
      oiSeq = default(seq[tOpenInoRec]);
      jSeq = default(seq[tJournalRec]);

      // 3 dirfrags/inodes:
      // d0 owned initially by rank 0 (replicated to rank 2 if cfg.enableBystander)
      // d1 owned initially by rank 1 (or rank 0 if numRanks == 1)
      // d2 owned initially by rank 0 (used for concurrent multi-dir imports/renames)
      d = 0;
      while (d < 3) {
        if (d == 1 && cfg.numRanks >= 2) {
          ownerRank = 1;
        } else {
          ownerRank = 0;
        }
        isPresent = (r == ownerRank) || (d == 0 && r == 2 && cfg.enableBystander && cfg.numRanks >= 3) || (r == 1 && d == 0);
        dirObj = MakeEmptyDir(ownerRank, true, isPresent);
        inoObj = MakeEmptyInode(r == ownerRank, ownerRank, d, isPresent);

        // Record replicas on owner
        if (r == ownerRank && d == 0) {
          if (cfg.numRanks >= 2) {
            dirObj.replicas += (1);
            inoObj.replicas += (1);
          }
          if (cfg.numRanks >= 3 && cfg.enableBystander) {
            dirObj.replicas += (2);
            inoObj.replicas += (2);
          }
        }

        // Initial client 0 cap on inode 0 (owned by rank 0) and inode 2 (owned by rank 0)
        if (r == ownerRank && (d == 0 || d == 2)) {
          nextCapId = nextCapId + 1;
          inoObj.c0CapId = nextCapId;
          cl = clients[0];
          cl.capIds[d * 3 + r] = nextCapId;
          clients[0] = cl;
        }

        dirsSeq += (sizeof(dirsSeq), dirObj);
        inosSeq += (sizeof(inosSeq), inoObj);
        expSeq += (sizeof(expSeq), MakeEmptyExport());
        impSeq += (sizeof(impSeq), MakeEmptyImport());
        renSeq += (sizeof(renSeq), MakeEmptyPeerRename());
        oiSeq += (sizeof(oiSeq), MakeEmptyOpenIno());
        d = d + 1;
      }

      // Sessions: client 0 open on rank 0, closed on rank 1 & 2 (so imports force-open!)
      if (r == 0) {
        sessSeq += (sizeof(sessSeq), MakeEmptySess(SS_OPEN, 1));
        sessSeq += (sizeof(sessSeq), MakeEmptySess(SS_OPEN, 1));
      } else {
        sessSeq += (sizeof(sessSeq), MakeEmptySess(SS_CLOSED, 1));
        sessSeq += (sizeof(sessSeq), MakeEmptySess(SS_CLOSED, 1));
      }

      // Initial ESubtreeMap journal record on each rank
      jSeq += (sizeof(jSeq), (kind = JK_SUBTREEMAP, dirId = -1, ver = 10, peer = r, flag = false));

      rk = (
        st = RS_ACTIVE,
        epoch = 1,
        globalSnapSeq = 1,
        recoverySet = emptySet,
        rejoinGather = emptySet,
        rejoinSent = emptySet,
        rejoinAckGather = emptySet,
        rejoinWeakApplied = emptySet,
        rejoinSessionMapNonEmpty = false,
        rejoinClientMap = emptySet,
        ambiguousImports = emptySet,
        capImportsC0 = emptySet,
        capExportsTarget = emptyMap,
        rejoinUndefInodes = emptySet,
        uncommittedFragDir = -1,
        uncommittedFragOrigVer = 10,
        uncommittedFragCommitted = false,
        pendingDiscoverWaiters = 0,
        dirs = dirsSeq,
        inodes = inosSeq,
        sessions = sessSeq,
        exports = expSeq,
        imports = impSeq,
        peerRenames = renSeq,
        openInos = oiSeq,
        journal = jSeq
      );
      ranks += (sizeof(ranks), rk);
      r = r + 1;
    }
  }

  // =========================================================================
  // Async Bus helpers (strict per-(fromRank, toRank) TCP FIFO when fromRank >= 0)
  // =========================================================================

  fun EnqueueMsg(kind: tAsyncKind, fromR: int, toR: int, dirId: int, ino: int, client: int, tid: int, a1: int, a2: int, fl: bool) {
    var m: tAsyncMsg;
    nextMsgId = nextMsgId + 1;
    m = (
      msgId = nextMsgId,
      kind = kind,
      fromRank = fromR,
      toRank = toR,
      dirId = dirId,
      ino = ino,
      client = client,
      tid = tid,
      arg1 = a1,
      arg2 = a2,
      flag = fl
    );
    bus += (sizeof(bus), m);
  }

  fun IsDeliverableIdx(idx: int): bool {
    var m: tAsyncMsg;
    var i: int;
    var prev: tAsyncMsg;
    m = bus[idx];
    // Async journal callbacks (fromRank == -1) and SnapServer/local waiters (fromRank <= -2)
    // are independent of peer TCP links and can interleave freely.
    if (m.fromRank < 0) {
      return true;
    }
    // Enforce strict msgr2 TCP FIFO for identical (fromRank, toRank) peer links
    i = 0;
    while (i < idx) {
      prev = bus[i];
      if (prev.fromRank == m.fromRank && prev.toRank == m.toRank) {
        return false;
      }
      i = i + 1;
    }
    return true;
  }

  fun PickDeliverableIdx(reqIdx: int): int {
    var cands: seq[int];
    var i: int;
    var k: int;
    if (sizeof(bus) == 0) {
      return -1;
    }
    if (reqIdx >= 0 && reqIdx < sizeof(bus) && IsDeliverableIdx(reqIdx)) {
      return reqIdx;
    }
    i = 0;
    while (i < sizeof(bus)) {
      if (IsDeliverableIdx(i)) {
        cands += (sizeof(cands), i);
      }
      i = i + 1;
    }
    if (sizeof(cands) == 0) {
      return 0;
    }
    k = choose(sizeof(cands));
    return cands[k];
  }

  fun DropMessagesWithRank(failedRank: int) {
    var nb: seq[tAsyncMsg];
    var i: int;
    var m: tAsyncMsg;
    i = 0;
    while (i < sizeof(bus)) {
      m = bus[i];
      // Drop peer messages from/to failedRank, AND journal callbacks owned by failedRank.
      // Preserve surviving ranks' own journal flush callbacks (fromRank == -1, toRank != failedRank)!
      if (m.toRank == failedRank || m.fromRank == failedRank) {
        // dropped by TCP disconnect / rank crash
      } else {
        nb += (sizeof(nb), m);
      }
      i = i + 1;
    }
    bus = nb;
  }

  fun AppendJournal(r: int, jk: tJournalKind, dirId: int, ver: int, peer: int, fl: bool) {
    var rk: tMdsRank;
    var jr: tJournalRec;
    rk = ranks[r];
    jr = (kind = jk, dirId = dirId, ver = ver, peer = peer, flag = fl);
    rk.journal += (sizeof(rk.journal), jr);
    ranks[r] = rk;
  }

  // =========================================================================
  // Session force-open / close helpers (Server.cc:1078-1196)
  // =========================================================================

  // @ceph-anchor src/mds/Server.cc:prepare_force_open_sessions
  fun PrepareForceOpenSession(rank: int, client: int): int {
    var rk: tMdsRank;
    var s: tSessionRec;
    var sseq: int;
    rk = ranks[rank];
    s = rk.sessions[client];
    if (s.st == SS_CLOSED || s.st == SS_CLOSING) {
      nextSessSeq = nextSessSeq + 1;
      s.st = SS_OPENING;
      s.stateSeq = nextSessSeq;
      s.instNonce = clients[client].instNonce;
      sseq = s.stateSeq;
    } else {
      // Already SS_OPEN, SS_OPENING, or SS_STALE -> sseq = 0 (Server.cc:1114-1117)
      sseq = 0;
    }
    s.importingCount = s.importingCount + 1;
    rk.sessions[client] = s;
    ranks[rank] = rk;
    return sseq;
  }

  // @ceph-anchor src/mds/Server.cc:finish_force_open_sessions
  fun FinishForceOpenSession(rank: int, client: int, sseq: int, decImport: bool): int {
    var rk: tMdsRank;
    var s: tSessionRec;
    var newSeq: int;
    rk = ranks[rank];
    s = rk.sessions[client];
    newSeq = sseq;
    if (sseq > 0) {
      if (s.stateSeq == sseq) {
        nextSessSeq = nextSessSeq + 1;
        s.st = SS_OPEN;
        s.stateSeq = nextSessSeq;
        newSeq = s.stateSeq;
      }
    } else {
      // NEW BUG 2a (Server.cc:1162):
      // ceph_assert(session->is_open() || session->is_stale());
      // When a concurrent import set SS_OPENING and has not yet finished (or aborted!),
      // this import has sseq == 0 and crashes on STATE_OPENING!
      if (!cfg.fixConcForceOpenSess) {
        if (s.st != SS_OPEN && s.st != SS_STALE) {
          announce eSpecMdsAssertCrash, "conc_force_open_session_assert: finish_force_open_sessions assert is_open||is_stale while STATE_OPENING";
        }
      } else {
        if (s.st == SS_OPENING) {
          nextSessSeq = nextSessSeq + 1;
          s.st = SS_OPEN;
          s.stateSeq = nextSessSeq;
          newSeq = s.stateSeq;
        }
      }
    }
    if (decImport) {
      if (s.importingCount <= 0) {
        announce eSpecRefCounts, "session_importing_underflow: dec_importing when importing_count == 0";
      } else {
        s.importingCount = s.importingCount - 1;
      }
    }
    rk.sessions[client] = s;
    ranks[rank] = rk;
    return newSeq;
  }

  // @ceph-anchor src/mds/Server.cc:close_forced_opened_sessions
  fun CloseForcedOpenedSession(rank: int, client: int, sseq: int) {
    var rk: tMdsRank;
    var s: tSessionRec;
    rk = ranks[rank];
    s = rk.sessions[client];
    if (sseq == 0) {
      return;
    }
    if (s.stateSeq != sseq) {
      return;
    }
    if (s.clientOpened) {
      return;
    }
    // NEW BUG 2b (Server.cc:1193):
    // ceph_assert(!session->is_importing());
    // When two concurrent imports force-opened the same session, the first import to
    // abort still sees importingCount > 0 from the second import and crashes!
    if (!cfg.fixConcForceOpenSess) {
      if (s.importingCount > 0) {
        announce eSpecMdsAssertCrash, "conc_force_open_session_assert: close_forced_opened_sessions assert !session->is_importing()";
      }
    } else {
      if (s.importingCount > 0) {
        return;
      }
    }
    s.st = SS_CLOSED;
    nextSessSeq = nextSessSeq + 1;
    s.stateSeq = nextSessSeq;
    rk.sessions[client] = s;
    ranks[rank] = rk;
  }

  // @ceph-anchor src/mds/MDSRank.cc:get_session
  fun HandleClientSessionReconnect(rank: int, client: int, newNonce: int) {
    var rk: tMdsRank;
    var s: tSessionRec;
    var cl: tClientRec;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    cl = clients[client];
    cl.instNonce = newNonce;
    clients[client] = cl;

    s = rk.sessions[client];
    // Existing imported session in sessionmap with different inst.addr/nonce (#60980)
    if (s.st != SS_CLOSED && s.instNonce != newNonce) {
      if (!cfg.fixGetSessionInst) {
        // MDSRank.cc:1453: ceph_assert(session->info.inst == imported_session->info.inst);
        announce eSpecMdsAssertCrash, "get_session_inst_mismatch: MDSRank::get_session assert inst == imported_session->info.inst";
        return;
      } else {
        // Fixed: update/rebind inst on reconnect safely without asserting
        s.instNonce = newNonce;
        s.st = SS_OPEN;
        s.clientOpened = true;
        rk.sessions[client] = s;
        ranks[rank] = rk;
        return;
      }
    }
    s.st = SS_OPEN;
    s.instNonce = newNonce;
    s.clientOpened = true;
    rk.sessions[client] = s;
    ranks[rank] = rk;
  }

  // =========================================================================
  // Migrator: Subtree Export / Import 2PC + Abort + Cap Export
  // =========================================================================

  // @ceph-anchor src/mds/Migrator.cc:export_dir
  // @ceph-anchor src/mds/Migrator.cc:dispatch_export_dir
  fun StartSubtreeExport(src: int, dest: int, dirId: int) {
    var rk: tMdsRank;
    var d: tDirCache;
    var ex: tExportRec;
    var emptySet: set[int];
    if (src == dest || src < 0 || dest < 0 || src >= cfg.numRanks || dest >= cfg.numRanks) {
      return;
    }
    if (ranks[src].st != RS_ACTIVE || ranks[dest].st != RS_ACTIVE) {
      return;
    }
    rk = ranks[src];
    d = rk.dirs[dirId];
    ex = rk.exports[dirId];
    if (!d.present || d.authFirst != src || d.authSecond != -1) {
      return;
    }
    if (d.isFrozenTree || d.isFrozenDir || d.isFragmenting || ex.st != EX_NONE) {
      return;
    }
    if (rk.imports[dirId].st != IM_NONE) {
      return;
    }
    // Check cluster not degraded (Migrator.cc:938)
    if (IsClusterDegraded()) {
      return;
    }

    nextTid = nextTid + 1;
    ex.st = EX_DISCOVERING;
    ex.peer = dest;
    ex.tid = nextTid;
    ex.warningWaiting = emptySet;
    ex.notifyWaiting = emptySet;
    d.isFrozenTree = true;
    d.authPins = d.authPins + 1;
    rk.dirs[dirId] = d;
    rk.exports[dirId] = ex;
    ranks[src] = rk;

    EnqueueMsg(AK_EXPORT_DISCOVER, src, dest, dirId, dirId, 0, ex.tid, 0, 0, false);
  }

  fun IsClusterDegraded(): bool {
    var i: int;
    i = 0;
    while (i < cfg.numRanks) {
      if (ranks[i].st != RS_ACTIVE) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_discover
  fun HandleExportDiscover(rank: int, from: int, dirId: int, tid: int) {
    var rk: tMdsRank;
    var im: tImportRec;
    var inoObj: tInodeCache;
    var emptySet: set[int];
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      EnqueueMsg(AK_EXPORT_DISCOVER_ACK, rank, from, dirId, dirId, 0, tid, 0, 0, false);
      return;
    }
    im = rk.imports[dirId];
    if (im.st != IM_NONE) {
      // Already importing this dirfrag
      EnqueueMsg(AK_EXPORT_DISCOVER_ACK, rank, from, dirId, dirId, 0, tid, 0, 0, false);
      return;
    }
    im.st = IM_DISCOVERED;
    im.peer = from;
    im.tid = tid;
    im.bystanders = emptySet;
    im.hasPeerExports = false;
    im.c0InStatMap = false;
    im.c0StatSseq = 0;
    im.c1InStatMap = false;
    im.c1StatSseq = 0;

    inoObj = rk.inodes[dirId];
    inoObj.present = true;
    inoObj.pinImporting = inoObj.pinImporting + 1;
    rk.inodes[dirId] = inoObj;
    rk.imports[dirId] = im;
    ranks[rank] = rk;

    EnqueueMsg(AK_EXPORT_DISCOVER_ACK, rank, from, dirId, dirId, 0, tid, 0, 0, true);
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_discover_ack
  // @ceph-anchor src/mds/Migrator.cc:export_frozen
  fun HandleExportDiscoverAck(rank: int, from: int, dirId: int, tid: int, ok: bool) {
    var rk: tMdsRank;
    var ex: tExportRec;
    var d: tDirCache;
    var b: int;
    var bystanderMask: int;
    rk = ranks[rank];
    ex = rk.exports[dirId];
    if (ex.st == EX_NONE || ex.tid != tid || ex.peer != from) {
      return;
    }
    if (!ok) {
      ExportTryCancel(rank, dirId, false);
      return;
    }
    d = rk.dirs[dirId];
    if (d.authPins > 0) {
      d.authPins = d.authPins - 1;
    }
    // Move EXPORT_FREEZING -> EXPORT_PREPPING (export_frozen)
    ex.st = EX_PREPPING;
    // Encode bystanders bitmask
    bystanderMask = 0;
    b = 0;
    while (b < cfg.numRanks) {
      if (b != rank && b != from && (b in d.replicas) && ranks[b].st == RS_ACTIVE) {
        if (b == 0) { bystanderMask = bystanderMask + 1; }
        if (b == 1) { bystanderMask = bystanderMask + 2; }
        if (b == 2) { bystanderMask = bystanderMask + 4; }
      }
      b = b + 1;
    }
    rk.dirs[dirId] = d;
    rk.exports[dirId] = ex;
    ranks[rank] = rk;

    EnqueueMsg(AK_EXPORT_PREP, rank, from, dirId, dirId, 0, tid, bystanderMask, 0, false);
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_prep
  fun HandleExportPrep(rank: int, from: int, dirId: int, tid: int, bystanderMask: int) {
    var rk: tMdsRank;
    var im: tImportRec;
    var d: tDirCache;
    var inoObj: tInodeCache;
    var emptySet: set[int];
    rk = ranks[rank];
    im = rk.imports[dirId];
    if (im.st != IM_DISCOVERED || im.peer != from || im.tid != tid) {
      return;
    }
    // Move pin from inode to dir (Migrator.cc:2704-2706)
    inoObj = rk.inodes[dirId];
    if (inoObj.pinImporting > 0) {
      inoObj.pinImporting = inoObj.pinImporting - 1;
    }
    d = rk.dirs[dirId];
    d.present = true;
    d.pinImporting = d.pinImporting + 1;

    im.bystanders = emptySet;
    if ((bystanderMask % 2) == 1) { im.bystanders += (0); }
    if (((bystanderMask / 2) % 2) == 1) { im.bystanders += (1); }
    if (((bystanderMask / 4) % 2) == 1) { im.bystanders += (2); }

    if (rk.st != RS_ACTIVE) {
      // Fail prep and reverse
      d.pinImporting = d.pinImporting - 1;
      im.st = IM_NONE;
      rk.inodes[dirId] = inoObj;
      rk.dirs[dirId] = d;
      rk.imports[dirId] = im;
      ranks[rank] = rk;
      EnqueueMsg(AK_EXPORT_PREP_ACK, rank, from, dirId, dirId, 0, tid, 0, 0, false);
      return;
    }

    // Ambiguous auth (oldauth, me) and freeze tree (Migrator.cc:2792-2798)
    d.authFirst = from;
    d.authSecond = rank;
    d.isSubtreeRoot = true;
    d.isFrozenTree = true;
    im.st = IM_PREPPED;

    rk.inodes[dirId] = inoObj;
    rk.dirs[dirId] = d;
    rk.imports[dirId] = im;
    ranks[rank] = rk;

    EnqueueMsg(AK_EXPORT_PREP_ACK, rank, from, dirId, dirId, 0, tid, 0, 0, true);
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_prep_ack
  fun HandleExportPrepAck(rank: int, from: int, dirId: int, tid: int, ok: bool) {
    var rk: tMdsRank;
    var ex: tExportRec;
    var d: tDirCache;
    var b: int;
    rk = ranks[rank];
    ex = rk.exports[dirId];
    if (ex.st == EX_NONE || ex.tid != tid || ex.peer != from) {
      return;
    }
    if (!ok) {
      ExportTryCancel(rank, dirId, false);
      return;
    }
    d = rk.dirs[dirId];
    // Warn bystanders (Migrator.cc:1658-1676)
    b = 0;
    while (b < cfg.numRanks) {
      if (b != rank && b != ex.peer && (b in d.replicas) && ranks[b].st == RS_ACTIVE) {
        ex.warningWaiting += (b);
        ex.notifyWaiting += (b);
        EnqueueMsg(AK_EXPORT_NOTIFY, rank, b, dirId, dirId, 0, tid, rank, ex.peer, true);
      }
      b = b + 1;
    }
    ex.st = EX_WARNING;
    rk.exports[dirId] = ex;
    ranks[rank] = rk;

    if (sizeof(ex.warningWaiting) == 0) {
      ExportGo(rank, dirId);
    }
  }

  // @ceph-anchor src/mds/Migrator.cc:export_go
  // @ceph-anchor src/mds/Migrator.cc:export_go_synced
  // @ceph-anchor src/mds/Migrator.cc:encode_export_dir
  // @ceph-anchor src/mds/Migrator.cc:encode_export_inode
  // @ceph-anchor src/mds/Migrator.cc:encode_export_inode_caps
  fun ExportGo(rank: int, dirId: int) {
    var rk: tMdsRank;
    var ex: tExportRec;
    var d: tDirCache;
    var inoObj: tInodeCache;
    var hasC0Cap: bool;
    var snapNotSync: int;
    rk = ranks[rank];
    ex = rk.exports[dirId];
    if (ex.st != EX_WARNING) {
      return;
    }
    d = rk.dirs[dirId];

    // #82968 + NEW BUG 5 (Migrator.cc:1911):
    // ceph_assert(dir->get_projected_version() == dir->get_version());
    if (d.projectedVersion != d.version) {
      announce eSpecDirfragVersion, "frag_rollback_proj_ver: encode_export_dir assert projected_version == version failed after fragment rollback";
      return;
    }

    ex.st = EX_EXPORTING;
    // Set ambiguous auth (me, peer)
    d.authFirst = rank;
    d.authSecond = ex.peer;
    d.replicas += (ex.peer);

    inoObj = rk.inodes[dirId];
    inoObj.ambiguousAuth = true;
    inoObj.isExportingCaps = true;
    inoObj.pinTempExporting = inoObj.pinTempExporting + 1;
    inoObj.pinExportingCaps = inoObj.pinExportingCaps + 1;
    hasC0Cap = (inoObj.c0CapId > 0);
    snapNotSync = 0;
    if (inoObj.snapLock != LS_SYNC) {
      snapNotSync = 1;
    }

    rk.dirs[dirId] = d;
    rk.inodes[dirId] = inoObj;
    rk.exports[dirId] = ex;
    ranks[rank] = rk;

    EnqueueMsg(AK_EXPORT_DIR, rank, ex.peer, dirId, dirId, 0, ex.tid, snapNotSync, d.version, hasC0Cap);
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_dir
  // @ceph-anchor src/mds/Migrator.cc:decode_import_inode
  // @ceph-anchor src/mds/Migrator.cc:decode_import_inode_caps
  fun HandleExportDir(rank: int, from: int, dirId: int, tid: int, snapNotSync: int, dirVer: int, hasC0Cap: bool) {
    var rk: tMdsRank;
    var im: tImportRec;
    var d: tDirCache;
    var inoObj: tInodeCache;
    var sseqC0: int;
    rk = ranks[rank];
    im = rk.imports[dirId];
    if (im.st != IM_PREPPED || im.tid != tid || im.peer != from) {
      // NEW BUG 3 secondary crash (Migrator.cc:2851-2854):
      // If a stale MExportDirCancel erased our live import_state[df], handle_export_dir asserts!
      announce eSpecMdsAssertCrash, "stale_export_cancel_tid: handle_export_dir assert it != import_state.end() after stale cancel";
      return;
    }

    // Ambiguous auth (me, oldauth) (Migrator.cc:2869)
    d = rk.dirs[dirId];
    d.authFirst = rank;
    d.authSecond = from;
    d.version = dirVer;
    d.projectedVersion = dirVer;
    d.isFrozenTree = true;

    inoObj = rk.inodes[dirId];
    inoObj.present = true;
    inoObj.isAuth = true;
    inoObj.ambiguousAuth = true;
    inoObj.authRank = rank;
    inoObj.replicas += (from);
    if (snapNotSync != 0) {
      inoObj.snapLock = LS_LOCK;
      inoObj.snapGather += (from);
    }

    sseqC0 = 0;
    if (hasC0Cap) {
      sseqC0 = PrepareForceOpenSession(rank, 0);
      // Reload rk after PrepareForceOpenSession updated sessions!
      rk = ranks[rank];
      // decode_import_inode_caps takes PIN_IMPORTINGCAPS (Migrator.cc:3535)
      inoObj.pinImportingCaps = inoObj.pinImportingCaps + 1;
      im.hasPeerExports = true;
      if (cfg.fixImportLogStartAbort) {
        // Fix for NEW BUG 1: record forced-opened session directly in stat.session_map
        im.c0InStatMap = true;
        im.c0StatSseq = sseqC0;
      }
    }

    // #83865: decode_import_inode calls try_eval(&in->snaplock, NULL) while ambiguous_auth/frozen!
    // (Migrator.cc:3510-3516)
    if (inoObj.snapLock != LS_SYNC) {
      inoObj.snapEvalPending = true;
    }

    im.st = IM_LOGGINGSTART;
    rk.dirs[dirId] = d;
    rk.inodes[dirId] = inoObj;
    rk.imports[dirId] = im;
    rk.ambiguousImports += (dirId);
    ranks[rank] = rk;

    AppendJournal(rank, JK_IMPORT_START, dirId, dirVer, from, false);

    // Async RADOS journal flush callback C_MDS_ImportDirLoggedStart (fromRank == -1)
    EnqueueMsg(AK_IMPORT_LOGGED_START, -1, rank, dirId, dirId, 0, tid, from, sseqC0, hasC0Cap);
  }

  // @ceph-anchor src/mds/Migrator.cc:import_logged_start
  // @ceph-anchor src/mds/Migrator.cc:finish_import_inode_caps
  fun HandleImportLoggedStart(rank: int, dirId: int, tid: int, from: int, sseqC0: int, hasC0Cap: bool) {
    var rk: tMdsRank;
    var im: tImportRec;
    var inoObj: tInodeCache;
    var newSeq: int;
    var newCapId: int;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    im = rk.imports[dirId];
    if (im.st == IM_NONE) {
      // NEW BUG 1 (Migrator.cc:3204-3205):
      // ceph_assert(it != import_state.end());
      // Exporter failed in IMPORT_LOGGINGSTART -> import_reverse -> import_reverse_final
      // erased import_state[df] (whenever bystanders empty or acked before journal flush)!
      if (!cfg.fixImportLogStartAbort) {
        announce eSpecMdsAssertCrash, "import_logstart_abort_crash: import_logged_start assert it != import_state.end() after IMPORT_LOGGINGSTART abort";
        return;
      } else {
        // Fixed: stale/aborted callback ignored safely (sessions already cleaned up on import_reverse)
        return;
      }
    }
    if (cfg.fixImportLogStartAbort && im.tid != tid) {
      return;
    }
    if (im.st != IM_LOGGINGSTART) {
      // In Main (Migrator.cc:3206-3209): returns early WITHOUT dec_importing/close_forced_opened_sessions!
      // In Fix: already cleaned up via stat.session_map on import_reverse.
      return;
    }

    im.st = IM_ACKING;
    newCapId = 0;
    if (hasC0Cap) {
      // Migrator.cc:3217: finish_force_open_sessions(imported_session_map, false)
      newSeq = FinishForceOpenSession(rank, 0, sseqC0, false);
      rk = ranks[rank];
      im = rk.imports[dirId];
      im.st = IM_ACKING;
      im.c0InStatMap = true;
      im.c0StatSseq = newSeq;

      inoObj = rk.inodes[dirId];
      nextCapId = nextCapId + 1;
      newCapId = nextCapId;
      inoObj.c0CapId = newCapId;
      inoObj.c0Importing = true;
      rk.inodes[dirId] = inoObj;
    }
    rk.imports[dirId] = im;
    ranks[rank] = rk;

    EnqueueMsg(AK_EXPORT_DIR_ACK, rank, from, dirId, dirId, 0, tid, newCapId, 0, hasC0Cap);
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_ack
  fun HandleExportAck(rank: int, from: int, dirId: int, tid: int, peerCapId: int, hasC0Cap: bool) {
    var rk: tMdsRank;
    var ex: tExportRec;
    var d: tDirCache;
    rk = ranks[rank];
    ex = rk.exports[dirId];
    if (ex.st != EX_EXPORTING || ex.tid != tid || ex.peer != from) {
      return;
    }
    ex.st = EX_LOGGINGFINISH;
    ex.peerCapId = peerCapId;
    ex.hasC0Cap = hasC0Cap;
    d = rk.dirs[dirId];
    // List peer first, us second (Migrator.cc:2094)
    d.authFirst = ex.peer;
    d.authSecond = rank;
    rk.dirs[dirId] = d;
    rk.exports[dirId] = ex;
    ranks[rank] = rk;

    AppendJournal(rank, JK_EXPORT, dirId, d.version, ex.peer, false);
    EnqueueMsg(AK_EXPORT_FINISH_LOGGED, -1, rank, dirId, dirId, 0, tid, peerCapId, 0, hasC0Cap);
  }

  // @ceph-anchor src/mds/Migrator.cc:export_logged_finish
  fun HandleExportFinishLogged(rank: int, dirId: int, tid: int, peerCapId: int, hasC0Cap: bool) {
    var rk: tMdsRank;
    var ex: tExportRec;
    var b: int;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    ex = rk.exports[dirId];
    if (ex.st != EX_LOGGINGFINISH || ex.tid != tid) {
      return;
    }
    ex.st = EX_NOTIFYING;
    // Notify bystanders (Migrator.cc:2220-2231)
    b = 0;
    while (b < cfg.numRanks) {
      if ((b in ex.notifyWaiting) && ranks[b].st == RS_ACTIVE) {
        EnqueueMsg(AK_EXPORT_NOTIFY, rank, b, dirId, dirId, 0, tid, ex.peer, -1, true);
      }
      b = b + 1;
    }
    rk.exports[dirId] = ex;
    ranks[rank] = rk;

    if (sizeof(ex.notifyWaiting) == 0) {
      ExportFinish(rank, dirId, peerCapId, hasC0Cap);
    } else if (ranks[ex.peer].st == RS_ACTIVE) {
      // Send non-last MExportDirFinish so importer sends client cap imports
      EnqueueMsg(AK_EXPORT_FINISH, rank, ex.peer, dirId, dirId, 0, tid, 0, 0, false);
    }
  }

  // @ceph-anchor src/mds/Migrator.cc:export_finish
  // @ceph-anchor src/mds/Migrator.cc:finish_export_dir
  // @ceph-anchor src/mds/Migrator.cc:finish_export_inode
  // @ceph-anchor src/mds/Migrator.cc:finish_export_inode_caps
  fun ExportFinish(rank: int, dirId: int, peerCapId: int, hasC0Cap: bool) {
    var rk: tMdsRank;
    var ex: tExportRec;
    var d: tDirCache;
    var inoObj: tInodeCache;
    var emptySet: set[int];
    var oldCapId: int;
    rk = ranks[rank];
    ex = rk.exports[dirId];
    if (ex.st != EX_NOTIFYING && ex.st != EX_LOGGINGFINISH) {
      return;
    }
    if (ranks[ex.peer].st == RS_ACTIVE) {
      EnqueueMsg(AK_EXPORT_FINISH, rank, ex.peer, dirId, dirId, 0, ex.tid, 0, 0, true);
    }

    d = rk.dirs[dirId];
    d.authFirst = ex.peer;
    d.authSecond = -1;
    d.isFrozenTree = false;
    d.replicas = emptySet;

    inoObj = rk.inodes[dirId];
    inoObj.isAuth = false;
    inoObj.ambiguousAuth = false;
    inoObj.authRank = ex.peer;
    inoObj.replicas = emptySet;
    inoObj.isExportingCaps = false;
    if (inoObj.pinTempExporting > 0) { inoObj.pinTempExporting = inoObj.pinTempExporting - 1; }
    if (inoObj.pinExportingCaps > 0) { inoObj.pinExportingCaps = inoObj.pinExportingCaps - 1; }
    oldCapId = inoObj.c0CapId;
    inoObj.c0CapId = 0;

    if (hasC0Cap && oldCapId > 0) {
      EnqueueMsg(AK_CLIENT_CAP_EXPORT, rank, -10, dirId, dirId, 0, ex.tid, oldCapId, peerCapId, true);
    }

    ex = MakeEmptyExport();
    rk.dirs[dirId] = d;
    rk.inodes[dirId] = inoObj;
    rk.exports[dirId] = ex;
    ranks[rank] = rk;
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_finish
  // @ceph-anchor src/mds/Migrator.cc:import_finish
  fun HandleExportFinish(rank: int, from: int, dirId: int, tid: int, isLast: bool) {
    var rk: tMdsRank;
    var im: tImportRec;
    var d: tDirCache;
    var inoObj: tInodeCache;
    var s: tSessionRec;
    var cl: tClientRec;
    rk = ranks[rank];
    im = rk.imports[dirId];
    if (im.st != IM_ACKING && im.st != IM_FINISHING) {
      return;
    }
    if (im.tid != tid) {
      return;
    }

    if (im.st == IM_ACKING) {
      d = rk.dirs[dirId];
      d.authFirst = rank;
      d.authSecond = rank;
      rk.dirs[dirId] = d;

      inoObj = rk.inodes[dirId];
      if (im.hasPeerExports && inoObj.c0CapId > 0) {
        inoObj.c0Importing = false;
        // @ceph-anchor src/client/Client.cc:handle_cap_import
        // Client receives CEPH_CAP_OP_IMPORT from new auth with peer = oldauth:
        // attaches new auth cap and migrates/clears old peer cap if exporter crashed before EXPORT.
        cl = clients[0];
        cl.capIds[dirId * 3 + rank] = inoObj.c0CapId;
        if (ranks[from].st != RS_ACTIVE) {
          cl.capIds[dirId * 3 + from] = 0;
        }
        clients[0] = cl;
      }
      rk.inodes[dirId] = inoObj;

      if (im.c0InStatMap) {
        s = rk.sessions[0];
        if (s.importingCount > 0) {
          s.importingCount = s.importingCount - 1;
        }
        rk.sessions[0] = s;
      }
    }

    if (!isLast) {
      im.st = IM_FINISHING;
      rk.imports[dirId] = im;
      ranks[rank] = rk;
      return;
    }

    // Complete import_finish
    d = rk.dirs[dirId];
    d.authFirst = rank;
    d.authSecond = -1;
    d.isFrozenTree = false;
    if (d.pinImporting > 0) {
      d.pinImporting = d.pinImporting - 1;
    }

    inoObj = rk.inodes[dirId];
    inoObj.isAuth = true;
    inoObj.ambiguousAuth = false;
    inoObj.authRank = rank;
    if (im.hasPeerExports) {
      if (inoObj.pinImportingCaps <= 0) {
        announce eSpecRefCounts, "import_finish_pin_underflow: put(PIN_IMPORTINGCAPS) when 0";
      } else {
        inoObj.pinImportingCaps = inoObj.pinImportingCaps - 1;
      }
    }
    if (inoObj.snapEvalPending) {
      inoObj.snapEvalPending = false;
      EnqueueMsg(AK_EVAL_WAITER, -2, rank, dirId, dirId, 0, 0, 1, 0, false);
    }

    im = MakeEmptyImport();
    rk.dirs[dirId] = d;
    rk.inodes[dirId] = inoObj;
    rk.imports[dirId] = im;
    rk.ambiguousImports -= (dirId);
    ranks[rank] = rk;

    AppendJournal(rank, JK_IMPORT_FINISH_OK, dirId, d.version, from, true);
    CheckNoSplitBrainDir(dirId);
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_notify
  fun HandleExportNotify(rank: int, from: int, dirId: int, tid: int, newFirst: int, newSecond: int, wantsAck: bool) {
    var rk: tMdsRank;
    var d: tDirCache;
    var inoObj: tInodeCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    d = rk.dirs[dirId];
    if (d.present) {
      d.authFirst = newFirst;
      d.authSecond = newSecond;
      inoObj = rk.inodes[dirId];
      if (inoObj.present) {
        inoObj.authRank = newFirst;
        inoObj.ambiguousAuth = (newSecond != -1);
        rk.inodes[dirId] = inoObj;
      }
      rk.dirs[dirId] = d;
      ranks[rank] = rk;
    }
    if (wantsAck) {
      EnqueueMsg(AK_EXPORT_NOTIFY_ACK, rank, from, dirId, dirId, 0, tid, newFirst, newSecond, (newSecond == -1));
    }
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_notify_ack
  fun HandleExportNotifyAck(rank: int, from: int, dirId: int, tid: int, newFirst: int, newSecond: int, isSecondUnknown: bool) {
    var rk: tMdsRank;
    var ex: tExportRec;
    var im: tImportRec;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    ex = rk.exports[dirId];
    if (ex.st != EX_NONE) {
      // NEW BUG 3b (Migrator.cc:2268-2294):
      // handle_export_notify_ack does NOT check stat.tid == m->get_tid()!
      if (cfg.fixStaleExportCancel && ex.tid != tid) {
        return;
      }
      if (!cfg.fixStaleExportCancel && ex.tid != tid && (from in ex.warningWaiting)) {
        announce eSpecSplitBrainAuth, "stale_export_cancel_tid: handle_export_notify_ack consumed stale tid ack causing bystander auth split";
        return;
      }
      if (ex.st == EX_WARNING && (from in ex.warningWaiting)) {
        ex.warningWaiting -= (from);
        rk.exports[dirId] = ex;
        ranks[rank] = rk;
        if (sizeof(ex.warningWaiting) == 0) {
          ExportGo(rank, dirId);
        }
        return;
      }
      if (ex.st == EX_NOTIFYING && (from in ex.notifyWaiting)) {
        ex.notifyWaiting -= (from);
        rk.exports[dirId] = ex;
        ranks[rank] = rk;
        if (sizeof(ex.notifyWaiting) == 0) {
          ExportFinish(rank, dirId, ex.peerCapId, ex.hasC0Cap);
        }
        return;
      }
      if (ex.st == EX_CANCELLING && isSecondUnknown && (from in ex.notifyWaiting)) {
        ex.notifyWaiting -= (from);
        rk.exports[dirId] = ex;
        ranks[rank] = rk;
        if (sizeof(ex.notifyWaiting) == 0) {
          ExportCancelFinish(rank, dirId);
        }
        return;
      }
      return;
    }

    im = rk.imports[dirId];
    if (im.st == IM_ABORTING) {
      if (cfg.fixStaleExportCancel && im.tid != tid) {
        return;
      }
      if (from in im.bystanders) {
        im.bystanders -= (from);
        rk.imports[dirId] = im;
        ranks[rank] = rk;
        if (sizeof(im.bystanders) == 0) {
          ImportReverseUnfreeze(rank, dirId);
        }
      }
    }
  }

  // @ceph-anchor src/mds/Migrator.cc:export_try_cancel
  // @ceph-anchor src/mds/Migrator.cc:export_reverse
  // @ceph-anchor src/mds/Migrator.cc:export_cancel_finish
  fun ExportTryCancel(rank: int, dirId: int, notifyPeer: bool) {
    var rk: tMdsRank;
    var ex: tExportRec;
    var d: tDirCache;
    var inoObj: tInodeCache;
    var b: int;
    rk = ranks[rank];
    ex = rk.exports[dirId];
    if (ex.st == EX_NONE || ex.st == EX_LOGGINGFINISH || ex.st == EX_NOTIFYING || ex.st == EX_CANCELLING) {
      return;
    }
    d = rk.dirs[dirId];
    if (ex.st == EX_DISCOVERING || ex.st == EX_FREEZING || ex.st == EX_PREPPING) {
      if (d.authPins > 0 && ex.st == EX_DISCOVERING) {
        d.authPins = d.authPins - 1;
      }
      d.isFrozenTree = false;
      d.authFirst = rank;
      d.authSecond = -1;
      if (notifyPeer && ranks[ex.peer].st == RS_ACTIVE) {
        EnqueueMsg(AK_EXPORT_CANCEL, rank, ex.peer, dirId, dirId, 0, ex.tid, 0, 0, false);
      }
      ex = MakeEmptyExport();
      rk.dirs[dirId] = d;
      rk.exports[dirId] = ex;
      ranks[rank] = rk;
      return;
    }
    if (ex.st == EX_WARNING || ex.st == EX_EXPORTING) {
      if (ex.st == EX_EXPORTING) {
        inoObj = rk.inodes[dirId];
        inoObj.ambiguousAuth = false;
        inoObj.isExportingCaps = false;
        if (inoObj.pinTempExporting > 0) { inoObj.pinTempExporting = inoObj.pinTempExporting - 1; }
        if (inoObj.pinExportingCaps > 0) { inoObj.pinExportingCaps = inoObj.pinExportingCaps - 1; }
        rk.inodes[dirId] = inoObj;
      }
      d.isFrozenTree = false;
      d.authFirst = rank;
      d.authSecond = -1;
      if (notifyPeer && ex.st == EX_WARNING && ranks[ex.peer].st == RS_ACTIVE) {
        EnqueueMsg(AK_EXPORT_CANCEL, rank, ex.peer, dirId, dirId, 0, ex.tid, 0, 0, false);
      }
      if (sizeof(ex.notifyWaiting) == 0) {
        ex = MakeEmptyExport();
      } else {
        ex.st = EX_CANCELLING;
        b = 0;
        while (b < cfg.numRanks) {
          if ((b in ex.notifyWaiting) && ranks[b].st == RS_ACTIVE) {
            EnqueueMsg(AK_EXPORT_NOTIFY, rank, b, dirId, dirId, 0, ex.tid, rank, -1, true);
          }
          b = b + 1;
        }
      }
      rk.dirs[dirId] = d;
      rk.exports[dirId] = ex;
      ranks[rank] = rk;
    }
  }

  fun ExportCancelFinish(rank: int, dirId: int) {
    var rk: tMdsRank;
    rk = ranks[rank];
    rk.exports[dirId] = MakeEmptyExport();
    ranks[rank] = rk;
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_cancel
  fun HandleExportCancel(rank: int, from: int, dirId: int, tid: int) {
    var rk: tMdsRank;
    var im: tImportRec;
    var d: tDirCache;
    var inoObj: tInodeCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    im = rk.imports[dirId];
    if (im.st == IM_NONE) {
      return;
    }
    // NEW BUG 3a (Migrator.cc:2548-2581):
    // handle_export_cancel does NOT check it->second.tid == m->get_tid() or peer == from!
    if (cfg.fixStaleExportCancel) {
      if (im.tid != tid || im.peer != from) {
        return;
      }
    }

    if (im.st == IM_DISCOVERING) {
      rk.imports[dirId] = MakeEmptyImport();
      ranks[rank] = rk;
      return;
    }
    if (im.st == IM_DISCOVERED) {
      inoObj = rk.inodes[dirId];
      if (inoObj.pinImporting > 0) { inoObj.pinImporting = inoObj.pinImporting - 1; }
      rk.inodes[dirId] = inoObj;
      rk.imports[dirId] = MakeEmptyImport();
      ranks[rank] = rk;
      return;
    }
    if (im.st == IM_PREPPING || im.st == IM_PREPPED) {
      d = rk.dirs[dirId];
      if (d.pinImporting > 0) { d.pinImporting = d.pinImporting - 1; }
      d.authFirst = im.peer;
      d.authSecond = -1;
      d.isFrozenTree = false;
      rk.dirs[dirId] = d;
      rk.imports[dirId] = MakeEmptyImport();
      ranks[rank] = rk;
      return;
    }
    // In IM_LOGGINGSTART / IM_ACKING / IM_FINISHING / IM_ABORTING:
    // Migrator.cc:2579: ceph_abort_msg("got export_cancel in weird state");
    announce eSpecMdsAssertCrash, "stale_export_cancel_tid: handle_export_cancel ignored tid and aborted live import";
  }

  // @ceph-anchor src/mds/Migrator.cc:import_reverse
  // @ceph-anchor src/mds/Migrator.cc:import_notify_abort
  // @ceph-anchor src/mds/Migrator.cc:import_reverse_unfreeze
  // @ceph-anchor src/mds/Migrator.cc:import_reverse_final
  fun ImportReverse(rank: int, dirId: int) {
    var rk: tMdsRank;
    var im: tImportRec;
    var d: tDirCache;
    var inoObj: tInodeCache;
    var s: tSessionRec;
    var emptySet: set[int];
    var b: int;
    var oldState: tImportState;
    var oldPeer: int;
    var hadC0InStat: bool;
    var c0Sseq: int;

    rk = ranks[rank];
    im = rk.imports[dirId];
    oldState = im.st;
    oldPeer = im.peer;

    d = rk.dirs[dirId];
    if (d.pinImporting > 0) {
      d.pinImporting = d.pinImporting - 1;
    }
    d.authFirst = oldPeer;
    d.authSecond = -1;

    inoObj = rk.inodes[dirId];
    inoObj.isAuth = false;
    inoObj.ambiguousAuth = false;
    inoObj.authRank = oldPeer;
    inoObj.replicas = emptySet;
    inoObj.fileGather = emptySet;
    // #83865 (Migrator.cc:3053-3056): import_reverse only clears gather on 4 locks,
    // NOT snaplock/policylock, and wakes C_Locker_Eval!
    if (cfg.fixImportAbortSnapEval) {
      inoObj.snapGather = emptySet;
    }
    if (inoObj.snapEvalPending) {
      inoObj.snapEvalPending = false;
      EnqueueMsg(AK_EVAL_WAITER, -2, rank, dirId, dirId, 0, 0, 1, 0, false);
    }

    // NEW BUG 1 (Migrator.cc:3075-3096):
    // In Main, PIN_IMPORTINGCAPS is ONLY released when oldState == IM_ACKING,
    // leaking PIN_IMPORTINGCAPS permanently when exporter fails in IM_LOGGINGSTART!
    if (im.hasPeerExports) {
      if (oldState == IM_ACKING || cfg.fixImportLogStartAbort) {
        if (inoObj.c0Importing) {
          inoObj.c0CapId = 0;
          inoObj.c0Importing = false;
        }
        if (inoObj.pinImportingCaps > 0) {
          inoObj.pinImportingCaps = inoObj.pinImportingCaps - 1;
        }
      }
    }

    hadC0InStat = im.c0InStatMap;
    c0Sseq = im.c0StatSseq;
    rk.dirs[dirId] = d;
    rk.inodes[dirId] = inoObj;
    rk.ambiguousImports -= (dirId);
    ranks[rank] = rk;

    // Migrator.cc:3098-3104: release importing_count & close forced-opened sessions in stat.session_map
    if ((oldState == IM_LOGGINGSTART || oldState == IM_ACKING) && hadC0InStat) {
      rk = ranks[rank];
      s = rk.sessions[0];
      if (s.importingCount > 0) {
        s.importingCount = s.importingCount - 1;
      }
      rk.sessions[0] = s;
      ranks[rank] = rk;
      CloseForcedOpenedSession(rank, 0, c0Sseq);
    }

    AppendJournal(rank, JK_IMPORT_FINISH_ABORT, dirId, d.version, oldPeer, false);

    // Notify bystanders (import_notify_abort, Migrator.cc:3133-3160)
    rk = ranks[rank];
    im = rk.imports[dirId];
    im.st = IM_ABORTING;
    b = 0;
    while (b < cfg.numRanks) {
      if (b in im.bystanders) {
        if (ranks[b].st != RS_ACTIVE) {
          im.bystanders -= (b);
        } else {
          EnqueueMsg(AK_EXPORT_NOTIFY, rank, b, dirId, dirId, 0, im.tid, oldPeer, -1, true);
        }
      }
      b = b + 1;
    }
    rk.imports[dirId] = im;
    ranks[rank] = rk;

    if (sizeof(im.bystanders) == 0) {
      ImportReverseUnfreeze(rank, dirId);
    }
  }

  fun ImportReverseUnfreeze(rank: int, dirId: int) {
    var rk: tMdsRank;
    var d: tDirCache;
    rk = ranks[rank];
    d = rk.dirs[dirId];
    d.isFrozenTree = false;
    rk.dirs[dirId] = d;
    rk.imports[dirId] = MakeEmptyImport();
    ranks[rank] = rk;
  }

  // =========================================================================
  // Migrator: Non-auth Cap Export (MExportCaps / MExportCapsAck) — NEW BUG 6a
  // =========================================================================

  // @ceph-anchor src/mds/Migrator.cc:handle_gather_caps
  // @ceph-anchor src/mds/Migrator.cc:export_caps
  fun SendExportCaps(from: int, ino: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var dest: int;
    rk = ranks[from];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    inoObj = rk.inodes[ino];
    // Migrator.cc:3857 & 3798: only export_caps if in->is_any_caps()!
    if (!inoObj.present || inoObj.isAuth || inoObj.ambiguousAuth || inoObj.isExportingCaps || inoObj.c0CapId == 0) {
      return;
    }
    dest = inoObj.authRank;
    if (dest < 0 || dest == from || dest >= cfg.numRanks || ranks[dest].st != RS_ACTIVE) {
      return;
    }
    EnqueueMsg(AK_EXPORT_CAPS, from, dest, ino, ino, 0, 0, inoObj.c0CapId, 0, false);
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_caps
  // @ceph-anchor src/mds/Migrator.cc:logged_import_caps
  fun HandleExportCaps(rank: int, from: int, ino: int, peerCapId: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var cl: tClientRec;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    inoObj = rk.inodes[ino];
    // NEW BUG 6a (Migrator.cc:3882-3883):
    // ceph_assert(in); ceph_assert(in->is_auth());
    // Crashes if inode migrated away or was trimmed while MExportCaps was in flight!
    if (!inoObj.present || !inoObj.isAuth) {
      if (!cfg.fixExportCapsRace) {
        announce eSpecMdsAssertCrash, "export_caps_inflight_race: handle_export_caps assert in && in->is_auth() after concurrent migration";
        return;
      } else {
        return;
      }
    }
    if (inoObj.c0CapId == 0) {
      nextCapId = nextCapId + 1;
      inoObj.c0CapId = nextCapId;
    }
    // logged_import_caps -> finish_import_inode_caps -> do_cap_import sends CEPH_CAP_OP_IMPORT to client
    cl = clients[0];
    cl.capIds[ino * 3 + rank] = inoObj.c0CapId;
    clients[0] = cl;
    rk.inodes[ino] = inoObj;
    ranks[rank] = rk;
    EnqueueMsg(AK_EXPORT_CAPS_ACK, rank, from, ino, ino, 0, 0, inoObj.c0CapId, peerCapId, false);
  }

  // @ceph-anchor src/mds/Migrator.cc:handle_export_caps_ack
  fun HandleExportCapsAck(rank: int, from: int, ino: int, newCapId: int, oldCapId: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    inoObj = rk.inodes[ino];
    if (!inoObj.present) {
      return;
    }
    if (inoObj.isAuth) {
      if (!cfg.fixExportCapsRace) {
        // Migrator.cc:3816: ceph_assert(!in->is_auth());
        announce eSpecMdsAssertCrash, "export_caps_inflight_race: handle_export_caps_ack assert !in->is_auth()";
        return;
      } else {
        return;
      }
    }
    if (inoObj.c0CapId == oldCapId && oldCapId > 0) {
      inoObj.c0CapId = 0;
      rk.inodes[ino] = inoObj;
      ranks[rank] = rk;
      EnqueueMsg(AK_CLIENT_CAP_EXPORT, rank, -10, ino, ino, 0, 0, oldCapId, newCapId, true);
    }
  }

  // =========================================================================
  // MDCache::export_remaining_imported_caps & Client::handle_cap_export (#84822)
  // =========================================================================

  // @ceph-anchor src/mds/MDCache.cc:export_remaining_imported_caps
  fun ExportRemainingImportedCaps(rank: int, ino: int) {
    var rk: tMdsRank;
    var cl: tClientRec;
    var realCapId: int;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    // Simulate missing inode during rejoin whose cap remained in cap_imports
    rk.capImportsC0 += (ino);
    cl = clients[0];
    realCapId = cl.capIds[ino * 3 + rank];
    if (realCapId == 0) {
      // Ensure client holds a cap on (ino, rank) that MDS no longer has in inode_map
      nextCapId = nextCapId + 1;
      realCapId = nextCapId;
      cl.capIds[ino * 3 + rank] = realCapId;
      clients[0] = cl;
    }
    rk.inodes[ino].c0CapId = 0;
    rk.capImportsC0 -= (ino);
    ranks[rank] = rk;

    if (!cfg.fixExportCapIdZero) {
      // #84822 (MDCache.cc:6090-6094): sends CEPH_CAP_OP_EXPORT with cap_id = 0, peer = -1!
      EnqueueMsg(AK_CLIENT_CAP_EXPORT, rank, -10, ino, ino, 0, 0, 0, 0, false);
    } else {
      // Fix: send the recorded cap_id from cap_imports[ino][client]
      EnqueueMsg(AK_CLIENT_CAP_EXPORT, rank, -10, ino, ino, 0, 0, realCapId, 0, false);
    }
  }

  // @ceph-anchor src/client/Client.cc:handle_cap_export
  fun HandleClientCapExport(fromMds: int, client: int, ino: int, msgCapId: int, peerCapId: int, hasPeer: bool) {
    var cl: tClientRec;
    var curCapId: int;
    cl = clients[client];
    curCapId = cl.capIds[ino * 3 + fromMds];
    if (curCapId > 0) {
      // Client.cc:6122: if (cap.cap_id == m->get_cap_id())
      if (curCapId == msgCapId) {
        cl.capIds[ino * 3 + fromMds] = 0;
        if (!hasPeer || peerCapId == 0) {
          cl.droppedCaps = cl.droppedCaps + 1;
        }
        clients[client] = cl;
      } else {
        // #84822: cap_id mismatch (e.g. msgCapId == 0) -> Client silently ignores export,
        // retaining an orphaned cap that no MDS tracks!
        if (msgCapId == 0) {
          announce eSpecClientCaps, "export_cap_id_zero: client retained orphaned cap because export_remaining_imported_caps sent cap_id=0";
        }
      }
    }
  }

  // =========================================================================
  // Dirfrag Split / Merge / Fragment Notify / Rollback (#83858, #82968, NEW BUG 5)
  // =========================================================================

  // @ceph-anchor src/mds/MDCache.cc:fragment_mark_and_complete
  // @ceph-anchor src/mds/MDCache.cc:dispatch_fragment_dir
  // @ceph-anchor src/mds/MDCache.cc:adjust_dir_fragments
  // @ceph-anchor src/mds/CDir.cc:split
  // @ceph-anchor src/mds/CDir.cc:finish_old_fragment
  fun StartFragmentSplit(rank: int, dirId: int, withRequestPin: bool, mutateAfterPrepare: bool) {
    var rk: tMdsRank;
    var d: tDirCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    d = rk.dirs[dirId];
    if (!d.present || d.authFirst != rank || d.authSecond != -1 || d.isFrozenTree || d.isFragmenting) {
      return;
    }
    if (withRequestPin) {
      d.pinRequest = d.pinRequest + 1;
    }

    // Check finish_old_fragment pin invariant (#83858, CDir.cc:1019)
    if (d.pinRequest > 0 || d.pinImporting > 0 || d.pinPtrWaiter > 0) {
      if (!cfg.fixFragFinishPinRef) {
        announce eSpecDirfragVersion, "frag_finish_pin_ref: CDir::finish_old_fragment assert get_num_ref failed (held PIN_REQUEST/PIN_IMPORTING/PIN_PTRWAITER)";
        return;
      } else {
        // Fixed: drain/transfer non-fragment pins before finishing old fragment
        d.pinRequest = 0;
      }
    }

    rk.uncommittedFragDir = dirId;
    rk.uncommittedFragOrigVer = d.version;
    rk.uncommittedFragCommitted = false;
    d.isFragmenting = true;
    d.isSplit = true;
    d.isFrozenDir = true;
    rk.dirs[dirId] = d;
    ranks[rank] = rk;
    AppendJournal(rank, JK_FRAG_PREPARE, dirId, d.version, rank, false);

    if (mutateAfterPrepare) {
      // Mutation advances subfrag version before crash (before OP_COMMIT)
      rk = ranks[rank];
      d = rk.dirs[dirId];
      d.version = d.version + 2;
      d.projectedVersion = d.version;
      rk.dirs[dirId] = d;
      ranks[rank] = rk;
      AppendJournal(rank, JK_DIR_MUTATE, dirId, d.version, rank, false);
    }
  }

  // @ceph-anchor src/mds/MDCache.cc:_fragment_stored
  // @ceph-anchor src/mds/MDCache.cc:handle_fragment_notify
  fun CommitFragmentSplit(rank: int, dirId: int, notifyReplica: int) {
    var rk: tMdsRank;
    var d: tDirCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    d = rk.dirs[dirId];
    if (!d.isFragmenting) {
      return;
    }
    d.isFragmenting = false;
    d.isFrozenDir = false;
    rk.uncommittedFragDir = -1;
    rk.uncommittedFragCommitted = true;
    rk.dirs[dirId] = d;
    ranks[rank] = rk;
    AppendJournal(rank, JK_FRAG_COMMIT, dirId, d.version, rank, false);

    if (notifyReplica >= 0 && notifyReplica < cfg.numRanks && notifyReplica != rank && ranks[notifyReplica].st == RS_ACTIVE) {
      EnqueueMsg(AK_FRAG_NOTIFY, rank, notifyReplica, dirId, dirId, 0, 0, 0, 0, false);
    }
  }

  // @ceph-anchor src/mds/MDCache.cc:handle_fragment_notify
  fun HandleFragmentNotify(rank: int, from: int, dirId: int) {
    var rk: tMdsRank;
    var d: tDirCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE && rk.st != RS_REJOIN) {
      return;
    }
    d = rk.dirs[dirId];
    if (!d.present) {
      if (!cfg.fixFragFinishPinRef) {
        // MDCache.cc:12992: ceph_abort() when diri trimmed before notify arrives!
        announce eSpecDirfragVersion, "frag_finish_pin_ref: handle_fragment_notify ceph_abort on trimmed dir inode";
        return;
      } else {
        return;
      }
    }
    if (d.pinRequest > 0 || d.pinImporting > 0 || d.pinPtrWaiter > 0) {
      if (!cfg.fixFragFinishPinRef) {
        // #83858 (CDir.cc:1019): finish_old_fragment on replica with active pin
        announce eSpecDirfragVersion, "frag_finish_pin_ref: CDir::finish_old_fragment assert get_num_ref failed on replica notify";
        return;
      } else {
        d.pinRequest = 0;
        d.pinPtrWaiter = 0;
      }
    }
    d.isSplit = true;
    rk.dirs[dirId] = d;
    ranks[rank] = rk;
  }

  // @ceph-anchor src/mds/MDCache.cc:rollback_uncommitted_fragments
  // @ceph-anchor src/mds/CDir.cc:merge
  fun RollbackUncommittedFragments(rank: int) {
    var rk: tMdsRank;
    var dirId: int;
    var d: tDirCache;
    rk = ranks[rank];
    dirId = rk.uncommittedFragDir;
    if (dirId < 0 || rk.uncommittedFragCommitted) {
      return;
    }
    d = rk.dirs[dirId];
    // CDir::merge sets fnode->version = projected_version = subfrag->version (CDir.cc:1196)
    d.projectedVersion = d.version;
    // MDCache.cc:13114: dir->fnode = rollback.fnode;
    d.version = rk.uncommittedFragOrigVer;
    if (cfg.fixFragRollbackProjVer) {
      // Fix for NEW BUG 5 / #82968: sync projected_version after restoring rollback.fnode!
      d.projectedVersion = d.version;
    }
    d.isSplit = false;
    d.isFragmenting = false;
    d.isFrozenDir = false;
    rk.uncommittedFragDir = -1;
    rk.dirs[dirId] = d;
    ranks[rank] = rk;
    AppendJournal(rank, JK_FRAG_ROLLBACK, dirId, d.version, rank, false);
  }

  // =========================================================================
  // Distributed Locks, try_eval & MDLockCache (#84409, #83865, #69351)
  // =========================================================================

  // @ceph-anchor src/mds/Locker.cc:simple_sync
  // @ceph-anchor src/mds/Locker.cc:simple_lock
  // @ceph-anchor src/mds/Locker.cc:scatter_mix
  // @ceph-anchor src/mds/Locker.cc:send_lock_message
  fun SendFileLockTransition(authRank: int, targetPeer: int, ino: int, action: int, forceReplicaLock: bool) {
    var rk: tMdsRank;
    var prk: tMdsRank;
    var inoObj: tInodeCache;
    var r: int;
    if (authRank < 0 || authRank >= cfg.numRanks) {
      return;
    }
    rk = ranks[authRank];
    if (rk.st != RS_ACTIVE && rk.st != RS_REJOIN) {
      return;
    }
    inoObj = rk.inodes[ino];
    if (!inoObj.present || !inoObj.isAuth) {
      return;
    }
    if (forceReplicaLock) {
      if (targetPeer < 0 || targetPeer >= cfg.numRanks || authRank == targetPeer) {
        return;
      }
      if (ranks[targetPeer].st != RS_ACTIVE && ranks[targetPeer].st != RS_REJOIN) {
        return;
      }
      if (!ranks[targetPeer].inodes[ino].present || ranks[targetPeer].inodes[ino].isAuth) {
        return;
      }
      // Models identify_files_to_recover() on recovering auth sending LOCK_AC_LOCK
      // to a survivor whose replica was already LOCK_LOCK with STATE_REJOINING (#84409)
      prk = ranks[targetPeer];
      prk.inodes[ino].fileLock = LS_LOCK;
      ranks[targetPeer] = prk;
      EnqueueMsg(AK_FILE_LOCK, authRank, targetPeer, ino, ino, 0, 0, action, 0, false);
      return;
    }
    // Only transition when cluster is not degraded and inode is not migrating
    if (IsClusterDegraded() || inoObj.ambiguousAuth) {
      return;
    }
    // Enforce real Locker.cc auth state-machine transitions and broadcast to ALL replicas (send_lock_message)
    if (action == 0) {
      // simple_sync: LOCK or MIX -> SYNC
      if (inoObj.fileLock != LS_LOCK && inoObj.fileLock != LS_MIX) {
        return;
      }
      inoObj.fileLock = LS_SYNC;
    } else if (action == 1) {
      // simple_lock: SYNC or MIX -> LOCK
      if (inoObj.fileLock != LS_SYNC && inoObj.fileLock != LS_MIX) {
        return;
      }
      inoObj.fileLock = LS_LOCK;
    } else if (action == 2) {
      // scatter_mix: SYNC or LOCK -> MIX
      if (inoObj.fileLock != LS_SYNC && inoObj.fileLock != LS_LOCK) {
        return;
      }
      inoObj.fileLock = LS_MIX;
    } else {
      return;
    }
    rk.inodes[ino] = inoObj;
    ranks[authRank] = rk;
    r = 0;
    while (r < cfg.numRanks) {
      if (r != authRank && (r in inoObj.replicas) && ranks[r].st == RS_ACTIVE && ranks[r].inodes[ino].present && !ranks[r].inodes[ino].isAuth) {
        EnqueueMsg(AK_FILE_LOCK, authRank, r, ino, ino, 0, 0, action, 0, false);
      }
      r = r + 1;
    }
  }

  // @ceph-anchor src/mds/Locker.cc:handle_file_lock
  // @ceph-anchor src/mds/Locker.cc:handle_simple_lock
  fun HandleFileLockMsg(rank: int, from: int, ino: int, action: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE && rk.st != RS_REJOIN) {
      return;
    }
    inoObj = rk.inodes[ino];
    if (!inoObj.present) {
      return;
    }

    // #84409 (Locker.cc:6175-6181 & Locker.cc:4901-4907):
    // Upstream ONLY checks in->is_rejoining() when mds->is_rejoin()!
    // An active SURVIVOR (RS_ACTIVE) sets STATE_REJOINING on strong-rejoin replicas
    // (MDCache.cc:4495) and does NOT drop MLock arriving before OP_ACK!
    if (cfg.fixFileLockRejoining) {
      if (inoObj.isRejoining) {
        return;
      }
    } else {
      if (rk.st == RS_REJOIN && inoObj.isRejoining) {
        return;
      }
    }

    // action: 0 = LOCK_AC_SYNC, 1 = LOCK_AC_LOCK, 2 = LOCK_AC_MIX
    if (action == 1) {
      // Locker.cc:6224-6228:
      // switch (lock->get_state()) { case LOCK_SYNC: ... case LOCK_MIX: ... default: ceph_abort(); }
      if (inoObj.fileLock == LS_SYNC) {
        inoObj.fileLock = LS_LOCK;
      } else if (inoObj.fileLock == LS_MIX) {
        inoObj.fileLock = LS_LOCK;
      } else {
        announce eSpecLockState, "file_lock_survivor_rejoining: handle_file_lock assert on active survivor while inode STATE_REJOINING";
        return;
      }
    } else if (action == 0) {
      // Locker.cc:6193-6196: ceph_assert(LOCK_LOCK || LOCK_MIX || LOCK_MIX_SYNC)
      if (inoObj.fileLock == LS_LOCK || inoObj.fileLock == LS_MIX || inoObj.fileLock == LS_MIX_SYNC) {
        inoObj.fileLock = LS_SYNC;
      } else {
        announce eSpecLockState, "file_lock_survivor_rejoining: handle_file_lock LOCK_AC_SYNC invalid replica state";
        return;
      }
    } else if (action == 2) {
      // Locker.cc:6248-6250: ceph_assert(LOCK_SYNC || LOCK_LOCK)
      if (inoObj.fileLock == LS_SYNC || inoObj.fileLock == LS_LOCK) {
        inoObj.fileLock = LS_MIX;
      } else {
        announce eSpecLockState, "file_lock_survivor_rejoining: handle_file_lock LOCK_AC_MIX invalid replica state";
        return;
      }
    }
    rk.inodes[ino] = inoObj;
    ranks[rank] = rk;
  }

  // @ceph-anchor src/mds/Locker.cc:try_eval
  // @ceph-anchor src/mds/Locker.cc:eval
  fun HandleEvalWaiter(rank: int, ino: int, isSnapLock: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    inoObj = rk.inodes[ino];
    if (!inoObj.present) {
      return;
    }
    if (inoObj.ambiguousAuth) {
      return;
    }
    // #83865 (Locker.cc:1583-1607):
    // try_eval(MDSCacheObject *p, int mask) checks `if (p->is_auth() && p->is_frozen())`
    // and OMITS `if (!p->is_auth()) return;`!
    if (!inoObj.isAuth) {
      if (!cfg.fixImportAbortSnapEval) {
        announce eSpecLockState, "import_abort_snap_eval: Locker::try_eval ran eval on non-auth inode after import_reverse";
        return;
      } else {
        return;
      }
    }
    if (inoObj.isFrozenInode) {
      return;
    }
    if (isSnapLock != 0) {
      inoObj.snapLock = LS_SYNC;
    }
    rk.inodes[ino] = inoObj;
    ranks[rank] = rk;
  }

  // @ceph-anchor src/mds/Locker.cc:acquire_locks
  // @ceph-anchor src/mds/Locker.cc:create_lock_cache
  // @ceph-anchor src/mds/Locker.cc:find_and_attach_lock_cache
  // @ceph-anchor src/mds/Locker.cc:invalidate_lock_caches
  fun RunLockCacheOp(rank: int, dirId: int, ino: int, opCode: int, makeNonAuth: bool, freezeInode: bool) {
    // opCode: 1 = CREATE, 2 = UNLINK
    var rk: tMdsRank;
    var d: tDirCache;
    var inoObj: tInodeCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    d = rk.dirs[dirId];
    inoObj = rk.inodes[ino];
    if (!d.present || !inoObj.present) {
      return;
    }
    d.lockCacheActive = true;
    d.lockCacheOp = opCode;
    if (makeNonAuth) {
      inoObj.isAuth = false;
    }
    if (freezeInode) {
      inoObj.isFrozenInode = true;
    }

    // Locker.cc:431-436: if (!object->is_auth()) { if (mdr->lock_cache) { ceph_assert(opcode == UNLINK && remote); } }
    if (!inoObj.isAuth && d.lockCacheActive) {
      if (opCode != 2 || !inoObj.isRemoteLink) {
        if (!cfg.fixLockCacheMigrate) {
          announce eSpecLockState, "lock_cache_migrate_assert: acquire_locks hit lock_cache auth/frozen assert after migration or rename";
          return;
        } else {
          d.lockCacheActive = false;
        }
      }
    }
    // Locker.cc:453-456: if (!can_auth_pin && lock_cache) { ceph_assert(!in->is_frozen_inode()); }
    if (inoObj.isFrozenInode && d.lockCacheActive) {
      if (!cfg.fixLockCacheMigrate) {
        announce eSpecLockState, "lock_cache_migrate_assert: acquire_locks hit lock_cache frozen_inode assert";
        return;
      } else {
        d.lockCacheActive = false;
      }
    }
    if (freezeInode) {
      inoObj.isFrozenInode = false;
    }
    rk.dirs[dirId] = d;
    rk.inodes[ino] = inoObj;
    ranks[rank] = rk;
  }

  // =========================================================================
  // Cross-MDS Rename Peer Rollback & Unlink Stray (#83853, #60669)
  // =========================================================================

  // @ceph-anchor src/mds/Server.cc:handle_peer_rename_prep
  // @ceph-anchor src/mds/Server.cc:_logged_peer_rename
  // @ceph-anchor src/mds/Server.cc:_rename_prepare
  // @ceph-anchor src/mds/Server.cc:_rename_apply
  fun StartPeerRename(peerRank: int, leaderRank: int, ino: int, ambiguousUpdate: bool, abortBeforeEncode: bool) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var pr: tPeerRenameRec;
    if (peerRank == leaderRank || peerRank < 0 || leaderRank < 0 || peerRank >= cfg.numRanks || leaderRank >= cfg.numRanks) {
      return;
    }
    rk = ranks[peerRank];
    if (rk.st != RS_ACTIVE || ranks[leaderRank].st != RS_ACTIVE) {
      return;
    }
    inoObj = rk.inodes[ino];
    if (!inoObj.present || !inoObj.isAuth) {
      return;
    }
    pr = rk.peerRenames[ino];
    if (pr.active) {
      return;
    }

    // Freeze inode (Server.cc:10821) + set ambiguous auth (Server.cc:10838)
    inoObj.isFrozenInode = true;
    inoObj.pinFrozen = inoObj.pinFrozen + 1;
    inoObj.ambiguousAuth = true;

    pr.active = true;
    pr.leader = leaderRank;
    pr.srcAuth = peerRank;
    pr.isAmbiguousAuth = true;
    pr.isAmbiguousPeerUpdate = ambiguousUpdate;
    pr.hasRollbackBl = true;
    pr.peerUpdateJournaled = true;
    pr.srcdnPresent = true;
    pr.aborted = abortBeforeEncode;

    // _logged_peer_rename (Server.cc:10994-11024):
    if (!abortBeforeEncode) {
      inoObj.pinTempExporting = inoObj.pinTempExporting + 1;
      inoObj.pinExportingCaps = inoObj.pinExportingCaps + 1;
      inoObj.isExportingCaps = true;
      pr.isInodeExporter = true;
    } else {
      // #83853 (Server.cc:11024): sets is_inode_exporter = true even when reply == nullptr (aborted)!
      if (!cfg.fixRenameRollbackRef) {
        pr.isInodeExporter = true;
      } else {
        pr.isInodeExporter = false;
      }
    }

    rk.inodes[ino] = inoObj;
    rk.peerRenames[ino] = pr;
    ranks[peerRank] = rk;
  }

  // @ceph-anchor src/mds/Server.cc:_commit_peer_rename
  // @ceph-anchor src/mds/Server.cc:do_rename_rollback
  // @ceph-anchor src/mds/Server.cc:_rename_rollback_finish
  // @ceph-anchor src/mds/CInode.cc:put
  fun AbortPeerRename(peerRank: int, ino: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var pr: tPeerRenameRec;
    rk = ranks[peerRank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    pr = rk.peerRenames[ino];
    if (!pr.active) {
      return;
    }
    inoObj = rk.inodes[ino];

    if (pr.hasRollbackBl) {
      if (pr.isInodeExporter) {
        // CInode::abort_export() puts PIN_TEMPEXPORTING and PIN_EXPORTINGCAPS (CInode.h:836-841)
        // CInode::put asserts ref_map[by] > 0 (CInode.cc:964)!
        if (inoObj.pinTempExporting <= 0 || inoObj.pinExportingCaps <= 0) {
          announce eSpecRefCounts, "rename_rollback_ref_underflow: CInode::put assert ref_map[by] > 0 during peer rename rollback";
          return;
        }
        inoObj.pinTempExporting = inoObj.pinTempExporting - 1;
        inoObj.pinExportingCaps = inoObj.pinExportingCaps - 1;
        inoObj.isExportingCaps = false;
        if (cfg.fixRenameRollbackRef) {
          pr.isInodeExporter = false;
        }
      }
      if (pr.isAmbiguousPeerUpdate) {
        pr.isAmbiguousPeerUpdate = false;
        // Server.cc:11137: do_rename_rollback(..., finish_mdr = false) preserves mdr!
        // If another abort/rollback runs while pr.isInodeExporter is still true (Main),
        // second abort_export() underflows ref_map[PIN_TEMPEXPORTING]!
        if (!cfg.fixRenameRollbackRef) {
          // Preserve pr.hasRollbackBl cleared only if fix; actually simulate repeat abort on preserved mdr
          // In Main, if leader fails before rollback clears isInodeExporter, repeat _commit_peer_rename aborts!
          pr.hasRollbackBl = true;
        } else {
          pr.hasRollbackBl = false;
        }
        rk.inodes[ino] = inoObj;
        rk.peerRenames[ino] = pr;
        ranks[peerRank] = rk;
        EnqueueMsg(AK_RENAME_ROLLBACK_DONE, -1, peerRank, ino, ino, 0, 0, 0, 0, false);
        return;
      }
      pr.hasRollbackBl = false;
      rk.inodes[ino] = inoObj;
      rk.peerRenames[ino] = pr;
      ranks[peerRank] = rk;
      EnqueueMsg(AK_RENAME_ROLLBACK_DONE, -1, peerRank, ino, ino, 0, 0, 0, 0, true);
    } else {
      // Unfreeze & finish
      if (pr.isAmbiguousAuth) {
        if (inoObj.pinFrozen <= 0) {
          announce eSpecRefCounts, "rename_rollback_ref_underflow: unfreeze_inode PIN_FROZEN underflow";
          return;
        }
        inoObj.pinFrozen = inoObj.pinFrozen - 1;
        inoObj.isFrozenInode = false;
        inoObj.ambiguousAuth = false;
        pr.isAmbiguousAuth = false;
      }
      pr.active = false;
      rk.inodes[ino] = inoObj;
      rk.peerRenames[ino] = pr;
      ranks[peerRank] = rk;
    }
  }

  fun HandleRenameRollbackDone(peerRank: int, ino: int, finishMdr: bool) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var pr: tPeerRenameRec;
    rk = ranks[peerRank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    pr = rk.peerRenames[ino];
    if (!pr.active) {
      return;
    }
    inoObj = rk.inodes[ino];
    if (pr.isAmbiguousAuth) {
      if (inoObj.pinFrozen > 0) {
        inoObj.pinFrozen = inoObj.pinFrozen - 1;
      }
      inoObj.isFrozenInode = false;
      inoObj.ambiguousAuth = false;
      pr.isAmbiguousAuth = false;
    }
    if (finishMdr) {
      pr.active = false;
    }
    rk.inodes[ino] = inoObj;
    rk.peerRenames[ino] = pr;
    ranks[peerRank] = rk;
  }

  // @ceph-anchor src/mds/Server.cc:handle_client_unlink
  // @ceph-anchor src/mds/Server.cc:_unlink_local
  fun CreateSnapAndBumpInode(snapRank: int, targetRank: int, ino: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    if (ranks[snapRank].st != RS_ACTIVE) {
      return;
    }
    snapServerSeq = snapServerSeq + 1;
    // Update snapRank's globalSnapSeq immediately, async sync to other ranks
    rk = ranks[snapRank];
    rk.globalSnapSeq = snapServerSeq;
    ranks[snapRank] = rk;

    if (targetRank >= 0 && targetRank < cfg.numRanks && ranks[targetRank].st == RS_ACTIVE) {
      rk = ranks[targetRank];
      inoObj = rk.inodes[ino];
      if (inoObj.present) {
        // Local realm on targetRank gets newer snap seq (e.g. cow/create under snapped parent)
        inoObj.firstSnap = snapServerSeq + 1;
        rk.inodes[ino] = inoObj;
        ranks[targetRank] = rk;
      }
      if (targetRank != snapRank) {
        EnqueueMsg(AK_SNAP_SYNC, -2, targetRank, 0, ino, 0, 0, snapServerSeq, 0, false);
      }
    }
  }

  fun HandleSnapSync(rank: int, newSeq: int) {
    var rk: tMdsRank;
    rk = ranks[rank];
    if (newSeq > rk.globalSnapSeq) {
      rk.globalSnapSeq = newSeq;
      ranks[rank] = rk;
    }
  }

  fun HandleClientUnlinkStray(rank: int, ino: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var strayFirst: int;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    inoObj = rk.inodes[ino];
    if (!inoObj.present || !inoObj.isAuth) {
      return;
    }
    // Server.cc:8845: straydn->first = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
    strayFirst = rk.globalSnapSeq + 1;
    if (cfg.fixUnlinkStrayFirst) {
      // Fix for #60669: ensure global snaprealm synced / straydn->first >= in->first
      if (strayFirst < inoObj.firstSnap) {
        strayFirst = inoObj.firstSnap;
      }
    }
    // Server.cc:8996: ceph_assert(in->first <= straydn->first);
    if (inoObj.firstSnap > strayFirst) {
      announce eSpecStrayFirst, "unlink_stray_first_assert: Server::_unlink_local assert in->first <= straydn->first";
      return;
    }
    inoObj.firstSnap = strayFirst;
    rk.inodes[ino] = inoObj;
    ranks[rank] = rk;
  }

  // =========================================================================
  // Rank Failure, Journal Replay, up:resolve, up:rejoin (#82399, #82990, #60986, #82971, NEW BUG 4, 6b)
  // =========================================================================

  // @ceph-anchor src/mds/MDCache.cc:handle_mds_failure
  // @ceph-anchor src/mds/Migrator.cc:handle_mds_failure_or_stop
  fun FailRank(who: int) {
    var rk: tMdsRank;
    var r: int;
    var d: int;
    var ex: tExportRec;
    var im: tImportRec;
    var sr: tMdsRank;
    if (who < 0 || who >= cfg.numRanks) {
      return;
    }
    if (ranks[who].st == RS_FAILED) {
      return;
    }
    rk = ranks[who];
    rk.st = RS_FAILED;
    rk.epoch = rk.epoch + 1;
    ranks[who] = rk;

    DropMessagesWithRank(who);

    // Every surviving rank runs handle_mds_failure(who) + migrator->handle_mds_failure_or_stop(who)
    r = 0;
    while (r < cfg.numRanks) {
      if (r != who && ranks[r].st != RS_FAILED) {
        sr = ranks[r];
        sr.epoch = sr.epoch + 1;
        sr.recoverySet += (who);
        sr.rejoinGather += (who);
        sr.rejoinWeakApplied -= (who);
        sr.rejoinSent -= (who);
        sr.rejoinAckGather -= (who);
        ranks[r] = sr;

        // Check exports and imports on survivor r (Migrator.cc:510-661)
        d = 0;
        while (d < 3) {
          sr = ranks[r];
          ex = sr.exports[d];
          if (ex.st != EX_NONE) {
            if ((ex.peer == who && ex.st != EX_CANCELLING) ||
                ex.st == EX_DISCOVERING || ex.st == EX_FREEZING || ex.st == EX_PREPPING) {
              ExportTryCancel(r, d, false);
            } else if (ex.peer != who) {
              // Bystander failed
              if (who in ex.warningWaiting) {
                ex.warningWaiting -= (who);
                ex.notifyWaiting -= (who);
                sr.exports[d] = ex;
                ranks[r] = sr;
                if (ex.st == EX_WARNING && sizeof(ex.warningWaiting) == 0) {
                  ExportGo(r, d);
                }
              } else if (who in ex.notifyWaiting) {
                ex.notifyWaiting -= (who);
                sr.exports[d] = ex;
                ranks[r] = sr;
                if (ex.st == EX_NOTIFYING && sizeof(ex.notifyWaiting) == 0) {
                  ExportFinish(r, d, ex.peerCapId, ex.hasC0Cap);
                } else if (ex.st == EX_CANCELLING && sizeof(ex.notifyWaiting) == 0) {
                  ExportCancelFinish(r, d);
                }
              }
            }
          }

          sr = ranks[r];
          im = sr.imports[d];
          if (im.st != IM_NONE) {
            if (im.peer == who) {
              if (im.st == IM_DISCOVERING) {
                sr.imports[d] = MakeEmptyImport();
                ranks[r] = sr;
              } else if (im.st == IM_DISCOVERED) {
                if (sr.inodes[d].pinImporting > 0) {
                  sr.inodes[d].pinImporting = sr.inodes[d].pinImporting - 1;
                }
                sr.imports[d] = MakeEmptyImport();
                ranks[r] = sr;
              } else if (im.st == IM_PREPPING || im.st == IM_PREPPED) {
                if (sr.dirs[d].pinImporting > 0) {
                  sr.dirs[d].pinImporting = sr.dirs[d].pinImporting - 1;
                }
                sr.dirs[d].authFirst = who;
                sr.dirs[d].authSecond = -1;
                sr.dirs[d].isFrozenTree = false;
                sr.imports[d] = MakeEmptyImport();
                ranks[r] = sr;
              } else if (im.st == IM_LOGGINGSTART) {
                // Migrator.cc:616-620: calls import_reverse(dir) while EImportStart flush is still in flight!
                ImportReverse(r, d);
              } else if (im.st == IM_ACKING) {
                // Migrator.cc:622-631: stays ambiguous import until resolve
                sr.ambiguousImports += (d);
                ranks[r] = sr;
              } else if (im.st == IM_FINISHING) {
                HandleExportFinish(r, who, d, im.tid, true);
              }
            } else if (who in im.bystanders) {
              im.bystanders -= (who);
              sr.imports[d] = im;
              ranks[r] = sr;
              if (im.st == IM_ABORTING && sizeof(im.bystanders) == 0) {
                ImportReverseUnfreeze(r, d);
              }
            }
          }

          // Peer rename where leader failed
          sr = ranks[r];
          if (sr.peerRenames[d].active && sr.peerRenames[d].leader == who) {
            AbortPeerRename(r, d);
          }

          d = d + 1;
        }
      }
      r = r + 1;
    }
  }

  // @ceph-anchor src/mds/journal.cc:replay
  fun RecoverRankReplay(who: int) {
    var rk: tMdsRank;
    var i: int;
    var jr: tJournalRec;
    var d: tDirCache;
    var emptySet: set[int];
    if (who < 0 || who >= cfg.numRanks) {
      return;
    }
    rk = ranks[who];
    if (rk.st != RS_FAILED) {
      return;
    }
    rk.st = RS_REPLAY;
    rk.ambiguousImports = emptySet;
    rk.rejoinGather = emptySet;
    rk.rejoinSent = emptySet;
    rk.rejoinAckGather = emptySet;
    rk.rejoinWeakApplied = emptySet;
    rk.rejoinUndefInodes = emptySet;
    rk.uncommittedFragDir = -1;
    rk.uncommittedFragCommitted = false;

    // Reset transient migrator state across crash
    i = 0;
    while (i < 3) {
      rk.exports[i] = MakeEmptyExport();
      rk.imports[i] = MakeEmptyImport();
      rk.peerRenames[i] = MakeEmptyPeerRename();
      rk.dirs[i].isFrozenTree = false;
      rk.dirs[i].isFrozenDir = false;
      rk.dirs[i].pinImporting = 0;
      rk.dirs[i].authPins = 0;
      rk.inodes[i].pinImportingCaps = 0;
      rk.inodes[i].pinExportingCaps = 0;
      rk.inodes[i].pinTempExporting = 0;
      rk.inodes[i].pinFrozen = 0;
      rk.inodes[i].pinImporting = 0;
      rk.inodes[i].isFrozenInode = false;
      rk.inodes[i].isExportingCaps = false;
      i = i + 1;
    }

    // Replay journal entries (journal.cc: ESubtreeMap, EExport, EImportStart, EImportFinish, EFragment)
    i = 0;
    while (i < sizeof(rk.journal)) {
      jr = rk.journal[i];
      if (jr.kind == JK_IMPORT_START) {
        rk.ambiguousImports += (jr.dirId);
        d = rk.dirs[jr.dirId];
        d.present = true;
        d.authFirst = who;
        d.authSecond = who;
        d.version = jr.ver;
        d.projectedVersion = jr.ver;
        rk.dirs[jr.dirId] = d;
      } else if (jr.kind == JK_IMPORT_FINISH_OK) {
        if (!(jr.dirId in rk.ambiguousImports)) {
          if (!cfg.fixSubtreeMapReplay) {
            // #82971/#82939 (journal.cc:3305-3307): EImportFinish::replay on non-ambiguous subtree -> damaged/abort!
            announce eSpecSplitBrainAuth, "subtreemap_replay_mismatch: ESubtreeMap/EImportFinish replay subtree consistency abort";
            return;
          }
        } else {
          rk.ambiguousImports -= (jr.dirId);
          d = rk.dirs[jr.dirId];
          d.authFirst = who;
          d.authSecond = -1;
          rk.dirs[jr.dirId] = d;
        }
      } else if (jr.kind == JK_IMPORT_FINISH_ABORT) {
        if (!(jr.dirId in rk.ambiguousImports)) {
          if (!cfg.fixSubtreeMapReplay) {
            announce eSpecSplitBrainAuth, "subtreemap_replay_mismatch: ESubtreeMap/EImportFinish replay subtree consistency abort";
            return;
          }
        } else {
          rk.ambiguousImports -= (jr.dirId);
          // journal.cc:3296: sets CDIR_AUTH_UNDEF (-2, -2)
          d = rk.dirs[jr.dirId];
          d.authFirst = -2;
          d.authSecond = -2;
          rk.dirs[jr.dirId] = d;
        }
      } else if (jr.kind == JK_EXPORT) {
        // journal.cc:3131: sets CDIR_AUTH_UNDEF (-2, -2)
        d = rk.dirs[jr.dirId];
        d.authFirst = -2;
        d.authSecond = -2;
        rk.dirs[jr.dirId] = d;
        rk.inodes[jr.dirId].isAuth = false;
        rk.inodes[jr.dirId].c0CapId = 0;
      } else if (jr.kind == JK_FRAG_PREPARE) {
        rk.uncommittedFragDir = jr.dirId;
        rk.uncommittedFragOrigVer = jr.ver;
        rk.uncommittedFragCommitted = false;
        rk.dirs[jr.dirId].isSplit = true;
      } else if (jr.kind == JK_DIR_MUTATE) {
        rk.dirs[jr.dirId].version = jr.ver;
        rk.dirs[jr.dirId].projectedVersion = jr.ver;
      } else if (jr.kind == JK_FRAG_COMMIT || jr.kind == JK_FRAG_ROLLBACK) {
        rk.uncommittedFragCommitted = true;
        rk.uncommittedFragDir = -1;
      } else if (jr.kind == JK_SUBTREEMAP) {
        if (i > 0 && cfg.injectAmbiguousSubtreeMap && !cfg.fixSubtreeMapReplay) {
          // #82971 (journal.cc:2915-2946): replayed ESubtreeMap mismatches cache ambiguous_subtrees!
          announce eSpecSplitBrainAuth, "subtreemap_replay_mismatch: ESubtreeMap/EImportFinish replay subtree consistency abort";
          return;
        }
      }
      i = i + 1;
    }

    ranks[who] = rk;
    // End of replay: rollback any uncommitted fragments (MDCache::rollback_uncommitted_fragments)
    RollbackUncommittedFragments(who);
  }

  // @ceph-anchor src/mds/MDCache.cc:handle_resolve
  // @ceph-anchor src/mds/MDCache.cc:disambiguate_my_imports
  fun RecoverRankResolve(who: int, leaveDirUndef: bool) {
    var rk: tMdsRank;
    var r: int;
    var d: int;
    var sr: tMdsRank;
    if (who < 0 || who >= cfg.numRanks) {
      return;
    }
    rk = ranks[who];
    if (rk.st != RS_REPLAY) {
      return;
    }
    rk.st = RS_RESOLVE;
    ranks[who] = rk;

    // Resolve ambiguous imports on survivors & claim subtrees
    r = 0;
    while (r < cfg.numRanks) {
      if (r != who && ranks[r].st == RS_ACTIVE) {
        sr = ranks[r];
        d = 0;
        while (d < 3) {
          if (sr.imports[d].st == IM_ACKING && sr.imports[d].peer == who) {
            // Check whether recovering rank `who` still claims dir d (i.e. did NOT log EExport)
            if (ranks[who].dirs[d].authFirst == who) {
              // Claimed by exporter -> importer reverses! (MDCache.cc:3409)
              ImportReverse(r, d);
            } else {
              // Exporter logged EExport -> importer finishes! (MDCache.cc:3412)
              HandleExportFinish(r, who, d, sr.imports[d].tid, true);
            }
          }
          // Update who's view of survivor's subtrees unless leaveDirUndef simulates unclaimed subtree (#60986)
          if (!leaveDirUndef && ranks[r].dirs[d].present && ranks[r].dirs[d].authFirst == r && ranks[r].dirs[d].authSecond == -1) {
            rk = ranks[who];
            if (rk.dirs[d].authFirst == -2) {
              rk.dirs[d].authFirst = r;
              rk.dirs[d].authSecond = -1;
              rk.inodes[d].authRank = r;
              rk.inodes[d].isAuth = false;
              ranks[who] = rk;
            }
          }
          d = d + 1;
        }
      }
      r = r + 1;
    }
  }

  fun RankIsMigrating(r: int): bool {
    var d: int;
    d = 0;
    while (d < 3) {
      if (ranks[r].exports[d].st != EX_NONE || ranks[r].imports[d].st != IM_NONE) {
        return true;
      }
      d = d + 1;
    }
    return false;
  }

  // @ceph-anchor src/mds/MDCache.cc:rejoin_start
  // @ceph-anchor src/mds/MDCache.cc:send_subtree_resolves
  // @ceph-anchor src/mds/MDCache.cc:rejoin_send_rejoins
  // @ceph-anchor src/mds/MDCache.cc:rejoin_walk
  fun RecoverRankRejoin(who: int) {
    var rk: tMdsRank;
    var r: int;
    var d: int;
    var sr: tMdsRank;
    var authR: int;
    var capIno: int;
    if (who < 0 || who >= cfg.numRanks) {
      return;
    }
    rk = ranks[who];
    if (rk.st != RS_RESOLVE) {
      return;
    }
    // MDCache.cc:2901 (send_subtree_resolves): recovering rank cannot exit up:resolve
    // into up:rejoin while an active survivor still has an in-flight export or import.
    r = 0;
    while (r < cfg.numRanks) {
      if (r != who && ranks[r].st == RS_ACTIVE && RankIsMigrating(r)) {
        return;
      }
      r = r + 1;
    }
    rk.st = RS_REJOIN;
    r = 0;
    while (r < cfg.numRanks) {
      if (r != who && ranks[r].st != RS_FAILED) {
        rk.recoverySet += (r);
        rk.rejoinGather += (r);
      }
      r = r + 1;
    }
    rk.rejoinAckGather += (who);
    ranks[who] = rk;

    // Recovering rank runs rejoin_send_rejoins() -> walks subtrees (#60986 check!)
    d = 0;
    while (d < 3) {
      rk = ranks[who];
      if (rk.dirs[d].present && rk.dirs[d].isSubtreeRoot && rk.dirs[d].authFirst != who) {
        authR = rk.dirs[d].authFirst;
        if (authR < 0) {
          // #60986 (MDCache.cc:4253-4254):
          // mds_rank_t auth = dir->get_dir_auth().first; ceph_assert(auth >= 0);
          if (!cfg.fixRejoinAuthUndef) {
            announce eSpecMdsAssertCrash, "rejoin_auth_undef_assert: MDCache::rejoin_send_rejoins assert auth >= 0 on CDIR_AUTH_UNDEF";
            return;
          } else {
            // Fixed: trim/skip unresolved CDIR_AUTH_UNDEF subtree
            rk.dirs[d].present = false;
            ranks[who] = rk;
          }
        }
      }
      d = d + 1;
    }

    // Send OP_WEAK to active survivors and have active survivors send OP_STRONG
    r = 0;
    while (r < cfg.numRanks) {
      if (r != who && ranks[r].st == RS_ACTIVE) {
        rk = ranks[who];
        capIno = -1;
        d = 0;
        while (d < 3) {
          if ((d in rk.capExportsTarget) && rk.capExportsTarget[d] == r) {
            capIno = d;
          }
          d = d + 1;
        }
        rk.rejoinSent += (r);
        rk.rejoinAckGather += (r);
        ranks[who] = rk;
        EnqueueMsg(AK_REJOIN_WEAK, who, r, 0, capIno, 0, 0, 0, 0, (capIno >= 0));

        // Survivor r sets STATE_REJOINING on replicas of who's subtrees and sends OP_STRONG (MDCache.cc:4495)
        sr = ranks[r];
        d = 0;
        while (d < 3) {
          if (sr.inodes[d].present && !sr.inodes[d].isAuth && sr.inodes[d].authRank == who) {
            sr.inodes[d].isRejoining = true;
          }
          d = d + 1;
        }
        sr.rejoinSent += (who);
        sr.rejoinAckGather += (who);
        ranks[r] = sr;
        EnqueueMsg(AK_REJOIN_STRONG, r, who, 0, 0, 0, 0, 0, 0, false);
      }
      r = r + 1;
    }
  }

  // @ceph-anchor src/mds/MDCache.cc:handle_cache_rejoin_weak
  // @ceph-anchor src/mds/MDCache.cc:rejoin_import_cap
  // @ceph-anchor src/mds/MDCache.cc:do_cap_import
  fun HandleCacheRejoinWeak(rank: int, from: int, capIno: int, hasCapExport: bool, dupOrEarly: bool) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var cl: tClientRec;
    rk = ranks[rank];
    if (rk.st == RS_FAILED) {
      return;
    }

    // #82990 (pre-fix vs 270313dc217): out-of-order / duplicate OP_WEAK
    if (dupOrEarly || !(from in rk.rejoinGather)) {
      if (!cfg.fixRejoinWeakOrder) {
        announce eSpecMdsAssertCrash, "rejoin_weak_unexpected_order: handle_cache_rejoin_weak assert rejoin_gather.count(from)";
        return;
      }
      if (from in rk.rejoinWeakApplied) {
        return;
      }
      if (rk.st == RS_ACTIVE) {
        rk.rejoinGather += (from);
        rk.recoverySet += (from);
      } else if (rk.st != RS_REJOIN) {
        return;
      }
    }

    // Survivor branch (MDCache.cc:4598-4625)
    if (rk.st == RS_ACTIVE) {
      if (hasCapExport && capIno >= 0) {
        inoObj = rk.inodes[capIno];
        // NEW BUG 4 (MDCache.cc:4607-4621 & MDCache.cc:6056-6066):
        // ceph_assert(!in || in->is_auth());
        // If !in (trimmed/purged on survivor), passes assert then NULL-DEREFS *in,
        // rejoin_import_cap(nullptr, ...) -> in->reconnect_cap(), and locker->eval(nullptr)!
        // If in && !in->is_auth() (exported away), crashes on ceph_assert(!in || in->is_auth())!
        if (!inoObj.present) {
          if (!cfg.fixRejoinWeakNullInode) {
            announce eSpecMdsAssertCrash, "rejoin_weak_null_inode_deref: handle_cache_rejoin_weak null CInode* deref in rejoin_import_cap/eval";
            return;
          }
        } else if (!inoObj.isAuth) {
          if (!cfg.fixRejoinWeakNullInode) {
            announce eSpecMdsAssertCrash, "rejoin_weak_null_inode_deref: handle_cache_rejoin_weak assert !in || in->is_auth()";
            return;
          }
        } else {
          // Valid auth inode: reconnect_cap + do_cap_import sends CEPH_CAP_OP_IMPORT to client
          if (inoObj.c0CapId == 0) {
            nextCapId = nextCapId + 1;
            inoObj.c0CapId = nextCapId;
          }
          cl = clients[0];
          cl.capIds[capIno * 3 + rank] = inoObj.c0CapId;
          clients[0] = cl;
          rk.inodes[capIno] = inoObj;
        }
      }
      rk.rejoinGather -= (from);
      rk.rejoinWeakApplied += (from);
      ranks[rank] = rk;
      EnqueueMsg(AK_REJOIN_ACK, rank, from, 0, 0, 0, 0, 0, 0, false);
      return;
    }

    // Recovering rank receiving OP_WEAK from another recovering rank
    if (hasCapExport) {
      rk.rejoinClientMap += (1);
    }
    rk.rejoinGather -= (from);
    ranks[rank] = rk;
    if (sizeof(rk.rejoinGather) == 0 && (rank in rk.rejoinAckGather)) {
      RejoinGatherFinish(rank);
    }
  }

  // @ceph-anchor src/mds/MDCache.cc:handle_cache_rejoin_strong
  // @ceph-anchor src/mds/MDCache.cc:rejoin_invent_inode
  fun HandleCacheRejoinStrong(rank: int, from: int, inventIno: int) {
    var rk: tMdsRank;
    rk = ranks[rank];
    if (rk.st != RS_REJOIN) {
      return;
    }
    if (inventIno >= 0) {
      // Simulate surviving peer referencing an inode not in recovering cache -> rejoin_invent_inode
      rk.rejoinUndefInodes += (inventIno);
    }
    rk.rejoinGather -= (from);
    ranks[rank] = rk;
    if (sizeof(rk.rejoinGather) == 0 && (rank in rk.rejoinAckGather)) {
      RejoinGatherFinish(rank);
    }
  }

  // @ceph-anchor src/mds/MDCache.cc:rejoin_gather_finish
  // @ceph-anchor src/mds/MDCache.cc:open_undef_inodes_dirfrags
  // @ceph-anchor src/mds/MDCache.cc:process_imported_caps
  // @ceph-anchor src/mds/CDir.cc:fetch
  // @ceph-anchor src/mds/CDir.cc:fetch_keys
  fun RejoinGatherFinish(rank: int) {
    var rk: tMdsRank;
    var d: int;
    var r: int;
    var pDir: int;
    rk = ranks[rank];
    if (rk.st != RS_REJOIN) {
      return;
    }

    // 1. open_undef_inodes_dirfrags (#82399, MDCache.cc:6299-6338 -> CDir.cc:1572/1657)
    d = 0;
    while (d < 3) {
      if (d in rk.rejoinUndefInodes) {
        pDir = rk.inodes[d].parentDir;
        if (rk.dirs[pDir].isComplete) {
          if (!cfg.fixRejoinFetchComplete) {
            announce eSpecDirfragVersion, "rejoin_fetch_complete_assert: CDir::fetch assert !is_complete() in open_undef_inodes_dirfrags";
            return;
          }
        }
        rk.rejoinUndefInodes -= (d);
      }
      d = d + 1;
    }

    // 2. process_imported_caps (NEW BUG 6b, MDCache.cc:5754-5767)
    if (sizeof(rk.rejoinClientMap) > 0) {
      if (rk.rejoinSessionMapNonEmpty) {
        if (!cfg.fixExportCapsRace) {
          announce eSpecClientCaps, "export_caps_inflight_race: process_imported_caps skipped rejoin_client_map when rejoin_session_map non-empty";
          return;
        }
      }
      rk.rejoinSessionMapNonEmpty = true;
      rk.rejoinClientMap = default(set[int]);
    }

    // 3. choose_lock_states_and_reconnect_caps + identify_files_to_recover runs BEFORE rejoin_send_acks!
    // (MDCache.cc:5574-5599) — may emit MLock(LOCK_AC_LOCK) before OP_ACK!
    rk.rejoinAckGather -= (rank);
    ranks[rank] = rk;

    r = 0;
    while (r < cfg.numRanks) {
      if (r != rank && ranks[r].st == RS_ACTIVE) {
        EnqueueMsg(AK_REJOIN_ACK, rank, r, 0, 0, 0, 0, 0, 0, false);
      }
      r = r + 1;
    }

    rk = ranks[rank];
    if (sizeof(rk.rejoinAckGather) == 0) {
      rk.st = RS_ACTIVE;
      ranks[rank] = rk;
      ReconcileReconnectedCaps(rank);
    }
  }

  // @ceph-anchor src/mds/MDCache.cc:try_reconnect_cap
  fun ReconcileReconnectedCaps(rank: int) {
    var d: int;
    var cl: tClientRec;
    var cid: int;
    // Reconcile any client caps still pointing at `rank` for inodes `rank` no longer owns
    // (mirrors up:reconnect -> export_remaining_imported_caps after crash/recovery).
    d = 0;
    while (d < 3) {
      cl = clients[0];
      cid = cl.capIds[d * 3 + rank];
      if (cid > 0 && ranks[rank].inodes[d].c0CapId != cid) {
        if (cfg.fixExportCapIdZero) {
          EnqueueMsg(AK_CLIENT_CAP_EXPORT, rank, -10, d, d, 0, 0, cid, 0, false);
        } else {
          EnqueueMsg(AK_CLIENT_CAP_EXPORT, rank, -10, d, d, 0, 0, 0, 0, false);
        }
      }
      d = d + 1;
    }
  }

  // @ceph-anchor src/mds/MDCache.cc:handle_cache_rejoin_ack
  fun HandleCacheRejoinAck(rank: int, from: int) {
    var rk: tMdsRank;
    var d: int;
    var becameActive: bool;
    rk = ranks[rank];
    if (rk.st == RS_FAILED) {
      return;
    }
    // Clear STATE_REJOINING on replicas owned by `from` (MDCache.cc:5417)
    d = 0;
    while (d < 3) {
      if (rk.inodes[d].present && rk.inodes[d].authRank == from) {
        rk.inodes[d].isRejoining = false;
      }
      d = d + 1;
    }
    rk.rejoinAckGather -= (from);
    becameActive = false;
    if (rk.st == RS_REJOIN && sizeof(rk.rejoinGather) == 0 && sizeof(rk.rejoinAckGather) == 0) {
      rk.st = RS_ACTIVE;
      becameActive = true;
    }
    ranks[rank] = rk;
    if (becameActive) {
      ReconcileReconnectedCaps(rank);
    }
  }

  // =========================================================================
  // open_ino & discover_dir_frag / discover_path (#84179, #84224, NEW BUG 6c)
  // =========================================================================

  // @ceph-anchor src/mds/MDCache.cc:open_ino
  // @ceph-anchor src/mds/MDCache.cc:do_open_ino
  // @ceph-anchor src/mds/MDCache.cc:do_open_ino_peer
  fun StartOpenIno(rank: int, ino: int, firstPeer: int, wantReplica: bool) {
    var rk: tMdsRank;
    var oi: tOpenInoRec;
    var emptySet: set[int];
    if (firstPeer < 0 || firstPeer >= cfg.numRanks || firstPeer == rank) {
      return;
    }
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE && rk.st != RS_REJOIN) {
      return;
    }
    oi = (
      active = true,
      wantReplica = wantReplica,
      discover = false,
      authHint = firstPeer,
      checked = emptySet,
      retries = 0
    );
    rk.openInos[ino] = oi;
    ranks[rank] = rk;
    EnqueueMsg(AK_OPEN_INO, rank, firstPeer, ino, ino, 0, 0, 0, 0, wantReplica);
  }

  // @ceph-anchor src/mds/MDCache.cc:handle_open_ino
  fun HandleOpenIno(rank: int, from: int, ino: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var hint: int;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE && rk.st != RS_REJOIN) {
      return;
    }
    inoObj = rk.inodes[ino];
    if (inoObj.present && inoObj.isAuth) {
      // Found auth inode: reply with ancestors
      EnqueueMsg(AK_OPEN_INO_REPLY, rank, from, ino, ino, 0, 0, rank, 0, true);
      return;
    }
    // Stale replica/subtree hint pointing to another peer
    hint = inoObj.authRank;
    if (hint == rank || hint == from || hint < 0) {
      // Pick the third rank if available to exercise mutual hint cycle
      hint = (rank + 1) % cfg.numRanks;
      if (hint == from) {
        hint = (hint + 1) % cfg.numRanks;
      }
    }
    EnqueueMsg(AK_OPEN_INO_REPLY, rank, from, ino, ino, 0, 0, hint, 0, false);
  }

  // @ceph-anchor src/mds/MDCache.cc:handle_open_ino_reply
  fun HandleOpenInoReply(rank: int, from: int, ino: int, hint: int, foundAncestors: bool) {
    var rk: tMdsRank;
    var oi: tOpenInoRec;
    var nextPeer: int;
    rk = ranks[rank];
    oi = rk.openInos[ino];
    if (!oi.active || (rk.st != RS_ACTIVE && rk.st != RS_REJOIN)) {
      return;
    }
    oi.checked += (from);
    oi.retries = oi.retries + 1;

    if (foundAncestors && !oi.wantReplica) {
      oi.active = false;
      rk.openInos[ino] = oi;
      ranks[rank] = rk;
      return;
    }

    if (foundAncestors && oi.wantReplica) {
      // #84179 path B: traversal fails with -ENOENT -> do_open_ino clears checked and loops infinitely!
      if (!cfg.fixOpenInoLoop) {
        if (oi.retries >= 5) {
          announce eSpecMdsAssertCrash, "open_ino_infinite_retry: MDCache::do_open_ino unbounded peer hint/discover retry livelock";
          oi.active = false;
          rk.openInos[ino] = oi;
          ranks[rank] = rk;
          return;
        }
        oi.checked = default(set[int]);
        rk.openInos[ino] = oi;
        ranks[rank] = rk;
        EnqueueMsg(AK_OPEN_INO, rank, from, ino, ino, 0, 0, 0, 0, true);
        return;
      } else {
        // Fixed: cap discover retries and finish cleanly
        oi.active = false;
        rk.openInos[ino] = oi;
        ranks[rank] = rk;
        return;
      }
    }

    // Hint reply path (MDCache.cc:9804-9808): info.checked.erase(m->hint) with no bound!
    if (hint >= 0 && hint < cfg.numRanks && hint != rank) {
      if (!cfg.fixOpenInoLoop) {
        if (oi.retries >= 5) {
          announce eSpecMdsAssertCrash, "open_ino_infinite_retry: MDCache::do_open_ino unbounded peer hint/discover retry livelock";
          oi.active = false;
          rk.openInos[ino] = oi;
          ranks[rank] = rk;
          return;
        }
        oi.checked -= (hint);
        oi.authHint = hint;
        nextPeer = hint;
        rk.openInos[ino] = oi;
        ranks[rank] = rk;
        EnqueueMsg(AK_OPEN_INO, rank, nextPeer, ino, ino, 0, 0, 0, 0, oi.wantReplica);
        return;
      } else {
        // Fixed: never erase already-checked peer from checked set (breaks hint cycles!)
        if (!(hint in oi.checked)) {
          oi.authHint = hint;
          rk.openInos[ino] = oi;
          ranks[rank] = rk;
          EnqueueMsg(AK_OPEN_INO, rank, hint, ino, ino, 0, 0, 0, 0, oi.wantReplica);
          return;
        }
      }
    }

    // All peers checked -> fall back to fetch_backtrace and finish
    oi.active = false;
    rk.openInos[ino] = oi;
    ranks[rank] = rk;
  }

  // @ceph-anchor src/mds/MDCache.cc:discover_dir_frag
  // @ceph-anchor src/mds/MDCache.cc:discover_path
  // @ceph-anchor src/mds/MDCache.cc:handle_discover
  fun CallDiscoverDirFrag(rank: int, dirId: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    var target: int;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE && rk.st != RS_REJOIN) {
      return;
    }
    inoObj = rk.inodes[dirId];
    if (!inoObj.present) {
      return;
    }
    target = inoObj.authRank;
    if (cfg.fixDiscoverSelf) {
      // Fix for #84224: wait on WAIT_SINGLEAUTH if ambiguous, or return if target == rank
      if (inoObj.ambiguousAuth || target == rank || target < 0) {
        return;
      }
    }
    if (target >= 0 && target < cfg.numRanks) {
      EnqueueMsg(AK_DISCOVER_REQ, rank, target, dirId, dirId, 0, 0, 0, 0, false);
    }
  }

  fun CallDiscoverPathInode(rank: int, dirId: int) {
    var rk: tMdsRank;
    var inoObj: tInodeCache;
    rk = ranks[rank];
    if (rk.st != RS_ACTIVE) {
      return;
    }
    inoObj = rk.inodes[dirId];
    if (!inoObj.present) {
      return;
    }
    if (inoObj.authRank == rank && !inoObj.ambiguousAuth) {
      // NEW BUG 6c (MDCache.cc:10838-10843):
      // discover_path(CInode *base, ..., onfinish) when from == whoami drops onfinish without queueing!
      if (!cfg.fixDiscoverSelf) {
        rk.pendingDiscoverWaiters = rk.pendingDiscoverWaiters + 1;
        ranks[rank] = rk;
      }
    }
  }

  fun HandleDiscover(rank: int, from: int, dirId: int) {
    // #84224 (MDCache.cc:10941): ceph_assert(from != whoami);
    if (from == rank) {
      announce eSpecMdsAssertCrash, "discover_self_assert: MDCache::handle_discover assert from != whoami via discover_dir_frag";
      return;
    }
  }

  // =========================================================================
  // Safety Invariant Audits
  // =========================================================================

  fun CheckNoSplitBrainDir(dirId: int) {
    var r: int;
    var soleOwners: int;
    var d: tDirCache;
    soleOwners = 0;
    r = 0;
    while (r < cfg.numRanks) {
      if (ranks[r].st == RS_ACTIVE) {
        d = ranks[r].dirs[dirId];
        if (d.present && d.authFirst == r && d.authSecond == -1) {
          soleOwners = soleOwners + 1;
        }
      }
      r = r + 1;
    }
    if (soleOwners > 1) {
      announce eSpecSplitBrainAuth, format("split_brain_auth: dir {0} has {1} simultaneous sole auth ranks", dirId, soleOwners);
    }
  }

  fun CheckQuiescenceInvariants() {
    var r: int;
    var d: int;
    var c: int;
    var rk: tMdsRank;
    var dirObj: tDirCache;
    var inoObj: tInodeCache;
    var s: tSessionRec;
    var cl: tClientRec;
    var capId: int;
    var mdsHasCap: bool;

    // 1. No split-brain authority on any dirfrag
    d = 0;
    while (d < 3) {
      CheckNoSplitBrainDir(d);
      d = d + 1;
    }

    // 2. Per-rank refcount, session importing_count, dirfrag version, and waiter liveness checks
    r = 0;
    while (r < cfg.numRanks) {
      rk = ranks[r];
      if (rk.st == RS_ACTIVE) {
        if (rk.pendingDiscoverWaiters > 0) {
          announce eSpecMdsAssertCrash, "discover_self_assert: discover_path(CInode*) dropped onfinish waiter";
        }
        d = 0;
        while (d < 3) {
          dirObj = rk.dirs[d];
          inoObj = rk.inodes[d];
          if (dirObj.present && dirObj.authFirst == r && dirObj.authSecond == -1 && !dirObj.isFragmenting) {
            if (dirObj.projectedVersion != dirObj.version) {
              announce eSpecDirfragVersion, "frag_rollback_proj_ver: quiescent auth dir has projected_version != version";
            }
          }
          if (rk.imports[d].st == IM_NONE && inoObj.pinImportingCaps > 0) {
            announce eSpecRefCounts, "import_logstart_abort_crash: leaked PIN_IMPORTINGCAPS on quiescent inode";
          }
          if (rk.exports[d].st == EX_NONE && !rk.peerRenames[d].active && inoObj.pinExportingCaps > 0) {
            announce eSpecRefCounts, "leaked_pin_exportingcaps: leaked PIN_EXPORTINGCAPS on quiescent inode";
          }
          if (rk.exports[d].st == EX_NONE && !rk.peerRenames[d].active && inoObj.pinTempExporting > 0) {
            announce eSpecRefCounts, "leaked_pin_tempexporting: leaked PIN_TEMPEXPORTING on quiescent inode";
          }
          d = d + 1;
        }

        // Session importing_count must be 0 when no imports are active on rank r
        if (rk.imports[0].st == IM_NONE && rk.imports[1].st == IM_NONE && rk.imports[2].st == IM_NONE) {
          c = 0;
          while (c < cfg.numClients) {
            s = rk.sessions[c];
            if (s.importingCount > 0) {
              announce eSpecRefCounts, "import_logstart_abort_crash: leaked session importing_count > 0 at quiescence";
            }
            c = c + 1;
          }
        }
      }
      r = r + 1;
    }

    // 3. Client cap validity check when cluster is all active
    if (!IsClusterDegraded()) {
      c = 0;
      while (c < cfg.numClients) {
        cl = clients[c];
        d = 0;
        while (d < 3) {
          r = 0;
          while (r < cfg.numRanks) {
            capId = cl.capIds[d * 3 + r];
            if (capId > 0) {
              mdsHasCap = (c == 0 && ranks[r].inodes[d].c0CapId == capId) ||
                          (c == 1 && ranks[r].inodes[d].c1CapId == capId);
              if (!mdsHasCap && ranks[r].exports[d].st == EX_NONE && ranks[r].imports[d].st == IM_NONE) {
                announce eSpecClientCaps, "export_cap_id_zero: quiescent client holds cap unknown to MDS";
              }
            }
            r = r + 1;
          }
          d = d + 1;
        }
        c = c + 1;
      }
    }
  }

  // =========================================================================
  // Bus Delivery Dispatcher
  // =========================================================================

  fun DeliverOneBusMsg(reqIdx: int): bool {
    var idx: int;
    var m: tAsyncMsg;
    var nb: seq[tAsyncMsg];
    var i: int;
    idx = PickDeliverableIdx(reqIdx);
    if (idx < 0) {
      return false;
    }
    m = bus[idx];
    // Remove idx from bus
    i = 0;
    while (i < sizeof(bus)) {
      if (i != idx) {
        nb += (sizeof(nb), bus[i]);
      }
      i = i + 1;
    }
    bus = nb;

    if (m.kind == AK_EXPORT_DISCOVER) {
      HandleExportDiscover(m.toRank, m.fromRank, m.dirId, m.tid);
    } else if (m.kind == AK_EXPORT_DISCOVER_ACK) {
      HandleExportDiscoverAck(m.toRank, m.fromRank, m.dirId, m.tid, m.flag);
    } else if (m.kind == AK_EXPORT_PREP) {
      HandleExportPrep(m.toRank, m.fromRank, m.dirId, m.tid, m.arg1);
    } else if (m.kind == AK_EXPORT_PREP_ACK) {
      HandleExportPrepAck(m.toRank, m.fromRank, m.dirId, m.tid, m.flag);
    } else if (m.kind == AK_EXPORT_NOTIFY) {
      HandleExportNotify(m.toRank, m.fromRank, m.dirId, m.tid, m.arg1, m.arg2, m.flag);
    } else if (m.kind == AK_EXPORT_NOTIFY_ACK) {
      HandleExportNotifyAck(m.toRank, m.fromRank, m.dirId, m.tid, m.arg1, m.arg2, m.flag);
    } else if (m.kind == AK_EXPORT_DIR) {
      HandleExportDir(m.toRank, m.fromRank, m.dirId, m.tid, m.arg1, m.arg2, m.flag);
    } else if (m.kind == AK_EXPORT_DIR_ACK) {
      HandleExportAck(m.toRank, m.fromRank, m.dirId, m.tid, m.arg1, m.flag);
    } else if (m.kind == AK_EXPORT_FINISH) {
      HandleExportFinish(m.toRank, m.fromRank, m.dirId, m.tid, m.flag);
    } else if (m.kind == AK_EXPORT_CANCEL) {
      HandleExportCancel(m.toRank, m.fromRank, m.dirId, m.tid);
    } else if (m.kind == AK_IMPORT_LOGGED_START) {
      HandleImportLoggedStart(m.toRank, m.dirId, m.tid, m.arg1, m.arg2, m.flag);
    } else if (m.kind == AK_EXPORT_FINISH_LOGGED) {
      HandleExportFinishLogged(m.toRank, m.dirId, m.tid, m.arg1, m.flag);
    } else if (m.kind == AK_EXPORT_CAPS) {
      HandleExportCaps(m.toRank, m.fromRank, m.ino, m.arg1);
    } else if (m.kind == AK_EXPORT_CAPS_ACK) {
      HandleExportCapsAck(m.toRank, m.fromRank, m.ino, m.arg1, m.arg2);
    } else if (m.kind == AK_FILE_LOCK || m.kind == AK_SIMPLE_LOCK) {
      HandleFileLockMsg(m.toRank, m.fromRank, m.ino, m.arg1);
    } else if (m.kind == AK_FRAG_NOTIFY) {
      HandleFragmentNotify(m.toRank, m.fromRank, m.dirId);
    } else if (m.kind == AK_CLIENT_CAP_EXPORT) {
      HandleClientCapExport(m.fromRank, m.client, m.ino, m.arg1, m.arg2, m.flag);
    } else if (m.kind == AK_REJOIN_WEAK) {
      HandleCacheRejoinWeak(m.toRank, m.fromRank, m.ino, m.flag, (m.arg1 != 0));
    } else if (m.kind == AK_REJOIN_STRONG) {
      HandleCacheRejoinStrong(m.toRank, m.fromRank, m.arg1);
    } else if (m.kind == AK_REJOIN_ACK) {
      HandleCacheRejoinAck(m.toRank, m.fromRank);
    } else if (m.kind == AK_OPEN_INO) {
      HandleOpenIno(m.toRank, m.fromRank, m.ino);
    } else if (m.kind == AK_OPEN_INO_REPLY) {
      HandleOpenInoReply(m.toRank, m.fromRank, m.ino, m.arg1, m.flag);
    } else if (m.kind == AK_DISCOVER_REQ) {
      HandleDiscover(m.toRank, m.fromRank, m.dirId);
    } else if (m.kind == AK_RENAME_ROLLBACK_DONE) {
      HandleRenameRollbackDone(m.toRank, m.ino, m.flag);
    } else if (m.kind == AK_SNAP_SYNC) {
      HandleSnapSync(m.toRank, m.arg1);
    } else if (m.kind == AK_EVAL_WAITER) {
      HandleEvalWaiter(m.toRank, m.ino, m.arg1);
    }
    return true;
  }

  fun DrainBusBounded(maxSteps: int) {
    var steps: int;
    var didWork: bool;
    steps = 0;
    while (steps < maxSteps && sizeof(bus) > 0) {
      didWork = DeliverOneBusMsg(-1);
      if (!didWork) {
        return;
      }
      steps = steps + 1;
    }
  }

  // =========================================================================
  // Operation Dispatcher (called by scripted scenarios & chaos drivers)
  // =========================================================================

  fun ExecuteOp(req: tMdsReq) {
    var rk: tMdsRank;
    var sseq1: int;
    var sseq2: int;
    var newSeq1: int;
    if (req.op == OP_EXPORT_START) {
      // Optional arg1 == 1 sets non-SYNC snaplock before export (for #83865)
      if (req.arg1 == 1 && req.rank >= 0 && req.rank < cfg.numRanks) {
        rk = ranks[req.rank];
        rk.inodes[req.dirId].snapLock = LS_LOCK;
        ranks[req.rank] = rk;
      }
      StartSubtreeExport(req.rank, req.peer, req.dirId);
    } else if (req.op == OP_EXPORT_CANCEL_LOCAL) {
      // arg1 == 1 forces sending a stale cancel with old tid (NEW BUG 3)
      if (req.arg1 == 1) {
        EnqueueMsg(AK_EXPORT_CANCEL, req.rank, req.peer, req.dirId, req.dirId, 0, req.arg2, 0, 0, false);
      } else if (req.arg1 == 2) {
        // Stale MExportDirNotifyAck with old tid (NEW BUG 3b)
        EnqueueMsg(AK_EXPORT_NOTIFY_ACK, req.rank, req.peer, req.dirId, req.dirId, 0, req.arg2, req.peer, 1, false);
      } else {
        ExportTryCancel(req.rank, req.dirId, true);
      }
    } else if (req.op == OP_EXPORT_CAPS_SEND) {
      // Ensure non-auth rank holds a client cap to trigger MExportCaps (NEW BUG 6a)
      if (req.arg1 == 1) {
        rk = ranks[req.rank];
        rk.inodes[req.ino].present = true;
        rk.inodes[req.ino].isAuth = false;
        rk.inodes[req.ino].authRank = req.peer;
        nextCapId = nextCapId + 1;
        rk.inodes[req.ino].c0CapId = nextCapId;
        ranks[req.rank] = rk;
      } else if (req.arg1 == 2) {
        // NEW BUG 6b: set rejoinSessionMapNonEmpty and add a second client in rejoinClientMap
        rk = ranks[req.rank];
        rk.rejoinSessionMapNonEmpty = true;
        rk.rejoinClientMap += (1);
        ranks[req.rank] = rk;
        return;
      }
      SendExportCaps(req.rank, req.ino);
    } else if (req.op == OP_EXPORT_REMAINING_CAPS) {
      ExportRemainingImportedCaps(req.rank, req.ino);
    } else if (req.op == OP_FRAG_SPLIT_START) {
      StartFragmentSplit(req.rank, req.dirId, (req.arg1 != 0), (req.arg2 != 0));
    } else if (req.op == OP_FRAG_SPLIT_COMMIT) {
      CommitFragmentSplit(req.rank, req.dirId, req.peer);
    } else if (req.op == OP_FRAG_NOTIFY_REPLICA) {
      if (req.arg1 == 1) {
        rk = ranks[req.peer];
        rk.dirs[req.dirId].present = true;
        rk.dirs[req.dirId].pinRequest = rk.dirs[req.dirId].pinRequest + 1;
        ranks[req.peer] = rk;
      } else if (req.arg1 == 2) {
        rk = ranks[req.peer];
        rk.dirs[req.dirId].present = false;
        ranks[req.peer] = rk;
      }
      EnqueueMsg(AK_FRAG_NOTIFY, req.rank, req.peer, req.dirId, req.dirId, 0, 0, 0, 0, false);
    } else if (req.op == OP_FRAG_CRASH_ROLLBACK) {
      RollbackUncommittedFragments(req.rank);
    } else if (req.op == OP_SUBTREEMAP_REPLAY_CHECK) {
      // Log unmatched EImportFinish(true) or second ESubtreeMap to test replay consistency (#82971/#82939)
      if (req.arg1 == 1) {
        AppendJournal(req.rank, JK_IMPORT_FINISH_OK, req.dirId, 10, req.peer, true);
      } else {
        AppendJournal(req.rank, JK_SUBTREEMAP, -1, 10, req.rank, true);
      }
    } else if (req.op == OP_LOCK_SEND_MSG) {
      // arg1: lock action (0=SYNC, 1=LOCK, 2=MIX); arg2 == 1 models identify_files_to_recover() (#84409)
      SendFileLockTransition(req.rank, req.peer, req.ino, req.arg1, (req.arg2 == 1));
    } else if (req.op == OP_LOCK_CACHE_OP) {
      RunLockCacheOp(req.rank, req.dirId, req.ino, req.arg1, (req.arg2 == 1), (req.arg2 == 2));
    } else if (req.op == OP_SESSION_RECONNECT) {
      if (req.arg2 == 1) {
        // Ensure rank has an imported session with old nonce 1 before reconnect with arg1
        sseq1 = PrepareForceOpenSession(req.rank, req.client);
        newSeq1 = FinishForceOpenSession(req.rank, req.client, sseq1, true);
      }
      HandleClientSessionReconnect(req.rank, req.client, req.arg1);
    } else if (req.op == OP_FORCE_OPEN_SESSION_RACE) {
      // Direct exercise of NEW BUG 2 (concurrent prepare_force_open_sessions):
      // arg1 == 1: Path 2a (Import B finishes with sseq=0 while Import A still SS_OPENING)
      // arg1 == 2: Path 2b (Import A finishes then aborts & closes while Import B still importing)
      sseq1 = PrepareForceOpenSession(req.rank, req.client);
      sseq2 = PrepareForceOpenSession(req.rank, req.client);
      if (req.arg1 == 1) {
        newSeq1 = FinishForceOpenSession(req.rank, req.client, sseq2, true);
        newSeq1 = FinishForceOpenSession(req.rank, req.client, sseq1, true);
      } else {
        newSeq1 = FinishForceOpenSession(req.rank, req.client, sseq1, true);
        CloseForcedOpenedSession(req.rank, req.client, newSeq1);
        newSeq1 = FinishForceOpenSession(req.rank, req.client, sseq2, true);
      }
    } else if (req.op == OP_PEER_RENAME_START) {
      StartPeerRename(req.rank, req.peer, req.ino, (req.arg1 != 0), (req.arg2 != 0));
    } else if (req.op == OP_PEER_RENAME_ABORT) {
      AbortPeerRename(req.rank, req.ino);
    } else if (req.op == OP_SNAP_CREATE) {
      CreateSnapAndBumpInode(req.rank, req.peer, req.ino);
    } else if (req.op == OP_UNLINK_STRAY) {
      HandleClientUnlinkStray(req.rank, req.ino);
    } else if (req.op == OP_RANK_FAIL) {
      FailRank(req.rank);
    } else if (req.op == OP_RANK_RECOVER_REPLAY) {
      RecoverRankReplay(req.rank);
    } else if (req.op == OP_RANK_RECOVER_RESOLVE) {
      RecoverRankResolve(req.rank, (req.arg1 != 0));
    } else if (req.op == OP_RANK_RECOVER_REJOIN) {
      if (req.arg1 == 1 && req.peer >= 0) {
        // Queue a cap_exports entry targeting survivor `peer` (for NEW BUG 4)
        rk = ranks[req.rank];
        rk.capExportsTarget[req.ino] = req.peer;
        ranks[req.rank] = rk;
      }
      RecoverRankRejoin(req.rank);
    } else if (req.op == OP_REJOIN_SEND_WEAK) {
      // Only a rejoining rank emits normal OP_WEAK (MDCache.cc:4181);
      // req.arg1 != 0 explicitly tests delayed/duplicate OP_WEAK (#82990) without cap_exports.
      if (ranks[req.rank].st != RS_FAILED && req.rank != req.peer) {
        if (req.arg1 != 0 && req.arg2 == 0) {
          EnqueueMsg(AK_REJOIN_WEAK, req.rank, req.peer, 0, req.ino, 0, 0, req.arg1, 0, false);
        } else if (ranks[req.rank].st == RS_REJOIN && !RankIsMigrating(req.peer)) {
          EnqueueMsg(AK_REJOIN_WEAK, req.rank, req.peer, 0, req.ino, 0, 0, req.arg1, 0, (req.arg2 != 0));
        }
      }
    } else if (req.op == OP_REJOIN_SEND_STRONG) {
      if (ranks[req.rank].st == RS_ACTIVE && ranks[req.peer].st == RS_REJOIN && req.rank != req.peer) {
        EnqueueMsg(AK_REJOIN_STRONG, req.rank, req.peer, 0, req.ino, 0, 0, req.arg1, 0, false);
      }
    } else if (req.op == OP_REJOIN_GATHER_FINISH) {
      RejoinGatherFinish(req.rank);
    } else if (req.op == OP_REJOIN_INVENT_UNDEF) {
      rk = ranks[req.rank];
      rk.dirs[req.dirId].isComplete = true;
      rk.rejoinUndefInodes += (req.ino);
      ranks[req.rank] = rk;
    } else if (req.op == OP_REJOIN_TRIM_INODE) {
      // Survivor trims/purges (arg1 == 0) or exports (arg1 == 1) inode before OP_WEAK arrives (NEW BUG 4)
      rk = ranks[req.rank];
      if (req.arg1 == 0) {
        rk.inodes[req.ino].present = false;
        rk.inodes[req.ino].isAuth = false;
      } else {
        rk.inodes[req.ino].present = true;
        rk.inodes[req.ino].isAuth = false;
        rk.inodes[req.ino].authRank = req.peer;
      }
      ranks[req.rank] = rk;
    } else if (req.op == OP_OPEN_INO_START) {
      // Optional arg2 == 1 sets mutual stale hints between peers to test #84179
      if (req.arg2 == 1 && cfg.numRanks >= 3) {
        rk = ranks[1];
        rk.inodes[req.ino].present = false;
        rk.inodes[req.ino].isAuth = false;
        rk.inodes[req.ino].authRank = 2;
        ranks[1] = rk;
        rk = ranks[2];
        rk.inodes[req.ino].present = false;
        rk.inodes[req.ino].isAuth = false;
        rk.inodes[req.ino].authRank = 1;
        ranks[2] = rk;
      }
      StartOpenIno(req.rank, req.ino, req.peer, (req.arg1 != 0));
    } else if (req.op == OP_DISCOVER_DIRFRAG) {
      if (req.arg1 == 1) {
        // Put inode in ambiguous auth (me, peer) so authRank == me during import
        rk = ranks[req.rank];
        rk.inodes[req.dirId].present = true;
        rk.inodes[req.dirId].ambiguousAuth = true;
        rk.inodes[req.dirId].authRank = req.rank;
        ranks[req.rank] = rk;
      }
      CallDiscoverDirFrag(req.rank, req.dirId);
    } else if (req.op == OP_DISCOVER_PATH_INODE) {
      CallDiscoverPathInode(req.rank, req.dirId);
    } else if (req.op == OP_DRAIN_ALL) {
      DrainBusBounded(64);
    } else if (req.op == OP_STEP_BUS) {
      DeliverOneBusMsg(req.arg1);
    }
  }

  // =========================================================================
  // Machine State & Event Handlers
  // =========================================================================

  start state Active {
    entry (c: tMdsCfg) {
      InitCluster(c);
    }

    on eMdsStartPhase do (p: (reply: machine, reqs: seq[tMdsReq], drainBeforeCheck: bool, checkQuiescent: bool)) {
      var i: int;
      var w: MdsOpWorker;
      phaseReply = p.reply;
      phasePending = sizeof(p.reqs);
      phaseDrain = p.drainBeforeCheck;
      phaseCheckQuiescent = p.checkQuiescent;
      if (phasePending == 0) {
        if (phaseDrain) {
          DrainBusBounded(64);
        }
        if (phaseCheckQuiescent) {
          CheckQuiescenceInvariants();
        }
        send phaseReply, eMdsPhaseDone;
        return;
      }
      // Spawn concurrent MdsOpWorker machines so PChecker explores all interleavings!
      i = 0;
      while (i < sizeof(p.reqs)) {
        w = new MdsOpWorker((cluster = this, reply = this, req = p.reqs[i]));
        i = i + 1;
      }
    }

    on eMdsRunOp do (p: (reply: machine, req: tMdsReq)) {
      ExecuteOp(p.req);
      send p.reply, eMdsOpDone;
    }

    on eMdsOpDone do {
      phasePending = phasePending - 1;
      if (phasePending <= 0) {
        if (phaseDrain) {
          DrainBusBounded(64);
        }
        if (phaseCheckQuiescent) {
          CheckQuiescenceInvariants();
        }
        send phaseReply, eMdsPhaseDone;
      }
    }

    on eMdsBusStep do (p: (reply: machine, idx: int)) {
      var didWork: bool;
      didWork = DeliverOneBusMsg(p.idx);
      send p.reply, eMdsBusStepDone, didWork;
    }

    on eMdsDrainBus do (reply: machine) {
      DrainBusBounded(64);
      send reply, eMdsDrainDone;
    }

    on eMdsCheckQuiescence do (reply: machine) {
      CheckQuiescenceInvariants();
      send reply, eMdsQuiescenceDone;
    }

    on eMdsQueryState do (reply: machine) {
      var st: seq[tRankState];
      var i: int;
      i = 0;
      while (i < cfg.numRanks) {
        st += (sizeof(st), ranks[i].st);
        i = i + 1;
      }
      send reply, eMdsStateSnap, (busLen = sizeof(bus), rankStates = st);
    }
  }
}
