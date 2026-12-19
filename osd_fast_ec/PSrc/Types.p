// Types, configuration toggles, and events for Classic OSD Fast EC & PrimaryLogPG
// Write / Partial-Write Rollback (pwlc) / Peering / Recovery / mClock Pipeline model.
//
// Audited & synchronized against upstream ceph/ceph main @ 270313dc217a6254bfa06d68d50513edf42cf472
//
// @ceph-anchor src/osd/PrimaryLogPG.h:get_shard_missing
// @ceph-anchor src/osd/PrimaryLogPG.h:maybe_get_shard_missing
// @ceph-anchor src/osd/PrimaryLogPG.cc:should_send_op
// @ceph-anchor src/osd/PrimaryLogPG.cc:block_write_on_degraded_snap
// @ceph-anchor src/osd/PrimaryLogPG.cc:do_op_impl
// @ceph-anchor src/osd/PrimaryLogPG.cc:record_write_error
// @ceph-anchor src/osd/PrimaryLogPG.cc:execute_ctx
// @ceph-anchor src/osd/PrimaryLogPG.cc:do_backfill_remove
// @ceph-anchor src/osd/PrimaryLogPG.cc:do_read
// @ceph-anchor src/osd/PrimaryLogPG.cc:_rollback_to
// @ceph-anchor src/osd/PrimaryLogPG.cc:prepare_transaction
// @ceph-anchor src/osd/PrimaryLogPG.cc:repop_all_committed
// @ceph-anchor src/osd/PrimaryLogPG.cc:eval_repop
// @ceph-anchor src/osd/PrimaryLogPG.cc:issue_repop
// @ceph-anchor src/osd/PrimaryLogPG.cc:submit_log_entries
// @ceph-anchor src/osd/PrimaryLogPG.cc:finish_degraded_object
// @ceph-anchor src/osd/PrimaryLogPG.cc:on_failed_pull
// @ceph-anchor src/osd/PrimaryLogPG.cc:do_update_log_missing
// @ceph-anchor src/osd/PrimaryLogPG.cc:do_update_log_missing_reply
// @ceph-anchor src/osd/PrimaryLogPG.cc:recover_backfill
// @ceph-anchor src/osd/PG.cc:check_in_progress_op
// @ceph-anchor src/osd/ECCommon.cc:get_all_avail_shards
// @ceph-anchor src/osd/ECCommon.cc:start_rmw
// @ceph-anchor src/osd/ECCommon.cc:cache_ready
// @ceph-anchor src/osd/ECCommon.cc:try_finish_rmw
// @ceph-anchor src/osd/ECCommon.cc:call_write_ordered
// @ceph-anchor src/osd/ECCommon.cc:handle_recovery_read_complete
// @ceph-anchor src/osd/ECCommon.cc:continue_recovery_op
// @ceph-anchor src/osd/ECBackend.cc:handle_sub_write
// @ceph-anchor src/osd/ECBackend.cc:handle_sub_read
// @ceph-anchor src/osd/ECBackend.cc:handle_sub_write_reply
// @ceph-anchor src/osd/ECBackend.cc:submit_transaction
// @ceph-anchor src/osd/ECExtentCache.h:add_on_write
// @ceph-anchor src/osd/ECExtentCache.cc:cache_maybe_ready
// @ceph-anchor src/osd/PeeringState.cc:apply_pwlc
// @ceph-anchor src/osd/PeeringState.cc:update_peer_info
// @ceph-anchor src/osd/PeeringState.cc:calc_ec_acting
// @ceph-anchor src/osd/PeeringState.cc:choose_acting
// @ceph-anchor src/osd/PeeringState.cc:activate
// @ceph-anchor src/osd/PeeringState.cc:consider_adjusting_pwlc
// @ceph-anchor src/osd/PeeringState.cc:consider_rollback_pwlc
// @ceph-anchor src/osd/PeeringState.cc:proc_master_log
// @ceph-anchor src/osd/PeeringState.cc:append_log_entries_update_missing
// @ceph-anchor src/osd/PeeringState.cc:append_log
// @ceph-anchor src/osd/PeeringState.cc:complete_write
// @ceph-anchor src/osd/PeeringState.cc:ReplicaActive::react(MTrim)
// @ceph-anchor src/osd/PeeringState.cc:Stray::react(MInfoRec)
// @ceph-anchor src/osd/PeeringState.cc:GetLog::react(GotLog)
// @ceph-anchor src/osd/PeeringState.cc:GetMissing::GetMissing
// @ceph-anchor src/osd/PGLog.cc:IndexedLog::trim
// @ceph-anchor src/osd/PGLog.cc:rewind_divergent_log
// @ceph-anchor src/osd/PGBackend.cc:partial_write
// @ceph-anchor src/osd/scheduler/OpSchedulerItem.h:PGOpItem::get_scheduler_class
// @ceph-anchor src/osd/scheduler/OpSchedulerItem.h:PGRecoveryMsg::is_recovery_msg

// ============================================================================
// Configuration toggles: false = upstream ceph/ceph main @ 270313dc217,
//                        true  = proposed fix
// ============================================================================
type tCfg = (
  // #84325: PrimaryLogPG.cc:12315-12327 eval_repop drains waiting_for_ondisk
  // outside repop_queue.front() == repop in-order commit loop.
  fixEvalRepopOrder: bool,

  // #84324: PrimaryLogPG.cc:12485-12520 submit_log_entries omits projected_log.add()
  // so EC log-only writes deferred in ECExtentCache::add_on_write are invisible to
  // check_in_progress_op() dup detection.
  fixLogOnlyProjectedLog: bool,

  // #83363: PeeringState.cc:3714-3722 consider_adjusting_pwlc clobbers pwlc.first
  // to last_complete on partial-write rollback, leaving shard disk last_update < pwlc.first
  // -> Stray::react(MInfoRec) PeeringState.cc:8689 ceph_assert(ps->info.last_update >= pwlc.first).
  fixPwlcRollbackRange: bool,

  // #83357: PrimaryLogPG.cc:2216-2232 accepts BALANCE_READS/LOCALIZE_READS on non-primary
  // EC shard -> ECCommon.cc:191 get_shard_missing -> PrimaryLogPG.h:425 ceph_assert(m).
  fixEcReplicaBalanceRead: bool,

  // #82691: PGLog.cc:352-399 rewind_divergent_log leaves last_complete == last_update
  // after adding unrollbackable divergent objects to missing, and PeeringState.cc:9414-9423
  // GetMissing clears non-empty peer_missing when pi.last_update == pi.last_complete.
  fixGetMissingDrop: bool,

  // #81183 & #59995: PeeringState.cc:1874-1881 calc_ec_acting checks auth_log_shard.log_tail
  // instead of effective pg_log.tail, then PeeringState.cc:3437,3460 activate() resets
  // acting shard's last_backfill = MIN without adding it to backfill_targets ->
  // PrimaryLogPG.cc:622 should_send_op ceph_assert(is_backfill_target(peer)).
  fixFastEcActingBackfill: bool,

  // #83645: scheduler/OpSchedulerItem.h:635 classifies MOSDPGBackfillRemove as
  // PGRecoveryMsg (background_recovery) while MOSDECSubOpWrite/MOSDRepOp runs in
  // SchedulerClass::immediate -> replica deletes newer committed object in do_backfill_remove.
  fixMclockBackfillRemoveOrder: bool,

  // #80806: PrimaryLogPG.cc:2420,2451 checks objects_blocked_on_degraded_snap only inside
  // if (write_ordered), allowing plain reads on head to bypass a deferred snap rollback.
  fixDegradedSnapReadOrder: bool,

  // NEW BUG #1: PeeringState.cc:8526-8533 ReplicaActive::react(MTrim) clamps local
  // `trim_to` to can_rollback_to, then passes unclamped `trim.trim_to` to pg_log.trim()
  // -> PGLog.cc:64 ceph_assert(s <= can_rollback_to).
  fixReplicaMtrimClamp: bool,

  // NEW BUG #2: ECBackend.cc:672-678 handle_sub_read uses UPPER_BOUND on start_key=""
  // during Fast EC OMAP recovery -> silently drops empty-string OMAP key "".
  fixEcOmapEmptyKeySeek: bool,

  // NEW BUG #3: PrimaryLogPG.cc:4681-4696 execute_ctx checks pending_async_reads BEFORE
  // result == -EAGAIN -> compound [READ, ROLLBACK(degraded_clone)] double-dispatches op
  // and hits PrimaryLogPG.cc:828 ceph_assert(objects_blocked_on_degraded_snap.count(head) == 0).
  fixCompoundReadEagain: bool,

  // NEW BUG #4: PrimaryLogPG.cc:12280 repop_all_committed calls PeeringState::complete_write
  // out of repop_queue order -> PeeringState.cc:5579 unconditionally sets pg_committed_to = v,
  // prematurely trimming EC rollback info for uncommitted v1 and later regressing pct backwards.
  fixOutOfOrderPct: bool,

  // NEW BUG #5: PrimaryLogPG.cc:13498 on_failed_pull calls finish_degraded_object(clone)
  // which erases objects_blocked_on_degraded_snap[head] while leaving the deferred rollback
  // parked in waiting_for_degraded_object[clone] -> later writes overtake rollback!
  fixFailedPullSnapBlock: bool,

  // Topology options
  shard2IsBackfillTarget: bool,
  mclockEnabled: bool
);

// ============================================================================
// Workload / operation types
// ============================================================================
enum tOpKind {
  OP_FULL_WRITE,              // Full-stripe EC write touching shards {0,1,2}
  OP_PARTIAL_WRITE_SKIP2,     // Fast EC partial write touching shards {0,1} (skips non-primary shard 2)
  OP_PARTIAL_RMW_READ,        // Fast EC partial write requiring async RMW read (parks in ECExtentCache::waiting_ops)
  OP_LOG_ONLY_ERROR,          // Client write failing with logged error -> submit_log_entries / MOSDPGUpdateLogMissing
  OP_DUP_RESEND,              // Client duplicate resend of an earlier reqId
  OP_CLIENT_READ_HEAD,        // Plain read on head (read_ordered, write_ordered == false)
  OP_REPLICA_BALANCE_READ,    // Client read with BALANCE_READS/LOCALIZE_READS sent to EC replica shard 1
  OP_SNAP_ROLLBACK,           // CEPH_OSD_OP_ROLLBACK(head -> snap1)
  OP_COMPOUND_READ_ROLLBACK,  // Compound EC op [CEPH_OSD_OP_READ(head), CEPH_OSD_OP_ROLLBACK(head -> snap1)]
  OP_MARK_CLONE_DEGRADED,     // Mark clone head@snap1 degraded (recovery needed)
  OP_CLONE_PULL_FAIL,         // Trigger PrimaryLogPG::on_failed_pull(head@snap1)
  OP_CLONE_RECOVER_DONE,      // Complete recovery of head@snap1 -> on_global_recover
  OP_MTRIM_REPLICA,           // Send MTrim(trim_to) to replica shard 2 while its crt lags behind primary trim_to
  OP_OMAP_WRITE_EMPTY_KEY,    // Write OMAP keys {"", "k1"} on primary-capable shard 0
  OP_OMAP_RECOVER_SHARD1,     // Run Fast EC OMAP recovery from shard 0 -> shard 1
  OP_BACKFILL_REMOVE_AND_WRITE, // Primary sends MOSDPGBackfillRemove(O) then client write(O, v2) under mClock
  OP_PEER_PWLC_ROLLBACK,      // Peering interval with divergent partial write rollback -> consider_adjusting_pwlc + MInfoRec
  OP_PEER_REWIND_GETMISSING,  // Peering interval where auth-log peer rewound unrollbackable divergent entry -> GetMissing
  OP_PEER_FASTEC_TAIL_GAP,    // Fast EC peering where get_log_shard has shorter tail than auth_log_shard -> activate()
  OP_FINISH_RMW_READ,         // Complete in-flight ECExtentCache RMW read
  OP_VERIFY_CONSISTENCY       // Quiesce & assert cross-shard durability/consistency
}

type tClientOp = (
  kind: tOpKind,
  clientId: int,
  oid: int,       // 0 = head 0, 1 = clone head0@snap1, 2 = head 1
  tid: int,       // per-client monotonic tid
  reqId: int,     // unique client reqId (or repeated reqId for OP_DUP_RESEND)
  val: int        // write payload value (or snap target value)
);

// Repop entry in PrimaryLogPG::repop_queue
type tRepop = (
  repTid: int,
  ver: int,
  oid: int,
  val: int,
  reqId: int,
  isLogOnly: bool,
  allCommitted: bool,
  pendingCommits: int,
  skipsShard2: bool
);

// Log entry in PGLog
type tLogEntry = (
  ver: int,
  oid: int,
  val: int,
  reqId: int,
  isLogOnly: bool,
  skipsShard2: bool,
  canRollback: bool
);

// PWLC range (fromVer, toVer) for a non-primary shard
type tPwlcRange = (
  valid: bool,
  fromVer: int,
  toVer: int
);

// Deferred op record (for waiting_for_degraded_object / in_progress_async_reads)
type tDeferredOp = (
  opId: int,
  kind: tOpKind,
  clientId: int,
  oid: int,
  tid: int,
  reqId: int,
  val: int,
  isCompound: bool,
  rollbackSnapVal: int,
  reply: machine
);

// Deferred callback record in ECExtentCache::Op::on_write
type tOnWriteCb = (
  attachRepTid: int, // waiting_ops.back() repTid that triggers this callback in write_done()
  repTid: int,
  ver: int,
  oid: int,
  reqId: int,
  clientId: int,
  tid: int,
  reply: machine
);

// ============================================================================
// Protocol Events (Primary <-> Shards <-> Driver)
// Note: P 3.1.0 forbids single-field named tuple payloads; use bare scalars.
// ============================================================================
event eDriverOp: (reply: machine, opId: int, op: tClientOp);
event eDriverOpDone: (opId: int, ok: bool, rval: int, ver: int, seenVal: int);

// Primary -> ShardReplica messages
event eEcSubWrite: (
  from: machine,
  repTid: int,
  ver: int,
  oid: int,
  val: int,
  pgCommittedTo: int,
  trimTo: int,
  isEmptyBackfillTxn: bool,
  skipsShard2: bool
);
event eEcSubWriteReply: (
  shardId: int,
  repTid: int,
  ver: int,
  lastComplete: int
);

event eUpdateLogMissing: (
  from: machine,
  repTid: int,
  ver: int,
  oid: int,
  reqId: int,
  pgCommittedTo: int,
  trimTo: int
);
event eUpdateLogMissingReply: (
  shardId: int,
  repTid: int,
  ver: int,
  lastComplete: int
);

event eReplicaMTrim: (
  from: machine,
  trimTo: int
);
event eReplicaMTrimAck: int;

event eReplicaBackfillRemove: (
  from: machine,
  oid: int,
  removeVer: int
);
event eReplicaBackfillRemoveAck: int;

event eReplicaBalanceRead: (
  from: machine,
  opId: int,
  oid: int
);
event eReplicaBalanceReadReply: (
  opId: int,
  ok: bool,
  val: int
);

event eEcSubReadOmap: (
  from: machine,
  opId: int,
  oid: int,
  startKeyEmpty: bool,
  isFirstChunk: bool
);
event eEcSubReadOmapReply: (
  opId: int,
  gotEmptyKey: bool,
  gotNormalKey: bool
);

event eShardApplyOmapPush: (
  from: machine,
  oid: int,
  hasEmptyKey: bool,
  hasNormalKey: bool
);
event eShardApplyOmapPushAck: int;

event eShardMInfoRec: (
  from: machine,
  primaryLu: int,
  hasPwlc: bool,
  pwlcFrom: int,
  pwlcTo: int
);
event eShardMInfoRecAck: int;

event eShardMLogRecResetBackfill: (
  from: machine,
  primaryLu: int
);
event eShardMLogRecResetBackfillAck: int;

event eShardRewindDivergent: (
  from: machine,
  newHead: int,
  divergentOid: int,
  divergentVer: int,
  unrollbackable: bool
);
event eShardRewindDivergentAck: (
  shardId: int,
  lastUpdate: int,
  lastComplete: int,
  missingOid0: bool
);

event eShardQueryState: machine;
event eShardQueryStateReply: (
  shardId: int,
  oid0Present: bool,
  oid0Ver: int,
  oid0Val: int,
  oid0OmapEmpty: bool,
  oid0OmapNormal: bool,
  lastUpdate: int,
  lastComplete: int,
  lastBackfill: int,
  missingOid0: bool,
  canRollbackTo: int,
  rollbackTrimmedUncommitted: bool
);

// Async internal callbacks (models BlueStore Finisher / EC async read / mClock recovery worker)
event eWorkerPing: (target: machine, kind: int, arg1: int, arg2: int);
event eWorkerPong: (kind: int, arg1: int, arg2: int);

// ============================================================================
// Specification Monitor Events (PSpec/Specs.p)
// ============================================================================
event eSpecCommitAcked: (oid: int, ver: int, val: int, skipsShard2: bool);
event eSpecOmapWritten: (oid: int, hasEmptyKey: bool, hasNormalKey: bool);
event eSpecOmapRecovered: (shardId: int, oid: int, hasEmptyKey: bool, hasNormalKey: bool);
event eSpecShardConsistencyCheck: (
  shardId: int,
  isActing: bool,
  isBackfillTarget: bool,
  oid0Present: bool,
  oid0Ver: int,
  oid0Val: int,
  missingOid0: bool,
  lastBackfill: int
);
event eSpecPctAdvance: (newPct: int, minUncommittedVer: int, hasUncommitted: bool);
event eSpecGetMissingClear: (shardId: int, hadMissing: bool, piLu: int, piLc: int);

event eSpecOndiskWaiterAdded: int;
event eSpecEvalRepopDrainOndisk: (repopVer: int, isQueueFront: bool);

event eSpecMInfoRecPwlc: (
  shardId: int,
  diskLu: int,
  infoLu: int,
  hasPwlc: bool,
  pwlcFrom: int,
  pwlcTo: int
);

event eSpecShouldSendOp: (
  shardId: int,
  shouldSend: bool,
  isBackfillTarget: bool
);
event eSpecActivateResetBackfill: (
  shardId: int,
  isActing: bool,
  isBackfillTarget: bool
);

event eSpecShardWriteApplied: (shardId: int, oid: int, ver: int);
event eSpecShardBackfillRemoveApplied: (
  shardId: int,
  oid: int,
  removeVer: int,
  diskPresent: bool,
  diskVer: int
);

event eSpecRollbackDeferred: (oid: int, snapVal: int, tid: int);
event eSpecRollbackCompleted: (oid: int, snapVal: int, tid: int);
event eSpecClientWriteExec: (clientId: int, oid: int, tid: int, reqId: int, isDupBypass: bool);
event eSpecClientReadExec: (clientId: int, oid: int, tid: int, seenVal: int);

event eSpecOsdAssertCrash: string;
