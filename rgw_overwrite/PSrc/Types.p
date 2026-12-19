/*
 * RGW writes to the keys of a non-versioned bucket: PutObject over an
 * existing object, DeleteObject, CopyObject (sharing the source's tail
 * through cls_refcount), and multipart uploads - their parts, re-uploaded
 * parts, completion, abort and lifecycle's abort - completing over key 1.
 * PutObject, a completion and DeleteObject may carry a condition
 * (If-Match, If-None-Match: *).
 *
 * The RADOS state is one Store machine: each key's head object and bucket
 * index entry, the multipart namespace of the index, the data objects that
 * manifests name with their cls_refcount references, each upload's meta
 * object, and the GC queue. Each Store handler is one atomic RADOS op. Each
 * Rgw machine serves one S3 request, one op at a time, as RGW does.
 */

type tCfg = (
  // mechanisms on main (true is main; false is before the commit named)
  idTagGuard: bool,            // the head write is guarded by cmpxattr on the ID tag it read
  cancelRemovesObjs: bool,     // an index cancel still removes remove_objs (8b27472bbd8a)
  metaVersionCheck: bool,      // the meta object is deleted under cls_version_check,
                               // and parts that raced the completion are GC'd (451b70dedb9)
  historySkipsProcessed: bool, // part history cleanup skips prefixes already processed (451b70dedb9)
  abortTakesLock: bool,        // AbortMultipartUpload takes the completion lock (bae9ed83edf)
  replayAnswersEtag: bool,     // a replayed completion answers the object's ETag (565077e2f1c)
  copyTakesRefs: bool,         // a copy that shares the source's tail takes a cls_refcount
                               // reference on each tail object
  reshardLogs: bool,           // entries changed while resharding in logrecord are logged, and the
                               // incremental pass copies them again (55b404afeb6)
  reshardCheckExisting: bool,  // the incremental pass takes a re-copied entry's old stats out
  oldShardsBlocked: bool,      // after the commit, the old shards still answer -ERR_BUSY_RESHARDING
  // proposed (false is main)
  cancelKeepsVer: bool,        // an index cancel leaves the entry's version alone
  lcTakesLock: bool,           // lifecycle's abort takes the completion lock too
  loserGcsParts: bool,         // a completion that loses the head race sends its parts to GC
  gcSparesHead: bool,          // neither a head write nor an abort sends to GC an object
                               // that the head it writes, or finds, references
  deleteGuard: bool,           // the head removal is guarded by cmpxattr on the ID tag
                               // (as before 55f5b762c67)
  copyLoserDropsRefs: bool,    // a copy that loses the head race drops the references it took
  copySelfGuardsSource: bool,  // a copy onto itself writes only over the head it copied
  copySelfRetries: bool,       // a copy onto itself that loses that guard reads the head again
                               // and retries, and is answered an error if it keeps losing,
                               // rather than success
  ixFailKeepsWrite: bool,      // an index completion that fails after the head write neither
                               // cancels the index op nor undoes the write; it removes the
                               // entries it replaces with a cancel without a tag
  ixFailReturnsErr: bool,      // PR 74065: after the head write, a failed index completion or
                               // set_olh neither cancels the index op nor undoes tails/refs,
                               // skips complete_remove_objs, and returns -ERR_INTERNAL_ERROR
  loserChecksLiveHead: bool,   // PR 72098 (aa810a6085c): a canceled completion re-reads the
                               // live head and skips GC if the live head shares any tail object
  mpRecover75026: bool,        // PR 75026: atomic lock+cmpxattr completion/abort tag,
                               // check_completed + check_deleted recovery
  recoverScansGc: bool,        // PR 75026 TODO: check_deleted also scans the GC queue
  markClearChecksHeadWritten: bool, // PR 72103/75026 + PR 74065 fix: don't clear completion tag
                                    // on write_meta error if meta.head_written is true
  checkTailTag: bool,          // PR 72103/75026 fix: compare RGW_ATTR_TAIL_TAG instead of
                               // RGW_ATTR_ID_TAG so set_attrs/copy_itself don't break detection
  olhLinkMayFail: bool,        // set_olh may fail after the head write and index completion
                               // in a versioned bucket
  retryOlderHead: bool,        // PR 74317: retry a guarded write (up to 3x, else 503) when
                               // replaced by a head with an older mtime (e.g. set_attrs, LC)
  clockSkew: bool,             // multi-RGW clock skew: a writer's mtime may lag behind the
                               // existing head's mtime
  preHeadReadTimeout: bool,    // get_state() inside _do_write_meta may return -ETIMEDOUT
                               // before any head write is sent
  cancelPreparedMapsTimeout: bool, // PR 74317 review fix: cancel_prepared() maps -ETIMEDOUT
                                   // to -EIO unconditionally (even on attempt 1)
  dedup72579StaleSrcRetry: bool,   // PR 72579 bug 1: copy_obj retry after shared_manifest_absent_guard
                                   // fails does not refresh src read state, writing pre-dedup deleted tail
  dedup72579PreGetStateWindow: bool, // PR 72579 bug 2: dedup commits between src read and dest get_state,
                                     // so shared_manifest_absent_guard is false and ID_TAG didn't rotate
  dedupRotatesIdTag: bool,         // architectural fix for #72579: dedup rotates head.tag (ID_TAG)
                                   // while preserving head.tailTag (TAIL_TAG)
  copySelfPrepopulatesTags: bool,  // merged #72101 bug on main: CopySelf snapshots non-empty initial
                                   // tags before retry loop and writes stale tags on retry
  delRetryOlderHead: bool,         // #72945 / #72109 fix: unconditional guarded DeleteObject retries on
                                   // -ECANCELED when head's tailTag matches or head is not newer
  delNonAtomicCaller: bool,        // #72945 non-atomic callers (e.g. RGWLC::remove_expired_obj) where
                                   // append_atomic_test is a silent no-op even when deleteGuard=true
  condIfNoneMatchEtagFix: bool,    // #72109 fix: map lost races under non-* If-None-Match: "<etag>"
                                   // to 409 ConditionalRequestConflict instead of raw errnos
  relinkSetsCategory: bool,        // #72102 fix: expired IX_DEL relinking over live head sets
                                   // category=Main (1) instead of leaving category=None (0)
  recoverSendsFilteredHistory: bool, // #72116 x #72103/#75026 fix: check_completed() recovery filters
                                     // part history/prefixes against live head manifest and GCs the rest
  setAttrsUnloadedMtime: bool,       // #81980 (PR #56275 -> fix #72993): RadosObject::set_obj_attrs passes
                                     // unloaded state.mtime + 1ns (epoch 1970) to RGWRados::set_attrs
  gcSkipsUnexpiredInFifo: bool,      // #82952 (PR #28421 -> fix #73687): cls_rgw_gc_queue_list_entries skips
                                     // unexpired head entry and trims queue by count, leaking its tail objects
  completeEnoentReturns500: bool,    // #75534 (PR #16732 -> fix #68186): RGWCompleteMultipart::execute maps
                                     // -ENOENT from try_lock (!check_previously_completed) to 500 instead of 404
  delCompleteUnloadedManifest: bool, // #72517 (PR #63348 -> fix #64997): delete_obj leaves target->manifest null
                                     // so complete_atomic_modification skips GC on delete
  mpCompleteDropsCond: bool,         // #73076 (PR #3160 -> fix #64830): CompleteMultipartUpload drops
                                     // If-Match/If-None-Match preconditions before write_meta
  condPre63348MissingBug: bool,      // #68183 (PR #3160 -> fix #63348): conditional PutObject returns 412 on
                                     // missing object for If-None-Match:<etag> and If-Match:*
  bypassGcUsesRefcount: bool,        // #73348 (PR #8679 -> fix #65772): RadosBucket::remove_bypass_gc uses
                                     // cls_refcount_put instead of raw cls_rgw_remove_obj on tail objects
  lostRaceSetsMtime: bool,           // #76729 (PR #439 -> fix #69033): unconditional _do_write_meta done_cancel
                                     // lost-race-as-success path populates *meta.mtime = meta.set_mtime
  getPartPreservesObjEtag: bool,     // #74060 (PR #50148 -> fix #65194): Read::prepare preserves MPU head's
                                     // RGW_ATTR_ETAG after get_part_obj_state instead of part's ETag
  partLookupUsesTailPool: bool,      // #81780 (PR #50148 -> fix #72710): get_part_obj_state resolves part head
                                     // in manifest.tailPool rather than bucket default pool
  mpTailPool: int,                   // storage class / tail placement pool for multipart parts (0 = default)
  reshardDeletesOldShards: bool,     // #74144 (PR #25142 -> fix #66553): reshard commit deletes old index shards,
                                     // so stale-gen index ops receive -ENOENT instead of -ERR_BUSY_RESHARDING
  guardReshardRetriesEnoent: bool,   // #74144 (fix #66553): guard_reshard invalidates bs and retries -ENOENT
  suggestGuardsReshard: bool,        // #82183 (PR #15493 -> fix #59609): cls_rgw_suggest_changes guards with
                                     // o.assert_exists() and cls_rgw_guard_bucket_resharding
  biListUsesTypeOrder: bool,         // #74207 (PR #42404 -> fix #66623): rgw_bi_list_op compares markers with
                                     // bi_entry_gt (type order) instead of lexical order, looping on High plain
  completeReplayChecksCond: bool,    // Chaos-discovered bug (rgw_op.cc:7949, 8145): CompleteMultipartUpload
                                     // check_previously_completed() skips conditional If-Match/If-None-Match checks
  recoverRemovesAllParts: bool,      // Chaos-discovered cross-PR bug (#74065 x #72103/#75026 x #72116):
                                     // completion recovery must pass ALL upload parts (incl. committed) in
                                     // MetaDelete remove_objs so skipped complete_remove_objs doesn't orphan mpIndex
  partUpdateChecksMark: bool,        // Chaos-discovered bug (rgw_putobj_processor.cc:620-649, cls_rgw.cc:5121):
                                     // UploadPart must guard on empty RGW_ATTR_MP_COMPLETION_TAG (rejecting
                                     // already-completed/aborted uploads with 404 NoSuchUpload instead of
                                     // leaking 409 BucketAlreadyExists after head overwrite + GC)
  lateCompleteRelinks: bool,   // a writer whose index completion finds its pending op gone
                               // runs a fresh index transaction for its key: prepare, read
                               // the head, complete from it
  completionMark: bool,        // a completion records its tag in the meta object before the
                               // head write; a later completion or abort of the upload that
                               // finds the record checks it against the head's ID tag
  condLossFails: bool,         // a conditional write or delete that loses the head race is
                               // answered an error, not success
  refusedKeepsParts: bool,     // a write refused after it lost the head race cancels its index
                               // op without remove_objs, so a live upload's parts stay listed
  condDelNoKey: bool,          // a conditional DeleteObject that finds no object is answered
                               // 404 NoSuchKey, as S3 answers it, not 204
  historyAfterHead: bool,      // a completion sends its parts' past prefixes to GC only once
                               // its head is written, not while it checks the parts
  markVersioned: int,          // the record in a versioned bucket: MV_SKIP() none, as PR
                               // 72103 first did (!bucket->versioned(), true when
                               // suspended too); MV_CURRENT() recorded, and checked against
                               // the current version (the OLH's); MV_INSTANCE() recorded
                               // with the version instance the completion writes, and
                               // checked against that instance
  // the bucket index layout: before a reshard (generation 0) and after it
  // (generation 1). A hashed layout (BucketHashType::Mod) places an entry
  // by the rjenkins hash of its name modulo the shards; an ordered one
  // (PR 70053) by the lexical range of its name. Either way an index op
  // places an entry by its object's name (the hash source): a key's
  // versions, and its multipart meta and parts, share its shard.
  srcShards: int,
  srcOrdered: bool,
  dstShards: int,
  dstOrdered: bool,
  reshardByIndexName: bool,    // a reshard places each entry by its full index key name
                               // (PR 70053), not by its object's name (calc_target_shard):
                               // a multipart entry's name is "_multipart_<obj>..."
  // environment
  versioning: int,             // the bucket: VER_OFF(), VER_ENABLED() or VER_SUSPENDED()
  completeMayCrash: bool,      // RGW may die after a completion's head write, before it
                               // deletes the meta object; the lock then expires
  metaDeleteMayFail: bool,     // deleting the meta object may fail other than with -ECANCELED
  ixCompleteMayFail: bool,     // an index completion may fail before it reaches the OSD, as
                               // the FIFO bilog flush can (a67a233ccbd); so may the cancel
  // assumption
  lockHeld: bool,              // a live holder keeps the completion lock (renewal succeeds)
  writersPrompt: bool          // a request completes its index op before its pending op
                               // expires (rgw_pending_bucket_index_op_expiration, 120 s)
);

// a RADOS op's return code, or an RGW op's (op_ret), which may also be
// one of RGW's own errors
// An S3 answer: the HTTP status, and the error code in the body (S3_NONE
// on success). S3_UNKNOWN_ERROR is RGW's answer to an errno it has no S3
// error for; S3 defines no such code.
enum tS3Code { S3_NONE, S3_PRECONDITION_FAILED, S3_NO_SUCH_KEY, S3_NO_SUCH_UPLOAD, S3_INVALID_PART,
               S3_CONDITIONAL_REQUEST_CONFLICT, S3_BUCKET_ALREADY_EXISTS, S3_INVALID_ARGUMENT,
               S3_INTERNAL_ERROR, S3_SERVICE_UNAVAILABLE, S3_UNKNOWN_ERROR }
type tAnswer = (status: int, code: tS3Code);

// rgw_http_s3_errors (rgw_common.cc): an error's HTTP status and S3 code.
// An errno it lacks, such as -ECANCELED or -EIO, is 500 UnknownError
// (set_req_state_err, rgw_common.cc:364-368). -EEXIST is the bucket's
// error. ERR_CONDITIONAL_REQUEST_CONFLICT is proposed; main lacks it.
fun S3Error(rc: tRc): tAnswer {
  if (rc == EEXIST) {
    return (status = 409, code = S3_BUCKET_ALREADY_EXISTS);
  }
  if (rc == ENOENT) {
    return (status = 404, code = S3_NO_SUCH_KEY);
  }
  if (rc == EBUSY) {
    return (status = 503, code = S3_SERVICE_UNAVAILABLE);
  }
  if (rc == EINVAL) {
    return (status = 400, code = S3_INVALID_ARGUMENT);
  }
  if (rc == ERR_PRECONDITION_FAILED) {
    return (status = 412, code = S3_PRECONDITION_FAILED);
  }
  if (rc == ERR_NO_SUCH_UPLOAD) {
    return (status = 404, code = S3_NO_SUCH_UPLOAD);
  }
  if (rc == ERR_INVALID_PART) {
    return (status = 400, code = S3_INVALID_PART);
  }
  if (rc == ERR_INTERNAL_ERROR) {
    return (status = 500, code = S3_INTERNAL_ERROR);
  }
  if (rc == ERR_CONDITIONAL_REQUEST_CONFLICT) {
    return (status = 409, code = S3_CONDITIONAL_REQUEST_CONFLICT);
  }
  if (rc == ERR_SERVICE_UNAVAILABLE) {
    return (status = 503, code = S3_SERVICE_UNAVAILABLE);
  }
  return (status = 500, code = S3_UNKNOWN_ERROR);
}

// What a key's head object holds. writer is the request that wrote it;
// tailTag is the tag its tail is referenced by (RGW_ATTR_TAIL_TAG).
// size is the object's size in the model's units; ver is the head
// object's RADOS version, set by the Store.
// meta is the request whose user metadata the head carries, tags the
// request whose tag set it carries (0: the object's first).
type tHead = (present: bool, tag: int, tailTag: int, manifest: set[int], writer: int, etag: int, upload: int,
              size: int, ver: int, meta: int, tags: int, mtime: int, sharedManifest: bool, tailPool: int);

// a key's bucket index entry: listed = entry.exists; ver = (pool, epoch);
// iver = entry.index_ver, bumped whenever an op completes on the entry;
// category: 0 = RGWObjCategory::None, 1 = RGWObjCategory::Main
type tIx = (present: bool, listed: bool, writer: int, size: int, pool: int, epoch: int, pending: set[int],
            iver: int, category: int);

// an uploaded part as the meta object records it (RGWUploadPartInfo)
type tPart = (prefix: int, etag: int, past: set[int]);

enum tKind { R_PUT, R_DELETE, R_COPY, R_UPLOAD_PART, R_COMPLETE, R_ABORT, R_LC_ABORT, R_LIST, R_DEDUP, R_RESHARD,
             R_SET_TAGS, R_DEL_BYPASS_GC, R_GET_PART, R_BI_LIST }
// A request's condition on the head of its key: If-Match with an ETag,
// If-Match: *, If-None-Match: *, or If-None-Match with an ETag on a
// PutObject or completion; If-Match with an ETag on a DeleteObject.
enum tCondKind { C_NONE, C_IF_MATCH, C_IF_MATCH_ANY, C_IF_NONE_MATCH_ANY, C_IF_NONE_MATCH }
type tCond = (kind: tCondKind, etag: int);
// what a request is answered: success, 412 PreconditionFailed, 404
// NoSuchKey, or another error
enum tAns { A_OK, A_PRECOND, A_NOTFOUND, A_ERR }
fun AnsOf(a: tAnswer): tAns {
  if (a.status < 300) {
    return A_OK;
  }
  if (a.code == S3_PRECONDITION_FAILED) {
    return A_PRECOND;
  }
  if (a.code == S3_NO_SUCH_KEY) {
    return A_NOTFOUND;
  }
  return A_ERR;
}
// key: the key written or deleted, or a copy's destination; src: a copy's source
type tReq = (kind: tKind, key: int, src: int, upload: int, num: int, etag: int, list: map[int, int],
              cond: tCond);

// Ids. rid < 100. An upload's base prefix is its id (1..9); a
// re-uploaded part takes a random prefix, 100 + rid. A part is one
// object, its head, which also names its index entry. Multipart uploads
// complete to key 1.
fun MPKEY(): int { return 1; }
// Versioning. A version instance of a key is a head slot of its own,
// with its own bucket index entry: key k itself is its null instance,
// and VKEY(k, rid) the instance a request writes in a version-enabled
// bucket. The current version (the OLH's target) is the present
// instance written last.
fun VER_OFF(): int { return 0; }
fun VER_ENABLED(): int { return 1; }
fun VER_SUSPENDED(): int { return 2; }
fun VKEY(key: int, rid: int): int { return 10000 + 100 * key + rid; }
fun KEYOF(slot: int): int {
  if (slot >= 10000) {
    return (slot - 10000) / 100;
  }
  return slot;
}
// names, for placing index entries: an object key's name, and each
// multipart entry's own index key name, which sorts before every object
// name ("_multipart_..." < "obj1" < "obj2")
fun MPNAME(id: int): int { return 100000 + id; }
fun MV_SKIP(): int { return 0; }
fun MV_CURRENT(): int { return 1; }
fun MV_INSTANCE(): int { return 2; }
fun OBJ(prefix: int, num: int): int { return prefix * 10 + num; }
fun TAIL(rid: int): int { return 5000 + rid; }
fun METAKEY(upload: int): int { return 7000 + upload; }
fun RANDPREFIX(rid: int): int { return 100 + rid; }
fun OLDTAIL(key: int): int { return 9000 + key; }
fun OLDWRITER(key: int): int { return 90 + key; }
fun PARTETAG(upload: int, num: int): int { return 10 * upload + num; }
// the GC tag of an upload's part cleanup: its upload id
fun UPLOADTAG(upload: int): int { return 900 + upload; }
// cls_refcount's implicit reference
fun WILD(): int { return 0; }
// the tag of a writer's re-link index transaction: RELINK() + its rid
fun RELINK(): int { return 100000; }
// an entry's size in the multipart namespace: a part 1, the meta object 0
fun MPSIZE(key: int): int {
  if (key >= 7000) {
    return 0;
  }
  return 1;
}
// a multipart object's ETag is derived from its parts' ETags, in order
fun MPETAG(list: map[int, int]): int {
  var acc: int;
  var n: int;
  n = 1;
  while (n <= 3) {
    if (n in list) {
      acc = acc * 100 + list[n];
    }
    n = n + 1;
  }
  return 1000000 + acc;
}

// driver -> rgw -> driver
// for common/Common.p: the Store starts with the keys that hold objects,
// whether key 2's twins key 1, the live uploads, and initial object tags (0 = none);
// requests hand nothing on
type tInit = (objects: set[int], twins: bool, uploads: set[int], initTags: int);
type tOut = int;
fun InSlot(r: tReq): int { return 0; }
fun OutSlot(r: tReq): int { return 0; }
fun FirstRid(): int { return 2; }

// head objects
event eReadHead: (from: machine, key: int);
event eReadCurrent: (from: machine, key: int);   // the key's current version, through the OLH
event eHeadRead: tHead;
event eHeadWrite: (from: machine, key: int, guard: bool, expectTag: int, excl: bool, guardNoShared: bool,
                   head: tHead);
event eHeadRemove: (from: machine, key: int, guard: bool, expectTag: int, rid: int);
// dedup's head update: cmpxattr on the ETag and ref (tail) tag, then
// setxattr of SHARE_MANIFEST and, on the target, of the manifest (and
// optionally rotating ID_TAG while preserving tailTag)
// set_attrs: cmpxattr on the ID tag read (append_atomic_test), the tag
// set, and a new ID tag
event eHeadSetAttrs: (from: machine, key: int, expectTag: int, tags: int, newTag: int);
event eHeadRewrite: (from: machine, key: int, etag: int, tailTag: int, setManifest: bool, manifest: set[int],
                     rotateTag: bool, newTag: int);
event eHeadWritten: (rc: tRc, epoch: int);
// data objects
event eWriteData: (from: machine, objs: set[int]);    // write_full of fresh tail objects
event eCreateExcl: (from: machine, obj: int);         // a part head's exclusive create
event eDeleteInline: (from: machine, objs: set[int]); // ~RadosWriter removing what it wrote
event eSendGc: (from: machine, tag: int, objs: set[int]); // a chain sent to GC
event eRefGet: (from: machine, obj: int, tag: int);   // cls_refcount_get
event eRefPut: (from: machine, obj: int, tag: int);   // cls_refcount_put
event eRemoveTailRaw: (from: machine, obj: int);      // raw cls_rgw_remove_obj bypassing cls_refcount (#73348)
event eReadPartHead: (from: machine, obj: int, pool: int); // get_part_obj_state lookup in pool (#74060/#81780)
event ePartHeadRead: (present: bool, etag: int);
event eBiListPage: (from: machine, marker: int);      // paginated rgw_bi_list_op (#74207)
event eBiListResp: (hasEntry: bool, item: int, truncated: bool);
event eDataDone: tRc;
// the bucket index: each key's entry, and the multipart namespace
enum tIxOp { IX_ADD, IX_DEL, IX_CANCEL }
// every index op names the layout generation its RGW read
event eIndexPrepare: (from: machine, gen: int, key: int, tag: int);
event eIndexComplete: (from: machine, gen: int, key: int, op: tIxOp, tag: int, pool: int, epoch: int,
                       writer: int, size: int, category: int, removeKeys: set[int]);
// a listing: an entry as listed, and check_disk_state's suggestion
event eListEntry: (from: machine, key: int);
event eIxEntry: tIx;
event eSuggest: (from: machine, gen: int, key: int, remove: bool, head: tHead, iverSeen: int, readTick: int);
event eClock: machine;                          // how many requests have been answered
event eClockIs: int;
// the bucket's index layout: its generation, now or once a reshard in
// progress commits
event eGetLayout: machine;
event eWaitLayout: machine;
event eLayout: int;
// a reshard: start (logrecord), list the source, copy an entry, block
// (in progress), the incremental pass, commit
event eReshardStart: machine;
event eReshardList: machine;
event eReshardEntries: (ix: map[int, tIx], mp: set[int]);
event eReshardPut: (from: machine, isMain: bool, id: int, e: tIx);
event eReshardBlock: machine;
event eReshardInc: machine;
event eReshardCommit: machine;
event eMpIndexAdd: (from: machine, gen: int, key: int);   // a part head's own index entry
event eMpIndexDel: (from: machine, gen: int, key: int);
event eIndexDone: tRc;
// an upload's meta object
event eTryLock: (from: machine, upload: int, rid: int);
event eUnlock: (from: machine, upload: int, rid: int);
event eIsLocked: (from: machine, upload: int, rid: int);
event eLocked: bool;
event eGetAttrs: (from: machine, upload: int);
event eListParts: (from: machine, upload: int);
event ePartUpdate: (from: machine, upload: int, num: int, part: tPart);
event eMetaDelete: (from: machine, gen: int, upload: int, checkVer: int, removeKeys: set[int]);
event eMetaRc: (rc: tRc, ver: int);
// the completion's tag, and the head slot (version instance) it writes, in the meta object
event eMetaMark: (from: machine, upload: int, mark: int, slot: int);
event eMetaMarkCas: (from: machine, upload: int, rid: int, checkLock: bool, expectMark: int,
                     newMark: int, newSlot: int);
event eGetMark: (from: machine, upload: int);
event eMark: (rc: tRc, mark: int, slot: int);
// PR 75026: check_deleted(first_part) via cls_refcount_read (and optional GC scan)
event eCheckDeleted: (from: machine, obj: int);
// versioned bucket: mark a written head as unlinked from the OLH (set_olh failed)
event eMarkUnlinked: (from: machine, slot: int);
event eParts: (rc: tRc, parts: map[int, tPart]);
event eCrashed: int;                            // a request's RGW died
event eFinished: int;                           // a request was answered

// what the specs see at the end, after GC has run to completion
type tFinal = (heads: map[int, tHead], ixs: map[int, tIx],
               live: set[int], referenced: set[int],
               mpIndex: set[int], validKeys: set[int],
               statCount: int, statSize: int,
               recreatedOldShard: bool);

// monitor-only
event mHead: (key: int, writer: int, manifest: set[int]);  // a head written, or removed (empty)
event mDeleted: int;          // a data object deleted
event mCreated: int;          // a data object created again after it was deleted
event mFinal: tFinal;
event mStarted: int;
event mAnswered: (rid: int, ok: bool);
// a request's kind for AttrsKept: 1 a copy onto itself (with new metadata),
// 2 a tagging update, 3 any other write of its key
event mReqKind: (rid: int, key: int, kind: int);
event mCompleted: (rid: int, etag: int, want: int);  // a completion answered success
event mCrashed: int;
// a conditional request starts: the key, its condition, and what its own
// op leaves there (del: no head; else a head with this ETag)
event mRequest: (rid: int, key: int, cond: tCond, del: bool, etag: int);
// a key's head written (present) or removed by request by (0: set up)
event mHeadState: (key: int, by: int, present: bool, etag: int);
event mReply: (rid: int, ans: tAns);
// the S3 answer to a request: its kind and condition; whether its own op
// wrote or removed the head of its key; whether it met an injected fault;
// and whether CompleteMultipartUpload saw -ENOENT on a missing upload
event mResponse: (rid: int, kind: tKind, cond: tCond, changed: bool, fault: bool,
                  uploadMissing: bool, ans: tAnswer);
// n index entries removed through a request's remove_objs
event mIxRemoved: (by: int, n: int);
// #76729: mtime returned to caller on successful write_meta (e.g. notification eventTime)
event mAnswerMtime: (rid: int, mtime: int);
// #74060 & #81780: GetObject?partNumber=N response on a completed multipart object
event mPartRead: (rid: int, key: int, num: int, rc: tRc, gotEtag: int, wantEtag: int, validMpu: bool);
// #74207: one pagination step of rgw_bi_list_op
event mBiListStep: (rid: int, prevMarker: int, nextEntry: int);
