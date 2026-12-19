/*
 * RGW serving one S3 request, one RADOS op at a time:
 * - PutObject (RGWPutObj, AtomicObjectProcessor);
 * - DeleteObject on a non-versioned bucket
 *   (RGWRados::Object::Delete::delete_obj);
 * - CopyObject within one pool (RGWRados::copy_obj), which shares the
 *   source's tail;
 * - UploadPart (RGWPutObj, MultipartObjectProcessor);
 * - CompleteMultipartUpload (RGWCompleteMultipart,
 *   RadosMultipartUpload::complete);
 * - AbortMultipartUpload (RGWAbortMultipart) and lifecycle's
 *   AbortIncompleteMultipartUpload (RGWLC::handle_multipart_expiration),
 *   both through RadosMultipartUpload::abort;
 * - a bucket listing's repair of entries with pending ops
 *   (cls_bucket_list_ordered, check_disk_state);
 * - dedup of one key's object onto another's with the same bytes
 *   (rgw::dedup::Background::dedup_object);
 * - a bucket reshard (RGWBucketReshard::execute).
 * A request reads the bucket's index layout when it starts. An index op
 * answered -ERR_BUSY_RESHARDING waits for the reshard to commit and is
 * retried on the new layout (UpdateIndex::guard_reshard).
 * In a versioned bucket, PutObject and a completion write the key's
 * version instance (Slot): a new one if versioning is enabled, the null
 * instance if it is suspended. A DeleteObject in a versioned scenario
 * names the instance it deletes (DeleteObject with a version id).
 * A request's tag, and the writer recorded in what it writes, is its rid.
 * write_meta's outcome is WRITTEN, LOST (a lost race, answered as
 * success), FAILED (the head was written but the index completion
 * failed, answered as an error), or, for a conditional write, PRECOND,
 * NOENT or REFUSED (not written, answered 412, 404 or another error).
 * PutObject, CompleteMultipartUpload and DeleteObject may carry a
 * condition (If-Match, If-None-Match: *).
 * Each request ends with its op_ret, which Respond answers as the op's
 * send_response and rgw_http_s3_errors do: an HTTP status and an S3
 * error code.
 */
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::Object::Write::_do_write_meta
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::copy_obj
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:set_copy_attrs
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::Object::Delete::delete_obj
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::check_disk_state
// @ceph-anchor src/rgw/rgw_op.cc:RGWCopyObj::execute
// @ceph-anchor src/rgw/rgw_op.cc:RGWCompleteMultipart::execute
// @ceph-anchor src/rgw/rgw_op.cc:RGWCompleteMultipart::check_previously_completed
// @ceph-anchor src/rgw/driver/rados/rgw_sal_rados.cc:RadosObject::set_obj_attrs
// @ceph-anchor src/rgw/driver/rados/rgw_sal_rados.cc:RadosMultipartUpload::complete
// @ceph-anchor src/rgw/driver/rados/rgw_sal_rados.cc:RadosMultipartUpload::abort
// @ceph-anchor src/cls/rgw_gc/cls_rgw_gc.cc:cls_rgw_gc_queue_list_entries
// @ceph-anchor src/rgw/driver/rados/rgw_dedup.cc:dedup_object
// @ceph-anchor src/rgw/driver/d4n/rgw_sal_d4n.cc:D4NFilterObject::copy_object
// @ceph-anchor src/rgw/driver/posix/rgw_sal_posix.cc:POSIXObject::copy_object
// @ceph-anchor src/rgw/driver/rados/rgw_bucket.cc:RadosBucket::remove_bypass_gc
// @ceph-anchor src/rgw/driver/rados/rgw_sal_rados.cc:RadosBucket::remove_bypass_gc
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::Object::Read::prepare
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::get_part_obj_state
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::guard_reshard
// @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::cls_bucket_list_ordered
// @ceph-anchor src/cls/rgw/cls_rgw.cc:rgw_bi_list_op
machine Rgw {
  var cfg: tCfg;
  var store: machine;
  var driver: machine;
  var rid: int;
  var gen: int;
  var kind: tKind;
  var cond: tCond;
  // whether this request's own op wrote or removed a head, and whether it
  // met an injected fault
  var changed: bool;
  var fault: bool;
  // what write_meta returned, and the mtime it propagated to its caller
  var wmRc: tRc;
  var wmMtime: int;
  // whether CompleteMultipartUpload saw -ENOENT on a missing upload
  var uploadMissing: bool;
  // the user metadata and tag set the head this request writes carries
  var wMeta: int;
  var wTags: int;

  start state Serve {
    entry (p: (cfg: tCfg, store: machine, driver: machine, rid: int, req: tReq, input: tOut)) {
      cfg = p.cfg;
      store = p.store;
      driver = p.driver;
      rid = p.rid;
      kind = p.req.kind;
      cond = p.req.cond;
      announce mStarted, rid;
      wMeta = rid;
      wTags = 0;
      if (p.req.kind == R_COPY && p.req.src == p.req.key) {
        announce mReqKind, (rid = rid, key = p.req.key, kind = 1);
      } else if (p.req.kind == R_SET_TAGS) {
        announce mReqKind, (rid = rid, key = p.req.key, kind = 2);
      } else if (p.req.kind == R_DELETE && p.req.cond.kind == C_NONE) {
        announce mReqKind, (rid = rid, key = p.req.key, kind = 4);
      } else if (p.req.kind == R_PUT || p.req.kind == R_DELETE || p.req.kind == R_COMPLETE ||
                 p.req.kind == R_COPY || p.req.kind == R_DEDUP || p.req.kind == R_DEL_BYPASS_GC) {
        announce mReqKind, (rid = rid, key = p.req.key, kind = 3);
      }
      if (p.req.cond.kind != C_NONE) {
        announce mRequest, (rid = rid, key = p.req.key, cond = p.req.cond, del = p.req.kind == R_DELETE,
                            etag = OwnEtag(p.req));
      }
      gen = GetLayout();
      if (p.req.kind == R_PUT) {
        PutObject(p.req.key, p.req.cond);
      } else if (p.req.kind == R_DELETE) {
        DeleteObject(p.req.key, p.req.cond);
      } else if (p.req.kind == R_COPY) {
        CopyObject(p.req.src, p.req.key);
      } else if (p.req.kind == R_UPLOAD_PART) {
        UploadPart(p.req.upload, p.req.num, p.req.etag);
      } else if (p.req.kind == R_COMPLETE) {
        CompleteMultipart(p.req.upload, p.req.list, p.req.cond);
      } else if (p.req.kind == R_ABORT) {
        Abort(p.req.upload, cfg.abortTakesLock);
      } else if (p.req.kind == R_LIST) {
        ListBucket();
      } else if (p.req.kind == R_DEDUP) {
        Dedup(p.req.src, p.req.key);
      } else if (p.req.kind == R_RESHARD) {
        Reshard();
      } else if (p.req.kind == R_SET_TAGS) {
        SetTags(p.req.key);
      } else if (p.req.kind == R_DEL_BYPASS_GC) {
        DeleteBypassGc(p.req.key);
      } else if (p.req.kind == R_GET_PART) {
        GetPart(p.req.key, p.req.num);
      } else if (p.req.kind == R_BI_LIST) {
        BiList();
      } else {
        Abort(p.req.upload, cfg.lcTakesLock);
      }
    }
  }

  // the ETag a request's own write leaves on its key
  fun OwnEtag(req: tReq): int {
    if (req.kind == R_PUT) {
      return rid;
    }
    if (req.kind == R_COMPLETE) {
      return MPETAG(req.list);
    }
    return 0;
  }

  // AtomicObjectProcessor: the tail first, then the head (holding the
  // first chunk) in write_meta
  fun PutObject(key: int, cond: tCond) {
    var tail: set[int];
    var w: int;
    tail += (TAIL(rid));
    WriteData(tail);
    w = WriteMeta(Slot(key), tail, rid, 0, default(set[int]), rid, false, 1, cond);
    if (w != WRITTEN() && w != POST_COMMIT_ERR() && wmRc != ETIMEDOUT) {
      // lost a race, refused or failed: ~RadosWriter removes the tail it
      // wrote. On -ETIMEDOUT or PR 74065 (POST_COMMIT_ERR / head_written),
      // writer.clear_written() keeps the tail.
      DeleteInline(tail);
    }
    if (wmRc == OK) {
      announce mAnswerMtime, (rid = rid, mtime = wmMtime);
    }
    Respond(wmRc);
  }

  // RGWRados::Object::Delete::delete_obj on a non-versioned bucket
  fun DeleteObject(key: int, cond: tCond) {
    var st: tHead;
    var cur: tHead;
    var r: (rc: tRc, epoch: int);
    var delMtime: int;
    var retries: int;
    var done: bool;
    var guard: bool;
    // RGWDeleteObj::execute reads the head (load_obj_state), and
    // delete_obj checks the condition against that state
    st = ReadHead(key);
    if (!st.present) {
      Respond(ENOENT);  // before any condition; send_response answers it 204
      return;
    }
    if (Precondition(cond, st) != A_OK) {
      Respond(ERR_PRECONDITION_FAILED);  // check_preconditions
      return;
    }
    IndexPrepare(key);
    delMtime = 200 + rid * 10;
    guard = cfg.deleteGuard && !cfg.delNonAtomicCaller;
    retries = 0;
    done = false;
    while (!done) {
      // cls_rgw_remove_obj; on main without the ID tag check (55f5b762c67),
      // and non-atomic callers (e.g. RGWLC::remove_expired_obj) skip it too
      r = HeadRemove(key, guard, st.tag);
      if (r.rc == ECANCELED && cond.kind == C_NONE && guard && cfg.delRetryOlderHead) {
        // #72945 / #72109 symmetric #74317 fix: re-read head; if its tailTag
        // matches (e.g. set_attrs, copy_itself, dedup) or head is not newer,
        // retry up to 3x, else return 503 ServiceUnavailable
        cur = ReadHead(key);
        if (cur.present && (cur.tailTag == st.tailTag || cur.mtime < delMtime)) {
          if (retries < 3) {
            retries = retries + 1;
            st = cur;
          } else {
            IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
            Respond(ERR_SERVICE_UNAVAILABLE);
            return;
          }
        } else {
          done = true;
        }
      } else {
        done = true;
      }
    }
    if (r.rc == OK || r.rc == ENOENT) {
      if (cfg.ixCompleteMayFail && $) {
        // complete_del fails before the op reaches the OSD: the pending
        // op stays, and the error is answered after the tail goes to GC
        if (!cfg.delCompleteUnloadedManifest) {
          SendGc(st.tailTag, st.manifest);
        }
        fault = true;
        Respond(EIO);
        return;
      }
      if (IndexComplete(key, IX_DEL, 1, r.epoch, 0, default(set[int])) == EINVAL && cfg.lateCompleteRelinks) {
        Relink(key, r.epoch, true, default(set[int]));
      }
      // complete_atomic_modification: the head it read goes to GC.
      // Bug (#72517 / PR #63348 -> fix #64997): delete_obj removed
      // prepare_atomic_modification(), leaving target->manifest == nullptr
      // so complete_atomic_modification() skipped GC on every delete.
      if (!cfg.delCompleteUnloadedManifest) {
        SendGc(st.tailTag, st.manifest);
      }
      // complete_del's return replaces the removal's -ENOENT (no head left
      // to remove), so that too is answered 204 on main
      if (r.rc == ENOENT && cond.kind != C_NONE && cfg.condDelNoKey) {
        Respond(ENOENT);
      } else {
        Respond(OK);
      }
      return;
    }
    IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
    // -ECANCELED: RGWDeleteObj::execute answers it as success (204)
    if (cond.kind != C_NONE && cfg.condLossFails) {
      Respond(ERR_CONDITIONAL_REQUEST_CONFLICT);
    } else {
      Respond(OK);
    }
  }

  // RGWRados::copy_obj within one pool. The destination shares the
  // source's tail: each tail object gets a reference under the new head's
  // tag, which is also the new head's tail tag.
  fun CopyObject(src: int, dst: int) {
    var s: tHead;
    var st: tHead;
    var got: set[int];
    var o: int;
    var g: int;
    var rc: tRc;
    var err: tRc;
    var canceled: bool;
    var prepopTags: bool;
    var w: int;
    s = ReadHead(src);
    if (!s.present) {
      Respond(ENOENT);
      return;
    }
    // the copy's attributes: the source's metadata and tag set
    // (x-amz-metadata-directive and x-amz-tagging-directive COPY); a copy
    // onto itself must replace the metadata, and takes new metadata
    wMeta = s.meta;
    wTags = s.tags;
    prepopTags = cfg.copySelfPrepopulatesTags && s.tags != 0;
    if (src == dst) {
      wMeta = rid;
      // copy_itself: the manifest read above, keep_tail, the tail tag
      // kept. The write reads the head afresh (the destination has its own
      // RGWObjectCtx), so it guards on whatever head is there by then.
      if (cfg.dedup72579PreGetStateWindow || cfg.dedup72579StaleSrcRetry) {
        // PR #72579: guards copy_itself on absence of RGW_ATTR_SHARE_MANIFEST
        // instead of dedup rotating ID_TAG:
        // - dedup72579PreGetStateWindow: dest get_state() reads after src read;
        //   if dedup commits in between, guard is false and pass 1 writes stale tail.
        // - dedup72579StaleSrcRetry: retry after guard fails does not refresh src
        //   read state s, so pass 2 writes stale pre-dedup tail.
        g = 1;
        while (g <= 3) {
          if (cfg.dedup72579PreGetStateWindow || g > 1) {
            st = ReadHead(dst);
            if (!st.present) {
              Respond(ENOENT);
              return;
            }
          } else {
            st = s;
          }
          w = WriteHeadOverGuarded(dst, st, s.manifest, s.etag, s.upload, s.tailTag, s.size, !st.sharedManifest);
          if (w != LOST()) {
            break;
          }
          if (!cfg.dedup72579StaleSrcRetry) {
            s = ReadHead(src);
            if (!s.present) {
              Respond(ENOENT);
              return;
            }
            if (!prepopTags) {
              wTags = s.tags;
            }
          }
          g = g + 1;
        }
        if (w == LOST()) {
          Respond(ERR_INTERNAL_ERROR);
          return;
        }
        if (w == FAILED() || w == POST_COMMIT_ERR()) {
          Respond(wmRc);
          return;
        }
        Respond(OK);
      } else if (cfg.copySelfGuardsSource) {
        w = WriteHeadOver(dst, s, s.manifest, s.etag, s.upload, s.tailTag, s.size);
        g = 1;
        while (w == LOST() && cfg.copySelfRetries && g < 3) {
          // proposed: the head changed since it was read, by a write or an
          // attribute update (tagging, ACL): copy the head as it is now
          s = ReadHead(src);
          if (!s.present) {
            Respond(ENOENT);
            return;
          }
          if (!prepopTags) {
            wTags = s.tags;
          }
          w = WriteHeadOver(dst, s, s.manifest, s.etag, s.upload, s.tailTag, s.size);
          g = g + 1;
        }
        if (w == LOST() && cfg.copySelfRetries) {
          Respond(ERR_INTERNAL_ERROR);
          return;
        }
        if (w == FAILED() || w == POST_COMMIT_ERR()) {
          Respond(wmRc);
          return;
        }
        Respond(OK);
      } else {
        w = WriteMeta(dst, s.manifest, s.etag, s.upload, default(set[int]), s.tailTag, true, s.size,
                      default(tCond));
        Respond(wmRc);
      }
      return;
    }
    if (cfg.copyTakesRefs) {
      foreach (o in s.manifest) {
        err = RefGet(o, rid);
        if (err != OK) {
          // done_ret: drop the references taken, and answer the error
          foreach (g in got) {
            rc = RefPut(g, rid);
          }
          Respond(err);
          return;
        }
        got += (o);
      }
    }
    w = WriteMeta(Slot(dst), s.manifest, s.etag, 0, default(set[int]), rid, false, s.size, default(tCond));
    // done_ret drops the references on an error; a lost race keeps them
    // unless copyLoserDropsRefs; under PR 74065 (POST_COMMIT_ERR),
    // head_written is true so references are kept
    if (w == FAILED() || (w == LOST() && cfg.copyLoserDropsRefs)) {
      foreach (g in got) {
        rc = RefPut(g, rid);
      }
    }
    Respond(wmRc);
  }

  // RGWRados::Object::Write::write_meta and _do_write_meta
  fun WriteMeta(key: int, manifest: set[int], etag: int, upload: int, removeKeys: set[int],
                tailTag: int, keepTail: bool, size: int, cond: tCond): int {
    var st: tHead;
    var cur: tHead;
    var nh: tHead;
    var r: (rc: tRc, epoch: int);
    var assumeNoent: bool;
    var prepared: bool;
    var done: bool;
    var headWriteFailed: bool;
    var retries: int;
    var setMtime: int;
    var old: set[int];
    var o: int;
    var ixrc: tRc;
    var a: tAns;
    var w: int;
    var tp: int;
    // Stamp set_mtime once on the first attempt and keep it across retries (PR #74317).
    // With clockSkew, a gateway whose clock lags behind the previous head may stamp older.
    setMtime = 200 + rid * 10;
    if (cfg.clockSkew && $) {
      setMtime = 90;
    }
    tp = 0;
    if (upload != 0) {
      tp = cfg.mpTailPool;
    }
    nh = (present = true, tag = rid, tailTag = tailTag, manifest = manifest, writer = rid, etag = etag,
          upload = upload, size = size, ver = 0, meta = wMeta, tags = wTags, mtime = setMtime,
          sharedManifest = false, tailPool = tp);
    // first without reading the head, as an exclusive create; on
    // -EEXIST, read it and replace it. A conditional write reads the head
    // at once, and writes once (unless PR #74317 retries on older head).
    assumeNoent = cond.kind == C_NONE;
    done = false;
    headWriteFailed = false;
    retries = 0;
    while (!done) {
      if (assumeNoent) {
        st = default(tHead);
      } else {
        // Optional fault: get_state() times out before any head write is sent
        if (cfg.preHeadReadTimeout && $) {
          if (prepared) {
            IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
          }
          fault = true;
          if (cfg.cancelPreparedMapsTimeout || (cfg.retryOlderHead && headWriteFailed)) {
            wmRc = EIO;
          } else {
            wmRc = ETIMEDOUT;
          }
          return FAILED();
        }
        st = ReadHead(key);
        // check_preconditions, against the head just read, before the
        // index op (or cancel_prepared on retry)
        a = Precondition(cond, st);
        if (a == A_PRECOND) {
          if (prepared) {
            IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
          }
          wmRc = ERR_PRECONDITION_FAILED;
          return PRECOND();
        }
        if (a == A_NOTFOUND) {
          if (prepared) {
            IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
          }
          wmRc = ENOENT;
          return NOENT();
        }
      }
      if (!prepared) {
        IndexPrepare(key);
        prepared = true;
      }
      // prepare_atomic_modification: cmpxattr on the ID tag read, and an
      // exclusive create if there was no head. If-None-Match: * adds no
      // cmpxattr (set_attr_id_tag); its head was absent, so it creates.
      r = HeadWrite(key, st.present && cfg.idTagGuard, st.tag, !st.present, nh);
      if (r.rc == EEXIST && assumeNoent) {
        assumeNoent = false;
        headWriteFailed = true;
      } else if (r.rc == ECANCELED && st.present && cfg.idTagGuard && cfg.retryOlderHead && !keepTail) {
        // PR #74317: re-read head; if replaced by an older head (e.g. set_attrs, LC),
        // retry up to 3 times, else cancel_prepared(-ERR_SERVICE_UNAVAILABLE) without remove_objs.
        cur = ReadHead(key);
        if (cur.present && cur.mtime < setMtime) {
          if (retries < 3) {
            retries = retries + 1;
            assumeNoent = false;
            headWriteFailed = true;
          } else {
            if (prepared) {
              IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
            }
            wmRc = ERR_SERVICE_UNAVAILABLE;
            return FAILED();
          }
        } else {
          done = true;
        }
      } else {
        done = true;
      }
    }
    if (r.rc != OK) {
      // done_cancel: -ECANCELED, -ENOENT or -EEXIST. Without a condition
      // each is answered as success; with one, as LostRc says. On main the
      // cancel removes remove_objs either way.
      wmRc = LostRc(cond, r.rc);
      w = LostAs(wmRc);
      if (w == LOST()) {
        // #76729 (PR #439 -> fix #69033): unconditional lost-race-as-success must
        // still set *meta.mtime = meta.set_mtime so notifications don't emit epoch 0
        if (cfg.lostRaceSetsMtime) {
          wmMtime = setMtime;
        } else {
          wmMtime = 0;
        }
      }
      if (w != LOST() && cfg.refusedKeepsParts) {
        IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
      } else {
        IndexComplete(key, IX_CANCEL, -1, 0, 0, removeKeys);
      }
      return w;
    }
    // complete_atomic_modification: the replaced head's manifest goes to
    // GC under its tail tag, unless keep_tail
    if (st.present && !keepTail) {
      foreach (o in st.manifest) {
        if (!(cfg.gcSparesHead && o in manifest)) {
          old += (o);
        }
      }
      SendGc(st.tailTag, old);
    }
    if (cfg.ixCompleteMayFail && $) {
      // UpdateIndex::complete fails before the op reaches the OSD
      if (cfg.ixFailReturnsErr) {
        // PR 74065: head_written is true. Leave pending op for dir-suggest,
        // skip complete_remove_objs, do not set meta.canceled, and return 500
        // so the client retries.
        fault = true;
        wmRc = ERR_INTERNAL_ERROR;
        return POST_COMMIT_ERR();
      }
      if (cfg.ixFailKeepsWrite) {
        // the pending op stays for a listing to repair. The entries the
        // write replaces are its own to remove (complete_remove_objs); this
        // cleanup is assumed to get through, or they would stay for a
        // bucket check
        if (sizeof(removeKeys) > 0) {
          IndexRemoveObjs(key, removeKeys);
        }
        fault = true;
        wmRc = OK;
        wmMtime = setMtime;
        return WRITTEN();
      }
      // done_cancel: the cancel may fail the same way; the caller then
      // undoes its write. The error is the bilog flush's: any errno, here
      // -EIO
      if ($) {
        IndexComplete(key, IX_CANCEL, -1, 0, 0, removeKeys);
      }
      fault = true;
      wmRc = EIO;
      return FAILED();
    }
    ixrc = IndexComplete(key, IX_ADD, 1, r.epoch, size, removeKeys);
    if (ixrc == EINVAL && cfg.lateCompleteRelinks) {
      Relink(key, r.epoch, false, removeKeys);
    }
    if (cfg.versioning != VER_OFF() && cfg.olhLinkMayFail && $) {
      // set_olh fails after the head write and index completion: the version
      // exists and is indexed, but is not linked as the current version
      MarkUnlinked(key);
      fault = true;
      if (cfg.ixFailReturnsErr) {
        wmRc = ERR_INTERNAL_ERROR;
        return POST_COMMIT_ERR();
      }
      wmRc = EIO;
      return FAILED();
    }
    wmRc = OK;
    wmMtime = setMtime;
    return WRITTEN();
  }

  // proposed: the pending op of this write is gone, dropped as expired
  // by a listing that may have read the head before the write. Run a
  // fresh index transaction for the key: prepare, read the head, and
  // complete from what it holds now. Like any write, a racing delete
  // either sees this pending op or is ordered by epoch. A re-link is
  // prompt: its own op does not expire.
  fun Relink(key: int, ownEpoch: int, isDel: bool, removeKeys: set[int]) {
    var h: tHead;
    var tag: int;
    var cat: int;
    tag = RELINK() + rid;
    IndexPrepareTag(key, tag);
    h = ReadHead(key);
    if (h.present) {
      cat = 1;
      if (isDel && !cfg.relinkSetsCategory) {
        cat = 0;
      }
      IndexCompleteAs(key, IX_ADD, 1, h.ver, h.writer, h.size, cat, removeKeys, tag);
    } else if (isDel) {
      IndexCompleteAs(key, IX_DEL, 1, ownEpoch, rid, 0, 1, removeKeys, tag);
    } else {
      IndexCompleteAs(key, IX_CANCEL, -1, 0, rid, 0, 1, removeKeys, tag);
    }
  }

  // Background::dedup_object: the target comes to share the source's
  // tail. The records are the scan's: each head's ETag, manifest and ref
  // tag (the tail tag).
  fun Dedup(src: int, tgt: int) {
    var s: tHead;
    var t: tHead;
    var got: set[int];
    var o: int;
    var g: int;
    var rc: tRc;
    s = ReadHead(src);
    t = ReadHead(tgt);
    if (!s.present || !t.present || s.etag != t.etag) {
      Respond(ECANCELED);
      return;
    }
    // src/rgw/driver/rados/rgw_dedup.cc:2278-2350, 2489: has_shared_tail_objects()
    // skips dedup if src and tgt already share any tail object (e.g., from CopyObject
    // or a prior dedup pass).
    foreach (o in s.manifest) {
      if (o in t.manifest) {
        Respond(ECANCELED);
        return;
      }
    }
    // inc_ref_count_by_manifest: the source's tail, under the target's tag
    foreach (o in s.manifest) {
      rc = RefGet(o, t.tailTag);
      if (rc != OK) {
        foreach (g in got) {
          rc = RefPut(g, t.tailTag);
        }
        Respond(ECANCELED);
        return;
      }
      got += (o);
    }
    // the source head, then the target head, each under cmpxattr on its
    // ETag and ref tag; a failure rolls the references back
    rc = HeadRewrite(src, s.etag, s.tailTag, false, default(set[int]), cfg.dedupRotatesIdTag, rid);
    if (rc == OK) {
      rc = HeadRewrite(tgt, t.etag, t.tailTag, true, s.manifest, cfg.dedupRotatesIdTag, rid);
    }
    if (rc != OK) {
      foreach (g in got) {
        rc = RefPut(g, t.tailTag);
      }
      Respond(ECANCELED);
      return;
    }
    // free_tail_objs_by_manifest: the target's old tail, at once, not
    // through GC
    foreach (o in t.manifest) {
      rc = RefPut(o, t.tailTag);
    }
    Respond(OK);
  }

  // PutObjectTagging (RGWPutObjTags, set_attrs): the head read, the index
  // op prepared, the tag set written under cmpxattr on the ID tag read with
  // a new ID tag, and the index op completed from the head read
  fun SetTags(key: int) {
    var st: tHead;
    var r: (rc: tRc, epoch: int);
    st = ReadHead(key);
    if (!st.present) {
      Respond(ENOENT);
      return;
    }
    IndexPrepare(key);
    send store, eHeadSetAttrs, (from = this, key = key, expectTag = st.tag, tags = rid, newTag = rid);
    receive {
      case eHeadWritten: (x: (rc: tRc, epoch: int)) { r = x; }
    }
    if (r.rc != OK) {
      IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
      Respond(r.rc);
      return;
    }
    if (IndexCompleteAs(key, IX_ADD, 1, r.epoch, st.writer, st.size, 1, default(set[int]), rid) == EINVAL &&
        cfg.lateCompleteRelinks) {
      Relink(key, r.epoch, false, default(set[int]));
    }
    Respond(OK);
  }

  fun HeadRewrite(key: int, etag: int, tailTag: int, setManifest: bool, manifest: set[int],
                  rotateTag: bool, newTag: int): tRc {
    var r: tRc;
    send store, eHeadRewrite, (from = this, key = key, etag = etag, tailTag = tailTag, setManifest = setManifest,
                               manifest = manifest, rotateTag = rotateTag, newTag = newTag);
    receive {
      case eDataDone: (x: tRc) { r = x; }
    }
    return r;
  }

  // RGWBucketReshard::do_reshard, with logrecord
  fun Reshard() {
    var src: (ix: map[int, tIx], mp: set[int]);
    var k: int;
    var o: int;
    ReshardOp(0);
    // the inventory: each source entry as listed, copied to the target
    src = ReshardList();
    foreach (k in keys(src.ix)) {
      if (src.ix[k].present) {
        ReshardPut(true, k, src.ix[k]);
      }
    }
    foreach (o in src.mp) {
      ReshardPut(false, o, default(tIx));
    }
    ReshardOp(1);  // in progress: client index ops block
    ReshardOp(2);  // the incremental pass over the logged entries
    ReshardOp(3);  // commit
    Respond(OK);
  }

  fun ReshardOp(step: int) {
    if (step == 0) {
      send store, eReshardStart, this;
    } else if (step == 1) {
      send store, eReshardBlock, this;
    } else if (step == 2) {
      send store, eReshardInc, this;
    } else {
      send store, eReshardCommit, this;
    }
    receive {
      case eIndexDone: (rc: tRc) { }
    }
  }

  fun ReshardList(): (ix: map[int, tIx], mp: set[int]) {
    var r: (ix: map[int, tIx], mp: set[int]);
    send store, eReshardList, this;
    receive {
      case eReshardEntries: (x: (ix: map[int, tIx], mp: set[int])) { r = x; }
    }
    return r;
  }

  fun ReshardPut(isMain: bool, id: int, e: tIx) {
    send store, eReshardPut, (from = this, isMain = isMain, id = id, e = e);
    receive {
      case eIndexDone: (rc: tRc) { }
    }
  }

  fun GetLayout(): int {
    var g: int;
    send store, eGetLayout, this;
    receive {
      case eLayout: (x: int) { g = x; }
    }
    return g;
  }

  // -ERR_BUSY_RESHARDING: block_while_resharding, then the new layout
  fun Rewait() {
    send store, eWaitLayout, this;
    receive {
      case eLayout: (x: int) { gen = x; }
    }
  }

  fun WRITTEN(): int { return 0; }
  fun LOST(): int { return 1; }
  fun FAILED(): int { return 2; }
  fun PRECOND(): int { return 3; }
  fun NOENT(): int { return 4; }
  fun REFUSED(): int { return 5; }
  fun POST_COMMIT_ERR(): int { return 6; }

  // RGWRados::Object::check_preconditions: If-Match (an ETag, or *) needs
  // a head, and its absence is -ENOENT, answered 404; another ETag, or a
  // head under If-None-Match: *, or a matching ETag under If-None-Match,
  // is answered 412
  fun Precondition(cond: tCond, st: tHead): tAns {
    if (cond.kind == C_IF_MATCH || cond.kind == C_IF_MATCH_ANY) {
      if (!st.present) {
        if (cfg.condPre63348MissingBug) {
          return A_PRECOND;
        }
        return A_NOTFOUND;
      }
      if (cond.kind == C_IF_MATCH && st.etag != cond.etag) {
        return A_PRECOND;
      }
    } else if (cond.kind == C_IF_NONE_MATCH_ANY && st.present) {
      return A_PRECOND;
    } else if (cond.kind == C_IF_NONE_MATCH) {
      if (cfg.condPre63348MissingBug && !st.present) {
        return A_PRECOND;
      }
      if (st.present && st.etag == cond.etag) {
        return A_PRECOND;
      }
    }
    return A_OK;
  }

  // done_cancel: what a write that lost the head race returns. Without a
  // condition every lost race is success. If-Match: * turns -ENOENT into
  // 412 and -ECANCELED into success; If-None-Match: * turns -EEXIST into
  // 412 and -ENOENT into success; under If-Match with an ETag the error
  // stands: -ENOENT is 404 NoSuchKey, and -ECANCELED, which has no S3
  // error, 500 UnknownError (rgw_rados.cc:3736-3768). With condLossFails,
  // each lost race that its condition does not refuse is 409
  // ConditionalRequestConflict. Non-* If-None-Match leaks raw errnos unless
  // condIfNoneMatchEtagFix maps them to 409 ConditionalRequestConflict.
  fun LostRc(cond: tCond, rc: tRc): tRc {
    if (cond.kind == C_NONE) {
      return OK;
    }
    if (cond.kind == C_IF_MATCH_ANY) {
      if (rc == ENOENT) {
        return ERR_PRECONDITION_FAILED;
      }
      if (rc == ECANCELED) {
        return Conflict();
      }
      return rc;
    }
    if (cond.kind == C_IF_NONE_MATCH_ANY) {
      if (rc == EEXIST) {
        return ERR_PRECONDITION_FAILED;
      }
      if (rc == ENOENT) {
        return Conflict();
      }
      return rc;
    }
    if (cond.kind == C_IF_NONE_MATCH) {
      if (cfg.condIfNoneMatchEtagFix) {
        return ERR_CONDITIONAL_REQUEST_CONFLICT;
      }
      return rc;
    }
    if (rc == ECANCELED && cfg.condLossFails) {
      return ERR_CONDITIONAL_REQUEST_CONFLICT;
    }
    return rc;
  }

  // a lost race that done_cancel answers as success on main
  fun Conflict(): tRc {
    if (cfg.condLossFails) {
      return ERR_CONDITIONAL_REQUEST_CONFLICT;
    }
    return OK;
  }

  // write_meta's outcome for what done_cancel returns
  fun LostAs(rc: tRc): int {
    if (rc == OK) {
      return LOST();
    }
    if (rc == ERR_PRECONDITION_FAILED) {
      return PRECOND();
    }
    if (rc == ENOENT) {
      return NOENT();
    }
    return REFUSED();
  }

  // cls_bucket_list_ordered: an entry with pending ops, or not marked as
  // existing, goes through check_disk_state, which reads the head and
  // suggests an update from it, or a removal
  fun ListBucket() {
    var tick: int;
    var k: int;
    var e: tIx;
    var h: tHead;
    var o: int;
    k = 1;
    while (k <= 2) {
      e = ListEntry(k);
      if (e.present && (!e.listed || sizeof(e.pending) > 0)) {
        tick = Clock();
        h = ReadHead(k);
        if (h.present && h.upload != 0) {
          // a multipart head's parts leave the multipart namespace
          foreach (o in h.manifest) {
            MpIndexDel(o);
          }
        }
        Suggest(k, !h.present, h, e.iver, tick);
      }
      k = k + 1;
    }
    Respond(OK);
  }

  // proposed: a keep_tail rewrite guarded on the head it read before, so
  // it lands only over that head
  fun WriteHeadOver(key: int, st: tHead, manifest: set[int], etag: int, upload: int, tailTag: int,
                     size: int): int {
    return WriteHeadOverGuarded(key, st, manifest, etag, upload, tailTag, size, false);
  }

  fun WriteHeadOverGuarded(key: int, st: tHead, manifest: set[int], etag: int, upload: int, tailTag: int,
                           size: int, guardNoShared: bool): int {
    var nh: tHead;
    var r: (rc: tRc, epoch: int);
    nh = (present = true, tag = rid, tailTag = tailTag, manifest = manifest, writer = rid, etag = etag,
          upload = upload, size = size, ver = 0, meta = wMeta, tags = wTags, mtime = st.mtime,
          sharedManifest = st.sharedManifest, tailPool = st.tailPool);
    IndexPrepare(key);
    r = HeadWriteEx(key, true, st.tag, false, guardNoShared, nh);
    if (r.rc != OK) {
      IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
      return LOST();
    }
    if (cfg.ixCompleteMayFail && $) {
      fault = true;
      if (cfg.ixFailReturnsErr) {
        wmRc = ERR_INTERNAL_ERROR;
        return POST_COMMIT_ERR();
      }
      if (cfg.ixFailKeepsWrite) {
        wmRc = OK;
        return WRITTEN();
      }
      if ($) {
        IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
      }
      wmRc = EIO;
      return FAILED();
    }
    if (IndexComplete(key, IX_ADD, 1, r.epoch, size, default(set[int])) == EINVAL && cfg.lateCompleteRelinks) {
      Relink(key, r.epoch, false, default(set[int]));
    }
    return WRITTEN();
  }

  // MultipartObjectProcessor
  fun UploadPart(u: int, num: int, etag: int) {
    var prefix: int;
    var obj: int;
    var rc: tRc;
    var written: set[int];
    // process_first_chunk: the part head is created exclusively; if the
    // part was uploaded before, under a random prefix
    prefix = u;
    rc = CreateExcl(OBJ(prefix, num));
    if (rc == EEXIST) {
      prefix = RANDPREFIX(rid);
      rc = CreateExcl(OBJ(prefix, num));
      assert rc == OK, "a random part prefix collided";
    }
    obj = OBJ(prefix, num);
    written += (obj);
    // the part head's write_meta: its entry in the multipart namespace
    MpIndexAdd(obj);
    rc = PartUpdate(u, num, (prefix = prefix, etag = etag, past = default(set[int])));
    if (rc != OK) {
      // ~RadosWriter removes the part head, through the index.
      // MultipartObjectProcessor::complete answers -ENOENT, the upload
      // gone, as NoSuchUpload; any other error stands, such as -EEXIST
      // when the prefix is one of the part's past prefixes
      // (rgw_putobj_processor.cc:648, cls_rgw.cc:5119)
      DeleteInline(written);
      MpIndexDel(obj);
      Respond(NoUpload(rc));
      return;
    }
    Respond(OK);
  }

  // RGWCompleteMultipart::execute
  fun CompleteMultipart(u: int, list: map[int, int], cond: tCond) {
    var m: (rc: tRc, ver: int);
    var lp: (rc: tRc, parts: map[int, tPart]);
    var h: tHead;
    var ver: int;
    var num: int;
    var pt: tPart;
    var done: set[int];
    var processed: map[int, set[int]];
    var hist: (chain: set[int], ixKeys: set[int], done: set[int]);
    var manifest: set[int];
    var removeKeys: set[int];
    var chain: set[int];
    var w: int;
    var i: int;
    var rc: tRc;
    var k: int;
    var mk: (rc: tRc, mark: int, slot: int);
    var hchain: set[int];
    var slot: int;
    var firstPart: int;
    var skipGc: bool;
    var recovered: bool;
    var o: int;
    var pnum: int;
    var ppref: int;
    var pset: set[int];
    var recChain: set[int];
    var recRemoveKeys: set[int];
    var writeCond: tCond;

    // the version instance this completion writes (gen_rand_obj_instance_name)
    slot = Slot(MPKEY());
    // the lock keeps racing completions and aborts off the parts
    m = TryLock(u);
    if (m.rc == ENOENT) {
      // check_previously_completed: the head's ETag against the list's.
      // Bug on main (src/rgw/rgw_op.cc:7949, 8145): bypasses if_match / if_nomatch
      // preconditions and returns 200 OK even when conditional headers are present.
      if (!(cfg.completeReplayChecksCond && cond.kind != C_NONE)) {
        h = ReadCurrent(MPKEY());
        if (h.present && h.etag == MPETAG(list)) {
          if (cfg.replayAnswersEtag) {
            announce mCompleted, (rid = rid, etag = h.etag, want = MPETAG(list));
          } else {
            announce mCompleted, (rid = rid, etag = 0, want = MPETAG(list));
          }
          Respond(OK);
          return;
        }
      }
      uploadMissing = true;
      // Bug (#75534 / PR #16732 -> fix #68186): -ENOENT from try_lock on a
      // missing/aborted upload fell through to 500 InternalError instead of 404 NoSuchUpload
      if (cfg.completeEnoentReturns500) {
        Respond(ERR_INTERNAL_ERROR);
        return;
      }
      Respond(ERR_NO_SUCH_UPLOAD);
      return;
    }
    if (m.rc != OK) {
      Respond(ERR_INTERNAL_ERROR);  // "This multipart completion is already in progress"
      return;
    }
    m = GetAttrs(u);
    if (m.rc != OK) {
      // get_obj_attrs's error stands: the meta object gone since the lock
      // was taken is -ENOENT, answered 404 NoSuchKey (rgw_op.cc:7738)
      Finish(u, m.rc);
      return;
    }
    ver = m.ver;
    if (!IsLocked(u)) {
      Finish(u, ERR_INTERNAL_ERROR);  // lock renewal failed
      return;
    }
    if (Records() && !cfg.mpRecover75026) {
      // Real PR 72103 runs list_parts (including cleanup_part_history!)
      // BEFORE set_completion_record() / checking RGW_ATTR_MP_COMPLETION_TAG.
      // (Only the old pre-PR-72103 model checked GetMark before ListParts.)
    }

    // RadosMultipartUpload::complete: the parts must be the list's. It
    // checks each part, then sends its past prefixes to GC
    // (cleanup_part_history), in part order: a part refused after the
    // first leaves the history of those before it collected, while the
    // meta object still lists it
    lp = ListParts(u);
    if (lp.rc != OK) {
      Finish(u, NoUpload(lp.rc));
      return;
    }
    if (sizeof(lp.parts) != sizeof(list)) {
      Finish(u, ERR_INVALID_PART);
      return;
    }
    num = 1;
    while (num <= 3) {
      if (num in list) {
        if (!(num in lp.parts) || lp.parts[num].etag != list[num]) {
          Finish(u, ERR_INVALID_PART);
          return;
        }
        pt = lp.parts[num];
        if (firstPart == 0) {
          firstPart = OBJ(pt.prefix, num);
        }
        manifest += (OBJ(pt.prefix, num));
        removeKeys += (OBJ(pt.prefix, num));
        done = default(set[int]);
        done += (pt.prefix);
        hist = History(num, pt, done);
        if (cfg.historyAfterHead) {
          foreach (k in hist.chain) {
            hchain += (k);
          }
        } else {
          SendGc(UPLOADTAG(u), hist.chain);
        }
        foreach (k in hist.ixKeys) {
          removeKeys += (k);
        }
        processed[num] = hist.done;
      }
      num = num + 1;
    }
    if (cfg.mpRecover75026) {
      // PR 75026: atomic lock assert + cmpxattr on RGW_ATTR_MP_COMPLETION_TAG
      rc = MetaMarkCas(u, true, 0, rid, slot);
      if (rc == ECANCELED) {
        mk = GetMark(u);
        if (mk.rc != OK) {
          Finish(u, NoUpload(mk.rc));
          return;
        }
        if (mk.mark == 0) {
          Finish(u, EBUSY);
          return;
        }
        if (mk.mark < 0) {
          Finish(u, ERR_NO_SUCH_UPLOAD);
          return;
        }
        // check_completed: head must still carry the recorded tag and matching ETag
        h = ReadHead(mk.slot);
        if (MarkMatches(h, mk.mark) && h.etag == MPETAG(list)) {
          // replace processed_prefixes with the prefixes committed in h.manifest
          processed = default(map[int, set[int]]);
          foreach (o in h.manifest) {
            pnum = o % 10;
            ppref = o / 10;
            pset = default(set[int]);
            if (pnum in processed) {
              pset = processed[pnum];
            }
            pset += (ppref);
            processed[pnum] = pset;
          }
          if (cfg.recoverSendsFilteredHistory) {
            // PR #72116 x #75026 fix: filter listed prefixes (current + past)
            // against live head manifest; GC and unlink everything uncommitted
            recChain = default(set[int]);
            recRemoveKeys = default(set[int]);
            foreach (pnum in keys(lp.parts)) {
              pt = lp.parts[pnum];
              pset = default(set[int]);
              if (pnum in processed) {
                pset = processed[pnum];
              }
              if (!(OBJ(pt.prefix, pnum) in h.manifest)) {
                recChain += (OBJ(pt.prefix, pnum));
                recRemoveKeys += (OBJ(pt.prefix, pnum));
                pset += (pt.prefix);
              } else if (cfg.recoverRemovesAllParts) {
                recRemoveKeys += (OBJ(pt.prefix, pnum));
              }
              foreach (ppref in pt.past) {
                if (!(OBJ(ppref, pnum) in h.manifest)) {
                  recChain += (OBJ(ppref, pnum));
                  recRemoveKeys += (OBJ(ppref, pnum));
                  pset += (ppref);
                } else if (cfg.recoverRemovesAllParts) {
                  recRemoveKeys += (OBJ(ppref, pnum));
                }
              }
              processed[pnum] = pset;
            }
            SendGc(UPLOADTAG(u), recChain);
          }
          recovered = true;
        } else {
          rc = CheckDeleted(firstPart);
          if (rc != OK) {
            Finish(u, rc);
            return;
          }
          rc = MetaMarkCas(u, true, mk.mark, rid, slot);
          if (rc != OK) {
            Finish(u, EBUSY);
            return;
          }
        }
      } else if (rc != OK) {
        Finish(u, NoUpload(rc));
        return;
      }
      if (!recovered && cfg.completeMayCrash && $) {
        Crash();  // after the record, before the head write
        return;
      }
    } else if (Records()) {
      // Real PR 72103: set_completion_record() uses cmpxattr(empty) -> setxattr(tag, instance)
      // AFTER list_parts() and cleanup_part_history()!
      rc = MetaMarkCas(u, false, 0, rid, slot);
      if (rc == ECANCELED) {
        mk = GetMark(u);
        if (mk.rc != OK) {
          Finish(u, NoUpload(mk.rc));
          return;
        }
        if (mk.mark == 0) {
          Finish(u, EBUSY);
          return;
        }
        if (mk.mark < 0) {
          Finish(u, ERR_NO_SUCH_UPLOAD);
          return;
        }
        h = MarkedHead(mk.slot);
        if (!MarkMatches(h, mk.mark) || h.etag != MPETAG(list)) {
          Finish(u, ERR_NO_SUCH_UPLOAD);
          return;
        }
        if (cfg.recoverSendsFilteredHistory) {
          processed = default(map[int, set[int]]);
          foreach (o in h.manifest) {
            pnum = o % 10;
            ppref = o / 10;
            pset = default(set[int]);
            if (pnum in processed) {
              pset = processed[pnum];
            }
            pset += (ppref);
            processed[pnum] = pset;
          }
          recChain = default(set[int]);
          recRemoveKeys = default(set[int]);
          foreach (pnum in keys(lp.parts)) {
            pt = lp.parts[pnum];
            pset = default(set[int]);
            if (pnum in processed) {
              pset = processed[pnum];
            }
            if (!(OBJ(pt.prefix, pnum) in h.manifest)) {
              recChain += (OBJ(pt.prefix, pnum));
              recRemoveKeys += (OBJ(pt.prefix, pnum));
              pset += (pt.prefix);
            } else if (cfg.recoverRemovesAllParts) {
              recRemoveKeys += (OBJ(pt.prefix, pnum));
            }
            foreach (ppref in pt.past) {
              if (!(OBJ(ppref, pnum) in h.manifest)) {
                recChain += (OBJ(ppref, pnum));
                recRemoveKeys += (OBJ(ppref, pnum));
                pset += (ppref);
              } else if (cfg.recoverRemovesAllParts) {
                recRemoveKeys += (OBJ(ppref, pnum));
              }
            }
            processed[pnum] = pset;
          }
          SendGc(UPLOADTAG(u), recChain);
        }
        // Returns 0 from RadosMultipartUpload::complete() into
        // RGWCompleteMultipart::execute(), which deletes meta_obj (with
        // cleanup_orphaned_parts() on -ECANCELED).
        recovered = true;
      } else if (rc != OK) {
        Finish(u, NoUpload(rc));
        return;
      }
      if (!recovered && cfg.completeMayCrash && $) {
        Crash();  // after the record, before the head write
        return;
      }
    }
    if (!recovered) {
      // Bug (#73076 / PR #3160 -> fix #64830): CompleteMultipartUpload dropped
      // If-Match / If-None-Match preconditions before calling write_meta()
      writeCond = cond;
      if (cfg.mpCompleteDropsCond) {
        writeCond = default(tCond);
      }
      w = WriteMeta(slot, manifest, MPETAG(list), u, removeKeys, rid, false, sizeof(manifest), writeCond);
      if (w != WRITTEN() && w != LOST()) {
        // RadosMultipartUpload::complete returns the error: the meta
        // object stays, and complete() releases the lock. A write refused
        // before it reached the head clears its record, so that a retry can
        // still complete the upload. Note: PR 72103/75026 currently check
        // (ret != -ETIMEDOUT), which also clears the mark on PR 74065's
        // -ERR_INTERNAL_ERROR (POST_COMMIT_ERR) unless markClearChecksHeadWritten!
        if ((w != FAILED() || (cfg.retryOlderHead && wmRc != ETIMEDOUT)) &&
            !(w == POST_COMMIT_ERR() && cfg.markClearChecksHeadWritten)) {
          if (cfg.mpRecover75026) {
            MetaMarkCas(u, false, rid, 0, 0);
          } else if (Records()) {
            MetaMark(u, 0, 0);
          }
        }
        Unlock(u);
        Respond(wmRc);
        return;
      }
      if (cfg.historyAfterHead) {
        if (cfg.completeMayCrash && $) {
          Crash();  // after head write, before send_part_history()
          return;
        }
        // proposed: the history goes to GC once the head is written
        SendGc(UPLOADTAG(u), hchain);
      }
      if (w == LOST() && cfg.loserGcsParts) {
        if (cfg.loserChecksLiveHead) {
          // PR 72098 (aa810a6085c): re-read the live head (follow_olh=false)
          // and skip GC if it still references any of these parts
          h = ReadHead(slot);
          skipGc = false;
          if (h.present) {
            foreach (k in manifest) {
              if (k in h.manifest) {
                skipGc = true;
              }
            }
          }
          if (!skipGc) {
            SendGc(UPLOADTAG(u), manifest);
          }
        } else {
          SendGc(UPLOADTAG(u), manifest);
        }
      }
      if (cfg.completeMayCrash && $) {
        Crash();
        return;
      }
    }

    // delete the meta object, which releases the lock. A part upload
    // that raced the completion makes that -ECANCELED: GC its part and
    // try again.
    if (recovered && cfg.recoverSendsFilteredHistory) {
      removeKeys = recRemoveKeys;
    } else {
      removeKeys = default(set[int]);
    }
    i = 0;
    while (i < 3) {
      if (cfg.metaDeleteMayFail && $) {
        rc = EIO;
      } else {
        rc = MetaDelete(u, VerCheck(ver), removeKeys);
      }
      if (rc != ECANCELED || i == 2) {
        break;  // any error is only logged
      }
      m = GetAttrs(u);
      if (m.rc != OK) {
        break;
      }
      ver = m.ver;
      // cleanup_orphaned_parts
      lp = ListParts(u);
      if (lp.rc == OK) {
        chain = default(set[int]);
        foreach (num in keys(lp.parts)) {
          pt = lp.parts[num];
          done = default(set[int]);
          if (num in processed) {
            done = processed[num];
          }
          if (!(pt.prefix in done)) {
            chain += (OBJ(pt.prefix, num));
            removeKeys += (OBJ(pt.prefix, num));
          }
          hist = History(num, pt, done);
          SendGc(UPLOADTAG(u), hist.chain);
          foreach (k in hist.ixKeys) {
            removeKeys += (k);
          }
          processed[num] = hist.done;
        }
        SendGc(UPLOADTAG(u), chain);
      }
      i = i + 1;
    }
    // If recovered an already-completed upload under a conditional request,
    // meta_obj + parts have been cleaned up above; do not bypass preconditions
    // by answering 200 OK (same bug class as check_previously_completed).
    if (recovered && cfg.completeReplayChecksCond && cond.kind != C_NONE) {
      Finish(u, ERR_NO_SUCH_UPLOAD);
      return;
    }
    // the ETag set on the object's attrs by upload->complete()
    announce mCompleted, (rid = rid, etag = MPETAG(list), want = MPETAG(list));
    Finish(u, OK);
  }

  // cleanup_part_history: a part's past prefixes go to GC and their
  // entries out of the index, skipping those processed already
  fun History(num: int, pt: tPart, done: set[int]): (chain: set[int], ixKeys: set[int], done: set[int]) {
    var r: (chain: set[int], ixKeys: set[int], done: set[int]);
    var pp: int;
    r.done = done;
    foreach (pp in pt.past) {
      if (!(pp in r.done) || !cfg.historySkipsProcessed) {
        r.done += (pp);
        r.ixKeys += (OBJ(pp, num));
        r.chain += (OBJ(pp, num));
      }
    }
    return r;
  }

  // RGWAbortMultipart::execute and the lifecycle's abort, around
  // RadosMultipartUpload::abort
  fun Abort(u: int, takeLock: bool) {
    var m: (rc: tRc, ver: int);
    var lp: (rc: tRc, parts: map[int, tPart]);
    var h: tHead;
    var num: int;
    var pt: tPart;
    var done: set[int];
    var processed: map[int, set[int]];
    var hist: (chain: set[int], ixKeys: set[int], done: set[int]);
    var removeKeys: set[int];
    var chain: set[int];
    var i: int;
    var rc: tRc;
    var k: int;
    var mk: (rc: tRc, mark: int, slot: int);
    if (takeLock) {
      m = TryLock(u);
      if (m.rc != OK) {
        // -ENOENT is NoSuchUpload; -EBUSY, a completion holding the lock,
        // 503 ServiceUnavailable
        Respond(NoUpload(m.rc));
        return;
      }
    }
    if (cfg.mpRecover75026 || Records()) {
      // Both PR 72103 and PR 75026 flag upload as ABORTED (-1) under
      // cmpxattr(empty); if already tagged (or deleted), return NoSuchUpload.
      rc = MetaMarkCas(u, cfg.mpRecover75026 && takeLock, 0, -1, 0);
      if (rc != OK) {
        if (takeLock) {
          Unlock(u);
        }
        Respond(ERR_NO_SUCH_UPLOAD);
        return;
      }
    }
    i = 0;
    while (i < 3) {
      m = GetAttrs(u);
      if (m.rc != OK) {
        rc = m.rc;
        break;
      }
      lp = ListParts(u);
      if (lp.rc != OK) {
        rc = lp.rc;
        break;
      }
      if (Records() && !cfg.mpRecover75026) {
        mk = GetMark(u);
        if (mk.rc == OK && mk.mark > 0) {
          h = MarkedHead(mk.slot);
          if (MarkMatches(h, mk.mark)) {
            // the upload was completed: its parts are the head's
            foreach (num in keys(lp.parts)) {
              removeKeys += (OBJ(lp.parts[num].prefix, num));
            }
            rc = MetaDelete(u, VerCheck(m.ver), removeKeys);
            break;
          }
        }
      }
      if (cfg.gcSparesHead) {
        h = ReadHead(MPKEY());
      }
      chain = default(set[int]);
      foreach (num in keys(lp.parts)) {
        pt = lp.parts[num];
        done = default(set[int]);
        if (num in processed) {
          done = processed[num];
        }
        if (!(pt.prefix in done)) {
          done += (pt.prefix);
          if (!(cfg.gcSparesHead && h.present && OBJ(pt.prefix, num) in h.manifest)) {
            chain += (OBJ(pt.prefix, num));
          }
          removeKeys += (OBJ(pt.prefix, num));
          hist = History(num, pt, done);
          SendGc(UPLOADTAG(u), hist.chain);
          foreach (k in hist.ixKeys) {
            removeKeys += (k);
          }
          done = hist.done;
        }
        processed[num] = done;
      }
      SendGc(UPLOADTAG(u), chain);
      rc = MetaDelete(u, VerCheck(m.ver), removeKeys);
      if (rc != ECANCELED) {
        break;
      }
      i = i + 1;
    }
    if (takeLock) {
      Unlock(u);
    }
    Respond(NoUpload(rc));
  }

  // the head slot a write of key goes to: a new version instance if
  // versioning is enabled, else the key's null instance
  fun Slot(key: int): int {
    if (cfg.versioning == VER_ENABLED()) {
      return VKEY(key, rid);
    }
    return key;
  }

  // a completion records its tag: MV_SKIP() does so only in a bucket
  // that was never versioned
  fun Records(): bool {
    return cfg.completionMark && (cfg.versioning == VER_OFF() || cfg.markVersioned != MV_SKIP());
  }

  // the head a record is checked against
  fun MarkedHead(slot: int): tHead {
    if (cfg.markVersioned == MV_INSTANCE()) {
      return ReadHead(slot);
    }
    return ReadCurrent(MPKEY());
  }

  fun MarkMatches(h: tHead, mark: int): bool {
    if (!h.present) {
      return false;
    }
    if (cfg.checkTailTag) {
      return h.tailTag == mark;
    }
    return h.tag == mark;
  }

  fun VerCheck(ver: int): int {
    if (cfg.metaVersionCheck) {
      return ver;
    }
    return -1;
  }

  // RGWCompleteMultipart::complete: unlock if still held, and answer
  fun Finish(u: int, rc: tRc) {
    Unlock(u);
    Respond(rc);
  }

  // -ENOENT from the meta object is the upload gone
  fun NoUpload(rc: tRc): tRc {
    if (rc == ENOENT) {
      return ERR_NO_SUCH_UPLOAD;
    }
    return rc;
  }

  // RGW<Op>_ObjStore_S3::send_response: op_ret, answered through
  // rgw_http_s3_errors. DeleteObject answers -ENOENT as success, and
  // success as 204 (rgw_rest_s3.cc:3897-3900), as does
  // AbortMultipartUpload; with condDelNoKey a conditional DeleteObject
  // answers -ENOENT as 404 NoSuchKey
  fun Respond(opRet: tRc) {
    var rc: tRc;
    var a: tAnswer;
    rc = opRet;
    if (kind == R_DELETE && rc == ENOENT && !(cfg.condDelNoKey && cond.kind != C_NONE)) {
      rc = OK;
    }
    if (rc == OK) {
      a = (status = 200, code = S3_NONE);
      if (kind == R_DELETE || kind == R_ABORT || kind == R_LC_ABORT) {
        a.status = 204;
      }
    } else {
      a = S3Error(rc);
    }
    send store, eFinished, rid;
    announce mAnswered, (rid = rid, ok = rc == OK);
    announce mReply, (rid = rid, ans = AnsOf(a));
    announce mResponse, (rid = rid, kind = kind, cond = cond, changed = changed, fault = fault,
                         uploadMissing = uploadMissing, ans = a);
    send driver, eDone, (rid = rid, crashed = false, out = 0);
  }

  // #73348 (PR #8679 -> fix #65772): RadosBucket::remove_bypass_gc deletes
  // object tail objects inline. Before #65772 it used raw cls_rgw_remove_obj,
  // bypassing cls_refcount and corrupting copied objects sharing the tail.
  fun DeleteBypassGc(key: int) {
    var st: tHead;
    var r: (rc: tRc, epoch: int);
    var o: int;
    var rc: tRc;
    st = ReadHead(key);
    if (!st.present) {
      Respond(OK);
      return;
    }
    IndexPrepare(key);
    r = HeadRemove(key, cfg.deleteGuard, st.tag);
    if (r.rc == OK) {
      if (IndexComplete(key, IX_DEL, 1, r.epoch, 0, default(set[int])) == EINVAL && cfg.lateCompleteRelinks) {
        Relink(key, r.epoch, true, default(set[int]));
      }
      foreach (o in st.manifest) {
        if (cfg.bypassGcUsesRefcount) {
          rc = RefPut(o, st.tailTag);
        } else {
          RemoveTailRaw(o);
        }
      }
      Respond(OK);
      return;
    }
    IndexComplete(key, IX_CANCEL, -1, 0, 0, default(set[int]));
    Respond(OK);
  }

  // #74060 & #81780 (PR #50148 -> fixes #65194, #72710): RGWRados::Object::Read::prepare
  // with partNumber=N calls get_part_obj_state() to read part N's head object.
  fun GetPart(key: int, num: int) {
    var h: tHead;
    var partObj: int;
    var o: int;
    var lookupPool: int;
    var ph: (present: bool, etag: int);
    var retEtag: int;
    h = ReadCurrent(key);
    if (!h.present) {
      Respond(ENOENT);
      return;
    }
    partObj = 0;
    foreach (o in h.manifest) {
      if (h.upload != 0 && o % 10 == num) {
        partObj = o;
      }
    }
    if (partObj == 0) {
      Respond(ERR_INVALID_PART);
      return;
    }
    if (cfg.partLookupUsesTailPool) {
      lookupPool = h.tailPool;
    } else {
      lookupPool = 0;  // bucket default placement pool (#81780)
    }
    ph = ReadPartHead(partObj, lookupPool);
    if (!ph.present) {
      announce mPartRead, (rid = rid, key = key, num = num, rc = ERR_INVALID_PART,
                           gotEtag = 0, wantEtag = h.etag, validMpu = true);
      Respond(ERR_INVALID_PART);
      return;
    }
    if (cfg.getPartPreservesObjEtag) {
      retEtag = h.etag;
    } else {
      retEtag = ph.etag;  // overwritten by part head's own ETag (#74060)
    }
    announce mPartRead, (rid = rid, key = key, num = num, rc = OK,
                         gotEtag = retEtag, wantEtag = h.etag, validMpu = true);
    Respond(OK);
  }

  // #74207 (PR #42404 -> fix #66623): paginated rgw_bi_list_op across Low-Plain,
  // Instance, OLH, and High-Plain regions with page size 1.
  fun BiList() {
    var marker: int;
    var steps: int;
    var r: (hasEntry: bool, item: int, truncated: bool);
    marker = 0;
    steps = 0;
    while (steps < 10) {
      send store, eBiListPage, (from = this, marker = marker);
      receive {
        case eBiListResp: (x: (hasEntry: bool, item: int, truncated: bool)) { r = x; }
      }
      if (!r.hasEntry) {
        break;
      }
      announce mBiListStep, (rid = rid, prevMarker = marker, nextEntry = r.item);
      marker = r.item;
      steps = steps + 1;
      if (!r.truncated) {
        break;
      }
    }
    Respond(OK);
  }

  // RGW dies: no answer, and the lock it holds expires
  fun Crash() {
    send store, eCrashed, rid;
    announce mCrashed, rid;
    send driver, eDone, (rid = rid, crashed = true, out = 0);
  }

  // RADOS ops

  fun ReadHead(key: int): tHead {
    var h: tHead;
    send store, eReadHead, (from = this, key = key);
    receive {
      case eHeadRead: (x: tHead) { h = x; }
    }
    return h;
  }

  fun ReadCurrent(key: int): tHead {
    var h: tHead;
    send store, eReadCurrent, (from = this, key = key);
    receive {
      case eHeadRead: (x: tHead) { h = x; }
    }
    return h;
  }

  fun HeadWrite(key: int, guard: bool, expectTag: int, excl: bool, nh: tHead): (rc: tRc, epoch: int) {
    return HeadWriteEx(key, guard, expectTag, excl, false, nh);
  }

  fun HeadWriteEx(key: int, guard: bool, expectTag: int, excl: bool, guardNoShared: bool,
                  nh: tHead): (rc: tRc, epoch: int) {
    var r: (rc: tRc, epoch: int);
    send store, eHeadWrite, (from = this, key = key, guard = guard, expectTag = expectTag, excl = excl,
                             guardNoShared = guardNoShared, head = nh);
    receive {
      case eHeadWritten: (x: (rc: tRc, epoch: int)) { r = x; }
    }
    if (r.rc == OK) {
      changed = true;
    }
    return r;
  }

  fun HeadRemove(key: int, guard: bool, expectTag: int): (rc: tRc, epoch: int) {
    var r: (rc: tRc, epoch: int);
    send store, eHeadRemove, (from = this, key = key, guard = guard, expectTag = expectTag, rid = rid);
    receive {
      case eHeadWritten: (x: (rc: tRc, epoch: int)) { r = x; }
    }
    if (r.rc == OK) {
      changed = true;
    }
    return r;
  }

  fun WriteData(objs: set[int]) {
    send store, eWriteData, (from = this, objs = objs);
    receive {
      case eDataDone: (rc: tRc) { }
    }
  }

  fun CreateExcl(obj: int): tRc {
    var r: tRc;
    send store, eCreateExcl, (from = this, obj = obj);
    receive {
      case eDataDone: (rc: tRc) { r = rc; }
    }
    return r;
  }

  fun DeleteInline(objs: set[int]) {
    send store, eDeleteInline, (from = this, objs = objs);
    receive {
      case eDataDone: (rc: tRc) { }
    }
  }

  fun SendGc(tag: int, objs: set[int]) {
    if (sizeof(objs) == 0) {
      return;
    }
    send store, eSendGc, (from = this, tag = tag, objs = objs);
    receive {
      case eDataDone: (rc: tRc) { }
    }
  }

  fun RefGet(obj: int, tag: int): tRc {
    var r: tRc;
    send store, eRefGet, (from = this, obj = obj, tag = tag);
    receive {
      case eDataDone: (rc: tRc) { r = rc; }
    }
    return r;
  }

  fun RefPut(obj: int, tag: int): tRc {
    var r: tRc;
    send store, eRefPut, (from = this, obj = obj, tag = tag);
    receive {
      case eDataDone: (rc: tRc) { r = rc; }
    }
    return r;
  }

  fun RemoveTailRaw(obj: int) {
    send store, eRemoveTailRaw, (from = this, obj = obj);
    receive {
      case eDataDone: (rc: tRc) { }
    }
  }

  fun ReadPartHead(obj: int, pool: int): (present: bool, etag: int) {
    var r: (present: bool, etag: int);
    send store, eReadPartHead, (from = this, obj = obj, pool = pool);
    receive {
      case ePartHeadRead: (x: (present: bool, etag: int)) { r = x; }
    }
    return r;
  }

  fun IndexPrepare(key: int) {
    IndexPrepareTag(key, rid);
  }

  fun IndexPrepareTag(key: int, tag: int) {
    var r: tRc;
    r = EBUSY;
    while (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
      send store, eIndexPrepare, (from = this, gen = gen, key = key, tag = tag);
      receive {
        case eIndexDone: (rc: tRc) { r = rc; }
      }
      if (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
        Rewait();
      }
    }
  }

  // UpdateIndex::complete_remove_objs: a cancel without a tag
  fun IndexRemoveObjs(key: int, removeKeys: set[int]) {
    var r: tRc;
    r = EBUSY;
    while (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
      send store, eIndexComplete, (from = this, gen = gen, key = key, op = IX_CANCEL, tag = 0, pool = -1,
                                   epoch = 0, writer = rid, size = 0, category = 0, removeKeys = removeKeys);
      receive {
        case eIndexDone: (rc: tRc) { r = rc; }
      }
      if (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
        Rewait();
      }
    }
  }

  fun IndexComplete(key: int, op: tIxOp, pool: int, epoch: int, size: int, removeKeys: set[int]): tRc {
    return IndexCompleteAs(key, op, pool, epoch, rid, size, 1, removeKeys, rid);
  }

  fun IndexCompleteAs(key: int, op: tIxOp, pool: int, epoch: int, writer: int, size: int, category: int,
                      removeKeys: set[int], tag: int): tRc {
    var r: tRc;
    r = EBUSY;
    while (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
      send store, eIndexComplete, (from = this, gen = gen, key = key, op = op, tag = tag, pool = pool,
                                   epoch = epoch, writer = writer, size = size, category = category,
                                   removeKeys = removeKeys);
      receive {
        case eIndexDone: (rc: tRc) { r = rc; }
      }
      if (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
        Rewait();
      }
    }
    return r;
  }

  fun ListEntry(key: int): tIx {
    var e: tIx;
    send store, eListEntry, (from = this, key = key);
    receive {
      case eIxEntry: (x: tIx) { e = x; }
    }
    return e;
  }

  // cls_rgw_suggest_changes is sent and not retried
  fun Clock(): int {
    var c: int;
    send store, eClock, this;
    receive {
      case eClockIs: (n: int) { c = n; }
    }
    return c;
  }

  fun Suggest(key: int, remove: bool, h: tHead, iverSeen: int, readTick: int) {
    send store, eSuggest, (from = this, gen = gen, key = key, remove = remove, head = h, iverSeen = iverSeen,
                           readTick = readTick);
    receive {
      case eIndexDone: (rc: tRc) { }
    }
  }

  fun MpIndexAdd(key: int) {
    var r: tRc;
    r = EBUSY;
    while (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
      send store, eMpIndexAdd, (from = this, gen = gen, key = key);
      receive {
        case eIndexDone: (rc: tRc) { r = rc; }
      }
      if (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
        Rewait();
      }
    }
  }

  fun MpIndexDel(key: int) {
    var r: tRc;
    r = EBUSY;
    while (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
      send store, eMpIndexDel, (from = this, gen = gen, key = key);
      receive {
        case eIndexDone: (rc: tRc) { r = rc; }
      }
      if (r == EBUSY || (r == ENOENT && cfg.guardReshardRetriesEnoent)) {
        Rewait();
      }
    }
  }

  fun TryLock(u: int): (rc: tRc, ver: int) {
    var r: (rc: tRc, ver: int);
    send store, eTryLock, (from = this, upload = u, rid = rid);
    receive {
      case eMetaRc: (x: (rc: tRc, ver: int)) { r = x; }
    }
    return r;
  }

  fun Unlock(u: int) {
    send store, eUnlock, (from = this, upload = u, rid = rid);
    receive {
      case eMetaRc: (x: (rc: tRc, ver: int)) { }
    }
  }

  fun IsLocked(u: int): bool {
    var r: bool;
    send store, eIsLocked, (from = this, upload = u, rid = rid);
    receive {
      case eLocked: (x: bool) { r = x; }
    }
    return r;
  }

  fun GetAttrs(u: int): (rc: tRc, ver: int) {
    var r: (rc: tRc, ver: int);
    send store, eGetAttrs, (from = this, upload = u);
    receive {
      case eMetaRc: (x: (rc: tRc, ver: int)) { r = x; }
    }
    return r;
  }

  fun ListParts(u: int): (rc: tRc, parts: map[int, tPart]) {
    var r: (rc: tRc, parts: map[int, tPart]);
    send store, eListParts, (from = this, upload = u);
    receive {
      case eParts: (x: (rc: tRc, parts: map[int, tPart])) { r = x; }
    }
    return r;
  }

  fun PartUpdate(u: int, num: int, part: tPart): tRc {
    var r: tRc;
    send store, ePartUpdate, (from = this, upload = u, num = num, part = part);
    receive {
      case eMetaRc: (x: (rc: tRc, ver: int)) { r = x.rc; }
    }
    return r;
  }

  fun MetaMark(u: int, mark: int, slot: int): tRc {
    var r: tRc;
    send store, eMetaMark, (from = this, upload = u, mark = mark, slot = slot);
    receive {
      case eMetaRc: (x: (rc: tRc, ver: int)) { r = x.rc; }
    }
    return r;
  }

  fun MetaMarkCas(u: int, checkLock: bool, expectMark: int, newMark: int, newSlot: int): tRc {
    var r: tRc;
    send store, eMetaMarkCas, (from = this, upload = u, rid = rid, checkLock = checkLock,
                               expectMark = expectMark, newMark = newMark, newSlot = newSlot);
    receive {
      case eMetaRc: (x: (rc: tRc, ver: int)) { r = x.rc; }
    }
    return r;
  }

  fun CheckDeleted(obj: int): tRc {
    var r: tRc;
    send store, eCheckDeleted, (from = this, obj = obj);
    receive {
      case eDataDone: (rc: tRc) { r = rc; }
    }
    return r;
  }

  fun MarkUnlinked(slot: int) {
    send store, eMarkUnlinked, (from = this, slot = slot);
    receive {
      case eDataDone: (rc: tRc) { }
    }
  }

  fun GetMark(u: int): (rc: tRc, mark: int, slot: int) {
    var r: (rc: tRc, mark: int, slot: int);
    send store, eGetMark, (from = this, upload = u);
    receive {
      case eMark: (x: (rc: tRc, mark: int, slot: int)) { r = x; }
    }
    return r;
  }

  fun MetaDelete(u: int, checkVer: int, removeKeys: set[int]): tRc {
    var r: tRc;
    var prevGen: int;
    r = EBUSY;
    while (r == EBUSY) {
      send store, eMetaDelete, (from = this, gen = gen, upload = u, checkVer = checkVer, removeKeys = removeKeys);
      receive {
        case eMetaRc: (x: (rc: tRc, ver: int)) { r = x.rc; }
      }
      if (r == EBUSY) {
        Rewait();
      } else if (r == ENOENT && cfg.guardReshardRetriesEnoent) {
        prevGen = gen;
        Rewait();
        if (gen != prevGen) {
          r = EBUSY;
        }
      }
    }
    return r;
  }
}
