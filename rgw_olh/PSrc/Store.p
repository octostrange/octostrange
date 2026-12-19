/*
 * RADOS Store for the RGW OLH & null-version duality model.
 *
 * Models:
 * - One RADOS head object ("") that holds BOTH the null version's data/attrs
 *   AND (when versioned) the OLH xattrs (RGW_ATTR_OLH_*).
 * - Separate RADOS instance head objects for versioned instances (inst >= 1).
 * - Data/tail objects + asynchronous GC that may drain any queued object at
 *   any step and drains all queued objects on eQuiesce.
 */

machine Store {
  var cfg: tCfg;
  var init: tInit;
  var olh: tOlhHead;
  var insts: map[int, tInstHead];
  var dataObjs: set[int];
  var gcQueue: seq[int];
  var nullIdxListed: bool;
  var biList: seq[tBiEntry];
  var hasPendingNullDel: bool;
  var pendingLogVer: int;
  var pendingLogNullTag: int;

  start state Serve {
    entry (p: (cfg: tCfg, init: tInit)) {
      var emptyPending: set[int];
      cfg = p.cfg;
      init = p.init;

      // Data object 1 = initial null version data (if hasNull)
      // Data object 2 = initial versioned instance V1 data (if hasOlh and !nullIsCurrent and !initDeleteMarker)
      if (init.hasNull) {
        dataObjs += (1);
      }
      if (init.hasOlh && !init.nullIsCurrent && !init.initDeleteMarker) {
        dataObjs += (2);
        insts[1] = (
          present = true,
          inst = 1,
          idTag = 101,
          dataObj = 2,
          hasStaleOlhAttrs = false
        );
      }

      olh = (
        present = init.hasNull || init.hasOlh,
        nullDataExists = init.hasNull,
        nullIdTag = 100,
        nullDataObj = 1,
        nullPayloadOrigin = 1,
        nullStorageClass = 0,
        isOlh = init.hasOlh,
        olhTag = 200,
        olhVer = 1,
        olhTargetInst = 0,
        olhDeleteMarker = false,
        olhPending = emptyPending
      );
      if (!init.hasNull) {
        olh.nullIdTag = 0;
        olh.nullDataObj = 0;
        olh.nullPayloadOrigin = 0;
      }
      if (init.hasOlh && init.initDeleteMarker) {
        olh.olhTargetInst = -1;
        olh.olhDeleteMarker = true;
      } else if (init.hasOlh && !init.nullIsCurrent) {
        olh.olhTargetInst = 1;
      }
      if (!init.hasOlh) {
        olh.olhTag = 0;
        olh.olhVer = 0;
        olh.olhTargetInst = -1;
      }

      nullIdxListed = init.hasNull;
      hasPendingNullDel = init.initPendingNullDel;
      pendingLogVer = 0;
      pendingLogNullTag = 0;
      if (init.initPendingNullDel) {
        olh.olhPending += (1);
        pendingLogVer = olh.olhVer;
        pendingLogNullTag = olh.nullIdTag;
      }

      announce eSpecInit, (init = init, olh = olh, dataObjs = dataObjs);

      // Initialize ordered versioned bucket index (newest version first, cls_rgw order)
      if (init.hasOlh && init.initDeleteMarker) {
        if (init.suspended) {
          biList += (sizeof(biList), (entryId = -1, inst = 0, isDm = true, isVer = true));
          announce eSpecBiDmCreated, 0;
        } else {
          biList += (sizeof(biList), (entryId = 2, inst = 2, isDm = true, isVer = true));
          announce eSpecBiDmCreated, 2;
        }
      } else if (init.hasOlh && !init.nullIsCurrent) {
        biList += (sizeof(biList), (entryId = 1, inst = 1, isDm = false, isVer = true));
        if (init.hasNull) {
          biList += (sizeof(biList), (entryId = 0, inst = 0, isDm = false, isVer = true));
        }
      } else if (init.hasOlh && init.nullIsCurrent) {
        if (init.hasNull) {
          biList += (sizeof(biList), (entryId = 0, inst = 0, isDm = false, isVer = true));
        }
      } else if (init.hasNull) {
        biList += (sizeof(biList), (entryId = 0, inst = 0, isDm = false, isVer = false));
      }
    }

    on eReadOlh do (reply: machine) {
      MaybeRunGc();
      send reply, eOlhState, olh;
    }

    on eReadInst do (p: (reply: machine, inst: int)) {
      var emptyInst: tInstHead;
      MaybeRunGc();
      if (p.inst in insts) {
        send p.reply, eInstState, insts[p.inst];
      } else {
        send p.reply, eInstState, emptyInst;
      }
    }

    on eReadOlhLog do (reply: machine) {
      MaybeRunGc();
      send reply, eOlhLogEntry, (
        hasEntry = hasPendingNullDel,
        logVer = pendingLogVer,
        targetNullTag = pendingLogNullTag
      );
    }

    on eWriteData do (p: (reply: machine, dataObj: int)) {
      MaybeRunGc();
      dataObjs += (p.dataObj);
      announce eSpecDataCreated, p.dataObj;
      send p.reply, eDataRc, OK;
    }

    on eDeleteData do (p: (reply: machine, dataObj: int)) {
      MaybeRunGc();
      if (p.dataObj in dataObjs) {
        dataObjs -= (p.dataObj);
        announce eSpecDataDeleted, p.dataObj;
      }
      send p.reply, eDataRc, OK;
    }

    on eWriteNullHead do (p: (
      reply: machine,
      rid: int,
      op: tOp,
      guarded: bool,
      guardIdTag: int,
      exclCreate: bool,
      newIdTag: int,
      newDataObj: int,
      sourceDataObj: int,
      newStorageClass: int,
      writeStaleOlhAll: bool,
      writeStaleOlhTag: bool,
      staleOlhTag: int,
      staleOlhVer: int,
      staleOlhTarget: int,
      staleOlhDm: bool,
      staleOlhPending: set[int],
      gcOldDataObj: int
    )) {
      var prevTarget: int;
      var prevDm: bool;
      var prevTag: int;
      var oldNullData: int;

      MaybeRunGc();

      // Exclusive create fails with EEXIST if RADOS object exists (even pure OLH!)
      if (p.exclCreate && olh.present) {
        send p.reply, eWriteHeadRc, (rc = EEXIST, headWritten = false);
        return;
      }

      // ID-tag guard: cmpxattr(RGW_ATTR_ID_TAG, EQ, guardIdTag)
      // - When guardIdTag == 0: guards pure OLH head requiring RGW_ATTR_ID_TAG == "" (absent).
      // - When guardIdTag != 0: requires null version present with matching RGW_ATTR_ID_TAG.
      if (p.guarded) {
        if (!olh.present) {
          send p.reply, eWriteHeadRc, (rc = ENOENT, headWritten = false);
          return;
        }
        if (p.guardIdTag == 0) {
          if (olh.nullDataExists || olh.nullIdTag != 0) {
            send p.reply, eWriteHeadRc, (rc = ECANCELED, headWritten = false);
            return;
          }
        } else {
          if (!olh.nullDataExists || olh.nullIdTag != p.guardIdTag) {
            send p.reply, eWriteHeadRc, (rc = ECANCELED, headWritten = false);
            return;
          }
        }
      }

      // Capture prior OLH state for clobber detection
      prevTarget = olh.olhTargetInst;
      prevDm = olh.olhDeleteMarker;
      prevTag = olh.olhTag;
      oldNullData = 0;
      if (olh.nullDataExists) {
        oldNullData = olh.nullDataObj;
      }

      // remove_rgw_head_obj resets null-version data/attrs while preserving OLH xattrs
      olh.present = true;
      olh.nullDataExists = true;
      olh.nullIdTag = p.newIdTag;
      olh.nullDataObj = p.newDataObj;
      olh.nullPayloadOrigin = p.sourceDataObj;
      olh.nullStorageClass = p.newStorageClass;
      nullIdxListed = true;
      if (!olh.isOlh) {
        RemoveBiInst(0);
        biList += (0, (entryId = 0, inst = 0, isDm = false, isVer = false));
      }

      // Stale OLH xattr writeback (PR #74758 bug when erase_olh_attrs() is missing)
      if (p.writeStaleOlhAll) {
        olh.isOlh = true;
        olh.olhTag = p.staleOlhTag;
        olh.olhVer = p.staleOlhVer;
        olh.olhTargetInst = p.staleOlhTarget;
        olh.olhDeleteMarker = p.staleOlhDm;
        olh.olhPending = p.staleOlhPending;
      } else if (p.writeStaleOlhTag) {
        // _do_write_meta: `if (state->is_olh) op.setxattr(RGW_ATTR_OLH_ID_TAG, state->olh_tag)`
        // without `!reset_obj` overwrites olhTag if the OLH was recreated with a new tag
        olh.olhTag = p.staleOlhTag;
      }

      if (olh.isOlh && (olh.olhTargetInst != prevTarget || olh.olhDeleteMarker != prevDm || olh.olhTag != prevTag)) {
        announce eSpecOlhClobbered, (
          rid = p.rid,
          op = p.op,
          oldTarget = prevTarget,
          oldDm = prevDm,
          newTarget = olh.olhTargetInst,
          newDm = olh.olhDeleteMarker,
          oldTag = prevTag,
          newTag = olh.olhTag
        );
      }

      if (p.op == O_SUSP_PUT || p.op == O_COND_SUSP_PUT || p.op == O_COPY_SELF_SUSP) {
        announce eSpecSuspPutCommitted, (rid = p.rid, dataObj = p.sourceDataObj);
      }

      announce eSpecNullWritten, (
        rid = p.rid,
        op = p.op,
        dataObj = p.newDataObj,
        sourceDataObj = p.sourceDataObj,
        storageClass = p.newStorageClass
      );

      // Schedule replaced null data object for GC (complete_atomic_modification)
      if (p.gcOldDataObj > 0 && p.gcOldDataObj != p.newDataObj) {
        gcQueue += (sizeof(gcQueue), p.gcOldDataObj);
      } else if (oldNullData > 0 && oldNullData != p.newDataObj && p.gcOldDataObj == -1) {
        gcQueue += (sizeof(gcQueue), oldNullData);
      }

      send p.reply, eWriteHeadRc, (rc = OK, headWritten = true);
    }

    on eRemoveNullData do (p: (reply: machine, rid: int, guardIdTag: int)) {
      var oldData: int;
      MaybeRunGc();

      if (!olh.present || !olh.nullDataExists) {
        send p.reply, eWriteHeadRc, (rc = ENOENT, headWritten = false);
        return;
      }
      if (p.guardIdTag != 0 && olh.nullIdTag != p.guardIdTag) {
        send p.reply, eWriteHeadRc, (rc = ECANCELED, headWritten = false);
        return;
      }

      oldData = olh.nullDataObj;
      // remove_rgw_head_obj clears null data/ID tag while preserving OLH xattrs if isOlh
      olh.nullDataExists = false;
      olh.nullIdTag = 0;
      olh.nullDataObj = 0;
      olh.nullPayloadOrigin = 0;
      olh.nullStorageClass = 0;
      nullIdxListed = false;
      RemoveBiNullObj();
      if (!olh.isOlh) {
        olh.present = false;
      }

      if (oldData > 0) {
        gcQueue += (sizeof(gcQueue), oldData);
      }
      announce eSpecNullDeleted, p.rid;
      send p.reply, eWriteHeadRc, (rc = OK, headWritten = true);
    }

    on eWriteInstHead do (p: (
      reply: machine,
      rid: int,
      inst: int,
      dataObj: int,
      copiedStaleOlh: bool
    )) {
      MaybeRunGc();
      insts[p.inst] = (
        present = true,
        inst = p.inst,
        idTag = 1000 + p.rid,
        dataObj = p.dataObj,
        hasStaleOlhAttrs = p.copiedStaleOlh
      );
      announce eSpecInstWritten, (
        rid = p.rid,
        inst = p.inst,
        dataObj = p.dataObj,
        hasStaleOlh = p.copiedStaleOlh
      );
      send p.reply, eWriteHeadRc, (rc = OK, headWritten = true);
    }

    on eRemoveInstHead do (p: (reply: machine, rid: int, inst: int)) {
      MaybeRunGc();
      if (p.inst in insts) {
        insts -= (p.inst);
        announce eSpecInstDeleted, p.inst;
        send p.reply, eWriteHeadRc, (rc = OK, headWritten = true);
        return;
      }
      send p.reply, eWriteHeadRc, (rc = ENOENT, headWritten = false);
    }

    on eSetOlh do (p: (
      reply: machine,
      rid: int,
      targetInst: int,
      isDeleteMarker: bool,
      mayFail: bool,
      condNoCurrent: bool
    )) {
      MaybeRunGc();
      if (p.condNoCurrent && HasCurrentVersion(olh)) {
        if (p.targetInst > 0) {
          announce eSpecInstRefused, (rid = p.rid, inst = p.targetInst);
        }
        send p.reply, eSetOlhRc, (rc = ERR_CONDITIONAL_REQUEST_CONFLICT, olhVer = olh.olhVer);
        return;
      }
      if (p.mayFail && $) {
        send p.reply, eSetOlhRc, (rc = ERR_INTERNAL_ERROR, olhVer = olh.olhVer);
        return;
      }
      olh.present = true;
      olh.isOlh = true;
      if (olh.olhTag == 0) {
        olh.olhTag = 200 + p.rid;
      }
      olh.olhVer = olh.olhVer + 1;
      olh.olhTargetInst = p.targetInst;
      olh.olhDeleteMarker = p.isDeleteMarker;
      if (p.isDeleteMarker) {
        if (init.suspended) {
          // Versioning-suspended DELETE creates a null delete marker in the bucket index
          RemoveBiInst(0);
          biList += (0, (entryId = -1, inst = 0, isDm = true, isVer = true));
          announce eSpecBiDmCreated, 0;
        } else {
          // Versioned DELETE creates a non-null delete marker instance (no RADOS head!)
          RemoveBiInst(p.rid);
          biList += (0, (entryId = p.rid, inst = p.rid, isDm = true, isVer = true));
          announce eSpecBiDmCreated, p.rid;
        }
      } else if (p.targetInst > 0) {
        RemoveBiInst(p.targetInst);
        biList += (0, (entryId = p.targetInst, inst = p.targetInst, isDm = false, isVer = true));
      } else if (p.targetInst == 0) {
        RemoveBiInst(0);
        biList += (0, (entryId = 0, inst = 0, isDm = false, isVer = true));
      }
      announce eSpecOlhUpdated, (
        rid = p.rid,
        targetInst = p.targetInst,
        isDeleteMarker = p.isDeleteMarker,
        olhVer = olh.olhVer
      );
      send p.reply, eSetOlhRc, (rc = OK, olhVer = olh.olhVer);
    }

    on eUnlinkNullOlh do (p: (reply: machine, rid: int, fallbackInst: int)) {
      MaybeRunGc();
      if (olh.isOlh && olh.olhTargetInst == 0 && !olh.olhDeleteMarker) {
        olh.olhVer = olh.olhVer + 1;
        olh.olhTargetInst = p.fallbackInst;
        olh.olhDeleteMarker = (p.fallbackInst < 0);
        announce eSpecOlhUpdated, (
          rid = p.rid,
          targetInst = olh.olhTargetInst,
          isDeleteMarker = olh.olhDeleteMarker,
          olhVer = olh.olhVer
        );
      }
      send p.reply, eSetOlhRc, (rc = OK, olhVer = olh.olhVer);
    }

    on eTrimOlhLog do (p: (reply: machine, rid: int, expectedOlhVer: int)) {
      MaybeRunGc();
      if (!olh.present || !olh.isOlh || olh.olhVer != p.expectedOlhVer) {
        send p.reply, eSetOlhRc, (rc = ECANCELED, olhVer = olh.olhVer);
        return;
      }
      hasPendingNullDel = false;
      if (1 in olh.olhPending) {
        olh.olhPending -= (1);
      }
      send p.reply, eSetOlhRc, (rc = OK, olhVer = olh.olhVer);
    }

    on eExecOlhLogDelNull do (p: (reply: machine, rid: int, expectedOlhVer: int, expectedNullTag: int)) {
      var oldData: int;
      MaybeRunGc();
      if (!hasPendingNullDel) {
        send p.reply, eWriteHeadRc, (rc = OK, headWritten = false);
        return;
      }
      // Fix (#72945): verify OLH_VER and null ID tag before deleting null head
      if (!olh.present || !olh.isOlh || olh.olhVer != p.expectedOlhVer) {
        send p.reply, eWriteHeadRc, (rc = ECANCELED, headWritten = false);
        return;
      }
      if (olh.nullDataExists && olh.nullIdTag != p.expectedNullTag) {
        send p.reply, eWriteHeadRc, (rc = ECANCELED, headWritten = false);
        return;
      }
      if (olh.nullDataExists) {
        oldData = olh.nullDataObj;
        olh.nullDataExists = false;
        olh.nullIdTag = 0;
        olh.nullDataObj = 0;
        olh.nullPayloadOrigin = 0;
        olh.nullStorageClass = 0;
        nullIdxListed = false;
        RemoveBiNullObj();
        if (oldData > 0) {
          gcQueue += (sizeof(gcQueue), oldData);
        }
        announce eSpecNullDeleted, p.rid;
      }
      hasPendingNullDel = false;
      if (1 in olh.olhPending) {
        olh.olhPending -= (1);
      }
      send p.reply, eWriteHeadRc, (rc = OK, headWritten = true);
    }

    on eRelinkNull do (p: (reply: machine, rid: int, checkNullExists: bool)) {
      MaybeRunGc();
      if (p.checkNullExists) {
        // Fix (#72102): require actual null data/ID tag, not just pure OLH head presence
        if (olh.present && olh.nullDataExists) {
          nullIdxListed = true;
        }
      } else {
        // Bug (#72102): checks only astate->exists (olh.present), resurrecting phantom null index entry
        if (olh.present) {
          nullIdxListed = true;
        }
      }
      announce eSpecNullIdxRelinked, (
        rid = p.rid,
        nullIdxListed = nullIdxListed,
        nullDataExists = olh.nullDataExists
      );
      send p.reply, eDataRc, OK;
    }

    on eBogusPromoteOlh do (p: (reply: machine, rid: int, targetInst: int)) {
      MaybeRunGc();
      // Bug (#83201 / #59311): failed restore calls write_cloud_tier(0) -> set_olh promotes noncurrent v1
      olh.isOlh = true;
      olh.olhVer = olh.olhVer + 1;
      olh.olhTargetInst = p.targetInst;
      olh.olhDeleteMarker = false;
      send p.reply, eSetOlhRc, (rc = OK, olhVer = olh.olhVer);
    }

    on eCancelOlhPending do (p: (reply: machine, rid: int, pinMtime: bool, expectNullTag: int)) {
      MaybeRunGc();
      if (!olh.present || !olh.isOlh) {
        send p.reply, eWriteHeadRc, (rc = ENOENT, headWritten = false);
        return;
      }
      if (!p.pinMtime) {
        // Bug (#81668 / #51700): unpinned rmxattr mutates the null head's mtime
        if (olh.nullDataExists) {
          announce eSpecNullMtimeClobbered, p.rid;
        }
        send p.reply, eWriteHeadRc, (rc = OK, headWritten = true);
        return;
      }
      // Fix (#72605): cmpxattr(ID_TAG == expectNullTag) + mtime2 preserves live head mtime
      if (olh.nullDataExists && olh.nullIdTag != p.expectNullTag) {
        send p.reply, eWriteHeadRc, (rc = ECANCELED, headWritten = false);
        return;
      }
      send p.reply, eWriteHeadRc, (rc = OK, headWritten = true);
    }

    on eBiGetInstance do (p: (reply: machine, inst: int)) {
      var i: int;
      var found: bool;
      var isDm: bool;
      MaybeRunGc();
      found = false;
      isDm = false;
      i = 0;
      while (i < sizeof(biList)) {
        if (biList[i].inst == p.inst) {
          found = true;
          isDm = biList[i].isDm;
        }
        i = i + 1;
      }
      send p.reply, eBiInstanceRes, (found = found, isDm = isDm);
    }

    on eListVersionsPage do (p: (
      reply: machine,
      markerKind: tMarkerKind,
      markerInst: int,
      maxEntries: int
    )) {
      var startIdx: int;
      var i: int;
      var foundPos: int;
      var out: seq[tBiEntry];
      var expected: seq[int];
      var truncated: bool;

      MaybeRunGc();

      i = 0;
      while (i < sizeof(biList)) {
        expected += (sizeof(expected), biList[i].entryId);
        i = i + 1;
      }

      // Models cls_rgw.cc:encode_list_index_key()
      if (p.markerKind == MK_NONE) {
        startIdx = 0;
      } else if (p.markerKind == MK_EMPTY) {
        // Bare key (instance == "") encodes as key.name, sorting BEFORE all versioned entries!
        startIdx = 0;
      } else if (p.markerKind == MK_NULL) {
        // key.instance == "null": clear instance to "" and look up null-version instance key
        foundPos = -1;
        i = 0;
        while (i < sizeof(biList)) {
          if (biList[i].inst == 0 && !biList[i].isDm) {
            foundPos = i;
          }
          i = i + 1;
        }
        // Fix (#73165): if -ENOENT for null object, fall back to null delete-marker instance key
        if (foundPos == -1 && cfg.listNullDmFallback) {
          i = 0;
          while (i < sizeof(biList)) {
            if (biList[i].inst == 0 && biList[i].isDm) {
              foundPos = i;
            }
            i = i + 1;
          }
        }
        if (foundPos == -1) {
          // -ENOENT: encodes as key.name + "\x01", sorting AFTER all versions of key (skips remainder!)
          startIdx = sizeof(biList);
        } else {
          startIdx = foundPos + 1;
        }
      } else {
        // MK_INST: non-null versioned instance key
        foundPos = -1;
        i = 0;
        while (i < sizeof(biList)) {
          if (biList[i].inst == p.markerInst) {
            foundPos = i;
          }
          i = i + 1;
        }
        if (foundPos == -1) {
          startIdx = sizeof(biList);
        } else {
          startIdx = foundPos + 1;
        }
      }

      i = startIdx;
      while (i < sizeof(biList) && sizeof(out) < p.maxEntries) {
        out += (sizeof(out), biList[i]);
        i = i + 1;
      }
      truncated = (i < sizeof(biList));

      send p.reply, eListVersionsRes, (
        entries = out,
        truncated = truncated,
        expectedOrder = expected
      );
    }

    on eQuiesce do (driver: machine) {
      DrainGc();
      announce eSpecQuiesce, (
        olh = olh,
        insts = insts,
        liveDataObjs = dataObjs,
        nullIdxListed = nullIdxListed
      );
      send driver, eQuiesced;
    }
  }

  fun MaybeRunGc() {
    var obj: int;
    while (sizeof(gcQueue) > 0 && $) {
      obj = gcQueue[0];
      gcQueue -= (0);
      if (obj in dataObjs) {
        dataObjs -= (obj);
        announce eSpecDataDeleted, obj;
      }
    }
  }

  fun DrainGc() {
    var obj: int;
    while (sizeof(gcQueue) > 0) {
      obj = gcQueue[0];
      gcQueue -= (0);
      if (obj in dataObjs) {
        dataObjs -= (obj);
        announce eSpecDataDeleted, obj;
      }
    }
  }

  fun RemoveBiInst(inst: int) {
    var i: int;
    var next: seq[tBiEntry];
    i = 0;
    while (i < sizeof(biList)) {
      if (biList[i].inst != inst) {
        next += (sizeof(next), biList[i]);
      }
      i = i + 1;
    }
    biList = next;
  }

  fun RemoveBiNullObj() {
    var i: int;
    var next: seq[tBiEntry];
    i = 0;
    while (i < sizeof(biList)) {
      if (!(biList[i].inst == 0 && !biList[i].isDm)) {
        next += (sizeof(next), biList[i]);
      }
      i = i + 1;
    }
    biList = next;
  }
}
