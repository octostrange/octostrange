// Safety and liveness specifications for Classic AsyncMessenger v2,
// Crimson Seastar Messenger v2, and Classic <-> Crimson msgr2 interop.

spec MsgrV2Safety observes
  eMsgrSpecAbort,
  eMsgrSpecSeqViolation,
  eMsgrSpecMsgLossOrDup,
  eMsgrSpecOrderViolation,
  eMsgrSpecLiveness,
  eMsgrSpecRaceOrUaf,
  eMsgrSpecMetaCorrupt
{
  start state Monitor {
    on eMsgrSpecAbort do (msg: string) {
      assert false, format("MsgrV2 fatal abort/assertion failure: {0}", msg);
    }

    on eMsgrSpecSeqViolation do (msg: string) {
      assert false, format("MsgrV2 sequence/cookie consistency violation: {0}", msg);
    }

    on eMsgrSpecMsgLossOrDup do (msg: string) {
      assert false, format("MsgrV2 message loss/duplication violation: {0}", msg);
    }

    on eMsgrSpecOrderViolation do (msg: string) {
      assert false, format("MsgrV2 dispatcher callback ordering violation: {0}", msg);
    }

    on eMsgrSpecLiveness do (msg: string) {
      assert false, format("MsgrV2 liveness/progress stall violation: {0}", msg);
    }

    on eMsgrSpecRaceOrUaf do (msg: string) {
      assert false, format("MsgrV2 cross-worker/cross-shard race or UAF violation: {0}", msg);
    }

    on eMsgrSpecMetaCorrupt do (msg: string) {
      assert false, format("MsgrV2 session metadata/state corruption violation: {0}", msg);
    }
  }
}
