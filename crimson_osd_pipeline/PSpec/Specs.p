// Safety specifications for Crimson OSD pipeline, OBC locking, replication, and recovery model

spec CrimsonOsdSafety observes
  eOsdSpecAbort,
  eOsdSpecDataLoss,
  eOsdSpecLockViolation,
  eOsdSpecWatermarkViolation,
  eOsdSpecRecoveryViolation,
  eOsdSpecReplyViolation,
  eOsdSpecObcStale
{
  start state Monitor {
    on eOsdSpecAbort do (msg: string) {
      assert false, format("Crimson OSD fatal abort/crash: {0}", msg);
    }

    on eOsdSpecDataLoss do (msg: string) {
      assert false, format("Crimson OSD data loss/corruption: {0}", msg);
    }

    on eOsdSpecLockViolation do (msg: string) {
      assert false, format("Crimson OSD OBC lock safety violation: {0}", msg);
    }

    on eOsdSpecWatermarkViolation do (msg: string) {
      assert false, format("Crimson OSD PGLog watermark violation: {0}", msg);
    }

    on eOsdSpecRecoveryViolation do (msg: string) {
      assert false, format("Crimson OSD recovery safety/liveness violation: {0}", msg);
    }

    on eOsdSpecReplyViolation do (msg: string) {
      assert false, format("Crimson OSD client reply/requeue violation: {0}", msg);
    }

    on eOsdSpecObcStale do (msg: string) {
      assert false, format("Crimson OSD stale/torn OBC read violation: {0}", msg);
    }
  }
}
