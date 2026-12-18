# OctoStrange CEGAR Agent Playbook

This playbook governs how coding agents (`agy`, `claude`, `codex`, `bobshell`, or human-driven sessions) execute OctoStrange's **Counterexample-Guided Abstraction Refinement (CEGAR)** loop for Ceph pull requests across all **14 formal P models** (RGW, CephFS, RBD, Classic OSD, Crimson/SeaStore, Objecter, Messenger v2, and Multi-RADOS Percolator).

Reference: Edmund Clarke, Orna Grumberg, Somesh Jha, Yuan Lu, and Helmut Veith, *"Counterexample-Guided Abstraction Refinement"*, CAV 2000 / JACM 2003.

---

## 1. The CEGAR Loop & Core Discipline

OctoStrange combines **formal P protocol modeling** with **concrete live-cluster verification on Ceph vstart**:

1. **TRIAGE** *(deterministic)*: Classify the PR against `classifier.yaml`, detect overlapping open PR clusters, sweep sibling callsites (`strange/siblings.py`), and save `pr.diff` + `triage.md`.
2. **MODEL_EXTEND** *(agent)*: Read the PR diff and surrounding Ceph C++ code. Extend the matching P model (`rgw_overwrite`, `rgw_olh`, `rgw_iam_sts`, `rgw_multisite_sync`, `cephfs_rados_fsync`, `pg_peering`, `pg_statechart`, `rados_percolator`, `crimson_seastore_rbm`, `crimson_osd_pipeline`, `objecter_client`, `msgr_v2`, `rbd_layering_snap`, or `rbd_exclusive_lock`) to capture the new state transitions, guards, failure modes, and interaction with overlapping cluster PRs.
3. **SIMULATE** *(deterministic)*: Enforce zero prefix collisions, compile, and run PChecker (`p check`) at fast then deep schedule counts. Parse every bug trace with `strange/trace.py`.
4. **REPRO_ATTEMPT** *(agent + vstart harness)*: Map each counterexample trace back to exact Ceph C++ lines. Build the patched PR (plus cluster PRs) incrementally in the persistent Ceph worktree and attempt to reproduce the trace on a live vstart cluster — adding a minimal delay/error injector if required to hit a narrow race window.
5. **MODEL_REFINE** *(agent, when counterexample is spurious)*: If the live cluster prevents the trace because real Ceph enforces a lock, guard, compound `ObjectWriteOperation`, or precondition that the P model over-approximated, **tighten the P model (`PSrc/*.p`)** to match C++, preserve all safety specifications (`PSpec/*.p`), and **loop back to SIMULATE**.
6. **REPORT** *(deterministic)*: Emit `review-draft.md`, `review-inline.json`, `model.patch`, and `injector.patch` for human sign-off. **Never push to remotes or post comments to GitHub automatically.**

---

## 2. Rules for Extending P Models (`MODEL_EXTEND`)

### Model Fidelity & Paired Scenarios
- **Model the code as it is, not as you wish it were.** Keep both the pre-PR (`main`) behavior and the PR's proposed behavior selectable via boolean config toggles in `tCfg` (e.g., `c.checkTailTag`, `c.eraseOlhAttrs`, `c.cancelTimeoutAsEio`).
- Always add **paired test cases** in `PTst/`:
  - A **regression/bug scenario** (`...Main` or `...Raw`) expected to be `violated` with a specific assertion substring in `expect.txt` — proving the model can actually *see* the defect.
  - A **proposed-fix scenario** (`...Fix` or `...Pr`) expected to be `holds` — OR if you discover a subtle gap in the PR's fix, leave it `holds` when testing the fix (so `SIMULATE` surfaces it as an unexpected violation) or include it in `repro_candidates`!
- Test **cross-PR interactions** whenever `triage.md` reports overlapping open PRs in the same domain (for example, `#74065` returning `-ERR_INTERNAL_ERROR` after `head_written=true` combined with `#72103`/`#75026` retry/abort recovery).
- Check **sibling callsites** in the same domain: if the PR fixes `transition_obj()`, check `write_cloud_tier()`, `restore_obj_from_cloud()`, `handle_obj_expiry()`, `rewrite_obj()`, and `copy_obj()`.

### P 3.1.0 Language & Toolchain Gotchas (HARD RULES)
1. **No test-name prefix collisions:** `p check -tc <name>` matches by **prefix** and fails on ambiguity. Never name tests `tcFoo` and `tcFooBar` — use mutually non-prefixing names like `tcFooMain` and `tcFooFix`. Always run `./octostrange check-names` before finishing.
2. **Reserved keywords:** `exists` is reserved in P 3.1.0 — use `present` instead.
3. **Single-field named tuple events fail to parse/typecheck:** Use a bare scalar type instead of `(reply: machine)` or `(rid: int)`:
   - Good: `event eReadOlh: machine;` / `event eDone: int;`
   - Bad: `event eReadOlh: (reply: machine);`
4. **`var` declarations must be at the top of a block/entry:** Never declare `var` inside an `else if` branch or mid-block after statements.
5. **Every declared test must be in `expect.txt`:** Format is `<test_case> <holds|violated> [expected_error_substring]`.
6. **Compile before returning:** Run `p compile` in each modified model directory (or `./octostrange check-names`).

---

## 3. Rules for Concrete vstart Reproduction (`REPRO_ATTEMPT`)

### Persistent Worktree & Incremental Builds
- OctoStrange uses a **persistent Ceph git worktree** (e.g. `<ceph>-octostrange`) created off the local Ceph checkout, paired with a persistent build directory (`<worktree>/build` or `--build-dir` symlinked to it).
- Because the worktree path stays constant across PRs, CMake's `CMAKE_HOME_DIRECTORY` stays valid and incremental builds (`ninja -C <build_dir> radosgw radosgw-admin`, plus `cls_rgw` / `cls_refcount` when `src/cls/` changes) finish in seconds.
- Use the provided CLI helpers:
  - Build: `./octostrange vstart build --ceph <ceph> --worktree <wt> --build-dir <bdir>`
  - Run repro: `./octostrange vstart run --ceph <ceph> --worktree <wt> --build-dir <bdir> --script <repro.py> [--rgw-conf "key = val"]`

### Mapping P Counterexample Traces to Ceph C++
Before writing a reproducer, walk through the compact trace (`traces/iter<k>_<tc>.md`) step by step against the Ceph worktree:
- For every `Rgw -> Store` transition in the P trace, identify the exact C++ function (`RGWRados::Object::Write::_do_write_meta`, `RadosMultipartUpload::complete`, `RGWRados::set_olh`, `cls_rgw_*`, etc.).
- Check **atomicity boundaries**: in RADOS, operations packed into a single `librados::ObjectWriteOperation` execute atomically on the primary OSD (e.g., `cmpxattr` + `omap_set` + `write_full`). If the P model split an atomic OSD op into two separate events and the counterexample relies on an interleaving between them, the counterexample is **spurious** (`HELD_MODEL_SPURIOUS`).
- Check **C++ memory & object lifetimes** too: formal protocol models don't catch C++ UAFs like `std::optional<RadosObject>` shallow-copying `rados_ctx` (`rados_ctx_owned=false`). Watch for ASan/segfaults or invalid memory reads in `radosgw` logs!

### Reproducer Script Contract
Reproducer scripts receive these environment variables from `./octostrange vstart run`:
- `RGW_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`
- `CEPH_CONF`, `CEPH_WORKTREE`, `CEPH_BUILD_DIR`, `RADOSGW_ADMIN`, `RADOS_BIN`
- `OCTOSTRANGE_VERDICT_FILE`

Emit a structured JSON verdict to `OCTOSTRANGE_VERDICT_FILE` (or print `OCTOSTRANGE_VERDICT:{"verdict": ..., "summary": ...}`):
- `REPRODUCED` (or exit `0`): Live vstart exhibited the exact safety/data-loss/corruption/crash violation.
- `HELD_MODEL_SPURIOUS` (or exit `10`): The live cluster prevented the counterexample because real Ceph enforces a guard/lock/ordering that the P model did not capture. **Must include `mismatch_reason` and `cpp_evidence`.**
- `INJECTOR_GAP` (or exit `11`): Line-by-line C++ inspection confirms the race exists, but natural timing didn't hit the interleaving window without a targeted delay/error injector.
- `CODE_VERIFIED_ONLY`: Confirmed in C++ code, impractical to trigger live (e.g., requires multi-node network partition / OSD crash not practical in single-node vstart).
- `BUILD_FAILED` / `INFRA_ERROR`: Compilation or vstart environment issue — **never** mislabel infra failures as `HELD_MODEL_SPURIOUS`!

### Deterministic SyncPoint Latches & the CEGAR Soundness Gate
**Prefer deterministic dependency latches over `sleep()` delays** whenever reproducing a multi-request concurrency trace:
- `vstart prep` automatically copies `injectors/octostrange_sync_point.h` into `<worktree>/src/rgw/octostrange_sync_point.h`.
- Drop `#include "octostrange_sync_point.h"` and `OCTO_SYNC_POINT_YIELD("point", key, y)` / `OCTO_SYNC_INJECT_YIELD("point", key, y)` into the 1–2 relevant `.cc` files (zero `rgw.yaml.in` edits → ~15s `ninja radosgw` rebuilds).
- Express the exact P trace ordering in `sync_iter<k>.plan` using `dep <before> -> <after>`, `barrier <point> <count>`, and `fail <selector> <errno>` (with `#1`/`#2` hit ordinals or `@key` suffixes to distinguish concurrent requests hitting the same function). See [`injectors/README.md`](injectors/README.md).
- Run with `--sync-plan sync_iter<k>.plan --log-dir <dir>` so `radosgw` emits `witness.jsonl`.
- **CEGAR Soundness Gate (`strange/syncpoint.py`):**
  - `ENFORCED` (all dependency latches & faults executed with 0 timeouts) + invariant held → **sound `HELD_MODEL_SPURIOUS`** (safe to refine P model).
  - `LOCK_BLOCKED` (`after` parked and timed out waiting for `before`) → **sound `HELD_MODEL_SPURIOUS`** (strong evidence of a hidden C++ mutex/RADOS lock serializing the paths → refine P model with the lock).
  - `UNREACHED` / `NO_WITNESS` (hooks or faults never executed) → **automatically blocks `HELD_MODEL_SPURIOUS`** and downgrades to `INJECTOR_GAP` so the P model is never weakened or over-constrained on a missed schedule!

### Existing RGW Debug / Fault Injection Knobs
For single-request error paths, Ceph also ships built-in config knobs:
- `rgw_debug_inject_index_complete_err`
- `rgw_debug_inject_set_olh_err`
- `rgw_debug_inject_mp_meta_delete_err`
- `rgw_debug_inject_delay_before_gc_sec`
- `rgw_inject_delay_pattern` (e.g. `delay_write_meta_guarded_head_write`, `delay_copy_obj_data_complete`, `delay_olh_cancel_modification`)

Keep any custom SyncPoint hook edits minimal inside the worktree — `agent.py` automatically exports `injector.patch` relative to the PR commit.

---

## 4. Rules for CEGAR Abstraction Refinement (`MODEL_REFINE`)

When `REPRO_ATTEMPT` returns `HELD_MODEL_SPURIOUS`:
1. **Never weaken a safety spec (`PSpec/*.p`)** to hide a counterexample. Only tighten the protocol/store model (`PSrc/*.p`) so it faithfully represents the real Ceph mechanism cited in `mismatch_reason` and `cpp_evidence`.
2. Preserve existing regression tests (`expect.txt`). If an existing `violated` scenario becomes `holds` only because the old model was genuinely over-approximating Ceph, explain why in `refinement_summary` and update `expect.txt` deliberately.
3. Verify zero prefix collisions and clean `p compile`, then let the orchestrator re-run `SIMULATE`:
   - If the tightened model now passes all schedules cleanly, the spurious bug is eliminated and the PR verifies clean.
   - If `p check` finds a *new* counterexample that still defeats the tightened guard, CEGAR proceeds to iteration `k + 1` to test that deeper interleaving on vstart!

---

## 5. Verdict JSON Schemas & Safety Rules

- Always write the requested verdict JSON to the exact `verdict_file` path specified in the phase prompt (and also echo it in a fenced ```` ```json ```` block).
- Draft inline PR review comments only for findings backed by **concrete evidence** (exact C++ file/line + either a live vstart reproduction, a P counterexample verified against C++, or a confirmed static sibling/lifetime bug).
- **Hard stop:** Never run `git push`, `gh pr comment`, or `gh pr review` inside agent mode. Human maintainers review `review-draft.md` and `review-inline.json` before publishing anything upstream.

## Post-Merge Model Co-Evolution (`./octostrange sync`)

When running in post-merge sync mode (`./octostrange sync --ceph <ceph> --backend <backend>`):

1. **Preserve historical regression coverage:** Update `PSrc/` so the default `main`
   configuration models the newly merged behavior, while keeping pre-fix behavior
   toggleable behind `tCfg` flags so existing historical `violated` cases continue
   to pass their assertions.
2. **Maintain `@ceph-anchor` comments:** Add or update `// @ceph-anchor <path>:<symbol>`
   lines in `PSrc/*.p` whenever modeling new Ceph functions so future drift scans
   detect changes even outside coarse `classifier.yaml` file globs.
3. **Never silently weaken specs:** Never change an existing `holds` line in `expect.txt`
   to `violated` (or delete it). If a newly merged commit genuinely breaks an existing
   invariant on `main`, leave `expect.txt` as `holds` so `evaluate_sync_gate()` raises
   a `POST-MERGE REGRESSION ALERT` and hands the counterexample trace to CEGAR
   `vstart` + `SyncPoint` verification.
