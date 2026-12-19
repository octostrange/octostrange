# Methodology & Verification Techniques

Distributed storage bugs rarely live on the happy path — they emerge in narrow, multi-component interleavings where a multipart completion races lifecycle expiration, an OSD restarts while a stale peering notify is still in flight, or power loss hits an NVMe drive between an out-of-place write and a circular journal header update.

OctoStrange combines **formal protocol modeling in [P](https://p-org.github.io/P/)**, **static cross-PR / sibling auditing**, **closed-loop Counterexample-Guided Abstraction Refinement (CEGAR)**, **deterministic SyncPoint fault injection**, **post-merge model co-evolution**, and **risk-gated merge serialization** to catch these futures before code lands.

---

## 1. Formal Modeling Discipline

### Code-as-It-Is + Paired Witnesses
Every OctoStrange model represents Ceph's implementation **as it actually exists** rather than an idealized design, exposing key guards, locks, retries, and fault modes as configuration flags (`tCfg`):

- **Negative (regression) witness (`violated`):** Turning off a mechanism — or enabling a pre-fix / mainline code path — must produce a concrete PChecker counterexample matching an expected assertion substring in `expect.txt`. This proves the model has sufficient fidelity to *see* the failure and turns each configuration into a permanent regression test for that mechanism.
- **Positive witness (`holds`):** Enabling the proposed fix (and combinations of fixes together under fault injection) must explore 20,000+ PCT-3 schedules (and 100,000+ schedules across random, PCT-5, and POS in `deep.sh`) with zero violations.

### Specification Sources
Models enforce three complementary classes of invariants (`PSpec/*.p`):

1. **Storage safety invariants** — e.g., `HeadIntact`, `IndexMatchesHead`, `BucketStats`, `NoOrphans`, `AckedWritesDurable`, `SnapshotIsolation`, `Atomicity`, `ExternalConsistency`, `SeastoreRbmSafety`, `CrimsonOsdSafety`.
2. **Liveness invariants** — e.g., `AllAnswered`, `PgGoesActive`, `PgGoesClean`, `WritesComplete`, `ReservationsReleased`.
3. **External API contracts** — `S3Answers` (`rgw_overwrite`) and `IamAnswers` (`rgw_iam_sts`) encode HTTP status codes, error codes, and conditional semantics directly from AWS's published Smithy models ([`aws/api-models-aws`](https://github.com/aws/api-models-aws) for S3, IAM, and STS) and the S3 User Guide.

### Machine-Generated Statechart Fidelity
For `PeeringState`, [`pg_statechart/chartgen.py`](../pg_statechart/chartgen.py) parses `src/osd/PeeringState.h` and `src/osd/PGPeeringEvent.h` directly to generate all **35 states** and **184 reactions** in `PSrc/Chart.p` and verify dispatch completeness (`chartgen.py check`). Because every `boost::statechart` reaction list is generated from the C++ header, unhandled events route to `Crashed` (`ceph_abort`) identically to production OSDs — surfacing missing reactions and dead-code handlers automatically.

---

## 2. Static Risk Triage, Cross-PR Clustering & Sibling Sweeps

Before spending simulation or build cycles, `./octostrange` performs three static passes driven by [`classifier.yaml`](../classifier.yaml):

1. **Dual-granularity PR classification (`strange/classifier.py`):** Maps touched files (including pre-Zipper legacy RGW paths) and C++ symbols to **18 risk domains** (`critical`, `high`, `medium`). `parse_diff_hunks()` resolves the true enclosing C++ function from leading unified-diff context rather than trusting `git`'s `@@` hunk header alone, preventing missed routing when a diff lands near function boundaries.
2. **Open-PR conflict clustering:** Queries open `ceph/ceph` PRs touching the same risk domains or files so compositional cross-PR regressions (such as `#74065 × #72103/#75026`, `#72118 × #74065`, `#75001 × #72511`, or `#70051 × #72101`) are modeled and stacked together rather than reviewed in isolation.
3. **Sibling-site & C++ lifetime sweeps (`strange/siblings.py`):** Checks **11 structural rules** across the Ceph tree and PR diff — catching repeated invariants across sibling callsites (e.g., `write_cloud_tier`, `restore_obj_from_cloud`, `handle_obj_expiry`, `rewrite_obj`, `copy_obj` when a PR patches only `transition_obj`) and C++ memory-safety hazards that protocol models cannot see (such as returning `std::optional<RadosObject>` by value, which triggers a shallow copy with `rados_ctx_owned = false` and causes heap UAF).

---

## 3. Closed-Loop CEGAR Verification (`./octostrange agent`)

OctoStrange adapts **Counterexample-Guided Abstraction Refinement (CEGAR)** (Clarke, Grumberg, Jha, Lu, and Veith, CAV 2000 / JACM 2003) from software model checking to distributed storage protocols. Formal models are necessarily abstractions: an abstract model can emit a spurious counterexample if it omits a real C++ mutex, compound `ObjectWriteOperation` atomicity boundary, or precondition. Rather than accepting false alarms — or hand-waving them away — CEGAR tests every counterexample against live Ceph on `vstart` and tightens the model only when C++ proves the trace impossible.

```mermaid
flowchart TD
    T["TRIAGE: PR diff + open cluster PRs + sibling sweep + P model slice"]
    M["MODEL_EXTEND: Read C++ diff, extend PSrc/PTst, compile + prefix-collision gate"]
    S["SIMULATE: Fast then deep PChecker schedules; parse traces via trace.py"]
    R["REPORT: Emit review-draft.md, review-inline.json, model.patch, injector.patch"]
    V["REPRO_ATTEMPT: Persistent Ceph worktree + incremental ninja + vstart + SyncPoint"]
    C["CONFIRMED_BUG: Live reproducer + ENFORCED witness + review-draft.md"]
    I["INJECTOR_TUNE: Narrow window / UNREACHED witness -> refine SyncPoint hook"]
    F["MODEL_REFINE: Tighten PSrc to match real C++ guard (never weaken PSpec)"]

    T --> M --> S
    S -->|"Clean"| R
    S -->|"Counterexample"| V
    V -->|"Reproduced live"| C
    V -->|"INJECTOR_GAP / UNREACHED"| I --> V
    V -->|"ENFORCED / LOCK_BLOCKED + invariant held"| F -->|"Loop up to --max-iters"| S
```

Core discipline (enforced by [`AGENT_PLAYBOOK.md`](../AGENT_PLAYBOOK.md)):
- **Never weaken a safety spec (`PSpec/*.p`)** to hide a counterexample; only refine protocol/store transitions (`PSrc/*.p`) to match verified C++ evidence.
- **Persistent Ceph worktree (`strange/vstart.py`):** Reuses a constant `<ceph>-octostrange` worktree path so CMake's `CMAKE_HOME_DIRECTORY` stays valid and incremental `ninja radosgw` / `cls_rgw` rebuilds finish in ~10–20 seconds.
- **Human-in-the-loop boundary:** Agent mode never pushes commits or posts GitHub comments automatically; all findings are written to `.octostrange/runs/pr-<N>/` for maintainer review.

---

## 4. Deterministic SyncPoint Latches & Soundness Gate

With `sleep()` delays alone, a failed live reproduction is fundamentally ambiguous: did real Ceph C++ prevent the bug, or did wall-clock timing simply miss the race window? Refining a P model after a missed timing window would silently erase real bugs.

OctoStrange eliminates that ambiguity with a zero-dependency, RocksDB-`SyncPoint`-inspired latch and fault-injection header ([`injectors/octostrange_sync_point.h`](../injectors/octostrange_sync_point.h), see [`injectors/README.md`](../injectors/README.md)) and a mechanical witness verifier ([`strange/syncpoint.py`](../strange/syncpoint.py)):

- **Zero `rgw.yaml.in` edits:** Keeps incremental `ninja radosgw` rebuilds fast (~10–20s).
- **Coroutine-safe parking:** `OCTO_SYNC_POINT_YIELD` and `OCTO_SYNC_INJECT_YIELD` park via `optional_yield` without stalling Boost.Asio worker threads.
- **Precise trace selectors:** Plans specify `dep <before> -> <after>`, `barrier <point> <count>`, `fail <selector> <errno>`, and `crash <selector>` (`_exit(137)` mid-transaction crash), with hit-ordinal (`#1`/`#2`) and object-key (`@obj`) selectors plus optional cross-process coordination (`OCTOSTRANGE_SYNC_DIR`).
- **Mechanical witness auditing:** `radosgw` emits a JSONL witness trace recording every hit and per-edge hold duration (`waited_ms`). Before CEGAR may enter `MODEL_REFINE`, `check_cegar_soundness()` evaluates the witness:

| Witness Verdict | Meaning | CEGAR Action |
|---|---|---|
| `ENFORCED` + bug observed | Exact trace interleaving executed with 0 timeouts and broke invariant | **`CONFIRMED_BUG`** |
| `ENFORCED` + invariant held | Exact interleaving executed with 0 timeouts and C++ prevented violation | **Sound `HELD_MODEL_SPURIOUS`** → safe to refine `PSrc` |
| `LOCK_BLOCKED` | Parked thread timed out waiting for signal across a real lock/mutex | **Sound `HELD_MODEL_SPURIOUS`** → add discovered lock to `PSrc` |
| `UNREACHED` / `NO_WITNESS` | Planned hooks, edges, or faults never fired | **Blocks `HELD_MODEL_SPURIOUS`** → routes to `INJECTOR_GAP` / `INJECTOR_TUNE` |

---

## 5. Post-Merge Model Co-Evolution (`./octostrange sync`)

Formal models rot if they drift behind upstream `ceph/ceph` `main`. OctoStrange keeps all 14 models synchronized continuously:

- **Watermarks (`baseline.yaml`):** Records each model's `synced_commit`, `promoted_prs`, and tracked `known_regressions`. Pre-merge `./octostrange agent` automatically checks `baseline.yaml` and records baseline drift in `state.json`.
- **Dual-granularity drift scanning (`strange/sync.py`):** Walks first-parent merges in `synced_commit..origin/main` against both `classifier.yaml` domains and **588 `// @ceph-anchor <path>:<symbol>`** annotations embedded in `PSrc/*.p` (with class-qualification guards for generic method leaves like `execute`/`complete`/`abort`). Irrelevant merges fast-forward `synced_commit` at zero LLM or PChecker cost.
- **Soundness & Post-Merge Regression Gate (`evaluate_sync_gate()`):** Before advancing a watermark, verifies `./octostrange check-names` and PChecker, **blocks silent spec weakening** (refusing to flip an existing `holds` invariant to `violated`), and raises a post-merge regression alert for live `vstart` + SyncPoint verification whenever a landed commit breaks an existing invariant.
- **Automated CI polling:** [`.github/workflows/post-merge-sync.yml`](../.github/workflows/post-merge-sync.yml) runs every 6 hours to fast-forward clean watermarks and surface relevant drift reports.

---

## 6. Risk-Gated Serializing Merge Queue (`./octostrange queue`)

Two PRs that each verify clean against an older `main` commit can still introduce a compositional regression if merged back-to-back without re-verifying at the front of the queue (as occurred with `#70051` + `#72101`). [`strange/queue.py`](../strange/queue.py) and [`.github/workflows/merge-queue-gate.yml`](../.github/workflows/merge-queue-gate.yml) enforce domain- and model-partitioned FIFO serialization:

- **Risk-gated admission:** `high` and `critical` PRs enter `queue.yaml`; `low`/`medium` PRs bypass serialization (`BYPASS_LOW_RISK`).
- **Partitioned concurrency:** PRs touching disjoint domains and models reach front-of-queue independently; overlapping PRs serialize FIFO (`WAITING_BEHIND`).
- **Fresh front-of-queue invariant:** `queue check <PR>` returns `READY_TO_MERGE` **only** when zero conflicting predecessors remain ahead, `baseline.yaml` matches `current_main_sha` (no `BASELINE_DRIFT`), `verified_base_sha == current_main_sha` (no `STALE_BASE`), `verified_head_sha` matches the PR tip (no `STALE_HEAD`), and a fresh `CLEAN` verification completed at the queue head.
- **Automatic invalidation on merge:** `queue complete <PR> --merge-sha <sha>` immediately invalidates every remaining overlapping queued PR so the next PR advancing to the front must re-verify after post-merge sync.

---

## 7. Empirical Validation

### Historical Replay Benchmark (`replay_cases.yaml`)
`./octostrange replay` replays **65 real upstream `ceph/ceph` merges (`M^1 -> M`, 2013–2026)** across **10 models** through real `git diff M^1..M` routing and paired PChecker scenarios:

- **50 bug-introducing merges** (36 RGW merges spanning a 135-bug closed Redmine RGW census + 7 OSD peering/read-lease regressions in `pg_statechart` + 2 `objecter_client` + 1 `msgr_v2` + 2 `crimson_osd_pipeline` + 1 `crimson_seastore_rbm` + 1 `rbd_layering_snap`) — median **7.25 years** (152.4 cumulative bug-years) hidden on `main` across the 24 original in-scope RGW defects, and multi-year residence (1.2–8.9 years) across the non-RGW and RBD historical cases.
- **15 clean-fix controls** (`C1`–`C15`) verifying zero false alarms when fixes are promoted.
- **65/65** real diffs route cleanly to their matching domains/models; **2/24** original RGW census bugs (`T1` `#75999`, `T8` `#75375`) were caught out-of-the-box by pre-existing specs before any census extension.

### Zero-Leakage Blinded Predictive Evaluation (RGW 26-Case + Cross-Subsystem 22-Case Studies)
To measure true prospective bug-finding power without hindsight bias, historical PRs were evaluated in hermetically sealed non-git sandboxes containing only `pr_diff.patch`, `ceph_at_M/`, and the pre-existing baseline P model (with Redmine issue IDs, tracker URLs, and git metadata stripped; **0/48** transcript leak violations across both studies, 100% PChecker-verified findings):

1. **RGW Retrospective Blind Study (26 cases — `rgw_overwrite`, `rgw_olh`, `rgw_iam_sts`):**
   - **Manifest Redmine defects caught:** **11/24 (45.8%)** overall (**9/24 = 37.5%** via newly authored blind model extensions + **2/24** baseline out-of-the-box; **11/20 = 55.0%** of introducing PRs; **6/17 = 35.3%** strictly 2026 post-cutoff defects, or **7/17 = 41.2%** including `#75534` caught on PR `#40594`).
   - **Clean-fix controls (6 merged 2026 fixes):** **3/6** returned `CLEAN`, **3/6** uncovered genuine unpatched C++ defects still live on `main` (PR `#67696`, PR `#66553`, PR `#73916`), and **0/6** produced spurious counterexamples.
2. **Cross-Subsystem Genetic-Memory Blind Study (22 cases — `objecter_client`, `msgr_v2`, `crimson_osd_pipeline`, `crimson_seastore_rbm`, `pg_statechart`, `rbd_layering_snap`, `rbd_exclusive_lock`):**
   - **Manifest historical bug-introducing commits caught blindly:** **14/16 (87.5%)** overall (**14/15 = 93.3%** excluding 1 adjacent diff whose root bug lay outside the patch), including a perfect **6/6** on RBD (`rbd_layering_snap` + `rbd_exclusive_lock`).
   - **Clean-fix controls (6 merged fixes):** **4/6** returned `CLEAN`, **2/6** blindly flagged genuine incomplete fixes that remain live on `main` (PR `#72043` -> [#84674](https://tracker.ceph.com/issues/84674), PR `#70648` -> [#84643](https://tracker.ceph.com/issues/84643)), and **0/22 (0.0%)** produced false positives.
   - **Bonus brand-new 7-year-old `main` bugs discovered directly by blinded historical modeling:** (1) Classic OSD `PeeringState::proc_lease` / `HeartbeatStamps::get_peer_clock_delta()` ignoring `up_from` across primary OSD restart -> PG read-lease linearizability violation (live C++ confirmed, filed as [#84704](https://tracker.ceph.com/issues/84704)); (2) `librbd::io::CopyupRequest::remove_from_list()` omitting `it->second == this` while `handle_copyup(r < 0)` calls `complete_requests()` twice, evicting an active replacement `CopyupRequest` (live C++ confirmed, filed as [#84726](https://tracker.ceph.com/issues/84726)).

### Unscripted 4-Strategy P Chaos Exploration (`1,020,000+` Schedules Across All 14 Models)
Every one of OctoStrange's **14 formal P models** includes unscripted `choose(...)` chaos workloads swept across all four `PChecker` scheduling strategies (`--sch-random`, `--sch-pct 5`, `--sch-pos`, `--sch-feedbackpct 5`) in ramped campaigns (`500` → `2,000` → `5,000`/`10,000` schedules per strategy = **1,020,000+ cumulative chaos schedules**). Unscripted chaos surfaced **25 brand-new bugs** that no scripted scenario had anticipated — **8** earlier in RBD (`#84715`, `#84716`, `#84722`, `#84724`, `#84735`, `#84736`) and Crimson Messenger v2 (`#84695`, `#84696`), plus **17** newly discovered across default Crimson SeaStore RBM+CBJ (`RBM-BUG-10`, live-confirmed silent journal data loss), Classic OSD PG read leases (**4** live-confirmed linearizability bugs), RGW (**10** upstream/cross-PR bugs across `rgw_olh`, `rgw_overwrite`, `rgw_iam_sts`, and `rgw_multisite_sync`), and CephFS PR `#70356` (**2** bugs) — while `rados_percolator` held with **0 bugs across 100,000 chaos schedules**.

### Eliminating Multi-Object Races by Construction (`rados_percolator`)
Beyond finding point races, [`rados_percolator`](../rados_percolator/README.md) (28/28 verified including `100,000`-schedule chaos `tcPercChaosMultiTxn`/`tcPercChaosFailover`, refined via CEGAR from live 3-OSD failover tests `M1`–`M5`) specifies a multi-RADOS Percolator + Async Commit + 1PC transaction layer. A native Ceph OSD object class (`cls_percolator`) + RGW prototype passed **8/8** live OSD protocol tests and flipped multi-RADOS RGW concurrency/crash reproducers from `REPRODUCED` (`OCTOSTRANGE_PERCOLATOR=0`) to `FIXED` (`OCTOSTRANGE_PERCOLATOR=1`) under `ENFORCED` SyncPoint witnesses (2–58 ms holds).

---

## References

- Edmund Clarke, Orna Grumberg, Somesh Jha, Yuan Lu, and Helmut Veith. *"Counterexample-Guided Abstraction Refinement."* Computer Aided Verification (CAV 2000), LNCS 1855, pp. 154–169, 2000; extended journal version in *Journal of the ACM*, 50(5):752–794, 2003.
- Ankush Desai, Vivek Gupta, Ethan Jackson, Shaz Qadeer, Sriram Rajamani, and Damien Zufferey. *"P: Safe Asynchronous Event-Driven Programming."* PLDI 2013 ([p-org.github.io/P](https://p-org.github.io/P/)).
- Daniel Peng and Frank Dabek. *"Large-scale Incremental Processing Using Distributed Transactions and Notifications."* OSDI 2010.
- Dongxu Huang et al. *"TiDB: A Raft-based HTAP Database."* PVLDB 13(12):3072–3084, 2020.
