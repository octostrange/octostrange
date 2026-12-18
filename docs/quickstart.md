# Quickstart & Usage

OctoStrange's formal P models are standalone — running them requires only the **.NET 8 SDK** and the **P** tool, not a Ceph C++ build. Additional tooling (`Python 3.10+`, `gh`, a local Ceph checkout, and a coding-agent CLI) unlocks PR triage, live `vstart` reproduction, CEGAR agent verification, post-merge sync, and the merge queue.

## Prerequisites

| Capability | Requirements |
|---|---|
| Run formal P models (`run.sh`, `deep.sh`) | [.NET 8 SDK](https://dotnet.microsoft.com/download/dotnet/8.0) (`brew install dotnet@8` on macOS, or distro package) + P tool (`dotnet tool install --global P`) |
| CLI triage, replay & queue (`./octostrange`) | Python 3.10+ with `PyYAML`, authenticated [`gh`](https://cli.github.com/) CLI (for PR & open-PR cluster queries) |
| Live `vstart` reproduction & SyncPoint latches | Local `ceph/ceph` git checkout + C++ build toolchain (`cmake`, `ninja`) |
| CEGAR agent mode (`./octostrange agent`) | One supported coding-agent CLI (`agy`, `claude`, `codex`, `bob`/`bobshell`), custom `--agent-cmd`, or `--backend manual` |

Install the P compiler/checker globally once `.NET 8` is available:

```bash
dotnet tool install --global P
```

`run.sh` and `deep.sh` automatically discover `p` in `~/.dotnet/tools` and `.NET 8` in Homebrew (`/opt/homebrew/opt/dotnet@8`) or `~/.dotnet`; otherwise export `DOTNET_ROOT`.

---

## Running Formal P Models

### Shell runners

```bash
# Check every test case of a model against <model>/expect.txt (default: 20,000 PCT-3 schedules)
./run.sh rgw_olh 20000 16
./run.sh crimson_osd_pipeline 20000 4
./run.sh rbd_layering_snap 5000 4
./run.sh msgr_v2 5000 4

# Deep stress-test a single test case across random, PCT-5, and POS schedulers
./deep.sh rgw_overwrite tcPutsCancelKeepsVer 100000
```

`run.sh` counts a case as `violated` if *any* of PChecker's batch summaries reports a bug.

### CLI model runner & trace inspection

```bash
# Verify zero P -tc prefix collisions and 100% expect.txt <-> PTst/ coverage across all 14 models
./octostrange check-names

# Run a full model or filtered test-case prefix(es)
./octostrange run rgw_olh --schedules 20000 --jobs 16
./octostrange run rgw_overwrite --prefix tcC_,tcR_ --schedules 20000 --jobs 16
./octostrange run rados_percolator --schedules 20000 --jobs 16 --scheduler pct

# Parse a PChecker counterexample trace into a compact timeline
./octostrange trace rgw_olh --test-case tcOlhTransVsVerPutMain --no-replies
./octostrange trace path/to/BugFinding/Test_0_0.txt --max-steps 80
```

> **Note:** `p check -tc <name>` matches test names by **prefix** and executes every match. Never name one test case as a prefix of another; run `./octostrange check-names` after editing any `PTst/` or `expect.txt`.

---

## Static PR Triage & Sibling Sweeps

Map upstream Ceph PRs to risk domains, overlapping open-PR conflict clusters, matching P model slices, and static C++ sibling/lifetime hazards:

```bash
# Classify one or more Ceph PRs and detect overlapping open PR clusters
./octostrange classify 75026 74317

# Run static sibling-site and C++ lifetime invariant checks against a local Ceph checkout
./octostrange siblings --pr 74094 --ceph /path/to/ceph
./octostrange siblings --ceph /path/to/ceph --all-rules --fail-on-findings

# Combined static triage + cluster overlap + sibling sweep + targeted P model execution
./octostrange triage 75026 --ceph /path/to/ceph --run-p --schedules 5000 --jobs 16
```

All triage subcommands also accept `--json` for CI/automation integration and `--repo owner/repo` (default: `ceph/ceph`).

---

## CEGAR Agent Mode (`./octostrange agent`)

Run the closed-loop **Counterexample-Guided Abstraction Refinement (CEGAR)** workflow against a PR (triage → model extension → P simulation → live `vstart` + SyncPoint reproduction → abstraction refinement → review draft). See [`docs/methodology.md`](methodology.md) and [`AGENT_PLAYBOOK.md`](../AGENT_PLAYBOOK.md) for full phase rules.

### Supported Backends

Check which coding-agent CLIs are installed on `PATH`:

```bash
./octostrange backends
```

| Backend (`--backend`) | Invocation | Key Options |
|---|---|---|
| `agy` | Google Antigravity CLI (`agy -p ... --add-dir ...`) | `--model`, `--effort`, `--auto-approve` |
| `claude` | Claude Code CLI (`claude -p ... --add-dir ...`) | `--model`, `--auto-approve` |
| `codex` | OpenAI Codex CLI (`codex exec --sandbox ... --add-dir ...`) | `--model`, `--auto-approve` |
| `bobshell` | IBM Bob Shell CLI (`bob run ...` / `bobshell run ...`) | `--max-turns`, `--max-cost` |
| `cmd` | Custom command template | `--agent-cmd "... {prompt_file} {verdict_file}"` |
| `manual` | Human / interactive handoff (writes prompts and pauses) | `--resume` |

### Examples

```bash
# Full CEGAR loop with a persistent Ceph worktree and overlapping cluster PRs
./octostrange agent 75026 \
  --backend agy \
  --ceph /path/to/ceph \
  --build-dir /tmp/ceph-octostrange-build \
  --cluster-pr 74065 --cluster-pr 72103 \
  --max-iters 3

# Alternate backends
./octostrange agent 74094 --backend claude   --ceph /path/to/ceph
./octostrange agent 74094 --backend codex    --ceph /path/to/ceph
./octostrange agent 74094 --backend bobshell --ceph /path/to/ceph

# Model + static verification only (no live vstart cluster)
./octostrange agent 74317 --backend agy --ceph /path/to/ceph --no-vstart

# Interactive manual handoff (writes phase prompts under .octostrange/runs/pr-<N>/prompts/)
./octostrange agent 74094 --backend manual --ceph /path/to/ceph
./octostrange agent 74094 --backend manual --ceph /path/to/ceph --resume
```

### Agent Outputs & Safety Boundary

Agent mode **never** pushes commits or posts GitHub comments automatically. Every run writes review artifacts under `.octostrange/runs/pr-<N>/` for human sign-off:

- `review-draft.md` & `review-inline.json` — evidence-backed review findings
- `model.patch` — P model extensions and CEGAR refinements
- `injector.patch` — minimal SyncPoint instrumentation diff (if used)
- `state.json`, `traces/`, `prompts/` — resumable run state and counterexample timelines

---

## Persistent `vstart` Worktree & SyncPoint Witnesses

OctoStrange manages a persistent Ceph git worktree (`<ceph>-octostrange` by default) so `CMAKE_HOME_DIRECTORY` stays stable and incremental `ninja radosgw` / `ninja crimson-osd` rebuilds complete quickly. `vstart prep` automatically installs [`injectors/octostrange_sync_point.h`](../injectors/octostrange_sync_point.h) into `<worktree>/src/rgw/` and [`injectors/octostrange_seastar_sync_point.h`](../injectors/octostrange_seastar_sync_point.h) into `<worktree>/src/crimson/osd/`.

```bash
# 1. Create/reset persistent worktree and stack PR + cluster PR patches
./octostrange vstart prep --ceph /path/to/ceph --pr 75026 --cluster-pr 74065

# 2. Incrementally build affected targets (pass --configure once if build dir is new)
./octostrange vstart build --ceph /path/to/ceph --configure

# 3. Boot vstart, execute reproducer with a deterministic SyncPoint plan, and tear down
./octostrange vstart run \
  --ceph /path/to/ceph \
  --script ./repro.py \
  --sync-plan ./sync.plan \
  --log-dir ./logs

# Crimson OSD + SeaStore (3× crimson-osd, Seastar cooperative SyncPoint latches):
./octostrange vstart prep  --ceph /path/to/ceph --crimson
./octostrange vstart build --ceph /path/to/ceph --crimson --configure
./octostrange vstart run   --ceph /path/to/ceph --crimson --store seastore --osds 3 \
  --script ./repro_crimson.py --sync-plan ./crimson.plan --log-dir ./logs

# 4. Mechanically verify the emitted JSONL witness trace against the plan
./octostrange witness ./sync.plan ./logs/witness.jsonl

# Stop daemons manually if run with --keep-running
./octostrange vstart stop --ceph /path/to/ceph          # classic RGW/OSD
./octostrange vstart stop --ceph /path/to/ceph --crimson # Crimson OSD
```

See [`injectors/README.md`](../injectors/README.md) for both the RGW (`OCTO_SYNC_*`) and Seastar/Crimson (`OCTO_CR_*`) drop-in C++ macros, plan syntax (`dep`, `barrier`, `delay`, `fail`, `action`, `crash`), and canonical RGW & Crimson OSD hook catalogs.

---

## Post-Merge Model Sync & Historical Replay

Keep P models synchronized with `ceph/ceph` `main` via [`baseline.yaml`](../baseline.yaml), and run the 65-case historical regression replay benchmark ([`replay_cases.yaml`](../replay_cases.yaml)):

```bash
# Check whether any model watermark in baseline.yaml is behind origin/main
./octostrange baseline-check --ceph /path/to/ceph --ref origin/main

# Fast-forward irrelevant merges at zero LLM/P cost
./octostrange sync --ceph /path/to/ceph --ref origin/main --fast-forward-only

# Run agent-assisted sync for merges touching modeled domains or @ceph-anchors
./octostrange sync --ceph /path/to/ceph --ref origin/main --backend agy --schedules 5000

# Replay historical upstream bug-introducing merges (M^1 -> M) and clean-fix controls
./octostrange replay --ceph /path/to/ceph --schedules 20000 --jobs 8
./octostrange replay --ceph /path/to/ceph --only T1,T2,C1 --triage-only
```

---

## Risk-Gated Merge Queue (`./octostrange queue`)

Enforce domain- and model-partitioned FIFO serialization with fresh front-of-queue verification for `high` and `critical` PRs:

```bash
# Enqueue a PR (low/medium PRs bypass serialization)
./octostrange queue enqueue 70356 --ceph /path/to/ceph

# Inspect queue order, blocking predecessors, and freshness status
./octostrange queue status --ceph /path/to/ceph

# Run fresh verification for unblocked front-of-queue PR(s)
./octostrange queue verify-head --ceph /path/to/ceph --backend agy

# Strict CI merge gate (exits 0 only when READY_TO_MERGE at queue head)
./octostrange queue check 70356 --ceph /path/to/ceph

# Record merge and immediately invalidate overlapping queued PRs
./octostrange queue complete 70356 --merge-sha <merge-commit-sha>
```

---

## Running OctoStrange Self-Tests

Verify CLI logic, prefix-collision detection, `@ceph-anchor` / `replay_cases.yaml` integrity, SyncPoint witness verification, CEGAR loop transitions, and merge queue semantics:

```bash
./octostrange check-names
python3 -m unittest discover -s tests -v
```
