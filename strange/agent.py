"""CEGAR (Counterexample-Guided Abstraction Refinement) agent loop for OctoStrange.

Orchestrates the closed-loop verification workflow:
    TRIAGE -> MODEL_EXTEND -> SIMULATE -> REPRO_ATTEMPT
                                 ^              |
                                 | (spurious)   v
                            MODEL_REFINE <------+
                                                | (confirmed / clean / budget)
                                                v
                                              REPORT
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess

from .backends import BackendConfig, BackendResult, invoke_backend
from .classifier import ClassificationResult, classify_pr
from .config import REPO_ROOT, load_config
from .report import render_markdown_report
from .runner import (
    TestOutcome,
    compile_model,
    find_expect_coverage_gaps,
    find_prefix_collisions,
    run_model,
)
from .siblings import Finding, run_sibling_checks
from .sync import check_baseline_freshness
from .syncpoint import check_cegar_soundness, verify_witness
from .trace import parse_trace_file, render_trace_markdown
from .vstart import (
    VstartConfig,
    apply_pr_patches,
    check_build_dir_compat,
    ensure_worktree,
)


@dataclass
class AgentOptions:
    pr_number: int
    repo: str = "ceph/ceph"
    config_path: Path | None = None
    ceph_repo: Path | None = None
    ceph_worktree: Path | None = None
    ceph_build_dir: Path | None = None
    rgw_port: int = 8000
    cluster_prs: list[int] = field(default_factory=list)
    backend_cfg: BackendConfig = field(default_factory=BackendConfig)
    max_iters: int = 3
    schedules_fast: int = 2000
    schedules_deep: int = 20000
    jobs: int = 8
    scheduler: str = "pct"
    no_vstart: bool = False
    no_cluster: bool = False
    in_place_models: bool = False
    force: bool = False
    resume: bool = False
    run_dir: Path | None = None
    octostrange_root: Path = field(default_factory=lambda: REPO_ROOT)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _default_run_dir(root: Path, pr_number: int) -> Path:
    return root / ".octostrange" / "runs" / f"pr-{pr_number}"


def _save_state(run_dir: Path, state: dict) -> None:
    state["updated_at"] = _utc_now()
    path = run_dir / "state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")


def _load_state(run_dir: Path) -> dict | None:
    path = run_dir / "state.json"
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _ensure_model_worktree(octostrange_root: Path, run_dir: Path, pr_number: int, in_place: bool) -> Path:
    """Create an isolated git worktree of OctoStrange for P model edits (unless in_place)."""
    if in_place:
        return octostrange_root.resolve()

    wt = run_dir / "model-worktree"
    if wt.exists():
        return wt

    branch = f"octostrange/pr-{pr_number}"
    proc = subprocess.run(
        ["git", "worktree", "add", "-B", branch, str(wt), "HEAD"],
        cwd=str(octostrange_root),
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Failed to create OctoStrange model worktree at {wt}:\n{proc.stderr}")
    return wt


def _export_git_diff(repo_dir: Path, out_path: Path, base_ref: str = "HEAD") -> str:
    proc = subprocess.run(
        ["git", "diff", base_ref],
        cwd=str(repo_dir),
        capture_output=True,
        text=True,
    )
    text = proc.stdout if proc.returncode == 0 else ""
    out_path.write_text(text, encoding="utf-8")
    return text


def _build_model_extend_prompt(
    state: dict,
    run_dir: Path,
    model_root: Path,
    verdict_file: Path,
    *,
    ceph_repo: Path | None,
    repair_error: str = "",
) -> str:
    playbook = model_root / "AGENT_PLAYBOOK.md"
    triage_md = run_dir / "triage.md"
    diff_file = run_dir / "pr.diff"
    models = state["triage"].get("models", {})
    model_list = ", ".join(f"`{m}`" for m in models.keys()) or "(select best fit from `rgw_overwrite`, `rgw_olh`, `rgw_iam_sts`)"

    sections = [
        f"# OctoStrange CEGAR — Phase: MODEL_EXTEND (PR #{state['pr_number']}, Iteration {state['iteration']})",
        "",
        "## Context Files",
        f"- Playbook (READ FIRST): `{playbook}`",
        f"- Triage Report: `{triage_md}`",
        f"- PR Diff: `{diff_file}`",
        f"- OctoStrange Model Workspace (edit P models here): `{model_root}`",
        f"- Matched P Models: {model_list}",
    ]
    if ceph_repo:
        sections.append(f"- Local Ceph Source Checkout (read-only reference): `{ceph_repo}`")
    if state.get("cluster_prs"):
        sections.append(f"- Overlapping Cluster PRs to consider together: {state['cluster_prs']}")

    if repair_error:
        sections += [
            "",
            "## Previous Gate Failure — REPAIR REQUIRED",
            "Your previous edit failed OctoStrange's compile / prefix-collision gate:",
            "```text",
            repair_error,
            "```",
            "Fix the compile error or test-name prefix collision cleanly before finishing.",
        ]

    sections += [
        "",
        "## Objective",
        "1. Read `AGENT_PLAYBOOK.md`, `triage.md`, and `pr.diff` (and inspect surrounding C++ code in Ceph if available).",
        "2. Identify the protocol state transitions, failure paths, guards, xattrs, or concurrency interleavings touched by this PR (and any listed cluster PRs) that are NOT yet covered by the P models.",
        "3. Extend the relevant P model(s) in the model workspace:",
        "   - Add config toggles / actions / fault injections / spec assertions as needed.",
        "   - Add paired `tc...` test cases: a `...Main` / buggy-behavior scenario (`violated`) AND a `...Fix` / PR-behavior scenario (`holds`), plus any high-risk race scenarios against concurrent operations.",
        "   - Update `expect.txt` for every new test case.",
        "4. Verify NO test case name is a prefix of another test case name (`p check -tc` matches by prefix).",
        "5. Run `p compile` in each modified model directory to confirm zero compiler errors.",
        "6. Do NOT push commits or post to GitHub.",
        "",
        "## Required Verdict JSON",
        f"Write a JSON object to `{verdict_file}` with this exact schema:",
        "```json",
        json.dumps(
            {
                "status": "extended",
                "models_touched": list(models.keys()) or ["rgw_overwrite"],
                "new_test_cases": ["tc..."],
                "repro_candidates": [
                    "List any test case names that demonstrate a bug in the PR itself (or unfixed gap) that should be reproduced on vstart"
                ],
                "hypothesis": "One-paragraph summary of what the PR changes and what failure mode(s) the extended model tests.",
                "notes": "Key P files modified and why.",
            },
            indent=2,
        ),
        "```",
        "Set `status` to `no_model_change_needed` only if existing P scenarios already completely cover the PR diff.",
    ]
    return "\n".join(sections) + "\n"


def _build_repro_prompt(
    state: dict,
    run_dir: Path,
    model_root: Path,
    ceph_worktree: Path,
    ceph_build_dir: Path,
    build_compat: dict,
    trace_files: list[str],
    verdict_file: Path,
    *,
    injector_tune: bool = False,
) -> str:
    it = state["iteration"]
    repro_script = run_dir / f"repro_iter{it}.py"
    sync_plan = run_dir / f"sync_iter{it}.plan"
    phase_title = "INJECTOR_TUNE" if injector_tune else "REPRO_ATTEMPT"
    hooks = state["triage"].get("injection_hooks", [])

    sections = [
        f"# OctoStrange CEGAR — Phase: {phase_title} (PR #{state['pr_number']}, Iteration {it})",
        "",
        "## Workspace & Artifacts",
        f"- Playbook: `{model_root / 'AGENT_PLAYBOOK.md'}`",
        f"- SyncPoint Hook Catalog: `{model_root / 'injectors' / 'README.md'}`",
        f"- PR Diff: `{run_dir / 'pr.diff'}`",
        f"- OctoStrange Model Workspace: `{model_root}`",
        f"- Ceph Repro Worktree (PR patches already applied; `src/rgw/octostrange_sync_point.h` pre-installed): `{ceph_worktree}`",
        f"- Ceph Persistent Build Dir: `{ceph_build_dir}` (compat: `{build_compat.get('status')}` — {build_compat.get('message', '')})",
        f"- Write your reproducer script to: `{repro_script}`",
        f"- Write your deterministic SyncPoint latch/fault plan (if concurrent interleaving) to: `{sync_plan}`",
        f"- Known RGW Injection Hooks for this domain: {', '.join(f'`{h}`' for h in hooks) or '(none listed)'}",
        "",
        "## Counterexample Trace(s) to Reproduce",
    ]
    for tf in trace_files:
        sections.append(f"- `{tf}`")
        p = Path(tf)
        if p.is_file():
            sections.append("")
            sections.append(p.read_text(encoding="utf-8")[:6000])

    if injector_tune:
        last_repro = state["repro_attempts"][-1] if state["repro_attempts"] else {}
        sections += [
            "",
            "## Previous Attempt Hit `INJECTOR_GAP`",
            f"- Previous summary: {last_repro.get('summary', '')}",
            f"- Soundness gate note: {last_repro.get('soundness_note', '(none)')}",
            "- Use deterministic SyncPoint dependency latches (`#include \"octostrange_sync_point.h\"` + `OCTO_SYNC_POINT_YIELD(...)` / `OCTO_SYNC_INJECT_YIELD(...)`) rather than `sleep()` delays so the exact interleaving is enforced and witnessed in `witness.jsonl`.",
            "- Rebuild incrementally (`ninja -C <build_dir> radosgw radosgw-admin`) and re-run with `--sync-plan`.",
        ]

    sections += [
        "",
        "## Objective (CEGAR Concrete Feasibility Check)",
        "1. Map every step in the P counterexample trace back to exact C++ functions/lines in the Ceph worktree.",
        "2. Check if real Ceph prevents the trace via a mechanism the P model abstracted away (e.g., an extra lock, `assert_ver`, compound RADOS op, tag/epoch guard, or precondition).",
        f"   - Prefer enforcing the exact interleaving via deterministic `SyncPoint` latches (`dep <before> -> <after>` in `{sync_plan}` + `#include \"octostrange_sync_point.h\"`) rather than sleeps.",
        "   - Note: OctoStrange's CEGAR soundness gate mechanically verifies `witness.jsonl` when a `sync_plan` is present — it will BLOCK `HELD_MODEL_SPURIOUS` if planned latch edges were `UNREACHED`!",
        f"3. Write `{repro_script}` (using `RGW_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `CEPH_CONF`, `RADOSGW_ADMIN`, `RADOS_BIN` from env) and `{sync_plan}` for any multi-thread race.",
        f"4. Build incrementally and run on vstart via:",
        f"   `./octostrange vstart run --ceph {state['ceph_repo']} --worktree {ceph_worktree} --build-dir {ceph_build_dir} --script {repro_script} --sync-plan {sync_plan} --log-dir {run_dir / f'vstart_iter{it}'}`",
        "   (Add `--build` if you added SyncPoint hooks or haven't built the patched tree yet.)",
        "5. Inspect the live cluster result, `witness.jsonl`, and RGW logs, and classify accurately.",
        "6. Do NOT push commits or post comments to GitHub.",
        "",
        "## Required Verdict JSON",
        f"Write a JSON object to `{verdict_file}` with this schema:",
        "```json",
        json.dumps(
            {
                "verdict": "REPRODUCED | HELD_MODEL_SPURIOUS | INJECTOR_GAP | CODE_VERIFIED_ONLY | BUILD_FAILED | INFRA_ERROR",
                "test_case": "tc...",
                "summary": "Clear factual summary of what happened on vstart (or why C++ prevents it).",
                "repro_script": str(repro_script),
                "sync_plan": str(sync_plan),
                "witness_file": str(run_dir / f"vstart_iter{it}" / "witness.jsonl"),
                "injector_files": ["src/rgw/..."],
                "mismatch_reason": "Required if HELD_MODEL_SPURIOUS: exact guard/lock/atomic-op in Ceph C++ missing from the P model.",
                "cpp_evidence": [{"file": "src/rgw/...", "line": 123, "note": "..."}],
                "inline_comments": [{"path": "src/rgw/...", "line": 123, "body": "Concrete inline review comment if bug confirmed."}],
            },
            indent=2,
        ),
        "```",
    ]
    return "\n".join(sections) + "\n"


def _build_model_refine_prompt(
    state: dict,
    run_dir: Path,
    model_root: Path,
    verdict_file: Path,
    *,
    ceph_worktree: Path | None,
    repair_error: str = "",
) -> str:
    last_repro = state["repro_attempts"][-1] if state["repro_attempts"] else {}
    last_sim = state["simulations"][-1] if state["simulations"] else {}
    traces = last_sim.get("trace_markdowns", [])

    sections = [
        f"# OctoStrange CEGAR — Phase: MODEL_REFINE (PR #{state['pr_number']}, Iteration {state['iteration']} -> {state['iteration'] + 1})",
        "",
        "## Why We Are Refining the Model (Spurious Counterexample)",
        "The live vstart reproducer attempt determined that the P counterexample is **spurious** (over-approximated real Ceph behavior):",
        f"- **Test Case:** `{last_repro.get('test_case', '')}`",
        f"- **Mismatch Reason:** {last_repro.get('mismatch_reason') or last_repro.get('summary', '')}",
        f"- **C++ Evidence:** `{json.dumps(last_repro.get('cpp_evidence', []))}`",
        f"- **Previous Counterexample Trace(s):** {', '.join(f'`{t}`' for t in traces)}",
        f"- **OctoStrange Model Workspace:** `{model_root}`",
    ]
    if ceph_worktree:
        sections.append(f"- **Ceph Worktree (inspect C++ guards here):** `{ceph_worktree}`")

    if repair_error:
        sections += [
            "",
            "## Previous Gate Failure — REPAIR REQUIRED",
            "```text",
            repair_error,
            "```",
        ]

    sections += [
        "",
        "## Objective (CEGAR Abstraction Refinement)",
        "1. Inspect the C++ evidence above and locate the over-approximated transition in the P model.",
        "2. Tighten the P model so it faithfully enforces the real Ceph invariant/lock/guard/ordering.",
        "   - Do NOT weaken any safety specification (`PSpec/*.p`) just to hide a failure — only refine the *protocol/store model* (`PSrc/*.p`) to match actual Ceph code!",
        "3. Update `expect.txt` if a scenario's expected outcome legitimately changes from `violated` to `holds` under the refined model (document why).",
        "4. Verify zero prefix collisions and clean `p compile`.",
        "",
        "## Required Verdict JSON",
        f"Write a JSON object to `{verdict_file}`:",
        "```json",
        json.dumps(
            {
                "status": "refined",
                "models_touched": state.get("models_touched", []),
                "refinement_summary": "Exact P model change made to match Ceph C++ behavior.",
                "repro_candidates": [],
                "notes": "...",
            },
            indent=2,
        ),
        "```",
    ]
    return "\n".join(sections) + "\n"


def _validate_models_gate(model_root: Path, model_names: list[str]) -> str:
    """Deterministic gate: verify zero prefix collisions, expect coverage, and clean `p compile`."""
    errors: list[str] = []
    for name in model_names:
        mdir = model_root / name
        if not mdir.is_dir():
            errors.append(f"Model directory does not exist: {mdir}")
            continue
        collisions = find_prefix_collisions(mdir)
        if collisions:
            pairs = ", ".join(f"{a} -> {b}" for a, b in collisions[:10])
            errors.append(f"[{name}] Prefix collision(s) (`p check -tc` matches by prefix): {pairs}")
        missing_exp, missing_ptst = find_expect_coverage_gaps(mdir)
        if missing_exp:
            errors.append(f"[{name}] Test(s) declared in PTst/ missing from expect.txt: {', '.join(missing_exp[:10])}")
        if missing_ptst:
            errors.append(f"[{name}] Test(s) in expect.txt missing from PTst/: {', '.join(missing_ptst[:10])}")
        if not collisions:
            try:
                compile_model(mdir)
            except Exception as exc:
                errors.append(f"[{name}] {exc}")
    return "\n\n".join(errors)


def _render_final_report(state: dict, run_dir: Path) -> str:
    triage = state.get("triage", {})
    pr = triage.get("pr", {})
    lines = [
        f"# OctoStrange CEGAR Verification Report — PR #{state['pr_number']}",
        "",
        f"- **Title:** {pr.get('title', '(unknown)')}",
        f"- **Author:** `@{pr.get('author', 'unknown')}` | **Head:** `{str(pr.get('head_sha', ''))[:11]}`",
        f"- **Final Verdict:** **`{state.get('final_verdict', 'UNKNOWN')}`**",
        f"- **CEGAR Iterations Completed:** {state.get('iteration', 0)} / {state.get('max_iters', 3)}",
        f"- **Agent Backend:** `{state.get('backend', '')}`",
        f"- **Generated:** `{_utc_now()}`",
        "",
    ]

    # Sibling findings
    sibs = triage.get("findings") or []
    lines.append("## Static Sibling-Site & Lifetime Findings")
    if not sibs:
        lines.append("None.")
    else:
        for f in sibs:
            lines.append(
                f"- **[{str(f.get('severity', '')).upper()}] `{f.get('rule_id')}`** "
                f"`{f.get('path')}:{f.get('line')}` (`{f.get('function')}`): {f.get('message')}"
            )
    lines.append("")

    # CEGAR iteration ledger
    lines.append("## CEGAR Loop History")
    lines.append("")
    sims = state.get("simulations", [])
    repros = state.get("repro_attempts", [])
    refines = state.get("refinements", [])

    if not sims and not repros:
        lines.append("_No simulation iterations were executed._")
    else:
        for idx, sim in enumerate(sims, start=1):
            lines.append(f"### Iteration {idx}")
            lines.append(
                f"- **Simulation:** {sim.get('ok_count', 0)}/{sim.get('total_count', 0)} matched `expect.txt`; "
                f"unexpected={len(sim.get('unexpected', []))}, repro_targets={len(sim.get('repro_targets', []))}"
            )
            for tm in sim.get("trace_markdowns", []):
                lines.append(f"  - Trace: `{tm}`")
            if idx - 1 < len(repros):
                rp = repros[idx - 1]
                lines.append(f"- **vstart Repro Verdict:** `{rp.get('verdict', 'N/A')}` — {rp.get('summary', '')}")
                if rp.get("repro_script"):
                    lines.append(f"  - Script: `{rp['repro_script']}`")
                if rp.get("soundness_note"):
                    lines.append(f"  - SyncPoint Soundness Gate: {rp['soundness_note']}")
                if rp.get("mismatch_reason"):
                    lines.append(f"  - Abstraction Mismatch: {rp['mismatch_reason']}")
            if idx - 1 < len(refines):
                rf = refines[idx - 1]
                lines.append(f"- **Model Refinement:** {rf.get('refinement_summary', '')}")
            lines.append("")

    # Inline comment drafts
    inline_comments: list[dict] = []
    for rp in repros:
        for c in rp.get("inline_comments") or []:
            if isinstance(c, dict) and c.get("path") and c.get("body"):
                inline_comments.append(c)

    if inline_comments:
        lines.append("## Draft Inline PR Review Comments (NOT posted automatically)")
        lines.append("")
        for c in inline_comments:
            lines.append(f"- **`{c['path']}:{c.get('line', '?')}`**:")
            lines.append(f"  > {c['body']}")
        lines.append("")

    lines.append("## Artifacts")
    lines.append(f"- State: `{run_dir / 'state.json'}`")
    lines.append(f"- Triage: `{run_dir / 'triage.md'}`")
    lines.append(f"- P Model Diff: `{run_dir / 'model.patch'}`")
    if (run_dir / "injector.patch").is_file():
        lines.append(f"- Ceph Injector Diff: `{run_dir / 'injector.patch'}`")
    lines.append(f"- Draft Inline Review JSON: `{run_dir / 'review-inline.json'}`")
    return "\n".join(lines) + "\n"


def _write_final_artifacts(state: dict, run_dir: Path, model_root: Path) -> None:
    # Export P model diff from model worktree
    if (model_root / ".git").exists():
        _export_git_diff(model_root, run_dir / "model.patch")

    # Collect draft inline review comments
    inline_comments: list[dict] = []
    for rp in state.get("repro_attempts", []):
        for c in rp.get("inline_comments") or []:
            if isinstance(c, dict) and c.get("path") and c.get("body"):
                inline_comments.append(c)

    review_payload = {
        "pr_number": state["pr_number"],
        "repo": state["repo"],
        "final_verdict": state.get("final_verdict", ""),
        "event": "COMMENT",
        "comments": inline_comments,
    }
    (run_dir / "review-inline.json").write_text(
        json.dumps(review_payload, indent=2) + "\n", encoding="utf-8"
    )
    report_md = _render_final_report(state, run_dir)
    (run_dir / "review-draft.md").write_text(report_md, encoding="utf-8")


def run_cegar_agent(opts: AgentOptions) -> dict:
    """Execute or resume the full OctoStrange CEGAR verification loop for a PR."""
    root = opts.octostrange_root.resolve()
    run_dir = (opts.run_dir or _default_run_dir(root, opts.pr_number)).resolve()
    run_dir.mkdir(parents=True, exist_ok=True)

    state: dict | None = _load_state(run_dir) if opts.resume else None
    if state is None:
        state = {
            "pr_number": opts.pr_number,
            "repo": opts.repo,
            "backend": opts.backend_cfg.backend,
            "ceph_repo": str(opts.ceph_repo.resolve()) if opts.ceph_repo else "",
            "ceph_worktree": str(opts.ceph_worktree.resolve()) if opts.ceph_worktree else "",
            "ceph_build_dir": str(opts.ceph_build_dir.resolve()) if opts.ceph_build_dir else "",
            "cluster_prs": list(opts.cluster_prs),
            "phase": "TRIAGE",
            "status": "running",
            "iteration": 1,
            "max_iters": opts.max_iters,
            "created_at": _utc_now(),
            "updated_at": _utc_now(),
            "model_root": "",
            "models_touched": [],
            "repro_candidates": [],
            "triage": {},
            "simulations": [],
            "repro_attempts": [],
            "refinements": [],
            "phases_log": [],
            "final_verdict": "",
            "waiting_prompt": "",
            "waiting_verdict_file": "",
        }
        _save_state(run_dir, state)
    else:
        # Allow overriding backend / max_iters on resume
        state["backend"] = opts.backend_cfg.backend
        state["max_iters"] = opts.max_iters
        state["status"] = "running"
        state["waiting_prompt"] = ""
        state["waiting_verdict_file"] = ""
        _save_state(run_dir, state)

    # ── Phase 1: TRIAGE (deterministic) ──────────────────────────────────────
    if state["phase"] == "TRIAGE":
        cfg = load_config(opts.config_path)
        cls: ClassificationResult
        cls, diff_text = classify_pr(
            opts.pr_number, cfg, repo=opts.repo, check_cluster=not opts.no_cluster
        )
        (run_dir / "pr.diff").write_text(diff_text, encoding="utf-8")

        findings: list[Finding] = []
        if opts.ceph_repo:
            findings = run_sibling_checks(cls.sibling_rules, opts.ceph_repo.resolve(), diff_text=diff_text)
        elif cls.sibling_rules:
            findings = run_sibling_checks(cls.sibling_rules, Path("/nonexistent"), diff_text=diff_text)

        triage_md = render_markdown_report(cls, findings=findings)
        (run_dir / "triage.md").write_text(triage_md, encoding="utf-8")

        # Merge explicitly requested cluster PRs with top overlapping open PRs (if any)
        state["triage"] = {
            **asdict(cls),
            "models": cls.models,
            "injection_hooks": cls.injection_hooks,
            "sibling_rules": cls.sibling_rules,
            "findings": [asdict(f) for f in findings],
        }
        model_root = _ensure_model_worktree(root, run_dir, opts.pr_number, opts.in_place_models)
        state["model_root"] = str(model_root)
        state["models_touched"] = list(cls.models.keys())

        # Check whether baseline.yaml is behind ceph/ceph main for touched models
        baseline_warnings: list[dict] = []
        if opts.ceph_repo and cls.models and (root / "baseline.yaml").is_file():
            try:
                freshness = check_baseline_freshness(
                    ceph_repo=opts.ceph_repo.resolve(),
                    models=list(cls.models.keys()),
                    cfg=cfg,
                    octostrange_root=root,
                    target_ref="HEAD",
                )
                for fr in freshness:
                    if fr.needs_model_update:
                        baseline_warnings.append({
                            "model": fr.model,
                            "synced_commit": fr.synced_commit[:12],
                            "target_commit": fr.target_commit[:12],
                            "relevant_merges": [
                                r.commit.pr_number or r.commit.sha[:12]
                                for r in fr.relevant_commits
                            ],
                        })
            except Exception:
                pass
        state["baseline_drift"] = baseline_warnings

        if not cls.domains and not opts.force:
            state["final_verdict"] = "LOW_RISK_SKIPPED"
            state["phase"] = "REPORT"
        else:
            state["phase"] = "MODEL_EXTEND"
        _save_state(run_dir, state)

    model_root = Path(state["model_root"] or str(root)).resolve()

    # ── Main CEGAR Loop ──────────────────────────────────────────────────────
    while state["phase"] != "REPORT":
        phase = state["phase"]
        it = state["iteration"]

        # ── Phase 2: MODEL_EXTEND ────────────────────────────────────────────
        if phase == "MODEL_EXTEND":
            repair_error = ""
            for attempt in range(3):
                step_tag = f"iter{it}_model_extend" if attempt == 0 else f"iter{it}_model_extend_repair{attempt}"
                prompt_file = run_dir / "prompts" / f"{step_tag}.md"
                verdict_file = run_dir / "phases" / f"{step_tag}_verdict.json"
                log_file = run_dir / "phases" / f"{step_tag}.log"

                prompt = _build_model_extend_prompt(
                    state,
                    run_dir,
                    model_root,
                    verdict_file,
                    ceph_repo=opts.ceph_repo,
                    repair_error=repair_error,
                )
                add_dirs = [run_dir]
                if opts.ceph_repo and opts.ceph_repo.exists():
                    add_dirs.append(opts.ceph_repo)

                res: BackendResult = invoke_backend(
                    opts.backend_cfg,
                    phase=step_tag,
                    prompt_text=prompt,
                    prompt_file=prompt_file,
                    verdict_file=verdict_file,
                    log_file=log_file,
                    cwd=model_root,
                    add_dirs=add_dirs,
                )
                state["phases_log"].append({"phase": step_tag, "ok": res.ok, "elapsed_sec": res.elapsed_sec, "verdict": res.verdict})

                if res.waiting_for_manual:
                    state["status"] = "waiting_for_manual"
                    state["final_verdict"] = "WAITING_FOR_AGENT"
                    state["waiting_prompt"] = res.prompt_file
                    state["waiting_verdict_file"] = res.verdict_file
                    _save_state(run_dir, state)
                    return state

                if not res.ok:
                    state["final_verdict"] = "FAILED"
                    state["error"] = res.error or f"MODEL_EXTEND failed ({step_tag})"
                    state["phase"] = "REPORT"
                    _save_state(run_dir, state)
                    break

                verdict = res.verdict
                touched = verdict.get("models_touched") or state.get("models_touched") or []
                state["models_touched"] = list(dict.fromkeys(touched))
                state["repro_candidates"] = list(verdict.get("repro_candidates") or [])
                state["new_test_cases"] = list(verdict.get("new_test_cases") or [])

                # Deterministic compile + prefix-collision gate
                gate_err = _validate_models_gate(model_root, state["models_touched"])
                if not gate_err:
                    state["phase"] = "SIMULATE"
                    _save_state(run_dir, state)
                    break

                repair_error = gate_err
                if attempt == 2:
                    state["final_verdict"] = "FAILED"
                    state["error"] = f"P model compile/prefix gate failed after repairs:\n{gate_err}"
                    state["phase"] = "REPORT"
                    _save_state(run_dir, state)
                    break
            continue

        # ── Phase 3: SIMULATE ────────────────────────────────────────────────
        if phase == "SIMULATE":
            models_map: dict[str, list[str]] = dict(state["triage"].get("models") or {})
            for m in state.get("models_touched") or []:
                models_map.setdefault(m, [""])

            all_outcomes: list[TestOutcome] = []
            unexpected: list[dict] = []
            repro_targets: list[dict] = []
            trace_markdowns: list[str] = []
            repro_candidates = set(state.get("repro_candidates") or [])
            new_tests = set(state.get("new_test_cases") or [])

            for model_name, prefixes in models_map.items():
                # Run fast first; if no unexpected failures, follow up with deep schedules
                try:
                    outcomes = run_model(
                        model_name,
                        prefixes=prefixes if not new_tests else None,
                        test_cases=(sorted(new_tests) if new_tests else None),
                        schedules=opts.schedules_fast,
                        jobs=opts.jobs,
                        scheduler=opts.scheduler,
                        repo_root=model_root,
                        check_collisions=True,
                        parse_traces=True,
                    )
                    # If fast run was clean on targeted tests, escalate to deep schedules on matched prefixes
                    if all(o.status == "ok" for o in outcomes) and opts.schedules_deep > opts.schedules_fast:
                        outcomes = run_model(
                            model_name,
                            prefixes=prefixes,
                            schedules=opts.schedules_deep,
                            jobs=opts.jobs,
                            scheduler=opts.scheduler,
                            repo_root=model_root,
                            check_collisions=True,
                            parse_traces=True,
                        )
                except Exception as exc:
                    state["final_verdict"] = "FAILED"
                    state["error"] = f"Simulation error in {model_name}: {exc}"
                    state["phase"] = "REPORT"
                    _save_state(run_dir, state)
                    break

                all_outcomes.extend(outcomes)
                for o in outcomes:
                    is_unexpected = o.status != "ok"
                    is_candidate = o.test_case in repro_candidates and o.got == "violated"
                    if is_unexpected or is_candidate:
                        md_path = ""
                        if o.trace_path and Path(o.trace_path).is_file():
                            parsed = parse_trace_file(Path(o.trace_path))
                            md_file = run_dir / "traces" / f"iter{it}_{o.test_case}.md"
                            md_file.parent.mkdir(parents=True, exist_ok=True)
                            md_file.write_text(render_trace_markdown(parsed), encoding="utf-8")
                            md_path = str(md_file)
                            trace_markdowns.append(md_path)
                        item = {
                            "model": model_name,
                            "test_case": o.test_case,
                            "want": o.want,
                            "got": o.got,
                            "status": o.status,
                            "error_log": o.error_log,
                            "trace_path": o.trace_path,
                            "trace_markdown": md_path,
                        }
                        if is_unexpected:
                            unexpected.append(item)
                        if is_candidate or (is_unexpected and o.got == "violated"):
                            repro_targets.append(item)

            if state["phase"] == "REPORT":
                break

            sim_record = {
                "iteration": it,
                "total_count": len(all_outcomes),
                "ok_count": sum(1 for o in all_outcomes if o.status == "ok"),
                "unexpected": unexpected,
                "repro_targets": repro_targets,
                "trace_markdowns": trace_markdowns,
            }
            state["simulations"].append(sim_record)

            if not repro_targets and not unexpected:
                state["final_verdict"] = "VERIFIED_CLEAN"
                state["phase"] = "REPORT"
            elif opts.no_vstart or not opts.ceph_repo:
                state["final_verdict"] = "MODEL_COUNTEREXAMPLE_ONLY"
                state["phase"] = "REPORT"
            else:
                state["phase"] = "REPRO_ATTEMPT"
            _save_state(run_dir, state)
            continue

        # ── Phase 4: REPRO_ATTEMPT (+ optional INJECTOR_TUNE) ────────────────
        if phase == "REPRO_ATTEMPT":
            vcfg = VstartConfig(
                ceph_repo=opts.ceph_repo.resolve(),
                worktree_dir=opts.ceph_worktree,
                build_dir=opts.ceph_build_dir,
                rgw_port=opts.rgw_port,
                jobs=opts.jobs,
            )
            branch = f"octostrange/pr-{opts.pr_number}"
            try:
                wt = ensure_worktree(vcfg, branch)
                pr_list = [opts.pr_number, *[p for p in opts.cluster_prs if p != opts.pr_number]]
                patch_res = apply_pr_patches(wt, pr_list, repo=opts.repo)
            except Exception as exc:
                state["repro_attempts"].append(
                    {"iteration": it, "verdict": "INFRA_ERROR", "summary": f"Worktree prep failed: {exc}"}
                )
                state["final_verdict"] = "FAILED"
                state["phase"] = "REPORT"
                _save_state(run_dir, state)
                break

            if not patch_res.ok:
                state["repro_attempts"].append(
                    {
                        "iteration": it,
                        "verdict": "INFRA_ERROR",
                        "summary": f"Failed to apply {patch_res.failed_item}: {patch_res.error}",
                    }
                )
                state["final_verdict"] = "FAILED"
                state["phase"] = "REPORT"
                _save_state(run_dir, state)
                break

            compat = asdict(check_build_dir_compat(vcfg))
            state["ceph_worktree"] = str(wt)
            state["ceph_build_dir"] = str(vcfg.resolved_build_dir())
            last_sim = state["simulations"][-1]
            traces = last_sim.get("trace_markdowns", [])

            final_repro_verdict: dict = {}
            for tune_pass in (False, True):
                step_tag = f"iter{it}_repro" if not tune_pass else f"iter{it}_injector_tune"
                prompt_file = run_dir / "prompts" / f"{step_tag}.md"
                verdict_file = run_dir / "phases" / f"{step_tag}_verdict.json"
                log_file = run_dir / "phases" / f"{step_tag}.log"

                prompt = _build_repro_prompt(
                    state,
                    run_dir,
                    model_root,
                    wt,
                    vcfg.resolved_build_dir(),
                    compat,
                    traces,
                    verdict_file,
                    injector_tune=tune_pass,
                )
                res = invoke_backend(
                    opts.backend_cfg,
                    phase=step_tag,
                    prompt_text=prompt,
                    prompt_file=prompt_file,
                    verdict_file=verdict_file,
                    log_file=log_file,
                    cwd=model_root,
                    add_dirs=[run_dir, wt],
                )
                state["phases_log"].append({"phase": step_tag, "ok": res.ok, "elapsed_sec": res.elapsed_sec, "verdict": res.verdict})

                if res.waiting_for_manual:
                    state["status"] = "waiting_for_manual"
                    state["final_verdict"] = "WAITING_FOR_AGENT"
                    state["waiting_prompt"] = res.prompt_file
                    state["waiting_verdict_file"] = res.verdict_file
                    _save_state(run_dir, state)
                    return state

                v = dict(res.verdict or {})
                v.setdefault("iteration", it)
                if not v.get("verdict"):
                    v["verdict"] = "INFRA_ERROR" if not res.ok else "CODE_VERIFIED_ONLY"
                    v.setdefault("summary", res.error or "No structured verdict emitted by backend.")

                # Mechanical CEGAR Soundness Gate: if a SyncPoint plan exists for this
                # iteration, verify the witness JSONL before allowing HELD_MODEL_SPURIOUS!
                plan_cand = Path(v["sync_plan"]) if v.get("sync_plan") else (run_dir / f"sync_iter{it}.plan")
                if plan_cand.is_file():
                    witness_cand = (
                        Path(v["witness_file"])
                        if v.get("witness_file")
                        else (run_dir / f"vstart_iter{it}" / "witness.jsonl")
                    )
                    wrep = verify_witness(plan_cand, witness_cand)
                    v["witness"] = wrep.to_dict()
                    eff_verdict, note = check_cegar_soundness(v["verdict"], wrep)
                    if eff_verdict != v["verdict"]:
                        v["claimed_verdict"] = v["verdict"]
                        v["verdict"] = eff_verdict
                    if note:
                        v["soundness_note"] = note

                state["repro_attempts"].append(v)
                final_repro_verdict = v

                # Export any custom injector diff added on top of the PR commit
                _export_git_diff(wt, run_dir / "injector.patch")

                # Only do one extra INJECTOR_TUNE pass when the first pass reports INJECTOR_GAP
                if v["verdict"] != "INJECTOR_GAP":
                    break

            vcode = final_repro_verdict.get("verdict", "INFRA_ERROR")
            if vcode == "REPRODUCED":
                state["final_verdict"] = "CONFIRMED_BUG"
                state["phase"] = "REPORT"
            elif vcode == "HELD_MODEL_SPURIOUS":
                if it < state["max_iters"]:
                    state["phase"] = "MODEL_REFINE"
                else:
                    state["final_verdict"] = "MAX_ITERS_REACHED"
                    state["phase"] = "REPORT"
            elif vcode in ("CODE_VERIFIED_ONLY", "INJECTOR_GAP"):
                state["final_verdict"] = "CODE_VERIFIED_UNREPRODUCED"
                state["phase"] = "REPORT"
            else:
                state["final_verdict"] = "FAILED"
                state["phase"] = "REPORT"
            _save_state(run_dir, state)
            continue

        # ── Phase 5: MODEL_REFINE (CEGAR Abstraction Refinement) ─────────────
        if phase == "MODEL_REFINE":
            repair_error = ""
            wt_path = Path(state["ceph_worktree"]) if state.get("ceph_worktree") else None
            for attempt in range(3):
                step_tag = f"iter{it}_model_refine" if attempt == 0 else f"iter{it}_model_refine_repair{attempt}"
                prompt_file = run_dir / "prompts" / f"{step_tag}.md"
                verdict_file = run_dir / "phases" / f"{step_tag}_verdict.json"
                log_file = run_dir / "phases" / f"{step_tag}.log"

                prompt = _build_model_refine_prompt(
                    state,
                    run_dir,
                    model_root,
                    verdict_file,
                    ceph_worktree=wt_path,
                    repair_error=repair_error,
                )
                add_dirs = [run_dir]
                if wt_path and wt_path.exists():
                    add_dirs.append(wt_path)

                res = invoke_backend(
                    opts.backend_cfg,
                    phase=step_tag,
                    prompt_text=prompt,
                    prompt_file=prompt_file,
                    verdict_file=verdict_file,
                    log_file=log_file,
                    cwd=model_root,
                    add_dirs=add_dirs,
                )
                state["phases_log"].append({"phase": step_tag, "ok": res.ok, "elapsed_sec": res.elapsed_sec, "verdict": res.verdict})

                if res.waiting_for_manual:
                    state["status"] = "waiting_for_manual"
                    state["final_verdict"] = "WAITING_FOR_AGENT"
                    state["waiting_prompt"] = res.prompt_file
                    state["waiting_verdict_file"] = res.verdict_file
                    _save_state(run_dir, state)
                    return state

                if not res.ok:
                    state["final_verdict"] = "FAILED"
                    state["error"] = res.error or f"MODEL_REFINE failed ({step_tag})"
                    state["phase"] = "REPORT"
                    _save_state(run_dir, state)
                    break

                verdict = res.verdict
                touched = verdict.get("models_touched") or state.get("models_touched") or []
                state["models_touched"] = list(dict.fromkeys(touched))
                if "repro_candidates" in verdict:
                    state["repro_candidates"] = list(verdict.get("repro_candidates") or [])

                gate_err = _validate_models_gate(model_root, state["models_touched"])
                if not gate_err:
                    state["refinements"].append(
                        {
                            "iteration": it,
                            "refinement_summary": verdict.get("refinement_summary", ""),
                            "notes": verdict.get("notes", ""),
                        }
                    )
                    state["iteration"] = it + 1
                    state["phase"] = "SIMULATE"
                    _save_state(run_dir, state)
                    break

                repair_error = gate_err
                if attempt == 2:
                    state["final_verdict"] = "FAILED"
                    state["error"] = f"Refined model failed compile/prefix gate:\n{gate_err}"
                    state["phase"] = "REPORT"
                    _save_state(run_dir, state)
                    break
            continue

        raise RuntimeError(f"Unknown CEGAR phase: {phase!r}")

    # ── Phase 6: REPORT ──────────────────────────────────────────────────────
    _write_final_artifacts(state, run_dir, model_root)
    state["status"] = "completed"
    _save_state(run_dir, state)
    return state
