"""Post-merge model co-evolution, drift detection, and regression gating.

Keeps OctoStrange's formal P models synchronized with upstream `ceph/ceph` `main`
after PRs merge:

1. Maintains per-model `synced_commit` watermarks, promoted PR lists, and known
   regressions in `baseline.yaml`.
2. Scans merged commits since `synced_commit` using dual-granularity drift
   detection:
     - coarse path + symbol domains from `classifier.yaml`, and
     - fine-grained `// @ceph-anchor <path>:<symbol>` comments in `PSrc/*.p`.
3. Zero-cost fast-forwards `synced_commit` past irrelevant merges.
4. For relevant merges, supports fast-path promotion (reusing verified pre-merge
   CEGAR runs from `.octostrange/runs/pr-<N>/`) or fresh agentic sync via any
   configured backend (`agy`, `claude`, `codex`, `bobshell`, `cmd`, `manual`).
5. Enforces a strict **Soundness & Post-Merge Regression Gate**:
     - zero prefix collisions and zero `expect.txt` gaps,
     - NEVER allows silent weakening of an existing `OK` invariant to `BUG`,
     - flags any `OK -> BUG` flip as a post-merge regression alert for CEGAR
       `vstart` + `SyncPoint` confirmation on live `ceph/ceph` `main`.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
from typing import Any

from .backends import BackendConfig, BackendResult, invoke_backend
from .classifier import RISK_ORDER, classify_pr_data, parse_diff_hunks
from .config import REPO_ROOT, load_config
from .github import PRInfo
from .runner import (
    TestOutcome,
    find_expect_coverage_gaps,
    find_prefix_collisions,
    parse_expect_file,
    run_model,
)
from .trace import render_trace_markdown


DEFAULT_BASELINE_PATH = REPO_ROOT / "baseline.yaml"

_RE_ANCHOR = re.compile(
    r"^\s*//\s*@ceph-anchor\s+(\S+?):(\S+)\s*$", re.MULTILINE
)
_RE_MERGE_PR = re.compile(r"Merge pull request #(\d+)\b")
_RE_SUBJECT_PR = re.compile(r"\(#(\d+)\)\s*$")


@dataclass
class CephAnchor:
    model: str
    path: str
    symbol: str
    source_file: str
    line: int


@dataclass
class MergedCommit:
    sha: str
    parent_sha: str
    subject: str
    pr_number: int | None
    author: str
    date: str
    files: list[str] = field(default_factory=list)
    diff_text: str = ""


@dataclass
class CommitRelevance:
    commit: MergedCommit
    relevant_models: dict[str, list[str]] = field(default_factory=dict)
    matched_domains: list[str] = field(default_factory=list)
    matched_anchors: dict[str, list[str]] = field(default_factory=dict)
    overall_risk: str = "none"
    sibling_rules: list[str] = field(default_factory=list)
    pre_merge_run_dir: str | None = None
    pre_merge_sha_match: bool | None = None

    @property
    def is_relevant(self) -> bool:
        return bool(self.relevant_models or self.matched_anchors)

    def models_touched(self) -> list[str]:
        out: list[str] = []
        for m in list(self.relevant_models.keys()) + list(self.matched_anchors.keys()):
            if m not in out:
                out.append(m)
        return out


@dataclass
class RegressionFlip:
    model: str
    test_case: str
    old_expect: str
    new_expect: str
    new_got: str
    reason: str
    error_log: str = ""
    trace_path: str = ""


@dataclass
class SyncGateResult:
    model: str
    passed: bool
    collisions: list[tuple[str, str]] = field(default_factory=list)
    missing_from_expect: list[str] = field(default_factory=list)
    missing_from_ptst: list[str] = field(default_factory=list)
    ok_to_bug_flips: list[RegressionFlip] = field(default_factory=list)
    bug_to_ok_fixes: list[str] = field(default_factory=list)
    unexpected_outcomes: list[TestOutcome] = field(default_factory=list)
    total_checked: int = 0


@dataclass
class ModelFreshness:
    model: str
    synced_commit: str
    target_commit: str
    total_commits_behind: int
    relevant_commits: list[CommitRelevance] = field(default_factory=list)
    irrelevant_count: int = 0
    safe_fast_forward_sha: str | None = None

    @property
    def up_to_date(self) -> bool:
        return self.total_commits_behind == 0

    @property
    def needs_model_update(self) -> bool:
        return bool(self.relevant_commits)


@dataclass
class SyncOptions:
    ceph_repo: Path
    target_ref: str = "origin/main"
    since_sha: str | None = None
    models: list[str] | None = None
    pr_filter: int | None = None
    check_only: bool = False
    fast_forward_only: bool = False
    backend_cfg: BackendConfig = field(default_factory=BackendConfig)
    schedules: int = 5000
    jobs: int = 8
    scheduler: str = "pct"
    open_pr: bool = False
    octostrange_root: Path = field(default_factory=lambda: REPO_ROOT)
    baseline_path: Path | None = None
    config_path: Path | None = None
    max_commits: int = 200


@dataclass
class ModelSyncOutcome:
    model: str
    action: str  # up_to_date | fast_forwarded | drift_detected | synced | regression_detected | manual_pending | error
    old_commit: str
    new_commit: str
    relevant_prs: list[int] = field(default_factory=list)
    relevant_shas: list[str] = field(default_factory=list)
    fast_path_prs: list[int] = field(default_factory=list)
    gate: SyncGateResult | None = None
    alert_report_path: str = ""
    notes: str = ""


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_baseline(path: Path | None = None) -> dict[str, Any]:
    import yaml

    bpath = path or DEFAULT_BASELINE_PATH
    if not bpath.is_file():
        return {"repo": "ceph/ceph", "branch": "main", "models": {}}
    with bpath.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    data.setdefault("repo", "ceph/ceph")
    data.setdefault("branch", "main")
    data.setdefault("models", {})
    return data


def save_baseline(data: dict[str, Any], path: Path | None = None) -> None:
    import yaml

    bpath = path or DEFAULT_BASELINE_PATH
    header = (
        "# OctoStrange Post-Merge Baseline Watermark\n"
        "# Updated automatically by `./octostrange sync`.\n\n"
    )
    body = yaml.safe_dump(data, sort_keys=False, default_flow_style=False)
    bpath.write_text(header + body, encoding="utf-8")


def discover_model_anchors(
    octostrange_root: Path = REPO_ROOT,
    models: list[str] | None = None,
) -> list[CephAnchor]:
    """Parse `// @ceph-anchor <path>:<symbol>` annotations from `<model>/PSrc/**/*.p`."""
    anchors: list[CephAnchor] = []
    if models is None:
        candidates = sorted(
            d.name
            for d in octostrange_root.iterdir()
            if d.is_dir() and (d / "PSrc").is_dir() and (d / "expect.txt").is_file()
        )
    else:
        candidates = list(models)

    for model_name in candidates:
        psrc = octostrange_root / model_name / "PSrc"
        if not psrc.is_dir():
            continue
        for pfile in sorted(psrc.rglob("*.p")):
            text = pfile.read_text(encoding="utf-8", errors="replace")
            for lineno, line in enumerate(text.splitlines(), 1):
                m = _RE_ANCHOR.match(line)
                if m:
                    anchors.append(
                        CephAnchor(
                            model=model_name,
                            path=m.group(1),
                            symbol=m.group(2),
                            source_file=str(pfile.relative_to(octostrange_root)),
                            line=lineno,
                        )
                    )
    return anchors


def extract_pr_number(subject: str) -> int | None:
    m = _RE_MERGE_PR.search(subject)
    if m:
        return int(m.group(1))
    m = _RE_SUBJECT_PR.search(subject)
    if m:
        return int(m.group(1))
    return None


def _git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=check,
    )


def resolve_git_ref(ceph_repo: Path, ref: str) -> str:
    proc = _git(ceph_repo, "rev-parse", "--verify", f"{ref}^{{commit}}")
    return proc.stdout.strip()


def load_commit_diff(ceph_repo: Path, sha: str) -> MergedCommit:
    """Load metadata, file list, and first-parent unified diff for a commit."""
    full_sha = resolve_git_ref(ceph_repo, sha)
    meta = _git(
        ceph_repo,
        "show",
        "-s",
        "--format=%P%n%an%n%aI%n%s",
        full_sha,
    ).stdout.splitlines()
    parents = meta[0].split() if meta and meta[0] else []
    parent_sha = parents[0] if parents else ""
    author = meta[1] if len(meta) > 1 else ""
    date = meta[2] if len(meta) > 2 else ""
    subject = meta[3] if len(meta) > 3 else ""

    if parent_sha:
        files_out = _git(ceph_repo, "diff", "--name-only", parent_sha, full_sha).stdout
        diff_text = _git(ceph_repo, "diff", "-U3", parent_sha, full_sha).stdout
    else:
        files_out = _git(
            ceph_repo, "diff-tree", "--no-commit-id", "--name-only", "-r", full_sha
        ).stdout
        diff_text = _git(ceph_repo, "show", "--format=", "-U3", full_sha).stdout

    files = [f.strip() for f in files_out.splitlines() if f.strip()]
    return MergedCommit(
        sha=full_sha,
        parent_sha=parent_sha,
        subject=subject,
        pr_number=extract_pr_number(subject),
        author=author,
        date=date,
        files=files,
        diff_text=diff_text,
    )


def scan_merged_commits(
    ceph_repo: Path,
    since_sha: str,
    target_ref: str = "origin/main",
    max_commits: int = 200,
) -> list[MergedCommit]:
    """Enumerate first-parent commits in `since_sha..target_ref` in chronological order."""
    base_sha = resolve_git_ref(ceph_repo, since_sha)
    tip_sha = resolve_git_ref(ceph_repo, target_ref)
    if base_sha == tip_sha:
        return []

    rev_out = _git(
        ceph_repo,
        "rev-list",
        "--first-parent",
        "--reverse",
        f"--max-count={max_commits}",
        f"{base_sha}..{tip_sha}",
    ).stdout
    shas = [line.strip() for line in rev_out.splitlines() if line.strip()]
    return [load_commit_diff(ceph_repo, s) for s in shas]


def _check_pre_merge_run(
    octostrange_root: Path,
    pr_number: int | None,
    commit: MergedCommit,
) -> tuple[str | None, bool | None]:
    if pr_number is None:
        return None, None
    run_dir = octostrange_root / ".octostrange" / "runs" / f"pr-{pr_number}"
    state_path = run_dir / "state.json"
    if not state_path.is_file():
        return None, None
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return str(run_dir), None

    reviewed_sha = state.get("pr_head_sha") or state.get("triage", {}).get("head_sha")
    if reviewed_sha:
        return str(run_dir), (
            commit.sha.startswith(reviewed_sha) or reviewed_sha.startswith(commit.sha[:12])
        )
    return str(run_dir), None


def classify_merged_commit(
    commit: MergedCommit,
    cfg: dict[str, Any],
    anchors: list[CephAnchor],
    octostrange_root: Path = REPO_ROOT,
) -> CommitRelevance:
    """Determine which OctoStrange models are impacted by a merged Ceph commit."""
    pr_info = PRInfo(
        number=commit.pr_number or 0,
        title=commit.subject,
        author=commit.author,
        state="MERGED",
        url=f"https://github.com/ceph/ceph/commit/{commit.sha}",
        head_sha=commit.sha,
        files=commit.files,
        body="",
    )
    cls = classify_pr_data(pr_info, commit.diff_text, cfg)
    file_lines, changed_funcs = parse_diff_hunks(commit.diff_text)

    # Check @ceph-anchor hits across all models
    _GENERIC_LEAVES = {
        "execute", "complete", "abort", "prepare", "cleanup",
        "write", "read", "delete", "remove", "init", "run",
    }
    matched_anchors: dict[str, list[str]] = {}
    for anc in anchors:
        # Match exact path or pre-Zipper relocated path (src/rgw/driver/rados/X <-> src/rgw/X)
        candidate_paths = [anc.path]
        if anc.path.startswith("src/rgw/driver/rados/"):
            candidate_paths.append("src/rgw/" + anc.path[len("src/rgw/driver/rados/"):])
        hit_paths = [p for p in candidate_paths if p in commit.files]
        if not hit_paths:
            continue
        haystack = (
            "\n".join(line for p in hit_paths for line in file_lines.get(p, []))
            + "\n"
            + "\n".join(changed_funcs)
        )
        # Match full qualified symbol, or unqualified leaf only when sufficiently specific
        sym_leaf = anc.symbol.split("::")[-1]
        leaf_specific = (
            "::" not in anc.symbol
            or (len(sym_leaf) >= 8 and sym_leaf.lower() not in _GENERIC_LEAVES)
        )
        if re.search(re.escape(anc.symbol), haystack) or (
            leaf_specific and re.search(r"\b" + re.escape(sym_leaf) + r"\b", haystack)
        ):
            matched_anchors.setdefault(anc.model, []).append(f"{anc.path}:{anc.symbol}")

    relevant_models = {m: list(prefixes) for m, prefixes in cls.models.items()}
    for m_name in matched_anchors:
        relevant_models.setdefault(m_name, [])

    overall_risk = cls.overall_risk
    if matched_anchors and RISK_ORDER.get(overall_risk, 0) < RISK_ORDER["high"]:
        overall_risk = "high"

    run_dir, sha_match = _check_pre_merge_run(octostrange_root, commit.pr_number, commit)

    return CommitRelevance(
        commit=commit,
        relevant_models=relevant_models,
        matched_domains=[d.domain for d in cls.domains],
        matched_anchors=matched_anchors,
        overall_risk=overall_risk,
        sibling_rules=cls.sibling_rules,
        pre_merge_run_dir=run_dir,
        pre_merge_sha_match=sha_match,
    )


def evaluate_sync_gate(
    model_name: str,
    pre_expect: dict[str, tuple[str, str]],
    post_outcomes: list[TestOutcome],
    octostrange_root: Path = REPO_ROOT,
    allowed_known_regressions: set[str] | None = None,
) -> SyncGateResult:
    """Enforce soundness and post-merge regression detection on a synced model.

    Rules:
      1. Zero `-tc` prefix collisions and zero `expect.txt` coverage gaps.
      2. An existing `holds` test MUST NOT flip to `violated`/`error` (either in
         PChecker output OR by silently editing `expect.txt` from `holds` to
         `violated`). Any such flip is reported in `ok_to_bug_flips` and fails
         the gate unless explicitly listed in `allowed_known_regressions`.
      3. An existing `violated` test that now passes (`holds`) is recorded in
         `bug_to_ok_fixes` (clean fix promotion).
    """
    model_dir = octostrange_root / model_name
    allowed = allowed_known_regressions or set()
    collisions = find_prefix_collisions(model_dir)
    miss_expect, miss_ptst = find_expect_coverage_gaps(model_dir)
    post_expect = {tc: (want, text) for tc, want, text in parse_expect_file(model_dir)}

    ok_to_bug_flips: list[RegressionFlip] = []
    bug_to_ok_fixes: list[str] = []
    unexpected: list[TestOutcome] = []

    outcomes_by_tc = {o.test_case: o for o in post_outcomes}

    # 1. Detect silent spec weakening in expect.txt (holds -> violated) even if PChecker matches
    for tc, (old_want, _old_txt) in pre_expect.items():
        if tc in allowed:
            continue
        post_entry = post_expect.get(tc)
        outcome = outcomes_by_tc.get(tc)
        if old_want == "holds":
            if post_entry is None:
                ok_to_bug_flips.append(
                    RegressionFlip(
                        model=model_name,
                        test_case=tc,
                        old_expect="holds",
                        new_expect="REMOVED",
                        new_got=outcome.got if outcome else "REMOVED",
                        reason="Existing holds test was removed from expect.txt during sync",
                    )
                )
                continue
            new_want = post_entry[0]
            if new_want != "holds":
                ok_to_bug_flips.append(
                    RegressionFlip(
                        model=model_name,
                        test_case=tc,
                        old_expect="holds",
                        new_expect=new_want,
                        new_got=outcome.got if outcome else new_want,
                        reason=f"Silent spec weakening: expect.txt changed holds -> {new_want}",
                        error_log=outcome.error_log if outcome else "",
                        trace_path=outcome.trace_path if outcome else "",
                    )
                )
                continue
            if outcome is not None and outcome.got != "holds":
                ok_to_bug_flips.append(
                    RegressionFlip(
                        model=model_name,
                        test_case=tc,
                        old_expect="holds",
                        new_expect=new_want,
                        new_got=outcome.got,
                        reason=f"Post-merge regression: previously holds invariant now returned {outcome.got}",
                        error_log=outcome.error_log,
                        trace_path=outcome.trace_path,
                    )
                )
                continue
        elif old_want == "violated" and outcome is not None and outcome.got == "holds":
            bug_to_ok_fixes.append(tc)

    # 2. Check any newly added tests or other unexpected outcomes
    flipped_tcs = {f.test_case for f in ok_to_bug_flips}
    fixed_tcs = set(bug_to_ok_fixes)
    for o in post_outcomes:
        if o.status == "ok":
            continue
        if o.test_case in flipped_tcs or o.test_case in fixed_tcs:
            continue
        # A brand-new test declared as holds that returned violated/error is also a regression!
        if o.test_case not in pre_expect and o.want == "holds" and o.got != "holds":
            if o.test_case not in allowed:
                ok_to_bug_flips.append(
                    RegressionFlip(
                        model=model_name,
                        test_case=o.test_case,
                        old_expect="NEW(holds)",
                        new_expect=o.want,
                        new_got=o.got,
                        reason=f"New post-merge invariant {o.test_case} violated ({o.got})",
                        error_log=o.error_log,
                        trace_path=o.trace_path,
                    )
                )
                continue
        unexpected.append(o)

    passed = (
        not collisions
        and not miss_expect
        and not miss_ptst
        and not ok_to_bug_flips
        and not unexpected
    )
    return SyncGateResult(
        model=model_name,
        passed=passed,
        collisions=collisions,
        missing_from_expect=miss_expect,
        missing_from_ptst=miss_ptst,
        ok_to_bug_flips=ok_to_bug_flips,
        bug_to_ok_fixes=bug_to_ok_fixes,
        unexpected_outcomes=unexpected,
        total_checked=len(post_outcomes),
    )


def check_baseline_freshness(
    ceph_repo: Path,
    models: list[str] | None = None,
    cfg: dict[str, Any] | None = None,
    octostrange_root: Path = REPO_ROOT,
    baseline_path: Path | None = None,
    target_ref: str = "HEAD",
    max_commits: int = 200,
) -> list[ModelFreshness]:
    """Check whether each model's `baseline.yaml` watermark is behind `target_ref`."""
    bdata = load_baseline(baseline_path or (octostrange_root / "baseline.yaml"))
    cfg = cfg or load_config(octostrange_root / "classifier.yaml")
    model_names = models or sorted(bdata.get("models", {}).keys())
    anchors = discover_model_anchors(octostrange_root, model_names)
    tip_sha = resolve_git_ref(ceph_repo, target_ref)

    # Cache commit scans & classifications across models that share the same synced_commit
    scan_cache: dict[str, list[CommitRelevance]] = {}
    results: list[ModelFreshness] = []

    for m_name in model_names:
        mentry = bdata.get("models", {}).get(m_name, {})
        since_sha = mentry.get("synced_commit")
        if not since_sha:
            results.append(
                ModelFreshness(
                    model=m_name,
                    synced_commit="",
                    target_commit=tip_sha,
                    total_commits_behind=-1,
                )
            )
            continue

        if since_sha not in scan_cache:
            commits = scan_merged_commits(
                ceph_repo, since_sha, target_ref=tip_sha, max_commits=max_commits
            )
            scan_cache[since_sha] = [
                classify_merged_commit(c, cfg, anchors, octostrange_root)
                for c in commits
            ]

        all_rel = scan_cache[since_sha]
        model_rel: list[CommitRelevance] = []
        safe_ff: str | None = None
        seen_relevant = False
        for rel in all_rel:
            if m_name in rel.models_touched():
                model_rel.append(rel)
                seen_relevant = True
            elif not seen_relevant:
                safe_ff = rel.commit.sha

        results.append(
            ModelFreshness(
                model=m_name,
                synced_commit=since_sha,
                target_commit=tip_sha,
                total_commits_behind=len(all_rel),
                relevant_commits=model_rel,
                irrelevant_count=len(all_rel) - len(model_rel),
                safe_fast_forward_sha=safe_ff,
            )
        )
    return results


def build_sync_prompt(
    model_name: str,
    relevant: list[CommitRelevance],
    octostrange_root: Path = REPO_ROOT,
) -> str:
    """Build the post-merge co-evolution prompt for an agent backend."""
    lines: list[str] = [
        f"# OctoStrange Post-Merge Model Sync — `{model_name}`",
        "",
        "One or more upstream `ceph/ceph` `main` commits touching modeled code have merged.",
        "Update the P model so its baseline faithfully reflects the new `main` semantics.",
        "",
        "## Strict Soundness Rules",
        "1. Update `PSrc/` to model the merged C++ state transitions, guards, and error mappings.",
        "   Preserve historical pre-fix behavior behind a `tCfg`/`tMode` flag so existing",
        "   historical `BUG` regression cases remain valid.",
        "2. Add new `PTst/` scenarios (plus `expect.txt` entries) exercising the merged change",
        "   under concurrency with existing operations. Ensure ZERO `-tc` prefix collisions.",
        "3. **NEVER silently weaken an existing `holds` test in `expect.txt` to `violated`.**",
        "   If faithful modeling of a newly merged commit breaks an existing `holds` invariant,",
        "   leave `expect.txt` as `holds` so OctoStrange's post-merge regression gate detects",
        "   the `holds -> violated` flip and escalates it to live `vstart` + `SyncPoint` verification.",
        "4. Add/maintain `// @ceph-anchor <path>:<symbol>` comments in `PSrc/*.p` for any",
        "   newly modeled Ceph C++ functions.",
        "",
        f"## Merged Commits to Sync into `{model_name}`",
    ]
    for rel in relevant:
        c = rel.commit
        pr_str = f"PR #{c.pr_number}" if c.pr_number else c.sha[:12]
        lines.append(f"### {pr_str} — {c.subject}")
        lines.append(f"- Commit: `{c.sha}` (parent `{c.parent_sha[:12]}`)")
        lines.append(f"- Matched domains: `{', '.join(rel.matched_domains) or '(anchor only)'}`")
        if rel.matched_anchors.get(model_name):
            lines.append(f"- Matched anchors: `{', '.join(rel.matched_anchors[model_name])}`")
        if rel.pre_merge_run_dir:
            lines.append(
                f"- **Fast-path pre-merge run available**: `{rel.pre_merge_run_dir}` "
                f"(head SHA match: `{rel.pre_merge_sha_match}`)"
            )
        lines.append("```diff")
        diff_lines = c.diff_text.splitlines()
        if len(diff_lines) > 250:
            lines.extend(diff_lines[:250])
            lines.append(f"... ({len(diff_lines) - 250} more diff lines truncated)")
        else:
            lines.extend(diff_lines)
        lines.append("```")
        lines.append("")

    lines.extend([
        "## Verification Commands",
        f"- `./octostrange check-names`",
        f"- `./octostrange run {model_name} --schedules 5000`",
        "",
        "When done, emit a single JSON summary block:",
        "```json",
        '{"status": "synced", "promoted_prs": [], "new_tests": [], "notes": "..."}',
        "```",
    ])
    return "\n".join(lines) + "\n"


def render_regression_alert(
    model_name: str,
    relevant: list[CommitRelevance],
    gate: SyncGateResult,
) -> str:
    """Render a Markdown post-merge regression alert report for CEGAR escalation."""
    lines = [
        f"# OctoStrange Post-Merge Regression Alert — `{model_name}`",
        "",
        f"Generated: `{_utc_now()}`",
        "",
        "The post-merge regression gate **BLOCKED** automatic promotion because modeling",
        "the newly merged `ceph/ceph` `main` commit(s) flipped one or more `OK` invariants",
        "to `BUG` (or weakened `expect.txt`).",
        "",
        "## Merged Commit(s)",
    ]
    for rel in relevant:
        c = rel.commit
        pr_str = f"PR #{c.pr_number} — " if c.pr_number else ""
        lines.append(f"- `{c.sha[:12]}` ({pr_str}{c.subject})")
    lines.append("")
    lines.append("## Detected `OK -> BUG` Regression Flips")
    for fl in gate.ok_to_bug_flips:
        lines.append(f"### `{fl.test_case}` ({fl.old_expect} → {fl.new_got})")
        lines.append(f"- Reason: {fl.reason}")
        if fl.trace_path:
            lines.append(f"- Counterexample trace: `{fl.trace_path}`")
            try:
                from .trace import parse_trace_file

                summary = parse_trace_file(Path(fl.trace_path))
                lines.append("")
                lines.append(render_trace_markdown(summary))
            except Exception:
                pass
        if fl.error_log:
            excerpt = "\n".join(fl.error_log.splitlines()[:25])
            lines.append("```text")
            lines.append(excerpt)
            lines.append("```")
        lines.append("")

    lines.extend([
        "## Next Step (CEGAR Verification on Live `ceph/ceph` `main`)",
        "1. Run `./octostrange agent --pr <PR> --ceph <ceph-tree>` with deterministic",
        "   `SyncPoint` hooks matching the counterexample interleaving above.",
        "2. If `vstart` reproduces the bug (`CONFIRMED`), file a follow-up fix PR and",
        "   record the test case under `known_regressions` in `baseline.yaml`.",
        "3. If `SyncPoint` witness is `REACHED` and Ceph's C++ guard holds (`SPURIOUS`),",
        "   refine the model abstraction and re-run `./octostrange sync`.",
    ])
    return "\n".join(lines) + "\n"


def render_freshness_markdown(freshness_list: list[ModelFreshness]) -> str:
    lines = [
        "# OctoStrange Baseline Freshness Report",
        "",
        "| Model | Synced Commit | Target | Commits Behind | Relevant Merges | Status |",
        "|---|---|---|---:|---:|---|",
    ]
    for f in freshness_list:
        sc = f.synced_commit[:12] if f.synced_commit else "(unset)"
        tc = f.target_commit[:12] if f.target_commit else "(unset)"
        if f.total_commits_behind < 0:
            status = "UNINITIALIZED"
        elif f.up_to_date:
            status = "UP TO DATE"
        elif not f.needs_model_update:
            status = "FAST-FORWARD SAFE"
        else:
            status = "DRIFT DETECTED"
        lines.append(
            f"| `{f.model}` | `{sc}` | `{tc}` | {f.total_commits_behind} | "
            f"{len(f.relevant_commits)} | **{status}** |"
        )
    lines.append("")
    for f in freshness_list:
        if not f.relevant_commits:
            continue
        lines.append(f"## Relevant Merged Commits for `{f.model}`")
        for rel in f.relevant_commits:
            c = rel.commit
            pr = f"PR #{c.pr_number} — " if c.pr_number else ""
            doms = ", ".join(rel.matched_domains) or "anchor"
            ancs = ", ".join(rel.matched_anchors.get(f.model, []))
            fp = " [fast-path run available]" if rel.pre_merge_run_dir else ""
            lines.append(f"- `{c.sha[:12]}` {pr}{c.subject} (`{doms}`{'; ' + ancs if ancs else ''}){fp}")
        lines.append("")
    return "\n".join(lines)


def run_sync(opts: SyncOptions) -> list[ModelSyncOutcome]:
    """Execute the post-merge model co-evolution pipeline."""
    bpath = opts.baseline_path or (opts.octostrange_root / "baseline.yaml")
    bdata = load_baseline(bpath)
    cfg = load_config(opts.config_path or (opts.octostrange_root / "classifier.yaml"))

    if opts.since_sha:
        # Override starting SHA for ad-hoc sync runs
        for m_name in opts.models or list(bdata.get("models", {}).keys()):
            bdata.setdefault("models", {}).setdefault(m_name, {})["synced_commit"] = opts.since_sha

    freshness_list = check_baseline_freshness(
        ceph_repo=opts.ceph_repo,
        models=opts.models,
        cfg=cfg,
        octostrange_root=opts.octostrange_root,
        baseline_path=bpath if not opts.since_sha else None,
        target_ref=opts.target_ref,
        max_commits=opts.max_commits,
    )
    if opts.since_sha:
        # Re-run freshness explicitly using overridden since_sha
        anchors = discover_model_anchors(opts.octostrange_root, opts.models)
        commits = scan_merged_commits(
            opts.ceph_repo, opts.since_sha, target_ref=opts.target_ref, max_commits=opts.max_commits
        )
        all_rel = [
            classify_merged_commit(c, cfg, anchors, opts.octostrange_root)
            for c in commits
        ]
        tip_sha = resolve_git_ref(opts.ceph_repo, opts.target_ref)
        model_names = opts.models or sorted(bdata.get("models", {}).keys())
        freshness_list = []
        for m_name in model_names:
            m_rel = [r for r in all_rel if m_name in r.models_touched()]
            safe_ff = None
            for r in all_rel:
                if m_name in r.models_touched():
                    break
                safe_ff = r.commit.sha
            freshness_list.append(
                ModelFreshness(
                    model=m_name,
                    synced_commit=resolve_git_ref(opts.ceph_repo, opts.since_sha),
                    target_commit=tip_sha,
                    total_commits_behind=len(all_rel),
                    relevant_commits=m_rel,
                    irrelevant_count=len(all_rel) - len(m_rel),
                    safe_fast_forward_sha=safe_ff,
                )
            )

    outcomes: list[ModelSyncOutcome] = []
    baseline_dirty = False

    for fresh in freshness_list:
        m_name = fresh.model
        rel_list = fresh.relevant_commits
        if opts.pr_filter is not None:
            rel_list = [r for r in rel_list if r.commit.pr_number == opts.pr_filter]

        if fresh.up_to_date:
            outcomes.append(
                ModelSyncOutcome(
                    model=m_name,
                    action="up_to_date",
                    old_commit=fresh.synced_commit,
                    new_commit=fresh.target_commit,
                )
            )
            continue

        if not rel_list:
            # Zero-cost fast-forward!
            if opts.check_only:
                outcomes.append(
                    ModelSyncOutcome(
                        model=m_name,
                        action="fast_forwarded",
                        old_commit=fresh.synced_commit,
                        new_commit=fresh.target_commit,
                        notes="check-only: would fast-forward past irrelevant commits",
                    )
                )
            else:
                mentry = bdata.setdefault("models", {}).setdefault(m_name, {})
                mentry["synced_commit"] = fresh.target_commit
                mentry["synced_at"] = _utc_now()
                baseline_dirty = True
                outcomes.append(
                    ModelSyncOutcome(
                        model=m_name,
                        action="fast_forwarded",
                        old_commit=fresh.synced_commit,
                        new_commit=fresh.target_commit,
                        notes=f"Fast-forwarded past {fresh.irrelevant_count} irrelevant commit(s)",
                    )
                )
            continue

        rel_prs = [r.commit.pr_number for r in rel_list if r.commit.pr_number]
        rel_shas = [r.commit.sha for r in rel_list]
        fast_prs = [r.commit.pr_number for r in rel_list if r.pre_merge_run_dir and r.commit.pr_number]

        if opts.check_only or opts.fast_forward_only:
            new_sha = fresh.synced_commit
            note = f"{len(rel_list)} relevant commit(s) require model sync"
            if opts.fast_forward_only and fresh.safe_fast_forward_sha and not opts.check_only:
                mentry = bdata.setdefault("models", {}).setdefault(m_name, {})
                mentry["synced_commit"] = fresh.safe_fast_forward_sha
                mentry["synced_at"] = _utc_now()
                baseline_dirty = True
                new_sha = fresh.safe_fast_forward_sha
                note += f" (fast-forwarded to {new_sha[:12]} before first relevant merge)"
            outcomes.append(
                ModelSyncOutcome(
                    model=m_name,
                    action="drift_detected",
                    old_commit=fresh.synced_commit,
                    new_commit=new_sha,
                    relevant_prs=rel_prs,
                    relevant_shas=rel_shas,
                    fast_path_prs=fast_prs,
                    notes=note,
                )
            )
            continue

        # Full agentic post-merge sync + regression gate
        sync_dir = (
            opts.octostrange_root
            / ".octostrange"
            / "sync"
            / f"{m_name}-{fresh.target_commit[:12]}"
        )
        sync_dir.mkdir(parents=True, exist_ok=True)
        model_dir = opts.octostrange_root / m_name
        pre_expect = {tc: (w, t) for tc, w, t in parse_expect_file(model_dir)}

        prompt = build_sync_prompt(m_name, rel_list, opts.octostrange_root)
        prompt_path = sync_dir / "sync_prompt.md"
        prompt_path.write_text(prompt, encoding="utf-8")

        if opts.backend_cfg.backend == "manual":
            outcomes.append(
                ModelSyncOutcome(
                    model=m_name,
                    action="manual_pending",
                    old_commit=fresh.synced_commit,
                    new_commit=fresh.synced_commit,
                    relevant_prs=rel_prs,
                    relevant_shas=rel_shas,
                    fast_path_prs=fast_prs,
                    notes=f"Manual sync prompt written to {prompt_path}",
                )
            )
            continue

        res: BackendResult = invoke_backend(
            opts.backend_cfg,
            prompt=prompt,
            cwd=opts.octostrange_root,
            log_path=sync_dir / "agent_sync.log",
        )
        if not res.ok:
            outcomes.append(
                ModelSyncOutcome(
                    model=m_name,
                    action="error",
                    old_commit=fresh.synced_commit,
                    new_commit=fresh.synced_commit,
                    relevant_prs=rel_prs,
                    relevant_shas=rel_shas,
                    notes=f"Backend {opts.backend_cfg.backend} failed (rc={res.returncode})",
                )
            )
            continue

        # Run regression suite + soundness gate
        known_tcs = {
            kr.get("test_case", "")
            for kr in bdata.get("models", {}).get(m_name, {}).get("known_regressions", [])
            if kr.get("test_case")
        }
        post_outcomes = run_model(
            m_name,
            schedules=opts.schedules,
            jobs=opts.jobs,
            scheduler=opts.scheduler,
            repo_root=opts.octostrange_root,
        )
        gate = evaluate_sync_gate(
            m_name,
            pre_expect=pre_expect,
            post_outcomes=post_outcomes,
            octostrange_root=opts.octostrange_root,
            allowed_known_regressions=known_tcs,
        )

        if gate.ok_to_bug_flips:
            alert_md = render_regression_alert(m_name, rel_list, gate)
            alert_path = sync_dir / "regression_report.md"
            alert_path.write_text(alert_md, encoding="utf-8")
            outcomes.append(
                ModelSyncOutcome(
                    model=m_name,
                    action="regression_detected",
                    old_commit=fresh.synced_commit,
                    new_commit=fresh.synced_commit,
                    relevant_prs=rel_prs,
                    relevant_shas=rel_shas,
                    fast_path_prs=fast_prs,
                    gate=gate,
                    alert_report_path=str(alert_path),
                    notes=(
                        f"BLOCKED promotion: {len(gate.ok_to_bug_flips)} OK->BUG regression flip(s) "
                        f"detected; see {alert_path}"
                    ),
                )
            )
            continue

        if not gate.passed:
            outcomes.append(
                ModelSyncOutcome(
                    model=m_name,
                    action="error",
                    old_commit=fresh.synced_commit,
                    new_commit=fresh.synced_commit,
                    relevant_prs=rel_prs,
                    relevant_shas=rel_shas,
                    gate=gate,
                    notes=(
                        f"Sync gate failed: collisions={len(gate.collisions)}, "
                        f"gaps={len(gate.missing_from_expect) + len(gate.missing_from_ptst)}, "
                        f"unexpected={len(gate.unexpected_outcomes)}"
                    ),
                )
            )
            continue

        # Gate passed: advance watermark & record promoted PRs
        mentry = bdata.setdefault("models", {}).setdefault(m_name, {})
        mentry["synced_commit"] = fresh.target_commit
        mentry["synced_at"] = _utc_now()
        promoted = list(mentry.get("promoted_prs", []))
        for pr_num in rel_prs:
            if pr_num not in promoted:
                promoted.append(pr_num)
        mentry["promoted_prs"] = sorted(promoted)
        baseline_dirty = True

        outcomes.append(
            ModelSyncOutcome(
                model=m_name,
                action="synced",
                old_commit=fresh.synced_commit,
                new_commit=fresh.target_commit,
                relevant_prs=rel_prs,
                relevant_shas=rel_shas,
                fast_path_prs=fast_prs,
                gate=gate,
                notes=(
                    f"Gate passed ({gate.total_checked} tests, "
                    f"{len(gate.bug_to_ok_fixes)} historical BUG->OK fix(es))"
                ),
            )
        )

    if baseline_dirty and not opts.check_only:
        save_baseline(bdata, bpath)

    return outcomes
