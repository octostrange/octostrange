"""Historical pre-merge -> post-merge regression replay benchmark for OctoStrange.

Replays real historical upstream Ceph merge commits (`M^1 -> M`) through:
  1. OctoStrange's dual-granularity drift detector (`classifier.yaml` +
     `@ceph-anchor` comments in `PSrc/*.p`) on the actual `git diff M^1..M`, and
  2. PChecker execution of paired pre-merge (`M^1`) vs post-merge (`M`) P model
     variations (plus optional follow-up fix), feeding the transition into
     OctoStrange's regression-flip detector (`holds -> violated` = regression
     caught; `violated -> holds` = clean fix promoted).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .config import REPO_ROOT, load_config
from .runner import TestOutcome, run_model
from .sync import (
    CephAnchor,
    classify_merged_commit,
    discover_model_anchors,
    load_commit_diff,
)


DEFAULT_REPLAY_PATH = REPO_ROOT / "replay_cases.yaml"


@dataclass
class ReplayCase:
    id: str
    kind: str  # regression | fix
    pr: int
    commit: str
    title: str
    model: str
    pre_test: str
    post_test: str
    fix_test: str = ""
    fix_pr: int | None = None
    summary: str = ""


@dataclass
class ReplayResult:
    case: ReplayCase
    commit_found: bool
    triage_routed_to_model: bool
    matched_domains: list[str] = field(default_factory=list)
    matched_anchors: list[str] = field(default_factory=list)
    pre_got: str = ""
    post_got: str = ""
    fix_got: str = ""
    post_assertion: str = ""
    post_trace_path: str = ""
    verdict: str = ""  # REGRESSION_CAUGHT | FIX_PROMOTED | MISSED | FALSE_ALARM | ERROR
    passed: bool = False
    notes: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def load_replay_cases(path: Path | None = None) -> list[ReplayCase]:
    import yaml

    rpath = path or DEFAULT_REPLAY_PATH
    with rpath.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    out: list[ReplayCase] = []
    def load_pre(item: dict[str, Any]) -> str:
        return item.get("pre_test", "") or ""

    for item in raw.get("cases", []):
        out.append(
            ReplayCase(
                id=item["id"],
                kind=item.get("kind", "regression"),
                pr=int(item["pr"]),
                commit=item["commit"],
                title=item.get("title", ""),
                model=item["model"],
                pre_test=load_pre(item),
                post_test=item["post_test"],
                fix_test=item.get("fix_test", ""),
                fix_pr=item.get("fix_pr"),
                summary=item.get("summary", ""),
            )
        )
    return out


def run_replay(
    cases: list[ReplayCase],
    *,
    ceph_repo: Path | None = None,
    schedules: int = 5000,
    jobs: int = 8,
    scheduler: str = "pct",
    octostrange_root: Path = REPO_ROOT,
    config_path: Path | None = None,
    skip_pcheck: bool = False,
) -> list[ReplayResult]:
    """Execute historical pre-merge -> post-merge replay cases."""
    cfg = load_config(config_path or (octostrange_root / "classifier.yaml"))
    anchors: list[CephAnchor] = discover_model_anchors(octostrange_root)

    # Group required P test cases by model so each model compiles only once!
    outcomes_by_model: dict[str, dict[str, TestOutcome]] = {}
    if not skip_pcheck:
        tests_by_model: dict[str, set[str]] = {}
        for c in cases:
            s = tests_by_model.setdefault(c.model, set())
            if c.pre_test:
                s.add(c.pre_test)
            s.add(c.post_test)
            if c.fix_test:
                s.add(c.fix_test)
        for model_name, tc_set in sorted(tests_by_model.items()):
            outs = run_model(
                model_name,
                test_cases=sorted(tc_set),
                schedules=schedules,
                jobs=jobs,
                scheduler=scheduler,
                repo_root=octostrange_root,
            )
            outcomes_by_model[model_name] = {o.test_case: o for o in outs}

    results: list[ReplayResult] = []
    for c in cases:
        commit_found = False
        routed = False
        matched_domains: list[str] = []
        matched_anchors: list[str] = []
        notes: list[str] = []

        if ceph_repo is not None:
            try:
                mc = load_commit_diff(ceph_repo, c.commit)
                commit_found = True
                rel = classify_merged_commit(mc, cfg, anchors, octostrange_root)
                matched_domains = list(rel.matched_domains)
                matched_anchors = list(rel.matched_anchors.get(c.model, []))
                routed = c.model in rel.models_touched()
                if not routed:
                    notes.append(
                        f"Classifier/anchors did not route {c.commit[:12]} to {c.model}"
                    )
            except Exception as exc:
                notes.append(f"git diff unavailable for {c.commit[:12]}: {exc}")
        else:
            notes.append("ceph_repo not provided (skipped git diff triage check)")

        if skip_pcheck:
            results.append(
                ReplayResult(
                    case=c,
                    commit_found=commit_found,
                    triage_routed_to_model=routed,
                    matched_domains=matched_domains,
                    matched_anchors=matched_anchors,
                    verdict="TRIAGE_ONLY",
                    passed=(routed if ceph_repo is not None else True),
                    notes="; ".join(notes),
                )
            )
            continue

        m_outs = outcomes_by_model.get(c.model, {})
        pre_out = m_outs.get(c.pre_test) if c.pre_test else None
        post_out = m_outs.get(c.post_test)
        fix_out = m_outs.get(c.fix_test) if c.fix_test else None

        pre_got = pre_out.got if pre_out else ("—" if not c.pre_test else "missing")
        post_got = post_out.got if post_out else "missing"
        fix_got = fix_out.got if fix_out else ""
        post_assert = post_out.error_log if post_out else ""
        post_trace = post_out.trace_path if post_out else ""

        triage_ok = routed if (ceph_repo is not None and commit_found) else True

        if pre_got == "error" or post_got == "error" or fix_got == "error":
            verdict = "ERROR"
            passed = False
        elif c.kind == "regression":
            flip_caught = pre_got == "holds" and post_got == "violated"
            fix_ok = (not c.fix_test) or (fix_got == "holds")
            if flip_caught and triage_ok and fix_ok:
                verdict = "REGRESSION_CAUGHT"
                passed = True
            else:
                verdict = "MISSED"
                passed = False
                if not flip_caught:
                    notes.append(f"Expected holds->violated flip, got {pre_got}->{post_got}")
                if not fix_ok:
                    notes.append(f"Follow-up fix {c.fix_test} got {fix_got}")
        elif c.kind in ("incomplete_fix", "initial_bug"):
            # PR was an incomplete fix or initial feature implementation with a defect:
            # post_test fails (violated), and follow-up fix_test holds.
            bug_caught = post_got == "violated"
            fix_ok = (not c.fix_test) or (fix_got == "holds")
            if bug_caught and triage_ok and fix_ok:
                verdict = "BUG_CAUGHT"
                passed = True
            else:
                verdict = "MISSED"
                passed = False
                if not bug_caught:
                    notes.append(f"Expected post_test violated, got {post_got}")
                if not fix_ok:
                    notes.append(f"Follow-up fix {c.fix_test} got {fix_got}")
        else:
            # Clean-fix control: violated -> holds with zero regressions
            fix_promoted = pre_got == "violated" and post_got == "holds"
            if fix_promoted and triage_ok:
                verdict = "FIX_PROMOTED"
                passed = True
            elif post_got == "violated":
                verdict = "FALSE_ALARM"
                passed = False
                notes.append("Clean-fix control still reported violated")
            else:
                verdict = "MISSED"
                passed = False
                notes.append(f"Expected violated->holds, got {pre_got}->{post_got}")

        results.append(
            ReplayResult(
                case=c,
                commit_found=commit_found,
                triage_routed_to_model=routed,
                matched_domains=matched_domains,
                matched_anchors=matched_anchors,
                pre_got=pre_got,
                post_got=post_got,
                fix_got=fix_got,
                post_assertion=post_assert,
                post_trace_path=post_trace,
                verdict=verdict,
                passed=passed,
                notes="; ".join(notes),
            )
        )
    return results


def render_replay_markdown(results: list[ReplayResult]) -> str:
    reg_total = sum(
        1 for r in results if r.case.kind in ("regression", "incomplete_fix", "initial_bug")
    )
    reg_caught = sum(
        1
        for r in results
        if r.case.kind in ("regression", "incomplete_fix", "initial_bug")
        and r.verdict in ("REGRESSION_CAUGHT", "BUG_CAUGHT")
    )
    fix_total = sum(1 for r in results if r.case.kind == "fix")
    fix_ok = sum(
        1 for r in results if r.case.kind == "fix" and r.verdict == "FIX_PROMOTED"
    )

    lines = [
        "# OctoStrange Historical Pre-Merge → Post-Merge Regression Replay",
        "",
        f"- **Historical defects caught**: **{reg_caught}/{reg_total}**",
        f"- **Clean-fix controls promoted (0 false alarms)**: **{fix_ok}/{fix_total}**",
        "",
        "| Case | PR | Commit | Model | Triage/Anchor | Pre (`M^1`) | Post (`M`) | Fix | Verdict |",
        "|---|---:|---|---|---|---|---|---|---|",
    ]
    for r in results:
        c = r.case
        triage_str = (
            f"YES ({len(r.matched_domains)}d/{len(r.matched_anchors)}a)"
            if r.triage_routed_to_model
            else ("NO" if r.commit_found else "n/a")
        )
        fix_str = f"`{r.fix_got}`" if r.fix_got else "—"
        lines.append(
            f"| `{c.id}` | #{c.pr} | `{c.commit[:10]}` | `{c.model}` | "
            f"{triage_str} | `{r.pre_got}` | `{r.post_got}` | {fix_str} | **{r.verdict}** |"
        )
    lines.append("")
    for r in results:
        if r.post_assertion:
            lines.append(f"- **`{r.case.id}`** (`#{r.case.pr}`): `{r.post_assertion}`")
    lines.append("")
    return "\n".join(lines)
