"""Risk-gated serializing merge queue for high-risk Ceph PRs.

Prevents compositional regressions between concurrent PRs that each pass
isolated review against an older `main` SHA (e.g. `#70051` + `#72101`, or
`#72098` + `#74065` + `#75026`):

1. **Risk-gated admission**: PRs classified `high` or `critical` by
   `classifier.yaml` enter `queue.yaml`. Lower-risk PRs bypass serialization.
2. **Domain & model-partitioned FIFO serialization**: PRs touching disjoint
   domains and P models can reach head-of-queue and merge independently;
   overlapping PRs serialize strictly in FIFO order.
3. **Strict head-of-queue fresh clean-review gate**: Even if a PR already
   passed review earlier, reaching the front of the queue requires a fresh
   clean verification pinned to:
     - zero conflicting predecessors ahead in the queue,
     - synced `baseline.yaml` watermarks matching `current_main_sha`,
     - `verified_base_sha == current_main_sha`,
     - `verified_head_sha == pr.head_sha`,
     - `verified_at_queue_head == True`, and
     - `verdict == "CLEAN"`.
4. **Automatic invalidation on merge**: Merging a head PR immediately marks
   overlapping queued PRs `STALE_BASE` so the next PR advancing to the front
   cannot land on a stale review.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from .agent import AgentOptions, run_cegar_agent
from .backends import BackendConfig
from .classifier import RISK_ORDER, classify_pr
from .config import REPO_ROOT, load_config
from .sync import (
    DEFAULT_BASELINE_PATH,
    SyncOptions,
    check_baseline_freshness,
    load_baseline,
    resolve_git_ref,
    run_sync,
)


DEFAULT_QUEUE_PATH = REPO_ROOT / "queue.yaml"
QUEUE_MIN_RISK = "high"


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class QueueEntry:
    pr: int
    title: str
    author: str
    head_sha: str
    risk: str
    domains: list[str] = field(default_factory=list)
    models: list[str] = field(default_factory=list)
    enqueued_at: str = ""
    enqueued_base_sha: str = ""
    # Latest verification record
    verdict: str = "UNVERIFIED"  # UNVERIFIED | CLEAN | CONFIRMED_BUG | NEEDS_HUMAN
    verified_base_sha: str = ""
    verified_head_sha: str = ""
    verified_at_queue_head: bool = False
    verified_at: str = ""
    previous_verdict: str = ""
    invalidation_reason: str = ""

    def conflicts_with(self, other: "QueueEntry") -> bool:
        return bool(
            set(self.domains).intersection(other.domains)
            or set(self.models).intersection(other.models)
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "QueueEntry":
        return cls(
            pr=int(d["pr"]),
            title=str(d.get("title", "")),
            author=str(d.get("author", "")),
            head_sha=str(d.get("head_sha", "")),
            risk=str(d.get("risk", "high")),
            domains=list(d.get("domains", [])),
            models=list(d.get("models", [])),
            enqueued_at=str(d.get("enqueued_at", "")),
            enqueued_base_sha=str(d.get("enqueued_base_sha", "")),
            verdict=str(d.get("verdict", "UNVERIFIED")),
            verified_base_sha=str(d.get("verified_base_sha", "")),
            verified_head_sha=str(d.get("verified_head_sha", "")),
            verified_at_queue_head=bool(d.get("verified_at_queue_head", False)),
            verified_at=str(d.get("verified_at", "")),
            previous_verdict=str(d.get("previous_verdict", "")),
            invalidation_reason=str(d.get("invalidation_reason", "")),
        )


@dataclass
class MergeGateDecision:
    pr: int
    allowed: bool
    status: str
    # READY_TO_MERGE | WAITING_BEHIND | BASELINE_DRIFT | STALE_BASE |
    # STALE_HEAD | NEEDS_HEAD_REVIEW | UNVERIFIED | BLOCKED_BUG | NOT_IN_QUEUE
    reason: str
    blocking_prs: list[int] = field(default_factory=list)
    drifted_models: list[str] = field(default_factory=list)
    current_main_sha: str = ""
    verified_base_sha: str = ""
    entry: QueueEntry | None = None

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        return d


def load_queue(path: Path | None = None) -> dict[str, Any]:
    import yaml

    qpath = path or DEFAULT_QUEUE_PATH
    if not qpath.is_file():
        return {"repo": "ceph/ceph", "branch": "main", "entries": [], "history": []}
    with qpath.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    data.setdefault("repo", "ceph/ceph")
    data.setdefault("branch", "main")
    data.setdefault("entries", [])
    data.setdefault("history", [])
    return data


def save_queue(data: dict[str, Any], path: Path | None = None) -> None:
    import yaml

    qpath = path or DEFAULT_QUEUE_PATH
    header = (
        "# OctoStrange Risk-Gated Serializing Merge Queue\n"
        "# High/critical PRs sharing domains or P models serialize FIFO and MUST\n"
        "# pass a fresh clean review at the front of the queue against current main.\n\n"
    )
    body = yaml.safe_dump(data, sort_keys=False, default_flow_style=False)
    qpath.write_text(header + body, encoding="utf-8")


def requires_merge_queue(risk: str) -> bool:
    return RISK_ORDER.get(risk, 0) >= RISK_ORDER[QUEUE_MIN_RISK]


def blocking_predecessors(entries: list[QueueEntry], target_pr: int) -> list[int]:
    """Return earlier queued PR numbers that overlap `target_pr` in domain or model."""
    target: QueueEntry | None = None
    target_idx = -1
    for i, e in enumerate(entries):
        if e.pr == target_pr:
            target = e
            target_idx = i
            break
    if target is None:
        return []
    return [
        entries[j].pr
        for j in range(target_idx)
        if entries[j].conflicts_with(target)
    ]


def enqueue_entry(
    entry: QueueEntry,
    *,
    queue_path: Path | None = None,
) -> tuple[str, QueueEntry]:
    """Insert or update a high-risk PR in the merge queue.

    Returns (action, entry) where action is one of:
      - BYPASS_LOW_RISK (not added; low/medium/none risk)
      - ENQUEUED (added to tail)
      - UPDATED_HEAD_INVALIDATED (already queued; new head_sha cleared prior approval)
      - ALREADY_QUEUED (already queued with same head_sha)
    """
    if not requires_merge_queue(entry.risk):
        return "BYPASS_LOW_RISK", entry

    data = load_queue(queue_path)
    entries = [QueueEntry.from_dict(x) for x in data.get("entries", [])]

    for i, cur in enumerate(entries):
        if cur.pr == entry.pr:
            cur.title = entry.title or cur.title
            cur.risk = entry.risk
            cur.domains = sorted(set(entry.domains))
            cur.models = sorted(set(entry.models))
            if entry.head_sha and entry.head_sha != cur.head_sha:
                cur.previous_verdict = cur.verdict
                cur.head_sha = entry.head_sha
                cur.verdict = "UNVERIFIED"
                cur.verified_at_queue_head = False
                cur.invalidation_reason = "PR head SHA changed; fresh review required"
                entries[i] = cur
                data["entries"] = [e.to_dict() for e in entries]
                save_queue(data, queue_path)
                return "UPDATED_HEAD_INVALIDATED", cur
            entries[i] = cur
            data["entries"] = [e.to_dict() for e in entries]
            save_queue(data, queue_path)
            return "ALREADY_QUEUED", cur

    if not entry.enqueued_at:
        entry.enqueued_at = _utc_now()
    entry.domains = sorted(set(entry.domains))
    entry.models = sorted(set(entry.models))
    entries.append(entry)
    data["entries"] = [e.to_dict() for e in entries]
    save_queue(data, queue_path)
    return "ENQUEUED", entry


def enqueue_pr_from_github(
    pr_number: int,
    *,
    ceph_repo: Path | None = None,
    target_ref: str = "origin/main",
    queue_path: Path | None = None,
    config_path: Path | None = None,
    repo: str | None = None,
) -> tuple[str, QueueEntry]:
    """Classify a GitHub PR and admit it to the merge queue if high/critical risk."""
    cfg = load_config(config_path)
    cls, _diff = classify_pr(pr_number, cfg, repo=repo, check_cluster=False)
    base_sha = resolve_git_ref(ceph_repo, target_ref) if ceph_repo else ""
    entry = QueueEntry(
        pr=cls.pr.number,
        title=cls.pr.title,
        author=cls.pr.author,
        head_sha=cls.pr.head_sha,
        risk=cls.overall_risk,
        domains=[d.domain for d in cls.domains],
        models=sorted(cls.models.keys()),
        enqueued_at=_utc_now(),
        enqueued_base_sha=base_sha,
    )
    return enqueue_entry(entry, queue_path=queue_path)


def evaluate_merge_gate(
    pr_number: int,
    *,
    current_main_sha: str,
    current_head_sha: str | None = None,
    queue_path: Path | None = None,
    baseline_path: Path | None = None,
    ceph_repo: Path | None = None,
    target_ref: str = "origin/main",
    octostrange_root: Path = REPO_ROOT,
) -> MergeGateDecision:
    """Strictly evaluate whether a queued high-risk PR is allowed to merge now."""
    data = load_queue(queue_path)
    entries = [QueueEntry.from_dict(x) for x in data.get("entries", [])]
    entry = next((e for e in entries if e.pr == pr_number), None)
    if entry is None:
        return MergeGateDecision(
            pr=pr_number,
            allowed=False,
            status="NOT_IN_QUEUE",
            reason=f"PR #{pr_number} is not registered in the high-risk merge queue",
            current_main_sha=current_main_sha,
        )

    # 1. Must be at front of queue for every overlapping domain/model
    blockers = blocking_predecessors(entries, pr_number)
    if blockers:
        return MergeGateDecision(
            pr=pr_number,
            allowed=False,
            status="WAITING_BEHIND",
            reason=f"Blocked behind earlier overlapping PR(s) {blockers}; must wait for front-of-queue fresh review",
            blocking_prs=blockers,
            current_main_sha=current_main_sha,
            verified_base_sha=entry.verified_base_sha,
            entry=entry,
        )

    # 2. Check baseline.yaml watermark freshness for every impacted P model
    drifted: list[str] = []
    if entry.models:
        if ceph_repo is not None:
            fresh_list = check_baseline_freshness(
                ceph_repo=ceph_repo,
                models=entry.models,
                octostrange_root=octostrange_root,
                baseline_path=baseline_path or DEFAULT_BASELINE_PATH,
                target_ref=target_ref,
            )
            for fr in fresh_list:
                if fr.needs_model_update:
                    drifted.append(fr.model)
        else:
            baseline = load_baseline(baseline_path or DEFAULT_BASELINE_PATH)
            for m in entry.models:
                m_sha = baseline.get("models", {}).get(m, {}).get("synced_commit", "")
                if m_sha and current_main_sha and not current_main_sha.startswith(m_sha) and not m_sha.startswith(current_main_sha):
                    drifted.append(m)
    if drifted:
        return MergeGateDecision(
            pr=pr_number,
            allowed=False,
            status="BASELINE_DRIFT",
            reason=f"Model baseline behind main for {drifted}; run `./octostrange sync` before head-of-queue verification",
            drifted_models=drifted,
            current_main_sha=current_main_sha,
            verified_base_sha=entry.verified_base_sha,
            entry=entry,
        )

    # 3. Check PR head SHA hasn't changed since last verification
    eff_head = current_head_sha or entry.head_sha
    if entry.verdict == "CONFIRMED_BUG":
        return MergeGateDecision(
            pr=pr_number,
            allowed=False,
            status="BLOCKED_BUG",
            reason="Latest verification found CONFIRMED_BUG; push fix and re-verify at queue head",
            current_main_sha=current_main_sha,
            verified_base_sha=entry.verified_base_sha,
            entry=entry,
        )
    if entry.verdict != "CLEAN":
        return MergeGateDecision(
            pr=pr_number,
            allowed=False,
            status="UNVERIFIED",
            reason=f"PR verdict is {entry.verdict}; fresh CLEAN review at queue head required",
            current_main_sha=current_main_sha,
            verified_base_sha=entry.verified_base_sha,
            entry=entry,
        )
    if eff_head and entry.verified_head_sha != eff_head:
        return MergeGateDecision(
            pr=pr_number,
            allowed=False,
            status="STALE_HEAD",
            reason=f"PR head changed ({entry.verified_head_sha[:10]} -> {eff_head[:10]}); fresh review required",
            current_main_sha=current_main_sha,
            verified_base_sha=entry.verified_base_sha,
            entry=entry,
        )

    # 4. Strict base-SHA freshness: prior CLEAN review on an older main SHA is INVALID!
    if not entry.verified_base_sha or (
        current_main_sha
        and not current_main_sha.startswith(entry.verified_base_sha)
        and not entry.verified_base_sha.startswith(current_main_sha)
    ):
        return MergeGateDecision(
            pr=pr_number,
            allowed=False,
            status="STALE_BASE",
            reason=(
                f"Previous CLEAN review targeted base {entry.verified_base_sha[:10] or 'none'}, "
                f"but main is now {current_main_sha[:10]}; fresh head-of-queue review required"
            ),
            current_main_sha=current_main_sha,
            verified_base_sha=entry.verified_base_sha,
            entry=entry,
        )

    # 5. Must have been explicitly verified while at the front of the queue
    if not entry.verified_at_queue_head:
        return MergeGateDecision(
            pr=pr_number,
            allowed=False,
            status="NEEDS_HEAD_REVIEW",
            reason="Prior CLEAN review ran behind earlier queued PRs; fresh front-of-queue verification required",
            current_main_sha=current_main_sha,
            verified_base_sha=entry.verified_base_sha,
            entry=entry,
        )

    return MergeGateDecision(
        pr=pr_number,
        allowed=True,
        status="READY_TO_MERGE",
        reason=f"Fresh CLEAN review verified at queue head on base {current_main_sha[:10]}",
        current_main_sha=current_main_sha,
        verified_base_sha=entry.verified_base_sha,
        entry=entry,
    )


def record_verification(
    pr_number: int,
    *,
    verdict: str,
    base_sha: str,
    head_sha: str,
    at_queue_head: bool,
    queue_path: Path | None = None,
) -> QueueEntry:
    """Persist the outcome of a verification pass onto a queued entry."""
    data = load_queue(queue_path)
    entries = [QueueEntry.from_dict(x) for x in data.get("entries", [])]
    for i, e in enumerate(entries):
        if e.pr == pr_number:
            e.verdict = verdict
            e.verified_base_sha = base_sha
            e.verified_head_sha = head_sha or e.head_sha
            e.head_sha = head_sha or e.head_sha
            e.verified_at_queue_head = at_queue_head
            e.verified_at = _utc_now()
            e.invalidation_reason = ""
            entries[i] = e
            data["entries"] = [x.to_dict() for x in entries]
            save_queue(data, queue_path)
            return e
    raise ValueError(f"PR #{pr_number} not found in queue")


def complete_pr(
    pr_number: int,
    *,
    merge_sha: str,
    queue_path: Path | None = None,
) -> tuple[QueueEntry, list[int]]:
    """Mark a head PR merged and invalidate overlapping queued PRs (`STALE_BASE`).

    Returns (merged_entry, invalidated_pr_numbers).
    """
    data = load_queue(queue_path)
    entries = [QueueEntry.from_dict(x) for x in data.get("entries", [])]
    merged: QueueEntry | None = None
    remaining: list[QueueEntry] = []
    for e in entries:
        if e.pr == pr_number:
            merged = e
        else:
            remaining.append(e)
    if merged is None:
        raise ValueError(f"PR #{pr_number} not found in queue")

    invalidated: list[int] = []
    for e in remaining:
        if e.conflicts_with(merged):
            if e.verdict == "CLEAN" or e.verified_at_queue_head:
                e.previous_verdict = e.verdict
            e.verified_at_queue_head = False
            e.invalidation_reason = (
                f"Overlapping PR #{pr_number} merged ({merge_sha[:10]}); "
                "fresh front-of-queue review required after baseline sync"
            )
            invalidated.append(e.pr)

    hist = data.setdefault("history", [])
    hist.append(
        {
            "pr": merged.pr,
            "merge_sha": merge_sha,
            "merged_at": _utc_now(),
            "domains": merged.domains,
            "models": merged.models,
            "invalidated_prs": invalidated,
        }
    )
    data["entries"] = [x.to_dict() for x in remaining]
    save_queue(data, queue_path)
    return merged, invalidated


def queue_status(
    *,
    current_main_sha: str,
    queue_path: Path | None = None,
    baseline_path: Path | None = None,
    ceph_repo: Path | None = None,
    target_ref: str = "origin/main",
    octostrange_root: Path = REPO_ROOT,
) -> list[MergeGateDecision]:
    data = load_queue(queue_path)
    entries = [QueueEntry.from_dict(x) for x in data.get("entries", [])]
    return [
        evaluate_merge_gate(
            e.pr,
            current_main_sha=current_main_sha,
            queue_path=queue_path,
            baseline_path=baseline_path,
            ceph_repo=ceph_repo,
            target_ref=target_ref,
            octostrange_root=octostrange_root,
        )
        for e in entries
    ]


def verify_queue_head(
    *,
    ceph_repo: Path,
    target_ref: str = "origin/main",
    queue_path: Path | None = None,
    baseline_path: Path | None = None,
    octostrange_root: Path = REPO_ROOT,
    backend_cfg: BackendConfig | None = None,
    schedules_fast: int = 2000,
    schedules_deep: int = 20000,
    jobs: int = 8,
    no_vstart: bool = False,
    dry_run: bool = False,
    verifier: Callable[[QueueEntry, str], str] | None = None,
) -> list[MergeGateDecision]:
    """Run fresh front-of-queue verification for every unblocked head PR needing it.

    1. Fast-forwards `baseline.yaml` past irrelevant upstream merges automatically.
    2. Finds every queued PR with zero conflicting predecessors.
    3. If any impacted model still has unsynced relevant drift -> returns BASELINE_DRIFT.
    4. If already READY_TO_MERGE on `current_main_sha` -> leaves intact.
    5. Otherwise runs fresh verification at queue head (via `verifier` hook or
       `run_cegar_agent`) and stamps `verified_base_sha = current_main_sha`,
       `verified_at_queue_head = True`.
    """
    bpath = baseline_path or (octostrange_root / "baseline.yaml")
    current_main = resolve_git_ref(ceph_repo, target_ref)

    # Zero-cost fast-forward of irrelevant commits before gating
    if not dry_run and bpath.is_file():
        run_sync(
            SyncOptions(
                ceph_repo=ceph_repo,
                target_ref=target_ref,
                fast_forward_only=True,
                octostrange_root=octostrange_root,
                baseline_path=bpath,
            )
        )

    decisions = queue_status(
        current_main_sha=current_main,
        queue_path=queue_path,
        baseline_path=bpath,
        ceph_repo=ceph_repo,
        target_ref=target_ref,
        octostrange_root=octostrange_root,
    )

    out: list[MergeGateDecision] = []
    for dec in decisions:
        if dec.status in ("WAITING_BEHIND", "BASELINE_DRIFT", "READY_TO_MERGE"):
            out.append(dec)
            continue
        if dry_run or dec.entry is None:
            out.append(dec)
            continue

        # Run fresh front-of-queue verification!
        entry = dec.entry
        if verifier is not None:
            new_verdict = verifier(entry, current_main)
        else:
            state = run_cegar_agent(
                AgentOptions(
                    pr_number=entry.pr,
                    ceph_repo=ceph_repo,
                    backend_cfg=backend_cfg or BackendConfig(backend="manual"),
                    schedules_fast=schedules_fast,
                    schedules_deep=schedules_deep,
                    jobs=jobs,
                    no_vstart=no_vstart,
                    octostrange_root=octostrange_root,
                )
            )
            new_verdict = state.get("final_verdict") or "NEEDS_HUMAN"

        record_verification(
            entry.pr,
            verdict=new_verdict,
            base_sha=current_main,
            head_sha=entry.head_sha,
            at_queue_head=True,
            queue_path=queue_path,
        )
        out.append(
            evaluate_merge_gate(
                entry.pr,
                current_main_sha=current_main,
                queue_path=queue_path,
                baseline_path=bpath,
                ceph_repo=ceph_repo,
                target_ref=target_ref,
                octostrange_root=octostrange_root,
            )
        )
    return out


def render_queue_markdown(decisions: list[MergeGateDecision]) -> str:
    if not decisions:
        return "# OctoStrange High-Risk Merge Queue\n\n*(queue is empty)*\n"
    lines = [
        "# OctoStrange High-Risk Merge Queue",
        "",
        "| Pos | PR | Risk | Models | Base Verified | Head Review | Gate Status | Reason |",
        "|---:|---:|---|---|---|---|---|---|",
    ]
    for idx, d in enumerate(decisions, 1):
        e = d.entry
        risk = e.risk if e else "?"
        mods = ", ".join(e.models) if (e and e.models) else "—"
        vbase = f"`{d.verified_base_sha[:10]}`" if d.verified_base_sha else "—"
        hrev = "YES" if (e and e.verified_at_queue_head) else "NO"
        lines.append(
            f"| {idx} | #{d.pr} | `{risk}` | `{mods}` | {vbase} | {hrev} | **{d.status}** | {d.reason} |"
        )
    lines.append("")
    return "\n".join(lines)
