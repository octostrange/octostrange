"""Deterministic SyncPoint schedule planner, witness verifier, and CEGAR soundness gate."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import json
from pathlib import Path
import shutil

from .config import REPO_ROOT


SYNC_HEADER_SRC = REPO_ROOT / "injectors" / "octostrange_sync_point.h"
SEASTAR_SYNC_HEADER_SRC = REPO_ROOT / "injectors" / "octostrange_seastar_sync_point.h"


@dataclass
class SyncPlan:
    timeout_ms: int = 5000
    deps: list[tuple[str, str]] = field(default_factory=list)       # (before, after)
    barriers: list[tuple[str, int]] = field(default_factory=list)   # (point, count)
    delays: list[tuple[str, int]] = field(default_factory=list)     # (selector, delay_ms)
    faults: list[tuple[str, int]] = field(default_factory=list)     # (selector, errno_rc)
    actions: list[tuple[str, str]] = field(default_factory=list)    # (action_name, selector)
    crashes: list[str] = field(default_factory=list)                # selector

    def to_plan_text(self) -> str:
        lines = [
            "# OctoStrange deterministic SyncPoint schedule plan",
            f"timeout_ms {self.timeout_ms}",
        ]
        for before, after in self.deps:
            lines.append(f"dep {before} -> {after}")
        for pt, count in self.barriers:
            lines.append(f"barrier {pt} {count}")
        for sel, ms in self.delays:
            lines.append(f"delay {sel} {ms}")
        for sel, rc in self.faults:
            lines.append(f"fail {sel} {rc}")
        for act, sel in self.actions:
            lines.append(f"action {act} {sel}")
        for sel in self.crashes:
            lines.append(f"crash {sel}")
        return "\n".join(lines) + "\n"

    def write(self, path: Path) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(self.to_plan_text(), encoding="utf-8")
        return path

    @classmethod
    def load(cls, path: Path) -> "SyncPlan":
        plan = cls()
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw
            if line.lstrip().startswith("#"):
                continue
            for sep in (" #", "\t#"):
                if sep in line:
                    line = line.split(sep, 1)[0]
            line = line.strip()
            if not line:
                continue
            parts = line.split()
            kw = parts[0]
            if kw == "timeout_ms" and len(parts) >= 2:
                plan.timeout_ms = int(parts[1])
            elif kw == "dep" and len(parts) >= 4 and parts[2] == "->":
                plan.deps.append((parts[1], parts[3]))
            elif kw == "barrier" and len(parts) >= 3:
                plan.barriers.append((parts[1], int(parts[2])))
            elif kw in ("delay", "delay_always") and len(parts) >= 3:
                plan.delays.append((parts[1], int(parts[2])))
            elif kw in ("fail", "fail_always") and len(parts) >= 3:
                plan.faults.append((parts[1], int(parts[2])))
            elif kw == "action" and len(parts) >= 3:
                plan.actions.append((parts[1], parts[2]))
            elif kw == "crash" and len(parts) >= 2:
                plan.crashes.append(parts[1])
        return plan


@dataclass
class WitnessReport:
    plan_path: str
    witness_path: str
    soundness_verdict: str  # ENFORCED | LOCK_BLOCKED | UNREACHED | NO_WITNESS
    interleaving_enforced: bool
    total_events: int = 0
    points_hit: dict[str, int] = field(default_factory=dict)
    edges_satisfied: list[str] = field(default_factory=list)
    edges_waited_ms: dict[str, int] = field(default_factory=dict)
    edges_timed_out: list[dict] = field(default_factory=list)
    edges_never_reached: list[str] = field(default_factory=list)
    delays_triggered: list[dict] = field(default_factory=list)
    delays_missed: list[str] = field(default_factory=list)
    faults_injected: list[dict] = field(default_factory=list)
    faults_missed: list[str] = field(default_factory=list)
    actions_triggered: list[dict] = field(default_factory=list)
    actions_missed: list[str] = field(default_factory=list)
    crashes_triggered: list[dict] = field(default_factory=list)
    crashes_missed: list[str] = field(default_factory=list)
    summary: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def install_seastar_sync_header(ceph_worktree: Path) -> Path | None:
    """Copy `octostrange_seastar_sync_point.h` into `<ceph_worktree>/src/crimson/osd/` if present."""
    target_dir = ceph_worktree / "src" / "crimson" / "osd"
    if not SEASTAR_SYNC_HEADER_SRC.is_file() or not target_dir.is_dir():
        return None
    dest = target_dir / "octostrange_seastar_sync_point.h"
    shutil.copy2(SEASTAR_SYNC_HEADER_SRC, dest)
    return dest


def install_sync_header(ceph_worktree: Path) -> Path | None:
    """Copy OctoStrange SyncPoint headers into `<ceph_worktree>/src/rgw/` and `src/crimson/osd/`."""
    rgw_dest: Path | None = None
    target_dir = ceph_worktree / "src" / "rgw"
    if SYNC_HEADER_SRC.is_file() and target_dir.is_dir():
        rgw_dest = target_dir / "octostrange_sync_point.h"
        shutil.copy2(SYNC_HEADER_SRC, rgw_dest)
    seastar_dest = install_seastar_sync_header(ceph_worktree)
    return rgw_dest or seastar_dest


def verify_witness(plan_path: Path, witness_path: Path) -> WitnessReport:
    """Mechanically verify whether a SyncPoint witness JSONL proves the planned schedule executed."""
    plan = SyncPlan.load(plan_path)
    if not witness_path.is_file():
        return WitnessReport(
            plan_path=str(plan_path),
            witness_path=str(witness_path),
            soundness_verdict="NO_WITNESS",
            interleaving_enforced=False,
            summary=f"Witness file not found: {witness_path}",
        )

    events: list[dict] = []
    for raw in witness_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
            if isinstance(obj, dict):
                events.append(obj)
        except Exception:
            continue

    if not events:
        return WitnessReport(
            plan_path=str(plan_path),
            witness_path=str(witness_path),
            soundness_verdict="NO_WITNESS",
            interleaving_enforced=False,
            summary="Witness file is empty (no SyncPoint hooks executed).",
        )

    points_hit: dict[str, int] = {}
    signaled_edges: set[str] = set()
    resumed_edges: set[str] = set()
    waited_by_edge: dict[str, int] = {}
    timeout_by_edge: dict[str, dict] = {}
    delayed_by_sel: dict[str, dict] = {}
    injected_by_sel: dict[str, dict] = {}
    action_by_key: dict[str, dict] = {}
    crashed_by_sel: dict[str, dict] = {}

    for ev in events:
        action = ev.get("action", "")
        point = ev.get("point", "")
        edge = ev.get("edge", "")
        if action == "entered" and point:
            points_hit[point] = points_hit.get(point, 0) + 1
        elif action == "signaled" and edge:
            signaled_edges.add(edge)
        elif action == "resumed" and edge:
            resumed_edges.add(edge)
            waited_by_edge[edge] = max(waited_by_edge.get(edge, 0), int(ev.get("waited_ms", 0)))
        elif action == "timeout" and edge:
            timeout_by_edge[edge] = {
                "edge": edge,
                "point": point,
                "waiting_for": ev.get("waiting_for", ""),
                "waited_ms": ev.get("waited_ms", 0),
            }
        elif action == "delayed" and edge:
            delayed_by_sel[edge] = {
                "selector": edge,
                "point": point,
                "hit": ev.get("hit", 0),
                "waited_ms": int(ev.get("waited_ms", 0)),
            }
        elif action == "injected_err" and edge:
            injected_by_sel[edge] = {
                "selector": edge,
                "point": point,
                "hit": ev.get("hit", 0),
                "rc": ev.get("rc", 0),
            }
        elif action == "action_fired" and edge:
            action_by_key[edge] = {
                "action": edge,
                "point": point,
                "hit": ev.get("hit", 0),
            }
        elif action == "crashed" and edge:
            crashed_by_sel[edge] = {
                "selector": edge,
                "point": point,
                "hit": ev.get("hit", 0),
                "rc": ev.get("rc", 137),
            }

    expected_edges: list[str] = [f"{b}->{a}" for b, a in plan.deps]
    expected_edges += [f"barrier:{pt}:{cnt}" for pt, cnt in plan.barriers]

    edges_satisfied: list[str] = []
    edges_timed_out: list[dict] = []
    edges_never_reached: list[str] = []

    for edge in expected_edges:
        if edge in timeout_by_edge:
            edges_timed_out.append(timeout_by_edge[edge])
        elif edge in resumed_edges and edge in signaled_edges:
            edges_satisfied.append(edge)
        else:
            edges_never_reached.append(edge)

    delays_triggered: list[dict] = []
    delays_missed: list[str] = []
    for sel, _ms in plan.delays:
        if sel in delayed_by_sel:
            delays_triggered.append(delayed_by_sel[sel])
        else:
            delays_missed.append(sel)

    faults_injected: list[dict] = []
    faults_missed: list[str] = []
    for sel, _rc in plan.faults:
        if sel in injected_by_sel:
            faults_injected.append(injected_by_sel[sel])
        else:
            faults_missed.append(sel)

    actions_triggered: list[dict] = []
    actions_missed: list[str] = []
    for act, sel in plan.actions:
        akey = f"{act}:{sel}"
        if akey in action_by_key:
            actions_triggered.append(action_by_key[akey])
        else:
            actions_missed.append(akey)

    crashes_triggered: list[dict] = []
    crashes_missed: list[str] = []
    for sel in plan.crashes:
        if sel in crashed_by_sel:
            crashes_triggered.append(crashed_by_sel[sel])
        else:
            crashes_missed.append(sel)

    if edges_timed_out:
        verdict = "LOCK_BLOCKED"
        enforced = False
        timed = ", ".join(t["edge"] for t in edges_timed_out)
        summary = (
            f"SyncPoint latch timed out on [{timed}] — parked thread waited for signal that never arrived "
            f"(strong indicator of a real C++ lock/serialization preventing concurrent entry)."
        )
    elif edges_never_reached or delays_missed or faults_missed or actions_missed or crashes_missed:
        verdict = "UNREACHED"
        enforced = False
        missing = (
            edges_never_reached
            + [f"delay:{d}" for d in delays_missed]
            + [f"fail:{f}" for f in faults_missed]
            + [f"action:{a}" for a in actions_missed]
            + [f"crash:{c}" for c in crashes_missed]
        )
        summary = f"Planned schedule did NOT fully execute; unreached items: {', '.join(missing)}."
    else:
        verdict = "ENFORCED"
        enforced = True
        waits = list(waited_by_edge.values()) + [int(d["waited_ms"]) for d in delays_triggered]
        max_w = max(waits) if waits else 0
        summary = (
            f"All {len(edges_satisfied)} latch/barrier edge(s), {len(delays_triggered)} delay(s), "
            f"{len(faults_injected)} fault injection(s), {len(actions_triggered)} action(s), "
            f"and {len(crashes_triggered)} crash point(s) executed deterministically with 0 timeouts "
            f"(max_waited_ms={max_w})."
        )

    return WitnessReport(
        plan_path=str(plan_path),
        witness_path=str(witness_path),
        soundness_verdict=verdict,
        interleaving_enforced=enforced,
        total_events=len(events),
        points_hit=points_hit,
        edges_satisfied=edges_satisfied,
        edges_waited_ms=waited_by_edge,
        edges_timed_out=edges_timed_out,
        edges_never_reached=edges_never_reached,
        delays_triggered=delays_triggered,
        delays_missed=delays_missed,
        faults_injected=faults_injected,
        faults_missed=faults_missed,
        actions_triggered=actions_triggered,
        actions_missed=actions_missed,
        crashes_triggered=crashes_triggered,
        crashes_missed=crashes_missed,
        summary=summary,
    )


def check_cegar_soundness(
    claimed_verdict: str,
    witness: WitnessReport | None,
) -> tuple[str, str]:
    """Enforce CEGAR soundness: block `HELD_MODEL_SPURIOUS` if SyncPoint witness is UNREACHED/NO_WITNESS.

    Returns `(effective_verdict, rationale)`.
    """
    if claimed_verdict != "HELD_MODEL_SPURIOUS" or witness is None:
        return claimed_verdict, ""

    if witness.soundness_verdict == "ENFORCED":
        return (
            "HELD_MODEL_SPURIOUS",
            f"Soundness gate APPROVED ({witness.soundness_verdict}): {witness.summary}",
        )

    if witness.soundness_verdict == "LOCK_BLOCKED":
        return (
            "HELD_MODEL_SPURIOUS",
            f"Soundness gate APPROVED ({witness.soundness_verdict}): {witness.summary}",
        )

    # UNREACHED or NO_WITNESS: cannot safely conclude the P model over-approximated Ceph!
    return (
        "INJECTOR_GAP",
        f"Soundness gate BLOCKED unsound HELD_MODEL_SPURIOUS ({witness.soundness_verdict}): "
        f"{witness.summary} Reclassifying as INJECTOR_GAP so the P model is not weakened/over-constrained.",
    )


def render_witness_markdown(report: WitnessReport) -> str:
    lines = [
        f"### SyncPoint Witness Verification: **`{report.soundness_verdict}`**",
        "",
        f"- **Summary:** {report.summary}",
        f"- **Plan:** `{report.plan_path}`",
        f"- **Witness:** `{report.witness_path}` ({report.total_events} events)",
    ]
    if report.points_hit:
        hits = ", ".join(f"`{k}`×{v}" for k, v in sorted(report.points_hit.items()))
        lines.append(f"- **Hook Hits:** {hits}")
    if report.edges_satisfied:
        edge_strs = []
        for e in report.edges_satisfied:
            w = report.edges_waited_ms.get(e)
            edge_strs.append(f"`{e}` ({w}ms)" if w is not None else f"`{e}`")
        lines.append(f"- **Satisfied Edges:** {', '.join(edge_strs)}")
    if report.edges_timed_out:
        for t in report.edges_timed_out:
            lines.append(
                f"- **Timed Out (Lock-Blocked):** `{t['edge']}` (parked at `{t['point']}` waiting for `{t['waiting_for']}`, {t['waited_ms']}ms)"
            )
    if report.edges_never_reached:
        lines.append(f"- **Never Reached:** {', '.join(f'`{e}`' for e in report.edges_never_reached)}")
    if report.delays_triggered:
        dl = ", ".join(f"`{d['selector']}` ({d['waited_ms']}ms)" for d in report.delays_triggered)
        lines.append(f"- **Delays Triggered:** {dl}")
    if report.delays_missed:
        lines.append(f"- **Delays Missed:** {', '.join(f'`{d}`' for d in report.delays_missed)}")
    if report.faults_injected:
        fi = ", ".join(f"`{f['selector']}`→`{f['rc']}`" for f in report.faults_injected)
        lines.append(f"- **Faults Injected:** {fi}")
    if report.faults_missed:
        lines.append(f"- **Faults Missed:** {', '.join(f'`{f}`' for f in report.faults_missed)}")
    if report.actions_triggered:
        ac = ", ".join(f"`{a['action']}`" for a in report.actions_triggered)
        lines.append(f"- **Actions Triggered:** {ac}")
    if report.actions_missed:
        lines.append(f"- **Actions Missed:** {', '.join(f'`{a}`' for a in report.actions_missed)}")
    if report.crashes_triggered:
        ci = ", ".join(f"`{c['selector']}`→exit `{c['rc']}`" for c in report.crashes_triggered)
        lines.append(f"- **Crashes Triggered:** {ci}")
    if report.crashes_missed:
        lines.append(f"- **Crashes Missed:** {', '.join(f'`{c}`' for c in report.crashes_missed)}")
    return "\n".join(lines) + "\n"
