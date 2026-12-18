"""Parser and compact timeline formatter for P 3.1.0 counterexample traces."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
import re


_RE_TEST = re.compile(r"^<TestLog>\s+Running test '([^']+)'\.")
_RE_CREATE = re.compile(r"^<CreateLog>\s+([A-Za-z0-9_.]+\(\d+\)) was created by ([^.]+)\.")
_RE_ANNOUNCE = re.compile(
    r"^<AnnounceLog>\s+'([^']+)' announced event '([^']+)'(?: with payload (.*))?$"
)
_RE_SEND = re.compile(
    r"^<SendLog>\s+'([^']+)' in state '([^']+)' sent event '([A-Za-z0-9_]+)(?: with payload \((.*)\))?' to '([^']+)'\.$"
)
_RE_RANDOM = re.compile(r"^<RandomLog>\s+([^ ]+) nondeterministically chose '([^']+)'\.")
_RE_ERROR = re.compile(r"^<ErrorLog>\s+(.*)$")
_RE_STRATEGY_NAME = re.compile(r"^<StrategyLog>\s+Found bug using '([^']+)' strategy\.")
_RE_EXPLORED_SCH = re.compile(r"^<StrategyLog>\s+Explored (\d+) schedules")
_RE_EXPLORED_TL = re.compile(r"^<StrategyLog>\s+Explored (\d+) timelines")
_RE_BUGGY_PCT = re.compile(r"^<StrategyLog>\s+Found ([0-9.]+%) buggy schedules\.")
_RE_ASSERT_LOC = re.compile(r"Assertion Failed:\s+([^:\s]+:\d+:\d+)\s+(.*)")
_RE_RID = re.compile(r"\brid:(\d+)\b")


@dataclass
class TraceLaunch:
    rid: int
    actor: str
    payload: str


@dataclass
class TraceStep:
    step: int
    line_no: int
    kind: str  # launch | send | reply | spec | random | error
    actor: str
    target: str
    event: str
    payload: str
    actor_label: str = ""


@dataclass
class TraceSummary:
    test_case: str
    trace_path: str
    strategy: str = ""
    schedules_explored: int = 0
    timelines_explored: int = 0
    buggy_pct: str = ""
    assertion: str = ""
    spec_location: str = ""
    raw_line_count: int = 0
    launches: list[TraceLaunch] = field(default_factory=list)
    actor_rids: dict[str, int] = field(default_factory=dict)
    steps: list[TraceStep] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def _compact_payload(payload: str, max_len: int = 180) -> str:
    """Trim redundant reply/from routing boilerplate from P tuple payloads."""
    s = payload.strip()
    if not s:
        return ""
    # Strip leading `<reply:Rgw(5), ` or `<from:Rgw(5), ` since actor is already shown
    s = re.sub(r"^<(?:reply|from):[A-Za-z0-9_]+\(\d+\),\s*", "<", s)
    # Collapse trailing `, >` to `>`
    s = re.sub(r",\s*>", ">", s)
    if len(s) > max_len:
        s = s[: max_len - 3] + "..."
    return s


def _is_reply_event(actor: str, target: str) -> bool:
    return actor.startswith("Store(") and target.startswith("Rgw(")


def find_counterexample_traces(model_dir: Path, test_case: str) -> list[Path]:
    """Return concrete bug trace `.txt` files for a test case (excluding coverage/summary)."""
    bug_dir = model_dir / "PCheckerOutput" / test_case / "BugFinding"
    if not bug_dir.is_dir():
        return []
    candidates: list[Path] = []
    for txt in sorted(bug_dir.glob("*.txt")):
        name = txt.name
        if name.endswith(".coverage.txt") or name.endswith("_pchecker_summary.txt"):
            continue
        candidates.append(txt)
    return candidates


def parse_trace_file(path: Path) -> TraceSummary:
    """Parse a P 3.1.0 counterexample `.txt` file into a compact TraceSummary."""
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    summary = TraceSummary(
        test_case=path.parent.parent.name,
        trace_path=str(path),
        raw_line_count=len(lines),
    )

    pending_launch_rid: int | None = None
    pending_launch_payload: str = ""
    actor_rids: dict[str, int] = {}
    steps: list[TraceStep] = []

    def label_actor(name: str) -> str:
        rid = actor_rids.get(name)
        return f"{name}[rid={rid}]" if rid is not None else name

    for idx, raw in enumerate(lines, start=1):
        line = raw.strip()
        if not line:
            continue

        m = _RE_TEST.match(line)
        if m:
            summary.test_case = m.group(1)
            continue

        m = _RE_CREATE.match(line)
        if m:
            created = m.group(1)
            if pending_launch_rid is not None and created.startswith("Rgw("):
                actor_rids[created] = pending_launch_rid
                summary.launches.append(
                    TraceLaunch(
                        rid=pending_launch_rid,
                        actor=created,
                        payload=_compact_payload(pending_launch_payload, 220),
                    )
                )
                # Backfill actor on the immediately preceding launch step
                if steps and steps[-1].kind == "launch" and not steps[-1].target:
                    steps[-1].target = created
                    steps[-1].actor_label = label_actor(created)
                pending_launch_rid = None
                pending_launch_payload = ""
            continue

        m = _RE_ANNOUNCE.match(line)
        if m:
            actor, ev, payload = m.group(1), m.group(2), (m.group(3) or "").rstrip(".")
            if ev == "eLaunch":
                rm = _RE_RID.search(payload)
                pending_launch_rid = int(rm.group(1)) if rm else None
                pending_launch_payload = payload
                steps.append(
                    TraceStep(
                        step=len(steps) + 1,
                        line_no=idx,
                        kind="launch",
                        actor=actor,
                        target="",
                        event=ev,
                        payload=_compact_payload(payload, 220),
                        actor_label=actor,
                    )
                )
            elif ev == "mStarted" and actor.startswith("Rgw(") and payload.isdigit():
                actor_rids.setdefault(actor, int(payload))
            elif ev.startswith(("eSpec", "mHead", "mDeleted", "mResponse", "mReply", "mIx")):
                steps.append(
                    TraceStep(
                        step=len(steps) + 1,
                        line_no=idx,
                        kind="spec",
                        actor=actor,
                        target="Monitor",
                        event=ev,
                        payload=_compact_payload(payload, 220),
                        actor_label=label_actor(actor),
                    )
                )
            continue

        m = _RE_SEND.match(line)
        if m:
            actor, _state, ev, payload, target = (
                m.group(1),
                m.group(2),
                m.group(3),
                m.group(4) or "",
                m.group(5),
            )
            # Infer rid from payload if not yet mapped
            if actor.startswith("Rgw(") and actor not in actor_rids:
                rm = _RE_RID.search(payload)
                if rm:
                    actor_rids[actor] = int(rm.group(1))
            kind = "reply" if _is_reply_event(actor, target) else "send"
            steps.append(
                TraceStep(
                    step=len(steps) + 1,
                    line_no=idx,
                    kind=kind,
                    actor=actor,
                    target=target,
                    event=ev,
                    payload=_compact_payload(payload),
                    actor_label=label_actor(actor),
                )
            )
            continue

        m = _RE_RANDOM.match(line)
        if m:
            actor, choice = m.group(1), m.group(2)
            steps.append(
                TraceStep(
                    step=len(steps) + 1,
                    line_no=idx,
                    kind="random",
                    actor=actor,
                    target="",
                    event="choose",
                    payload=choice,
                    actor_label=label_actor(actor),
                )
            )
            continue

        m = _RE_ERROR.match(line)
        if m:
            err = m.group(1).strip()
            summary.assertion = err
            am = _RE_ASSERT_LOC.match(err)
            if am:
                summary.spec_location = am.group(1)
            steps.append(
                TraceStep(
                    step=len(steps) + 1,
                    line_no=idx,
                    kind="error",
                    actor="Spec",
                    target="",
                    event="ASSERTION_FAILED",
                    payload=err,
                    actor_label="Spec",
                )
            )
            continue

        if m := _RE_STRATEGY_NAME.match(line):
            summary.strategy = m.group(1)
        elif m := _RE_EXPLORED_SCH.match(line):
            summary.schedules_explored = int(m.group(1))
        elif m := _RE_EXPLORED_TL.match(line):
            summary.timelines_explored = int(m.group(1))
        elif m := _RE_BUGGY_PCT.match(line):
            summary.buggy_pct = m.group(1)

    # Refresh actor_label on all steps now that actor_rids is complete
    for st in steps:
        if st.actor in actor_rids:
            st.actor_label = label_actor(st.actor)

    summary.actor_rids = actor_rids
    summary.steps = steps
    return summary


def render_trace_markdown(
    trace: TraceSummary,
    *,
    max_steps: int = 80,
    include_replies: bool = True,
) -> str:
    """Render a compact, readable markdown counterexample timeline."""
    lines: list[str] = [f"### Counterexample Trace: `{trace.test_case}`", ""]
    if trace.assertion:
        lines.append(f"- **Violation:** `{trace.assertion}`")
    if trace.strategy or trace.schedules_explored:
        stats = []
        if trace.strategy:
            stats.append(f"strategy=`{trace.strategy}`")
        if trace.schedules_explored:
            stats.append(f"schedules={trace.schedules_explored}")
        if trace.buggy_pct:
            stats.append(f"buggy={trace.buggy_pct}")
        lines.append(f"- **Search Stats:** {', '.join(stats)} (raw trace: {trace.raw_line_count} lines)")
    lines.append(f"- **Trace File:** `{trace.trace_path}`")

    if trace.launches:
        lines.append("")
        lines.append("**Launched Requests:**")
        for ln in trace.launches:
            lines.append(f"- `rid={ln.rid}` ({ln.actor}): `{ln.payload}`")

    filtered = [
        st for st in trace.steps
        if include_replies or st.kind != "reply"
    ]
    if len(filtered) > max_steps:
        head_n = max_steps // 3
        tail_n = max_steps - head_n
        omitted = len(filtered) - max_steps
        shown = filtered[:head_n] + [None] + filtered[-tail_n:]
    else:
        omitted = 0
        shown = filtered

    lines.append("")
    lines.append("**Interleaving Timeline:**")
    lines.append("```text")
    for item in shown:
        if item is None:
            lines.append(f"    ... ({omitted} intermediate steps omitted) ...")
            continue
        st = item
        if st.kind == "launch":
            tgt = f" -> {st.actor_label}" if st.target else ""
            lines.append(f"{st.step:3d}. [LAUNCH]{tgt} {st.payload}")
        elif st.kind == "send":
            lines.append(f"{st.step:3d}. {st.actor_label} -> {st.target}: {st.event}({st.payload})")
        elif st.kind == "reply":
            tgt = f"{st.target}[rid={trace.actor_rids[st.target]}]" if st.target in trace.actor_rids else st.target
            lines.append(f"{st.step:3d}. {st.actor} => {tgt}: {st.event}({st.payload})")
        elif st.kind == "spec":
            lines.append(f"{st.step:3d}. [SPEC] {st.actor_label}: {st.event}({st.payload})")
        elif st.kind == "random":
            lines.append(f"{st.step:3d}. [CHOICE] {st.actor_label} chose {st.payload}")
        elif st.kind == "error":
            lines.append(f"{st.step:3d}. [FAIL] {st.payload}")
    lines.append("```")
    return "\n".join(lines) + "\n"
