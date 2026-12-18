"""Parallel P model compiler, prefix-collision verifier, and expectation checker."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
import os
from pathlib import Path
import re
import shutil
import subprocess

from .config import REPO_ROOT
from .trace import find_counterexample_traces, parse_trace_file


_RE_P_TEST_DECL = re.compile(r"^\s*test\s+([A-Za-z_][A-Za-z0-9_]*)\s*\[", re.MULTILINE)


@dataclass
class TestOutcome:
    test_case: str
    want: str
    want_text: str
    got: str
    status: str  # ok | UNEXPECTED | WRONG-FAILURE | ERROR
    error_log: str = ""
    trace_path: str = ""
    trace_summary: dict | None = field(default=None)


def _p_env() -> dict[str, str]:
    env = os.environ.copy()
    home = Path.home()
    paths = [env.get("PATH", ""), str(home / ".dotnet" / "tools")]
    if not env.get("DOTNET_ROOT"):
        brew = Path("/opt/homebrew/opt/dotnet@8")
        local = home / ".dotnet"
        if brew.is_dir():
            env["DOTNET_ROOT"] = str(brew / "libexec")
            paths.append(str(brew / "bin"))
        elif (local / "dotnet").is_file():
            env["DOTNET_ROOT"] = str(local)
            paths.append(str(local))
    env["PATH"] = ":".join(p for p in paths if p)
    env["DOTNET_CLI_TELEMETRY_OPTOUT"] = "1"
    return env


def parse_expect_file(model_dir: Path) -> list[tuple[str, str, str]]:
    entries: list[tuple[str, str, str]] = []
    for raw in (model_dir / "expect.txt").read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split(None, 2)
        tc = parts[0]
        want = parts[1]
        text = parts[2] if len(parts) > 2 else ""
        entries.append((tc, want, text))
    return entries


def discover_declared_tests(model_dir: Path) -> list[str]:
    """Return sorted `test <name> [...]` declarations under `<model_dir>/PTst`."""
    ptst = model_dir / "PTst"
    if not ptst.is_dir():
        return []
    names: set[str] = set()
    for pfile in sorted(ptst.rglob("*.p")):
        text = pfile.read_text(encoding="utf-8", errors="replace")
        for m in _RE_P_TEST_DECL.finditer(text):
            names.add(m.group(1))
    return sorted(names)


def find_prefix_collisions(model_dir: Path) -> list[tuple[str, str]]:
    """Detect P `-tc` prefix collisions across `expect.txt` and `PTst/*.p`.

    P 3.1.0 matches `-tc <name>` by prefix, so if test `a` is a prefix of test `b`,
    `p check -tc a` fails with an ambiguous test-case match error.
    """
    names: set[str] = set(discover_declared_tests(model_dir))
    expect_path = model_dir / "expect.txt"
    if expect_path.is_file():
        for tc, _want, _text in parse_expect_file(model_dir):
            names.add(tc)

    ordered = sorted(names)
    collisions: list[tuple[str, str]] = []
    for i, shorter in enumerate(ordered):
        for longer in ordered[i + 1 :]:
            if longer.startswith(shorter):
                collisions.append((shorter, longer))
            else:
                break
    return collisions


def find_expect_coverage_gaps(model_dir: Path) -> tuple[list[str], list[str]]:
    """Return (declared_missing_from_expect, expect_missing_from_ptst)."""
    declared = set(discover_declared_tests(model_dir))
    expected = {tc for tc, _w, _t in parse_expect_file(model_dir)} if (model_dir / "expect.txt").is_file() else set()
    return sorted(declared - expected), sorted(expected - declared)


def compile_model(model_dir: Path) -> None:
    proc = subprocess.run(
        ["p", "compile"],
        cwd=model_dir,
        env=_p_env(),
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        tail = "\n".join((proc.stdout + "\n" + proc.stderr).splitlines()[-40:])
        raise RuntimeError(f"p compile failed in {model_dir}:\n{tail}")


def _run_one(
    model_dir: Path,
    tc: str,
    want: str,
    want_text: str,
    schedules: int,
    scheduler: str,
    parse_traces: bool = True,
) -> TestOutcome:
    out_dir = model_dir / "PCheckerOutput" / tc
    if out_dir.exists():
        shutil.rmtree(out_dir, ignore_errors=True)

    cmd = ["p", "check", "-tc", tc, "-s", str(schedules), "--max-steps", "5000", "-o", str(out_dir)]
    if scheduler == "pct":
        cmd += ["--sch-pct", "3"]
    elif scheduler == "pos":
        cmd += ["--sch-pos"]
    elif scheduler == "random":
        cmd += ["--sch-random"]

    proc = subprocess.run(cmd, cwd=model_dir, env=_p_env(), capture_output=True, text=True)
    combined = proc.stdout + "\n" + proc.stderr

    if re.search(r"Checker found a bug|Found [1-9][0-9]* bugs?", combined):
        got = "violated"
    elif "Found 0 bugs" in combined:
        got = "holds"
    else:
        got = "error"

    why = ""
    trace_path = ""
    trace_summary: dict | None = None
    traces = find_counterexample_traces(model_dir, tc)
    if traces:
        first_trace = traces[0]
        trace_path = str(first_trace)
        if parse_traces:
            parsed = parse_trace_file(first_trace)
            trace_summary = parsed.to_dict()
            why = parsed.assertion[:160]
        else:
            for line in first_trace.read_text(encoding="utf-8", errors="replace").splitlines():
                if "<ErrorLog>" in line:
                    why = line.split("<ErrorLog>", 1)[1].strip()[:160]
                    break
    elif got == "error":
        err_lines = [ln.strip() for ln in combined.splitlines() if ln.strip()]
        why = err_lines[-1][:160] if err_lines else "p check returned error"

    status = "ok"
    if got == "error":
        status = "ERROR"
    elif got != want:
        status = "UNEXPECTED"
    elif want == "violated" and want_text and want_text not in why:
        status = "WRONG-FAILURE"

    return TestOutcome(
        test_case=tc,
        want=want,
        want_text=want_text,
        got=got,
        status=status,
        error_log=why,
        trace_path=trace_path,
        trace_summary=trace_summary,
    )


def run_model(
    model_name: str,
    prefixes: list[str] | None = None,
    schedules: int = 20000,
    jobs: int = 8,
    scheduler: str = "pct",
    *,
    test_cases: list[str] | None = None,
    repo_root: Path | None = None,
    check_collisions: bool = True,
    parse_traces: bool = True,
) -> list[TestOutcome]:
    base = repo_root if repo_root is not None else REPO_ROOT
    model_dir = base / model_name
    if not (model_dir / "expect.txt").is_file():
        raise FileNotFoundError(f"No expect.txt in {model_dir}")

    if check_collisions:
        collisions = find_prefix_collisions(model_dir)
        if collisions:
            pairs = ", ".join(f"{a} -> {b}" for a, b in collisions[:10])
            raise RuntimeError(
                f"P test-case prefix collision(s) in {model_name}: {pairs}. "
                "Rename the shorter test case because `p check -tc` matches by prefix."
            )

    compile_model(model_dir)
    entries = parse_expect_file(model_dir)
    if test_cases:
        wanted = set(test_cases)
        entries = [e for e in entries if e[0] in wanted]
    elif prefixes:
        active = [p for p in prefixes if p]
        if active:
            entries = [e for e in entries if any(e[0].startswith(p) for p in active)]

    outcomes: list[TestOutcome] = []
    with ThreadPoolExecutor(max_workers=max(1, jobs)) as pool:
        futs = [
            pool.submit(_run_one, model_dir, tc, want, text, schedules, scheduler, parse_traces)
            for tc, want, text in entries
        ]
        for fut in as_completed(futs):
            outcomes.append(fut.result())

    outcomes.sort(key=lambda o: o.test_case)
    return outcomes
