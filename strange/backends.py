"""Pluggable coding-agent backends for OctoStrange (`agy`, `claude`, `codex`, `bobshell`, `cmd`, `manual`)."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import time


SUPPORTED_BACKENDS = ("agy", "claude", "codex", "bobshell", "cmd", "manual")


@dataclass
class BackendConfig:
    backend: str = "agy"  # agy | claude | codex | bobshell | cmd | manual
    model: str = ""
    effort: str = ""
    auto_approve: bool = False
    timeout_sec: int = 1800
    extra_args: list[str] = field(default_factory=list)
    cmd_template: str = ""  # Used when backend == "cmd"
    max_turns: int | None = None  # Optional for bobshell / claude
    max_cost: float | None = None  # Optional for bobshell


@dataclass
class BackendResult:
    ok: bool
    backend: str
    command: list[str] = field(default_factory=list)
    exit_code: int = 0
    elapsed_sec: float = 0.0
    prompt_file: str = ""
    log_file: str = ""
    verdict_file: str = ""
    verdict: dict = field(default_factory=dict)
    stdout_tail: str = ""
    error: str = ""
    waiting_for_manual: bool = False

    def to_dict(self) -> dict:
        return asdict(self)


def _resolve_bobshell_binary() -> str:
    """Resolve IBM Bob Shell binary (`bob` or `bobshell`)."""
    for name in ("bob", "bobshell"):
        found = shutil.which(name)
        if found:
            return found
    return "bob"


def _resolve_binary(backend: str) -> str:
    if backend == "bobshell":
        return _resolve_bobshell_binary()
    found = shutil.which(backend)
    return found or backend


def _short_directive(prompt_file: Path, verdict_file: Path, phase: str) -> str:
    return (
        f"You are executing OctoStrange CEGAR phase '{phase}'. "
        f"Read the complete instructions in `{prompt_file}` and follow them carefully. "
        f"When finished, write your structured JSON verdict object to `{verdict_file}` "
        f"(and also print a fenced ```json``` block containing the same object in your final message)."
    )


def build_backend_command(
    cfg: BackendConfig,
    *,
    phase: str,
    prompt_file: Path,
    verdict_file: Path,
    cwd: Path,
    add_dirs: list[Path] | None = None,
) -> list[str]:
    """Construct the non-interactive CLI invocation for the configured backend."""
    backend = cfg.backend.lower()
    if backend not in SUPPORTED_BACKENDS:
        raise ValueError(f"Unsupported backend {cfg.backend!r}. Choose from: {', '.join(SUPPORTED_BACKENDS)}")
    if backend == "manual":
        return []

    directive = _short_directive(prompt_file, verdict_file, phase)
    extra_dirs = [str(d.resolve()) for d in (add_dirs or []) if d.exists()]

    if backend == "agy":
        cmd = [_resolve_binary("agy"), "-p", directive, "--output-format", "text"]
        for d in extra_dirs:
            cmd += ["--add-dir", d]
        if cfg.auto_approve:
            cmd.append("--dangerously-skip-permissions")
        else:
            cmd += ["--mode", "accept-edits"]
        if cfg.model:
            cmd += ["--model", cfg.model]
        if cfg.effort:
            cmd += ["--effort", cfg.effort]
        if cfg.timeout_sec > 0:
            cmd += ["--print-timeout", f"{cfg.timeout_sec}s"]
        cmd.extend(cfg.extra_args)
        return cmd

    if backend == "claude":
        cmd = [_resolve_binary("claude"), "-p", directive, "--output-format", "text"]
        for d in extra_dirs:
            cmd += ["--add-dir", d]
        if cfg.auto_approve:
            cmd.append("--dangerously-skip-permissions")
        else:
            cmd += ["--permission-mode", "acceptEdits"]
        if cfg.model:
            cmd += ["--model", cfg.model]
        cmd.extend(cfg.extra_args)
        return cmd

    if backend == "codex":
        sandbox = "danger-full-access" if cfg.auto_approve else "workspace-write"
        cmd = [_resolve_binary("codex"), "exec", "--sandbox", sandbox]
        for d in extra_dirs:
            cmd += ["--add-dir", d]
        if cfg.model:
            cmd += ["-m", cfg.model]
        cmd.extend(cfg.extra_args)
        cmd.append(directive)
        return cmd

    if backend == "bobshell":
        cmd = [_resolve_binary("bobshell"), "run"]
        if cfg.max_turns is not None:
            cmd += ["--max-turns", str(cfg.max_turns)]
        if cfg.max_cost is not None:
            cmd += ["--max-cost", str(cfg.max_cost)]
        cmd.extend(cfg.extra_args)
        cmd.append(directive)
        return cmd

    if backend == "cmd":
        if not cfg.cmd_template:
            raise ValueError("--agent-cmd is required when --backend cmd is selected.")
        rendered = cfg.cmd_template.format(
            phase=phase,
            prompt_file=str(prompt_file),
            verdict_file=str(verdict_file),
            cwd=str(cwd),
            prompt=directive,
        )
        return shlex.split(rendered)

    raise AssertionError("unreachable")


_RE_JSON_FENCE = re.compile(r"```json\s*(\{.*?\})\s*```", re.DOTALL)


def extract_verdict(verdict_file: Path, stdout_text: str) -> dict:
    """Read structured JSON verdict from verdict_file, falling back to stdout fenced JSON."""
    if verdict_file.is_file():
        try:
            data = json.loads(verdict_file.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception:
            pass

    matches = _RE_JSON_FENCE.findall(stdout_text or "")
    for raw in reversed(matches):
        try:
            data = json.loads(raw)
            if isinstance(data, dict):
                return data
        except Exception:
            continue

    for line in reversed((stdout_text or "").splitlines()):
        m = re.match(r"^\s*OCTOSTRANGE_VERDICT\s*:\s*(\{.*\})\s*$", line)
        if m:
            try:
                data = json.loads(m.group(1))
                if isinstance(data, dict):
                    return data
            except Exception:
                continue

    return {}


def check_backend_available(cfg: BackendConfig) -> tuple[bool, str]:
    """Return `(available, resolved_path_or_reason)` for a backend."""
    backend = cfg.backend.lower()
    if backend == "manual":
        return True, "manual (human / interactive handoff)"
    if backend == "cmd":
        if not cfg.cmd_template:
            return False, "missing --agent-cmd template"
        head = shlex.split(cfg.cmd_template)[0]
        found = shutil.which(head)
        return (True, found) if found else (False, f"command {head!r} not found on PATH")
    if backend == "bobshell":
        for name in ("bob", "bobshell"):
            found = shutil.which(name)
            if found:
                return True, found
        return False, "neither 'bob' nor 'bobshell' found on PATH"
    found = shutil.which(backend)
    return (True, found) if found else (False, f"{backend!r} not found on PATH")


def invoke_backend(
    cfg: BackendConfig,
    *,
    phase: str,
    prompt_text: str,
    prompt_file: Path,
    verdict_file: Path,
    log_file: Path,
    cwd: Path,
    add_dirs: list[Path] | None = None,
) -> BackendResult:
    """Write prompt_file and execute the configured coding-agent backend."""
    prompt_file.parent.mkdir(parents=True, exist_ok=True)
    verdict_file.parent.mkdir(parents=True, exist_ok=True)
    log_file.parent.mkdir(parents=True, exist_ok=True)

    prompt_file.write_text(prompt_text, encoding="utf-8")

    # Manual mode: if the user already dropped a verdict file before --resume, consume it!
    if cfg.backend.lower() == "manual":
        existing = extract_verdict(verdict_file, "")
        if existing:
            return BackendResult(
                ok=True,
                backend="manual",
                prompt_file=str(prompt_file),
                log_file=str(log_file),
                verdict_file=str(verdict_file),
                verdict=existing,
                waiting_for_manual=False,
            )
        return BackendResult(
            ok=True,
            backend="manual",
            prompt_file=str(prompt_file),
            log_file=str(log_file),
            verdict_file=str(verdict_file),
            waiting_for_manual=True,
        )

    if verdict_file.exists():
        verdict_file.unlink()

    avail, detail = check_backend_available(cfg)
    if not avail:
        return BackendResult(
            ok=False,
            backend=cfg.backend,
            prompt_file=str(prompt_file),
            log_file=str(log_file),
            verdict_file=str(verdict_file),
            error=f"Backend '{cfg.backend}' unavailable: {detail}",
        )

    cmd = build_backend_command(
        cfg,
        phase=phase,
        prompt_file=prompt_file,
        verdict_file=verdict_file,
        cwd=cwd,
        add_dirs=add_dirs,
    )

    env = os.environ.copy()
    env["OCTOSTRANGE_PHASE"] = phase
    env["OCTOSTRANGE_PROMPT_FILE"] = str(prompt_file)
    env["OCTOSTRANGE_VERDICT_FILE"] = str(verdict_file)

    t0 = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            timeout=cfg.timeout_sec if cfg.timeout_sec > 0 else None,
        )
    except subprocess.TimeoutExpired as exc:
        elapsed = round(time.monotonic() - t0, 2)
        out = (exc.stdout or "") if isinstance(exc.stdout, str) else ""
        err = (exc.stderr or "") if isinstance(exc.stderr, str) else ""
        log_file.write_text(out + "\n--- STDERR ---\n" + err, encoding="utf-8")
        return BackendResult(
            ok=False,
            backend=cfg.backend,
            command=cmd,
            exit_code=-1,
            elapsed_sec=elapsed,
            prompt_file=str(prompt_file),
            log_file=str(log_file),
            verdict_file=str(verdict_file),
            error=f"Backend '{cfg.backend}' timed out after {cfg.timeout_sec}s",
        )

    elapsed = round(time.monotonic() - t0, 2)
    combined = proc.stdout + ("\n--- STDERR ---\n" + proc.stderr if proc.stderr else "")
    log_file.write_text(combined, encoding="utf-8")
    verdict = extract_verdict(verdict_file, proc.stdout)
    # Persist extracted fallback verdict back to verdict_file for clean auditability
    if verdict and not verdict_file.is_file():
        verdict_file.write_text(json.dumps(verdict, indent=2) + "\n", encoding="utf-8")

    tail = "\n".join(proc.stdout.splitlines()[-30:])
    return BackendResult(
        ok=(proc.returncode == 0),
        backend=cfg.backend,
        command=cmd,
        exit_code=proc.returncode,
        elapsed_sec=elapsed,
        prompt_file=str(prompt_file),
        log_file=str(log_file),
        verdict_file=str(verdict_file),
        verdict=verdict,
        stdout_tail=tail,
        error="" if proc.returncode == 0 else f"Backend exited with code {proc.returncode}",
    )
