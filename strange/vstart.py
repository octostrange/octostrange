"""Persistent Ceph git-worktree, incremental build, and vstart reproducer harness."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
import urllib.error
import urllib.request

from .github import fetch_pr_diff
from .syncpoint import (
    check_cegar_soundness,
    install_sync_header,
    verify_witness,
)


# Minimal binaries required for `RGW=1 ../src/vstart.sh`
VSTART_BASE_TARGETS: tuple[str, ...] = (
    "vstart-base",
    "radosgw",
    "radosgw-admin",
)

VSTART_REQUIRED_BINS: tuple[str, ...] = (
    "ceph-mon",
    "ceph-osd",
    "ceph-mgr",
    "rados",
    "radosgw",
    "radosgw-admin",
)

CRIMSON_BASE_TARGETS: tuple[str, ...] = (
    "crimson-osd",
    "ceph-mon",
    "ceph-mgr",
    "rados",
    "monmaptool",
    "osdmaptool",
    "crushtool",
    "ceph-authtool",
)

CRIMSON_REQUIRED_BINS: tuple[str, ...] = (
    "ceph-mon",
    "crimson-osd",
    "ceph-mgr",
    "rados",
)

# Exit-code conventions for standalone reproducer scripts when no verdict JSON is written
EXIT_REPRODUCED = 0
EXIT_HELD_SPURIOUS = 10
EXIT_INJECTOR_GAP = 11


@dataclass
class VstartConfig:
    ceph_repo: Path
    worktree_dir: Path | None = None
    build_dir: Path | None = None
    rgw_port: int = 8000
    jobs: int = field(default_factory=lambda: max(1, os.cpu_count() or 8))
    base_ref: str = ""
    build_targets: tuple[str, ...] = ("radosgw", "radosgw-admin")
    cmake_extra_args: list[str] = field(default_factory=list)
    crimson: bool = False
    objectstore: str = ""
    num_osds: int | None = None
    num_rgws: int | None = None
    crimson_smp: int = 1
    reactor_backend: str = "epoll"
    seastore_device_size: int = 8589934592

    def resolved_worktree(self) -> Path:
        if self.worktree_dir is not None:
            return self.worktree_dir.resolve()
        repo = self.ceph_repo.resolve()
        return repo.parent / f"{repo.name}-octostrange"

    def resolved_build_dir(self) -> Path:
        if self.build_dir is not None:
            return self.build_dir.resolve()
        return self.resolved_worktree() / "build"

    def resolved_objectstore(self) -> str:
        if self.objectstore:
            return self.objectstore
        return "seastore" if self.crimson else "bluestore"

    def resolved_num_osds(self) -> int:
        if self.num_osds is not None:
            return self.num_osds
        return 3 if self.crimson else 1

    def resolved_num_rgws(self) -> int:
        if self.num_rgws is not None:
            return self.num_rgws
        return 0 if self.crimson else 1

    def resolved_build_targets(self) -> tuple[str, ...]:
        if not self.crimson:
            return self.build_targets
        if self.build_targets != ("radosgw", "radosgw-admin"):
            return self.build_targets
        if self.resolved_num_rgws() > 0:
            return ("crimson-osd", "radosgw", "radosgw-admin")
        return ("crimson-osd",)


@dataclass
class BuildCompat:
    status: str  # ready | needs_cmake | home_mismatch
    build_dir: str
    worktree_dir: str
    cmake_home: str = ""
    generator: str = ""
    message: str = ""


@dataclass
class PatchApplyResult:
    ok: bool
    applied_prs: list[int] = field(default_factory=list)
    applied_patches: list[str] = field(default_factory=list)
    failed_item: str = ""
    error: str = ""


@dataclass
class BuildResult:
    ok: bool
    targets: list[str] = field(default_factory=list)
    elapsed_sec: float = 0.0
    log_path: str = ""
    error_tail: str = ""


@dataclass
class ReproResult:
    verdict: str  # REPRODUCED | HELD_MODEL_SPURIOUS | INJECTOR_GAP | BUILD_FAILED | INFRA_ERROR
    exit_code: int = -1
    elapsed_sec: float = 0.0
    summary: str = ""
    details: dict = field(default_factory=dict)
    log_path: str = ""
    rgw_log_tail: str = ""
    witness: dict | None = None
    soundness_note: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def _run(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    timeout: int | None = None,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        input=input_text,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def resolve_base_ref(ceph_repo: Path, requested: str = "") -> str:
    """Resolve the best starting git ref in the local Ceph checkout."""
    candidates = [requested] if requested else ["origin/main", "upstream/main", "main", "HEAD"]
    for ref in candidates:
        if not ref:
            continue
        p = _run(["git", "rev-parse", "--verify", "--quiet", ref], cwd=ceph_repo)
        if p.returncode == 0:
            return ref
    return "HEAD"


def check_build_dir_compat(cfg: VstartConfig) -> BuildCompat:
    """Check whether `build_dir` is already configured for `worktree_dir`.

    CMake caches `CMAKE_HOME_DIRECTORY` as an absolute source path. Reusing a
    persistent worktree path (e.g. `<ceph>-octostrange`) keeps `CMAKE_HOME_DIRECTORY`
    invariant across PRs so incremental `ninja radosgw` completes in seconds.
    """
    wt = cfg.resolved_worktree()
    bdir = cfg.resolved_build_dir()
    cache = bdir / "CMakeCache.txt"
    if not cache.is_file():
        return BuildCompat(
            status="needs_cmake",
            build_dir=str(bdir),
            worktree_dir=str(wt),
            message=f"No CMakeCache.txt in {bdir}; initial CMake configure is required.",
        )

    cmake_home = ""
    generator = ""
    for line in cache.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith("CMAKE_HOME_DIRECTORY:INTERNAL="):
            cmake_home = line.split("=", 1)[1].strip()
        elif line.startswith("CMAKE_GENERATOR:INTERNAL="):
            generator = line.split("=", 1)[1].strip()

    if cmake_home and Path(cmake_home).resolve() != wt:
        return BuildCompat(
            status="home_mismatch",
            build_dir=str(bdir),
            worktree_dir=str(wt),
            cmake_home=cmake_home,
            generator=generator,
            message=(
                f"Build dir {bdir} is configured for source tree {cmake_home}, "
                f"not worktree {wt}. Point --worktree to {cmake_home} or use a "
                f"dedicated --build-dir for {wt} (ccache will share object files)."
            ),
        )

    return BuildCompat(
        status="ready",
        build_dir=str(bdir),
        worktree_dir=str(wt),
        cmake_home=cmake_home,
        generator=generator,
        message=f"Build dir {bdir} matches worktree {wt} ({generator or 'unknown generator'}).",
    )


def ensure_worktree(
    cfg: VstartConfig,
    branch_name: str,
    *,
    base_ref: str | None = None,
    fetch_remote: bool = False,
) -> Path:
    """Create (or cleanly reset) the persistent Ceph git worktree for a PR run."""
    repo = cfg.ceph_repo.resolve()
    if not (repo / ".git").exists():
        raise FileNotFoundError(f"Not a git repository: {repo}")

    if fetch_remote:
        _run(["git", "fetch", "origin", "main"], cwd=repo, timeout=120)

    ref = resolve_base_ref(repo, base_ref or cfg.base_ref)
    wt = cfg.resolved_worktree()
    bdir = cfg.resolved_build_dir()

    if not wt.exists():
        wt.parent.mkdir(parents=True, exist_ok=True)
        proc = _run(
            ["git", "worktree", "add", "-B", branch_name, str(wt), ref],
            cwd=repo,
            timeout=300,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"git worktree add failed:\n{proc.stdout}\n{proc.stderr}")
    else:
        # Ensure clean working tree without touching build/out/dev directories
        _run(["git", "am", "--abort"], cwd=wt)
        _run(["git", "merge", "--abort"], cwd=wt)
        _run(["git", "cherry-pick", "--abort"], cwd=wt)
        reset = _run(["git", "reset", "--hard"], cwd=wt)
        if reset.returncode != 0:
            raise RuntimeError(f"git reset --hard failed in {wt}: {reset.stderr}")
        _run(["git", "clean", "-fd", "-e", "build", "-e", "out", "-e", "dev"], cwd=wt)
        co = _run(["git", "checkout", "-B", branch_name, ref], cwd=wt)
        if co.returncode != 0:
            raise RuntimeError(f"git checkout -B {branch_name} {ref} failed: {co.stderr}")

    # If --build-dir lives outside worktree (e.g. tmpfs /tmp/ceph-octostrange-build),
    # symlink `<worktree>/build -> <build_dir>` so `../src/vstart.sh` and Ceph helpers work.
    wt_build = wt / "build"
    if bdir != wt_build.resolve(strict=False):
        bdir.mkdir(parents=True, exist_ok=True)
        if wt_build.is_symlink():
            if wt_build.resolve(strict=False) != bdir:
                wt_build.unlink()
                wt_build.symlink_to(bdir)
        elif not wt_build.exists():
            wt_build.symlink_to(bdir)

    # Install OctoStrange deterministic SyncPoint latch header into src/rgw/ if present
    install_sync_header(wt)

    return wt


def apply_pr_patches(
    worktree_dir: Path,
    pr_numbers: list[int],
    *,
    repo: str = "ceph/ceph",
    extra_patches: list[Path] | None = None,
) -> PatchApplyResult:
    """Apply GitHub PR diffs and optional local patches cleanly as commits in the worktree."""
    res = PatchApplyResult(ok=True)
    for pr_num in pr_numbers:
        try:
            diff_text = fetch_pr_diff(pr_num, repo=repo)
        except Exception as exc:
            res.ok = False
            res.failed_item = f"PR #{pr_num}"
            res.error = f"Failed to fetch diff for PR #{pr_num}: {exc}"
            return res

        proc = _run(["git", "apply", "--3way", "--index"], cwd=worktree_dir, input_text=diff_text)
        if proc.returncode != 0:
            res.ok = False
            res.failed_item = f"PR #{pr_num}"
            res.error = (proc.stdout + "\n" + proc.stderr).strip()[-1200:]
            return res

        commit = _run(
            ["git", "commit", "--no-verify", "-m", f"octostrange: apply {repo}#{pr_num}"],
            cwd=worktree_dir,
        )
        if commit.returncode != 0 and "nothing to commit" not in (commit.stdout + commit.stderr):
            res.ok = False
            res.failed_item = f"PR #{pr_num}"
            res.error = (commit.stdout + "\n" + commit.stderr).strip()[-800:]
            return res
        res.applied_prs.append(pr_num)

    for patch_path in extra_patches or []:
        diff_text = patch_path.read_text(encoding="utf-8", errors="replace")
        proc = _run(["git", "apply", "--3way", "--index"], cwd=worktree_dir, input_text=diff_text)
        if proc.returncode != 0:
            res.ok = False
            res.failed_item = str(patch_path)
            res.error = (proc.stdout + "\n" + proc.stderr).strip()[-1200:]
            return res
        _run(
            ["git", "commit", "--no-verify", "-m", f"octostrange: apply {patch_path.name}"],
            cwd=worktree_dir,
        )
        res.applied_patches.append(str(patch_path))

    return res


def infer_incremental_targets(
    worktree_dir: Path,
    build_dir: Path,
    base_ref: str,
    default_targets: tuple[str, ...] = ("radosgw", "radosgw-admin"),
    *,
    crimson: bool = False,
    num_rgws: int = 1,
) -> list[str]:
    """Select minimal ninja targets covering both missing vstart bins and modified components."""
    targets: list[str] = list(default_targets)

    # Check if core vstart daemons already exist in build_dir/bin
    bin_dir = build_dir / "bin"
    if crimson:
        req_bins = list(CRIMSON_REQUIRED_BINS)
        base_targets = list(CRIMSON_BASE_TARGETS)
        if num_rgws > 0:
            req_bins += ["radosgw", "radosgw-admin"]
            base_targets += ["radosgw", "radosgw-admin"]
    else:
        req_bins = list(VSTART_REQUIRED_BINS)
        base_targets = list(VSTART_BASE_TARGETS)

    missing_core = [b for b in req_bins if not (bin_dir / b).is_file()]
    if missing_core:
        for t in base_targets:
            if t not in targets:
                targets.insert(0, t)

    # Inspect files changed relative to base_ref so OSD class libs / daemons get rebuilt too
    diff = _run(["git", "diff", "--name-only", base_ref], cwd=worktree_dir)
    if diff.returncode == 0:
        changed = [ln.strip() for ln in diff.stdout.splitlines() if ln.strip()]
        if any(f.startswith("src/cls/rgw/") for f in changed) and "cls_rgw" not in targets:
            targets.append("cls_rgw")
        if any(f.startswith("src/cls/refcount/") for f in changed) and "cls_refcount" not in targets:
            targets.append("cls_refcount")
        if any(f.startswith("src/cls/version/") for f in changed) and "cls_version" not in targets:
            targets.append("cls_version")
        if crimson:
            if any(f.startswith(("src/crimson/", "src/osd/")) for f in changed) and "crimson-osd" not in targets:
                targets.append("crimson-osd")
        else:
            if any(f.startswith("src/osd/") for f in changed) and "ceph-osd" not in targets:
                targets.append("ceph-osd")

    return targets


def configure_build(cfg: VstartConfig, *, log_path: Path | None = None) -> BuildResult:
    """Run Ceph's `./do_cmake.sh` for a fresh worktree build dir (enabling ccache if installed)."""
    wt = cfg.resolved_worktree()
    bdir = cfg.resolved_build_dir()
    bdir.mkdir(parents=True, exist_ok=True)
    do_cmake = wt / "do_cmake.sh"
    if not do_cmake.is_file():
        return BuildResult(ok=False, error_tail=f"do_cmake.sh not found in {wt}")

    args = [
        str(do_cmake),
        "-DCMAKE_BUILD_TYPE=RelWithDebInfo",
        "-DWITH_TESTS=OFF",
        "-DWITH_MGR_DASHBOARD_FRONTEND=OFF",
        "-DWITH_CEPHFS=OFF",
        "-DWITH_RBD=OFF",
        "-DWITH_KRBD=OFF",
        "-DWITH_MANPAGE=OFF",
    ]
    if cfg.crimson and not any("WITH_SEASTAR" in a for a in cfg.cmake_extra_args):
        args.append("-DWITH_SEASTAR=ON")
    if shutil.which("ccache"):
        args.append("-DWITH_CCACHE=ON")
    args.extend(cfg.cmake_extra_args)

    env = os.environ.copy()
    env["BUILD_DIR"] = str(bdir)
    t0 = time.monotonic()
    proc = _run(args, cwd=wt, env=env, timeout=1800)
    elapsed = time.monotonic() - t0
    combined = proc.stdout + "\n" + proc.stderr
    if log_path:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(combined, encoding="utf-8")

    return BuildResult(
        ok=proc.returncode == 0,
        targets=["cmake"],
        elapsed_sec=round(elapsed, 2),
        log_path=str(log_path) if log_path else "",
        error_tail="\n".join(combined.splitlines()[-40:]) if proc.returncode != 0 else "",
    )


def build_targets(
    cfg: VstartConfig,
    *,
    targets: list[str] | None = None,
    configure_if_missing: bool = False,
    log_path: Path | None = None,
) -> BuildResult:
    """Incrementally build Ceph targets in `cfg.resolved_build_dir()`."""
    compat = check_build_dir_compat(cfg)
    if compat.status == "home_mismatch":
        return BuildResult(ok=False, error_tail=compat.message)
    if compat.status == "needs_cmake":
        if not configure_if_missing:
            return BuildResult(ok=False, error_tail=compat.message)
        cfg_res = configure_build(
            cfg,
            log_path=(log_path.with_suffix(".cmake.log") if log_path else None),
        )
        if not cfg_res.ok:
            return cfg_res

    wt = cfg.resolved_worktree()
    bdir = cfg.resolved_build_dir()
    base = resolve_base_ref(cfg.ceph_repo.resolve(), cfg.base_ref)
    build_list = targets or infer_incremental_targets(
        wt,
        bdir,
        base,
        cfg.resolved_build_targets(),
        crimson=cfg.crimson,
        num_rgws=cfg.resolved_num_rgws(),
    )

    if (bdir / "build.ninja").is_file() and shutil.which("ninja"):
        cmd = ["ninja", "-C", str(bdir), "-j", str(cfg.jobs), *build_list]
    else:
        cmd = ["cmake", "--build", str(bdir), "-j", str(cfg.jobs), "--target", *build_list]

    t0 = time.monotonic()
    proc = _run(cmd, cwd=bdir, timeout=3600)
    elapsed = time.monotonic() - t0
    combined = proc.stdout + "\n" + proc.stderr
    if log_path:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(combined, encoding="utf-8")

    return BuildResult(
        ok=proc.returncode == 0,
        targets=build_list,
        elapsed_sec=round(elapsed, 2),
        log_path=str(log_path) if log_path else "",
        error_tail="\n".join(combined.splitlines()[-50:]) if proc.returncode != 0 else "",
    )


def stop_vstart(cfg: VstartConfig) -> None:
    """Cleanly stop any running vstart daemons in `build_dir`."""
    wt = cfg.resolved_worktree()
    bdir = cfg.resolved_build_dir()
    stop_sh = wt / "src" / "stop.sh"
    if bdir.is_dir() and stop_sh.is_file():
        cmd = [str(stop_sh), "--crimson"] if cfg.crimson else [str(stop_sh)]
        _run(cmd, cwd=bdir, timeout=120)


def _wait_for_osds_up(build_dir: Path, want_osds: int, timeout_sec: int = 120) -> bool:
    """Wait until at least `want_osds` OSDs are reported up & in by `ceph osd stat`."""
    if want_osds <= 0:
        return True
    ceph_bin = build_dir / "bin" / "ceph"
    conf = build_dir / "ceph.conf"
    if not ceph_bin.is_file():
        return False
    env = os.environ.copy()
    env["CEPH_CONF"] = str(conf)
    lib_dir = str(build_dir / "lib")
    env["LD_LIBRARY_PATH"] = f"{lib_dir}:{env['LD_LIBRARY_PATH']}" if env.get("LD_LIBRARY_PATH") else lib_dir
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        proc = _run(
            [str(ceph_bin), "-c", str(conf), "osd", "stat", "-f", "json"],
            cwd=build_dir,
            env=env,
            timeout=15,
        )
        if proc.returncode == 0:
            try:
                doc = json.loads(proc.stdout)
                if int(doc.get("num_up_osds", 0)) >= want_osds and int(doc.get("num_in_osds", 0)) >= want_osds:
                    return True
            except Exception:
                pass
        time.sleep(0.5)
    return False


def _wait_for_rgw(port: int, timeout_sec: int = 90) -> bool:
    deadline = time.monotonic() + timeout_sec
    url = f"http://127.0.0.1:{port}/"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as resp:
                if resp.status < 500:
                    return True
        except urllib.error.HTTPError as err:
            # 403/404/405 still proves RGW beast frontend is alive and serving
            if err.code < 500:
                return True
        except Exception:
            pass
        time.sleep(1.0)
    return False


def ensure_s3_user(
    cfg: VstartConfig,
    *,
    uid: str = "octostrange",
    access_key: str = "octostrangeaccess",
    secret_key: str = "octostrangesecret",
) -> tuple[str, str]:
    """Create or fetch an S3 test user in the running vstart cluster."""
    bdir = cfg.resolved_build_dir()
    admin = bdir / "bin" / "radosgw-admin"
    conf = bdir / "ceph.conf"
    env = os.environ.copy()
    env["CEPH_CONF"] = str(conf)

    info = _run(
        [str(admin), "-c", str(conf), "user", "info", f"--uid={uid}"],
        cwd=bdir,
        env=env,
        timeout=30,
    )
    if info.returncode != 0:
        create = _run(
            [
                str(admin),
                "-c",
                str(conf),
                "user",
                "create",
                f"--uid={uid}",
                "--display-name=OctoStrange",
                f"--access-key={access_key}",
                f"--secret={secret_key}",
            ],
            cwd=bdir,
            env=env,
            timeout=30,
        )
        if create.returncode != 0:
            raise RuntimeError(f"radosgw-admin user create failed: {create.stderr}")
        info = create

    try:
        doc = json.loads(info.stdout)
        keys = doc.get("keys") or []
        if keys:
            return keys[0]["access_key"], keys[0]["secret_key"]
    except Exception:
        pass
    return access_key, secret_key


def start_vstart(
    cfg: VstartConfig,
    *,
    rgw_conf_extra: list[str] | None = None,
    fresh: bool = True,
    log_path: Path | None = None,
    sync_plan: Path | None = None,
    sync_trace: Path | None = None,
    sync_dir: Path | None = None,
) -> tuple[str, str, str]:
    """Boot a classic RGW or Crimson/SeaStore vstart cluster.

    Returns `(endpoint, access_key, secret_key)` when RGW is enabled, or
    `("", "", "")` for OSD-only Crimson/SeaStore runs (`num_rgws == 0`).
    """
    wt = cfg.resolved_worktree()
    bdir = cfg.resolved_build_dir()
    vstart_sh = wt / "src" / "vstart.sh"
    if not vstart_sh.is_file():
        raise FileNotFoundError(f"vstart.sh not found at {vstart_sh}")

    stop_vstart(cfg)

    store = cfg.resolved_objectstore()
    n_osds = cfg.resolved_num_osds()
    n_rgws = cfg.resolved_num_rgws()

    cmd = [
        str(vstart_sh),
        "-d",
        "--localhost",
        "--nolockdep",
        "--without-dashboard",
    ]
    if cfg.crimson:
        cmd += ["--crimson", f"--{store}", "--crimson-smp", str(cfg.crimson_smp)]
        if cfg.reactor_backend:
            cmd += ["--reactor-backend", cfg.reactor_backend]
        if store == "seastore" and cfg.seastore_device_size > 0:
            cmd += ["--seastore-device-size", str(cfg.seastore_device_size)]
        cmd += [
            "-o",
            "osd_pool_default_crimson = true",
            "-o",
            "debug osd = 20",
            "-o",
            "debug crimson = 20",
        ]
    elif store != "bluestore":
        cmd.append(f"--{store}")

    if n_rgws > 0:
        cmd += [
            "-o",
            f"rgw_frontends = beast port={cfg.rgw_port}",
            "-o",
            "rgw_gc_processor_period = 2",
            "-o",
            "rgw_gc_obj_min_wait = 2",
            "-o",
            "rgw_gc_max_objs = 2",
        ]
    if fresh:
        cmd.insert(1, "-n")
    for opt in rgw_conf_extra or []:
        cmd += ["-o", opt]

    env = os.environ.copy()
    env["RGW"] = str(n_rgws)
    env["MON"] = "1"
    env["OSD"] = str(n_osds)
    env["MDS"] = "0"
    env["MGR"] = "1"
    if sync_plan is not None:
        env["OCTOSTRANGE_SYNC_CONFIG"] = str(sync_plan.resolve())
    if sync_trace is not None:
        sync_trace.parent.mkdir(parents=True, exist_ok=True)
        if sync_trace.exists():
            sync_trace.unlink()
        env["OCTOSTRANGE_SYNC_TRACE"] = str(sync_trace.resolve())
    if sync_dir is not None:
        sync_dir.mkdir(parents=True, exist_ok=True)
        for old in sync_dir.glob("sig_*"):
            old.unlink()
        env["OCTOSTRANGE_SYNC_DIR"] = str(sync_dir.resolve())

    proc = _run(cmd, cwd=bdir, env=env, timeout=300)
    combined = proc.stdout + "\n" + proc.stderr
    if log_path:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(combined, encoding="utf-8")
    if proc.returncode != 0:
        tail = "\n".join(combined.splitlines()[-40:])
        raise RuntimeError(f"vstart.sh failed (rc={proc.returncode}):\n{tail}")

    if cfg.crimson and not _wait_for_osds_up(bdir, n_osds, timeout_sec=120):
        raise RuntimeError(f"Crimson ({store}) OSDs did not reach {n_osds}/{n_osds} up+in within 120s")

    if n_rgws > 0:
        if not _wait_for_rgw(cfg.rgw_port, timeout_sec=90):
            raise RuntimeError(f"RGW did not become ready on http://127.0.0.1:{cfg.rgw_port}/ within 90s")
        access_key, secret_key = ensure_s3_user(cfg)
        return f"http://127.0.0.1:{cfg.rgw_port}", access_key, secret_key

    return "", "", ""


def _tail_rgw_log(build_dir: Path, lines: int = 80) -> str:
    out_dir = build_dir / "out"
    if not out_dir.is_dir():
        return ""
    logs = sorted(out_dir.glob("client.rgw*.log")) or sorted(out_dir.glob("osd.*.log"))
    if not logs:
        return ""
    content = logs[0].read_text(encoding="utf-8", errors="replace").splitlines()
    return "\n".join(content[-lines:])


def parse_repro_verdict(
    exit_code: int,
    stdout: str,
    verdict_file: Path | None = None,
) -> tuple[str, str, dict]:
    """Decode structured reproducer verdict from file, stdout marker, or exit code."""
    payload: dict | None = None
    if verdict_file and verdict_file.is_file():
        try:
            payload = json.loads(verdict_file.read_text(encoding="utf-8"))
        except Exception:
            payload = None

    if payload is None:
        for line in reversed(stdout.splitlines()):
            m = re.match(r"^\s*OCTOSTRANGE_VERDICT\s*:\s*(\{.*\})\s*$", line)
            if m:
                try:
                    payload = json.loads(m.group(1))
                    break
                except Exception:
                    pass

    if isinstance(payload, dict) and payload.get("verdict"):
        return str(payload["verdict"]), str(payload.get("summary", "")), payload

    if exit_code == EXIT_REPRODUCED:
        return "REPRODUCED", "Reproducer exited 0 (bug reproduced).", {}
    if exit_code == EXIT_HELD_SPURIOUS:
        return "HELD_MODEL_SPURIOUS", "Reproducer exited 10 (invariant held on live cluster).", {}
    if exit_code == EXIT_INJECTOR_GAP:
        return "INJECTOR_GAP", "Reproducer exited 11 (could not reach required interleaving).", {}
    return "INFRA_ERROR", f"Reproducer exited {exit_code}.", {}


def run_repro_script(
    cfg: VstartConfig,
    script_path: Path,
    *,
    rgw_conf_extra: list[str] | None = None,
    env_extra: dict[str, str] | None = None,
    timeout_sec: int = 300,
    keep_running: bool = False,
    log_dir: Path | None = None,
    sync_plan: Path | None = None,
    sync_dir: Path | None = None,
) -> ReproResult:
    """Boot vstart, run a reproducer script with standardized env, collect verdict, and tear down."""
    bdir = cfg.resolved_build_dir()
    wt = cfg.resolved_worktree()
    vstart_log = (log_dir / "vstart.log") if log_dir else None
    repro_log = (log_dir / "repro.log") if log_dir else None
    verdict_file = (log_dir / "repro_verdict.json") if log_dir else None
    sync_trace: Path | None = None
    eff_sync_dir: Path | None = sync_dir
    if sync_plan is not None:
        sync_trace = (log_dir / "witness.jsonl") if log_dir else (sync_plan.parent / f"{sync_plan.stem}.witness.jsonl")
        if eff_sync_dir is None:
            eff_sync_dir = (log_dir / "sync_dir") if log_dir else (sync_plan.parent / f"{sync_plan.stem}.sync_dir")
    if verdict_file and verdict_file.exists():
        verdict_file.unlink()

    t0 = time.monotonic()
    try:
        endpoint, ak, sk = start_vstart(
            cfg,
            rgw_conf_extra=rgw_conf_extra,
            fresh=True,
            log_path=vstart_log,
            sync_plan=sync_plan,
            sync_trace=sync_trace,
            sync_dir=eff_sync_dir,
        )
    except Exception as exc:
        return ReproResult(
            verdict="INFRA_ERROR",
            exit_code=-1,
            elapsed_sec=round(time.monotonic() - t0, 2),
            summary=f"vstart startup failed: {exc}",
            log_path=str(vstart_log) if vstart_log else "",
            rgw_log_tail=_tail_rgw_log(bdir),
        )

    try:
        env = os.environ.copy()
        lib_dir = str(bdir / "lib")
        env["LD_LIBRARY_PATH"] = f"{lib_dir}:{env['LD_LIBRARY_PATH']}" if env.get("LD_LIBRARY_PATH") else lib_dir
        env.update(
            {
                "RGW_ENDPOINT": endpoint,
                "S3_ACCESS_KEY": ak,
                "S3_SECRET_KEY": sk,
                "CEPH_CONF": str(bdir / "ceph.conf"),
                "CEPH_WORKTREE": str(wt),
                "CEPH_BUILD_DIR": str(bdir),
                "CEPH_BIN": str(bdir / "bin" / "ceph"),
                "RADOSGW_ADMIN": str(bdir / "bin" / "radosgw-admin"),
                "RADOS_BIN": str(bdir / "bin" / "rados"),
                "CRIMSON_OSD_BIN": str(bdir / "bin" / "crimson-osd"),
                "OCTOSTRANGE_CRIMSON": "1" if cfg.crimson else "0",
                "OCTOSTRANGE_OBJECTSTORE": cfg.resolved_objectstore(),
            }
        )
        if verdict_file:
            env["OCTOSTRANGE_VERDICT_FILE"] = str(verdict_file)
        if sync_plan is not None:
            env["OCTOSTRANGE_SYNC_CONFIG"] = str(sync_plan.resolve())
        if sync_trace is not None:
            env["OCTOSTRANGE_SYNC_TRACE"] = str(sync_trace.resolve())
        if eff_sync_dir is not None:
            env["OCTOSTRANGE_SYNC_DIR"] = str(eff_sync_dir.resolve())
        if env_extra:
            env.update(env_extra)

        cmd = ["python3", str(script_path)] if script_path.suffix == ".py" else [str(script_path)]
        proc = _run(cmd, cwd=bdir, env=env, timeout=timeout_sec)
        combined = proc.stdout + "\n" + proc.stderr
        if repro_log:
            repro_log.parent.mkdir(parents=True, exist_ok=True)
            repro_log.write_text(combined, encoding="utf-8")

        verdict, summary, details = parse_repro_verdict(proc.returncode, proc.stdout, verdict_file)
        witness_dict: dict | None = None
        soundness_note = ""
        if sync_plan is not None and sync_trace is not None:
            wrep = verify_witness(sync_plan, sync_trace)
            witness_dict = wrep.to_dict()
            verdict, soundness_note = check_cegar_soundness(verdict, wrep)
            if soundness_note and soundness_note not in summary:
                summary = f"{summary} | {soundness_note}".strip(" |")

        return ReproResult(
            verdict=verdict,
            exit_code=proc.returncode,
            elapsed_sec=round(time.monotonic() - t0, 2),
            summary=summary,
            details=details,
            log_path=str(repro_log) if repro_log else "",
            rgw_log_tail=_tail_rgw_log(bdir),
            witness=witness_dict,
            soundness_note=soundness_note,
        )
    except subprocess.TimeoutExpired:
        return ReproResult(
            verdict="INFRA_ERROR",
            exit_code=-1,
            elapsed_sec=round(time.monotonic() - t0, 2),
            summary=f"Reproducer timed out after {timeout_sec}s",
            log_path=str(repro_log) if repro_log else "",
            rgw_log_tail=_tail_rgw_log(bdir),
        )
    finally:
        if not keep_running:
            stop_vstart(cfg)
