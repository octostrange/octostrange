"""Unit and integration tests for OctoStrange trace, runner, vstart, backends, and CEGAR agent."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from strange import agent as agent_mod
from strange.backends import BackendConfig, build_backend_command, extract_verdict
from strange.classifier import ClassificationResult, DomainMatch
from strange.github import PRInfo
from strange.runner import (
    TestOutcome,
    find_expect_coverage_gaps,
    find_prefix_collisions,
)
from strange.syncpoint import (
    SEASTAR_SYNC_HEADER_SRC,
    SYNC_HEADER_SRC,
    SyncPlan,
    check_cegar_soundness,
    install_sync_header,
    render_witness_markdown,
    verify_witness,
)
from strange.trace import parse_trace_file, render_trace_markdown
from strange.vstart import (
    VstartConfig,
    check_build_dir_compat,
    configure_build,
    ensure_worktree,
    infer_incremental_targets,
    parse_repro_verdict,
    start_vstart,
    stop_vstart,
)


SAMPLE_TRACE = """\
<TestLog> Running test 'tcSampleRace'.
<CreateLog> Driver(2) was created by TestSample(1).
<CreateLog> Store(3) was created by Driver(2).
<AnnounceLog> 'Driver(2)' announced event 'eLaunch' with payload <rid:10, req:<op:4, >, >.
<CreateLog> Rgw(4) was created by Driver(2).
<AnnounceLog> 'Driver(2)' announced event 'eLaunch' with payload <rid:11, req:<op:0, >, >.
<CreateLog> Rgw(5) was created by Driver(2).
<SendLog> 'Rgw(4)' in state 'Work' sent event 'eReadOlh with payload (Rgw(4))' to 'Store(3)'.
<SendLog> 'Store(3)' in state 'Serve' sent event 'eOlhState with payload (<ver:1, >)' to 'Rgw(4)'.
<SendLog> 'Rgw(5)' in state 'Work' sent event 'eSetOlh with payload (<reply:Rgw(5), rid:11, targetInst:11, >)' to 'Store(3)'.
<RandomLog> Store(3) nondeterministically chose 'True'.
<AnnounceLog> 'Store(3)' announced event 'eSpecOlhClobbered' with payload <rid:10, oldTarget:11, newTarget:0, >.
<ErrorLog> Assertion Failed: PSpec/Specs.p:123:7 stale OLH xattrs written back
<StrategyLog> Found bug using 'pct' strategy.
<StrategyLog> Explored 3 schedules
<StrategyLog> Explored 2 timelines
<StrategyLog> Found 33.33% buggy schedules.
"""


class TraceTests(unittest.TestCase):
    def test_parse_and_render_trace(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "RgwOlh_0_0.txt"
            p.write_text(SAMPLE_TRACE, encoding="utf-8")
            summary = parse_trace_file(p)

            self.assertEqual(summary.test_case, "tcSampleRace")
            self.assertEqual(summary.strategy, "pct")
            self.assertEqual(summary.schedules_explored, 3)
            self.assertEqual(summary.timelines_explored, 2)
            self.assertEqual(summary.buggy_pct, "33.33%")
            self.assertEqual(summary.spec_location, "PSpec/Specs.p:123:7")
            self.assertEqual(summary.actor_rids, {"Rgw(4)": 10, "Rgw(5)": 11})
            self.assertEqual(len(summary.launches), 2)

            md_full = render_trace_markdown(summary, include_replies=True)
            md_short = render_trace_markdown(summary, include_replies=False)
            self.assertIn("Rgw(4)[rid=10] -> Store(3): eReadOlh", md_full)
            self.assertIn("Store(3) => Rgw(4)[rid=10]: eOlhState", md_full)
            self.assertNotIn("eOlhState", md_short)
            self.assertIn("[FAIL] Assertion Failed: PSpec/Specs.p:123:7", md_short)


class RunnerNameCheckTests(unittest.TestCase):
    def test_real_models_have_zero_collisions_and_gaps(self) -> None:
        for model in (
            "rgw_overwrite",
            "rgw_olh",
            "rgw_iam_sts",
            "rgw_multisite_sync",
            "cephfs_rados_fsync",
            "pg_peering",
            "pg_statechart",
            "rados_percolator",
        ):
            mdir = REPO_ROOT / model
            self.assertEqual(find_prefix_collisions(mdir), [], f"prefix collision in {model}")
            m1, m2 = find_expect_coverage_gaps(mdir)
            self.assertEqual((m1, m2), ([], []), f"expect.txt mismatch in {model}")

    def test_synthetic_prefix_collision_detected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mdir = Path(td)
            (mdir / "PTst").mkdir()
            (mdir / "PTst" / "Test.p").write_text(
                "test tcFoo [main=A]: union { A };\ntest tcFooBar [main=B]: union { B };\n",
                encoding="utf-8",
            )
            (mdir / "expect.txt").write_text("tcFoo holds\ntcFooBar violated err\n", encoding="utf-8")
            self.assertEqual(find_prefix_collisions(mdir), [("tcFoo", "tcFooBar")])


class BackendTests(unittest.TestCase):
    def test_build_commands_for_all_backends(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pf = root / "prompt.md"
            vf = root / "verdict.json"
            extra = root / "ceph"
            extra.mkdir()

            cmd_agy = build_backend_command(
                BackendConfig(backend="agy", model="gemini-4-neon", effort="high", auto_approve=False),
                phase="iter1_model_extend",
                prompt_file=pf,
                verdict_file=vf,
                cwd=root,
                add_dirs=[extra],
            )
            self.assertIn("-p", cmd_agy)
            self.assertIn("--mode", cmd_agy)
            self.assertIn("accept-edits", cmd_agy)
            self.assertIn("--add-dir", cmd_agy)
            self.assertIn("--effort", cmd_agy)

            cmd_claude = build_backend_command(
                BackendConfig(backend="claude", auto_approve=True),
                phase="iter1_repro",
                prompt_file=pf,
                verdict_file=vf,
                cwd=root,
                add_dirs=[extra],
            )
            self.assertIn("-p", cmd_claude)
            self.assertIn("--dangerously-skip-permissions", cmd_claude)
            self.assertIn("--add-dir", cmd_claude)

            cmd_codex = build_backend_command(
                BackendConfig(backend="codex", auto_approve=False),
                phase="iter1_repro",
                prompt_file=pf,
                verdict_file=vf,
                cwd=root,
                add_dirs=[extra],
            )
            self.assertEqual(cmd_codex[1:4], ["exec", "--sandbox", "workspace-write"])
            self.assertIn("--add-dir", cmd_codex)

            cmd_bob = build_backend_command(
                BackendConfig(backend="bobshell", max_turns=15, max_cost=1.5),
                phase="iter1_repro",
                prompt_file=pf,
                verdict_file=vf,
                cwd=root,
            )
            self.assertEqual(cmd_bob[1], "run")
            self.assertIn("--max-turns", cmd_bob)
            self.assertIn("15", cmd_bob)
            self.assertIn("--max-cost", cmd_bob)

            cmd_custom = build_backend_command(
                BackendConfig(backend="cmd", cmd_template="python3 runner.py {prompt_file} {verdict_file}"),
                phase="iter1",
                prompt_file=pf,
                verdict_file=vf,
                cwd=root,
            )
            self.assertEqual(cmd_custom, ["python3", "runner.py", str(pf), str(vf)])
            self.assertEqual(
                build_backend_command(
                    BackendConfig(backend="manual"),
                    phase="iter1",
                    prompt_file=pf,
                    verdict_file=vf,
                    cwd=root,
                ),
                [],
            )

    def test_extract_verdict_fallbacks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            vf = Path(td) / "v.json"
            out = 'Done.\n```json\n{"verdict": "REPRODUCED", "summary": "hit UAF"}\n```\n'
            self.assertEqual(extract_verdict(vf, out)["verdict"], "REPRODUCED")

            vf.write_text(json.dumps({"verdict": "HELD_MODEL_SPURIOUS"}), encoding="utf-8")
            self.assertEqual(extract_verdict(vf, out)["verdict"], "HELD_MODEL_SPURIOUS")


class VstartTests(unittest.TestCase):
    def test_cmake_compat_and_worktree(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            repo = base / "ceph"
            repo.mkdir()
            subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
            subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo, check=True)
            subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
            (repo / "src" / "cls" / "rgw").mkdir(parents=True)
            (repo / "src" / "cls" / "rgw" / "cls_rgw.cc").write_text("// initial\n", encoding="utf-8")
            subprocess.run(["git", "add", "."], cwd=repo, check=True)
            subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)

            ext_build = base / "tmp-build"
            cfg = VstartConfig(ceph_repo=repo, build_dir=ext_build)

            wt = ensure_worktree(cfg, "octostrange/pr-999")
            self.assertTrue(wt.is_dir())
            self.assertTrue((wt / "build").is_symlink())
            self.assertEqual((wt / "build").resolve(), ext_build.resolve())

            # needs_cmake before cache exists
            self.assertEqual(check_build_dir_compat(cfg).status, "needs_cmake")

            # home_mismatch when cache points elsewhere
            (ext_build / "CMakeCache.txt").write_text(
                f"CMAKE_HOME_DIRECTORY:INTERNAL={repo}\nCMAKE_GENERATOR:INTERNAL=Ninja\n",
                encoding="utf-8",
            )
            self.assertEqual(check_build_dir_compat(cfg).status, "home_mismatch")

            # ready when cache matches worktree
            (ext_build / "CMakeCache.txt").write_text(
                f"CMAKE_HOME_DIRECTORY:INTERNAL={wt}\nCMAKE_GENERATOR:INTERNAL=Ninja\n",
                encoding="utf-8",
            )
            self.assertEqual(check_build_dir_compat(cfg).status, "ready")

            # infer_incremental_targets adds cls_rgw when src/cls/rgw changed
            (ext_build / "bin").mkdir(exist_ok=True)
            for b in ("ceph-mon", "ceph-osd", "ceph-mgr", "rados", "radosgw", "radosgw-admin"):
                (ext_build / "bin" / b).write_text("", encoding="utf-8")
            (wt / "src" / "cls" / "rgw" / "cls_rgw.cc").write_text("// edited\n", encoding="utf-8")
            targets = infer_incremental_targets(wt, ext_build, "main")
            self.assertIn("cls_rgw", targets)
            self.assertNotIn("vstart-base", targets)

            # Re-running ensure_worktree cleans edits while preserving build symlink
            ensure_worktree(cfg, "octostrange/pr-1000")
            self.assertTrue((wt / "build").is_symlink())
            self.assertEqual(
                (wt / "src" / "cls" / "rgw" / "cls_rgw.cc").read_text(encoding="utf-8"),
                "// initial\n",
            )

    def test_parse_repro_verdict(self) -> None:
        self.assertEqual(parse_repro_verdict(0, "")[0], "REPRODUCED")
        self.assertEqual(parse_repro_verdict(10, "")[0], "HELD_MODEL_SPURIOUS")
        self.assertEqual(parse_repro_verdict(11, "")[0], "INJECTOR_GAP")
        self.assertEqual(parse_repro_verdict(2, "")[0], "INFRA_ERROR")
        v, msg, _ = parse_repro_verdict(
            1,
            'OCTOSTRANGE_VERDICT: {"verdict": "REPRODUCED", "summary": "orphaned tail"}',
        )
        self.assertEqual((v, msg), ("REPRODUCED", "orphaned tail"))

    def test_crimson_vstart_config_targets_start_and_stop(self) -> None:
        from strange import cli as cli_mod
        from strange import vstart as vstart_mod

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            repo = base / "ceph"
            repo.mkdir()
            subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
            subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo, check=True)
            subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
            (repo / "src" / "rgw").mkdir(parents=True)
            (repo / "src" / "rgw" / "rgw_op.cc").write_text("// rgw\n", encoding="utf-8")
            (repo / "src" / "crimson" / "osd").mkdir(parents=True)
            (repo / "src" / "crimson" / "osd" / "pg.cc").write_text("// pg\n", encoding="utf-8")
            (repo / "do_cmake.sh").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            (repo / "src" / "vstart.sh").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            (repo / "src" / "stop.sh").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            subprocess.run(["git", "add", "."], cwd=repo, check=True)
            subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)

            ext_build = base / "crimson-build"
            cfg = VstartConfig(ceph_repo=repo, build_dir=ext_build, crimson=True)
            self.assertEqual(cfg.resolved_objectstore(), "seastore")
            self.assertEqual(cfg.resolved_num_osds(), 3)
            self.assertEqual(cfg.resolved_num_rgws(), 0)
            self.assertEqual(cfg.resolved_build_targets(), ("crimson-osd",))

            wt = ensure_worktree(cfg, "octostrange/crimson-test")
            self.assertTrue((wt / "src" / "rgw" / "octostrange_sync_point.h").is_file())
            self.assertTrue((wt / "src" / "crimson" / "osd" / "octostrange_seastar_sync_point.h").is_file())
            self.assertTrue(SEASTAR_SYNC_HEADER_SRC.is_file())

            # Missing core bins -> includes Crimson base targets, not classic ceph-osd/vstart-base
            t_missing = infer_incremental_targets(
                wt, ext_build, "main", cfg.resolved_build_targets(), crimson=True, num_rgws=0
            )
            self.assertIn("crimson-osd", t_missing)
            self.assertIn("ceph-mon", t_missing)
            self.assertNotIn("vstart-base", t_missing)
            self.assertNotIn("radosgw", t_missing)

            # Once core bins exist, editing src/crimson/osd/pg.cc targets crimson-osd only
            (ext_build / "bin").mkdir(parents=True, exist_ok=True)
            for b in ("ceph-mon", "crimson-osd", "ceph-mgr", "rados"):
                (ext_build / "bin" / b).write_text("", encoding="utf-8")
            (wt / "src" / "crimson" / "osd" / "pg.cc").write_text("// edited\n", encoding="utf-8")
            t_inc = infer_incremental_targets(
                wt, ext_build, "main", cfg.resolved_build_targets(), crimson=True, num_rgws=0
            )
            self.assertEqual(t_inc, ["crimson-osd"])

            # configure_build passes -DWITH_SEASTAR=ON for Crimson
            seen_cmds: list[tuple[list[str], dict | None]] = []

            def fake_run(cmd, *, cwd=None, env=None, timeout=None, input_text=None):
                seen_cmds.append((list(cmd), dict(env) if env else None))
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with mock.patch.object(vstart_mod, "_run", side_effect=fake_run):
                bres = configure_build(cfg)
                self.assertTrue(bres.ok)
                self.assertIn("-DWITH_SEASTAR=ON", seen_cmds[-1][0])

                # start_vstart boots --crimson --seastore with OSD=3, RGW=0 and waits for OSDs (not RGW)
                seen_cmds.clear()
                plan = base / "crimson.plan"
                plan.write_text("timeout_ms 8000\ndelay repop_in_do_txn@obj 5000\n", encoding="utf-8")
                sdir = base / "sync_dir"
                with (
                    mock.patch.object(vstart_mod, "_wait_for_osds_up", return_value=True) as wait_osds,
                    mock.patch.object(vstart_mod, "_wait_for_rgw") as wait_rgw,
                ):
                    ep, ak, sk = start_vstart(cfg, sync_plan=plan, sync_dir=sdir)
                self.assertEqual((ep, ak, sk), ("", "", ""))
                wait_osds.assert_called_once_with(ext_build.resolve(), 3, timeout_sec=120)
                wait_rgw.assert_not_called()
                # First call is stop.sh --crimson; second is vstart.sh --crimson --seastore ...
                self.assertEqual(seen_cmds[0][0][-1], "--crimson")
                vcmd, venv = seen_cmds[1]
                self.assertIn("--crimson", vcmd)
                self.assertIn("--seastore", vcmd)
                self.assertIn("--crimson-smp", vcmd)
                self.assertIn("--reactor-backend", vcmd)
                self.assertEqual(venv["OSD"], "3")
                self.assertEqual(venv["RGW"], "0")
                self.assertEqual(venv["OCTOSTRANGE_SYNC_DIR"], str(sdir.resolve()))

                seen_cmds.clear()
                stop_vstart(cfg)
                self.assertIn("--crimson", seen_cmds[0][0])

            # CLI parser accepts --crimson / --store / --osds / --sync-dir cleanly
            parser = cli_mod.build_parser()
            ns = parser.parse_args(
                [
                    "vstart",
                    "run",
                    "--ceph",
                    str(repo),
                    "--crimson",
                    "--store",
                    "seastore",
                    "--osds",
                    "3",
                    "--script",
                    str(base / "repro.py"),
                    "--sync-plan",
                    str(plan),
                    "--sync-dir",
                    str(sdir),
                ]
            )
            parsed_cfg = cli_mod._make_vstart_cfg(ns)
            self.assertTrue(parsed_cfg.crimson)
            self.assertEqual(parsed_cfg.resolved_objectstore(), "seastore")
            self.assertEqual(parsed_cfg.resolved_num_osds(), 3)
            self.assertEqual(parsed_cfg.resolved_num_rgws(), 0)


class CegarAgentLoopTests(unittest.TestCase):
    def _fake_classification(self, pr_num: int = 75026) -> ClassificationResult:
        pr = PRInfo(
            number=pr_num,
            title="rgw: test PR",
            author="tester",
            state="OPEN",
            url=f"https://github.com/ceph/ceph/pull/{pr_num}",
            head_sha="deadbeef1234",
            files=["src/rgw/driver/rados/rgw_sal_rados.cc"],
            body="test PR body",
        )
        return ClassificationResult(
            pr=pr,
            overall_risk="critical",
            domains=[
                DomainMatch(
                    domain="rgw_multipart_complete",
                    risk="critical",
                    description="mp",
                    matched_files=["src/rgw/driver/rados/rgw_sal_rados.cc"],
                    matched_symbols=["check_completed"],
                    models=[{"name": "rgw_overwrite", "prefixes": ["tcC_"]}],
                    injection_hooks=["rgw_debug_inject_index_complete_err"],
                    sibling_rules=[],
                )
            ],
            changed_functions=["check_completed"],
        )

    def _init_mini_octostrange(self, root: Path) -> None:
        subprocess.run(["git", "init", "-b", "main"], cwd=root, check=True, capture_output=True)
        subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=root, check=True)
        subprocess.run(["git", "config", "user.name", "Test"], cwd=root, check=True)
        (root / "AGENT_PLAYBOOK.md").write_text("# Playbook\n", encoding="utf-8")
        (root / "rgw_overwrite" / "PTst").mkdir(parents=True)
        (root / "rgw_overwrite" / "PTst" / "Test.p").write_text(
            "test tcMockBug [main=M]: union { M };\n", encoding="utf-8"
        )
        (root / "rgw_overwrite" / "expect.txt").write_text("tcMockBug holds\n", encoding="utf-8")
        subprocess.run(["git", "add", "."], cwd=root, check=True)
        subprocess.run(["git", "commit", "-m", "init"], cwd=root, check=True, capture_output=True)

    def test_full_cegar_spurious_refine_injector_reproduce(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            octo = base / "octo"
            octo.mkdir()
            self._init_mini_octostrange(octo)
            ceph = base / "ceph"
            ceph.mkdir()
            trace_file = base / "RgwOverwrite_0_0.txt"
            trace_file.write_text(SAMPLE_TRACE, encoding="utf-8")

            # Scripted mock backend simulating a 2-iteration CEGAR cycle:
            # 1) iter1_model_extend -> extended
            # 2) iter1_repro -> HELD_MODEL_SPURIOUS (triggers MODEL_REFINE!)
            # 3) iter1_model_refine -> refined (loops back to SIMULATE iter 2!)
            # 4) iter2_repro -> INJECTOR_GAP (triggers INJECTOR_TUNE!)
            # 5) iter2_injector_tune -> REPRODUCED (finishes with CONFIRMED_BUG!)
            mock_script = base / "mock_backend.py"
            mock_script.write_text(
                """\
import json, os, sys
phase = os.environ["OCTOSTRANGE_PHASE"]
vf = sys.argv[2]
table = {
    "iter1_model_extend": {
        "status": "extended",
        "models_touched": ["rgw_overwrite"],
        "new_test_cases": ["tcMockBug"],
        "repro_candidates": ["tcMockBug"],
        "hypothesis": "Initial hypothesis"
    },
    "iter1_repro": {
        "verdict": "HELD_MODEL_SPURIOUS",
        "test_case": "tcMockBug",
        "summary": "Live RGW enforces assert_ver on meta obj",
        "mismatch_reason": "P model omitted version check on meta delete",
        "cpp_evidence": [{"file": "src/rgw/driver/rados/rgw_sal_rados.cc", "line": 42, "note": "assert_ver"}]
    },
    "iter1_model_refine": {
        "status": "refined",
        "models_touched": ["rgw_overwrite"],
        "refinement_summary": "Added assert_ver guard to Store.p meta delete",
        "repro_candidates": ["tcMockBug"]
    },
    "iter2_repro": {
        "verdict": "INJECTOR_GAP",
        "test_case": "tcMockBug",
        "summary": "Race window too narrow without delay injector"
    },
    "iter2_injector_tune": {
        "verdict": "REPRODUCED",
        "test_case": "tcMockBug",
        "summary": "Reproduced live on vstart with 1s delay before GC enqueue",
        "repro_script": "/tmp/repro_iter2.py",
        "inline_comments": [{"path": "src/rgw/driver/rados/rgw_sal_rados.cc", "line": 99, "body": "Fix race here"}]
    }
}
with open(vf, "w") as f:
    json.dump(table[phase], f)
""",
                encoding="utf-8",
            )

            cls = self._fake_classification(75026)
            fake_outcome = TestOutcome(
                test_case="tcMockBug",
                want="holds",
                want_text="",
                got="violated",
                status="UNEXPECTED",
                error_log="stale OLH xattrs written back",
                trace_path=str(trace_file),
            )
            fake_patch_ok = mock.Mock(ok=True, applied_prs=[75026], applied_patches=[], failed_item="", error="")

            with (
                mock.patch.object(agent_mod, "load_config", return_value={}),
                mock.patch.object(agent_mod, "classify_pr", return_value=(cls, "diff --git a/x b/x\n")),
                mock.patch.object(agent_mod, "run_sibling_checks", return_value=[]),
                mock.patch.object(agent_mod, "compile_model", return_value=None),
                mock.patch.object(agent_mod, "run_model", return_value=[fake_outcome]),
                mock.patch.object(agent_mod, "ensure_worktree", return_value=ceph),
                mock.patch.object(agent_mod, "apply_pr_patches", return_value=fake_patch_ok),
            ):
                opts = agent_mod.AgentOptions(
                    pr_number=75026,
                    ceph_repo=ceph,
                    backend_cfg=BackendConfig(
                        backend="cmd",
                        cmd_template=f"{sys.executable} {mock_script} {{prompt_file}} {{verdict_file}}",
                    ),
                    max_iters=3,
                    schedules_fast=100,
                    schedules_deep=100,
                    octostrange_root=octo,
                )
                state = agent_mod.run_cegar_agent(opts)

            self.assertEqual(state["final_verdict"], "CONFIRMED_BUG")
            self.assertEqual(state["iteration"], 2)
            self.assertEqual(len(state["simulations"]), 2)
            self.assertEqual(len(state["refinements"]), 1)
            self.assertEqual([r["verdict"] for r in state["repro_attempts"]], ["HELD_MODEL_SPURIOUS", "INJECTOR_GAP", "REPRODUCED"])

            rdir = octo / ".octostrange" / "runs" / "pr-75026"
            self.assertTrue((rdir / "review-draft.md").is_file())
            inline = json.loads((rdir / "review-inline.json").read_text(encoding="utf-8"))
            self.assertEqual(len(inline["comments"]), 1)
            self.assertEqual(inline["comments"][0]["line"], 99)

    def test_manual_backend_pause_and_resume(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            octo = base / "octo"
            octo.mkdir()
            self._init_mini_octostrange(octo)
            cls = self._fake_classification(74094)
            ok_outcome = TestOutcome(
                test_case="tcMockBug", want="holds", want_text="", got="holds", status="ok"
            )

            with (
                mock.patch.object(agent_mod, "load_config", return_value={}),
                mock.patch.object(agent_mod, "classify_pr", return_value=(cls, "diff\n")),
                mock.patch.object(agent_mod, "run_sibling_checks", return_value=[]),
                mock.patch.object(agent_mod, "compile_model", return_value=None),
                mock.patch.object(agent_mod, "run_model", return_value=[ok_outcome]),
            ):
                opts = agent_mod.AgentOptions(
                    pr_number=74094,
                    backend_cfg=BackendConfig(backend="manual"),
                    no_vstart=True,
                    octostrange_root=octo,
                )
                s1 = agent_mod.run_cegar_agent(opts)
                self.assertEqual(s1["status"], "waiting_for_manual")
                self.assertEqual(s1["final_verdict"], "WAITING_FOR_AGENT")
                self.assertTrue(Path(s1["waiting_prompt"]).is_file())

                # Human / interactive session writes verdict file and resumes
                Path(s1["waiting_verdict_file"]).write_text(
                    json.dumps({"status": "extended", "models_touched": ["rgw_overwrite"]}),
                    encoding="utf-8",
                )
                opts.resume = True
                s2 = agent_mod.run_cegar_agent(opts)
                self.assertEqual(s2["status"], "completed")
                self.assertEqual(s2["final_verdict"], "VERIFIED_CLEAN")

    def test_max_iters_stops_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            octo = base / "octo"
            octo.mkdir()
            self._init_mini_octostrange(octo)
            ceph = base / "ceph"
            ceph.mkdir()
            trace_file = base / "RgwOverwrite_0_0.txt"
            trace_file.write_text(SAMPLE_TRACE, encoding="utf-8")

            mock_script = base / "always_spurious.py"
            mock_script.write_text(
                """\
import json, os, sys
phase = os.environ["OCTOSTRANGE_PHASE"]
vf = sys.argv[2]
if "model_extend" in phase:
    out = {"status": "extended", "models_touched": ["rgw_overwrite"], "new_test_cases": ["tcMockBug"], "repro_candidates": ["tcMockBug"]}
elif "model_refine" in phase:
    out = {"status": "refined", "models_touched": ["rgw_overwrite"], "refinement_summary": "tightened guard", "repro_candidates": ["tcMockBug"]}
else:
    out = {"verdict": "HELD_MODEL_SPURIOUS", "test_case": "tcMockBug", "summary": "still spurious", "mismatch_reason": "another guard"}
with open(vf, "w") as f:
    json.dump(out, f)
""",
                encoding="utf-8",
            )

            cls = self._fake_classification(75026)
            fake_outcome = TestOutcome(
                test_case="tcMockBug",
                want="holds",
                want_text="",
                got="violated",
                status="UNEXPECTED",
                error_log="err",
                trace_path=str(trace_file),
            )
            fake_patch_ok = mock.Mock(ok=True, applied_prs=[75026], applied_patches=[], failed_item="", error="")

            with (
                mock.patch.object(agent_mod, "load_config", return_value={}),
                mock.patch.object(agent_mod, "classify_pr", return_value=(cls, "diff\n")),
                mock.patch.object(agent_mod, "run_sibling_checks", return_value=[]),
                mock.patch.object(agent_mod, "compile_model", return_value=None),
                mock.patch.object(agent_mod, "run_model", return_value=[fake_outcome]),
                mock.patch.object(agent_mod, "ensure_worktree", return_value=ceph),
                mock.patch.object(agent_mod, "apply_pr_patches", return_value=fake_patch_ok),
            ):
                opts = agent_mod.AgentOptions(
                    pr_number=75026,
                    ceph_repo=ceph,
                    backend_cfg=BackendConfig(
                        backend="cmd",
                        cmd_template=f"{sys.executable} {mock_script} {{prompt_file}} {{verdict_file}}",
                    ),
                    max_iters=2,
                    schedules_fast=100,
                    schedules_deep=100,
                    octostrange_root=octo,
                )
                state = agent_mod.run_cegar_agent(opts)

            self.assertEqual(state["final_verdict"], "MAX_ITERS_REACHED")
            self.assertEqual(state["iteration"], 2)
            self.assertEqual(len(state["refinements"]), 1)
            self.assertEqual(len(state["repro_attempts"]), 2)

    def test_soundness_gate_blocks_unreached_spurious_claim(self) -> None:
        """If a SyncPoint plan exists and witness is UNREACHED, agent.py MUST block
        unsound HELD_MODEL_SPURIOUS and route to INJECTOR_TUNE instead of MODEL_REFINE."""
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            octo = base / "octo"
            octo.mkdir()
            self._init_mini_octostrange(octo)
            ceph = base / "ceph"
            ceph.mkdir()
            trace_file = base / "RgwOverwrite_0_0.txt"
            trace_file.write_text(SAMPLE_TRACE, encoding="utf-8")

            rdir = octo / ".octostrange" / "runs" / "pr-75026"
            plan_path = rdir / "sync_iter1.plan"
            witness_path = rdir / "vstart_iter1" / "witness.jsonl"

            mock_script = base / "soundness_mock.py"
            mock_script.write_text(
                f"""\
import json, os, pathlib, sys
phase = os.environ["OCTOSTRANGE_PHASE"]
vf = sys.argv[2]
plan_p = pathlib.Path({str(plan_path)!r})
wit_p = pathlib.Path({str(witness_path)!r})
plan_p.parent.mkdir(parents=True, exist_ok=True)
wit_p.parent.mkdir(parents=True, exist_ok=True)

if phase == "iter1_model_extend":
    out = {{"status": "extended", "models_touched": ["rgw_overwrite"], "new_test_cases": ["tcMockBug"], "repro_candidates": ["tcMockBug"]}}
elif phase == "iter1_repro":
    # Write a SyncPoint plan, but witness has NO hits -> UNREACHED!
    plan_p.write_text("timeout_ms 500\\ndep ptA -> ptB\\n")
    wit_p.write_text("")
    out = {{
        "verdict": "HELD_MODEL_SPURIOUS",
        "test_case": "tcMockBug",
        "sync_plan": str(plan_p),
        "witness_file": str(wit_p),
        "summary": "Claimed spurious without hitting latches",
        "mismatch_reason": "unverified guess"
    }}
elif phase == "iter1_injector_tune":
    # After soundness gate blocked MODEL_REFINE and invoked INJECTOR_TUNE, bug reproduces!
    wit_p.write_text(
        json.dumps({{"action": "entered", "point": "ptA", "hit": 1}}) + "\\n"
        + json.dumps({{"action": "signaled", "point": "ptA", "hit": 1, "edge": "ptA->ptB"}}) + "\\n"
        + json.dumps({{"action": "entered", "point": "ptB", "hit": 1}}) + "\\n"
        + json.dumps({{"action": "resumed", "point": "ptB", "hit": 1, "edge": "ptA->ptB"}}) + "\\n"
    )
    out = {{
        "verdict": "REPRODUCED",
        "test_case": "tcMockBug",
        "sync_plan": str(plan_p),
        "witness_file": str(wit_p),
        "summary": "Reproduced deterministically after fixing latch placement!"
    }}
else:
    raise RuntimeError(f"Unexpected phase {{phase}}")
with open(vf, "w") as f:
    json.dump(out, f)
""",
                encoding="utf-8",
            )

            cls = self._fake_classification(75026)
            fake_outcome = TestOutcome(
                test_case="tcMockBug",
                want="holds",
                want_text="",
                got="violated",
                status="UNEXPECTED",
                error_log="err",
                trace_path=str(trace_file),
            )
            fake_patch_ok = mock.Mock(ok=True, applied_prs=[75026], applied_patches=[], failed_item="", error="")

            with (
                mock.patch.object(agent_mod, "load_config", return_value={}),
                mock.patch.object(agent_mod, "classify_pr", return_value=(cls, "diff\n")),
                mock.patch.object(agent_mod, "run_sibling_checks", return_value=[]),
                mock.patch.object(agent_mod, "compile_model", return_value=None),
                mock.patch.object(agent_mod, "run_model", return_value=[fake_outcome]),
                mock.patch.object(agent_mod, "ensure_worktree", return_value=ceph),
                mock.patch.object(agent_mod, "apply_pr_patches", return_value=fake_patch_ok),
            ):
                opts = agent_mod.AgentOptions(
                    pr_number=75026,
                    ceph_repo=ceph,
                    backend_cfg=BackendConfig(
                        backend="cmd",
                        cmd_template=f"{sys.executable} {mock_script} {{prompt_file}} {{verdict_file}}",
                    ),
                    max_iters=3,
                    schedules_fast=100,
                    schedules_deep=100,
                    octostrange_root=octo,
                )
                state = agent_mod.run_cegar_agent(opts)

            # Soundness gate prevented unsound MODEL_REFINE (0 refinements!) and routed to INJECTOR_TUNE -> CONFIRMED_BUG
            self.assertEqual(state["final_verdict"], "CONFIRMED_BUG")
            self.assertEqual(len(state["refinements"]), 0)
            self.assertEqual(state["repro_attempts"][0]["claimed_verdict"], "HELD_MODEL_SPURIOUS")
            self.assertEqual(state["repro_attempts"][0]["verdict"], "INJECTOR_GAP")
            self.assertIn("BLOCKED", state["repro_attempts"][0]["soundness_note"])
            self.assertEqual(state["repro_attempts"][1]["verdict"], "REPRODUCED")


class SyncPointCppAndWitnessTests(unittest.TestCase):
    def test_syncpoint_plan_witness_and_soundness_gate(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            plan_path = base / "race.plan"
            plan = SyncPlan(
                timeout_ms=2500,
                deps=[("rgw_olh_after_set", "rgw_write_meta_before_head#1")],
                barriers=[("rgw_head_write_race", 2)],
                faults=[("rgw_index_complete#1", -110)],
                crashes=["rgw_role_after_name#1"],
            )
            plan.write(plan_path)
            self.assertEqual(SyncPlan.load(plan_path), plan)

            # 1) NO_WITNESS -> blocks HELD_MODEL_SPURIOUS
            missing_wit = base / "missing.jsonl"
            rep_no = verify_witness(plan_path, missing_wit)
            self.assertEqual(rep_no.soundness_verdict, "NO_WITNESS")
            self.assertEqual(check_cegar_soundness("HELD_MODEL_SPURIOUS", rep_no)[0], "INJECTOR_GAP")

            # 2) ENFORCED -> approves HELD_MODEL_SPURIOUS
            ok_wit = base / "ok.jsonl"
            ok_wit.write_text(
                "\n".join(
                    json.dumps(ev)
                    for ev in [
                        {"action": "entered", "point": "rgw_write_meta_before_head", "hit": 1},
                        {"action": "parked", "point": "rgw_write_meta_before_head", "hit": 1, "edge": "rgw_olh_after_set->rgw_write_meta_before_head#1"},
                        {"action": "entered", "point": "rgw_olh_after_set", "hit": 1},
                        {"action": "signaled", "point": "rgw_olh_after_set", "hit": 1, "edge": "rgw_olh_after_set->rgw_write_meta_before_head#1"},
                        {"action": "resumed", "point": "rgw_write_meta_before_head", "hit": 1, "edge": "rgw_olh_after_set->rgw_write_meta_before_head#1", "waited_ms": 14},
                        {"action": "entered", "point": "rgw_head_write_race", "hit": 1},
                        {"action": "entered", "point": "rgw_head_write_race", "hit": 2},
                        {"action": "signaled", "point": "rgw_head_write_race", "hit": 2, "edge": "barrier:rgw_head_write_race:2"},
                        {"action": "resumed", "point": "rgw_head_write_race", "hit": 1, "edge": "barrier:rgw_head_write_race:2", "waited_ms": 3},
                        {"action": "entered", "point": "rgw_index_complete", "hit": 1},
                        {"action": "injected_err", "point": "rgw_index_complete", "hit": 1, "edge": "rgw_index_complete#1", "rc": -110},
                        {"action": "entered", "point": "rgw_role_after_name", "hit": 1},
                        {"action": "crashed", "point": "rgw_role_after_name", "hit": 1, "edge": "rgw_role_after_name#1", "rc": 137},
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            rep_ok = verify_witness(plan_path, ok_wit)
            self.assertEqual(rep_ok.soundness_verdict, "ENFORCED")
            self.assertTrue(rep_ok.interleaving_enforced)
            self.assertEqual(len(rep_ok.edges_satisfied), 2)
            self.assertEqual(rep_ok.edges_waited_ms["rgw_olh_after_set->rgw_write_meta_before_head#1"], 14)
            self.assertEqual(len(rep_ok.faults_injected), 1)
            self.assertEqual(len(rep_ok.crashes_triggered), 1)
            self.assertEqual(rep_ok.crashes_triggered[0]["rc"], 137)
            eff_ok, note_ok = check_cegar_soundness("HELD_MODEL_SPURIOUS", rep_ok)
            self.assertEqual(eff_ok, "HELD_MODEL_SPURIOUS")
            self.assertIn("APPROVED", note_ok)
            md_ok = render_witness_markdown(rep_ok)
            self.assertIn("ENFORCED", md_ok)
            self.assertIn("(14ms)", md_ok)
            self.assertIn("rgw_role_after_name#1", md_ok)

            # 3) LOCK_BLOCKED -> approves HELD_MODEL_SPURIOUS (lock witness)
            lock_wit = base / "lock.jsonl"
            lock_wit.write_text(
                "\n".join(
                    json.dumps(ev)
                    for ev in [
                        {"action": "entered", "point": "rgw_write_meta_before_head", "hit": 1},
                        {"action": "timeout", "point": "rgw_write_meta_before_head", "hit": 1, "edge": "rgw_olh_after_set->rgw_write_meta_before_head#1", "waiting_for": "rgw_olh_after_set", "waited_ms": 2500},
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            rep_lk = verify_witness(plan_path, lock_wit)
            self.assertEqual(rep_lk.soundness_verdict, "LOCK_BLOCKED")
            self.assertEqual(check_cegar_soundness("HELD_MODEL_SPURIOUS", rep_lk)[0], "HELD_MODEL_SPURIOUS")

            # 4) UNREACHED (missing fault injection) -> blocks HELD_MODEL_SPURIOUS
            partial_wit = base / "partial.jsonl"
            partial_wit.write_text(
                "\n".join(
                    json.dumps(ev)
                    for ev in [
                        {"action": "entered", "point": "rgw_olh_after_set", "hit": 1},
                        {"action": "signaled", "point": "rgw_olh_after_set", "hit": 1, "edge": "rgw_olh_after_set->rgw_write_meta_before_head#1"},
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            rep_un = verify_witness(plan_path, partial_wit)
            self.assertEqual(rep_un.soundness_verdict, "UNREACHED")
            eff_un, note_un = check_cegar_soundness("HELD_MODEL_SPURIOUS", rep_un)
            self.assertEqual(eff_un, "INJECTOR_GAP")
            self.assertIn("BLOCKED", note_un)

    def test_cpp_header_latches_barriers_faults_and_timeout(self) -> None:
        import os, shutil

        cxx = next((shutil.which(c) for c in ("g++-13", "g++", "clang++", "c++") if shutil.which(c)), None)
        if not cxx:
            self.skipTest("No C++ compiler available on host PATH")

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            cpp_src = base / "test_sync.cc"
            cpp_bin = base / "test_sync"

            cpp_src.write_text(
                f"""\
#include <cassert>
#include <chrono>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "{SYNC_HEADER_SRC}"

int main() {{
  std::mutex mu;
  std::vector<std::string> order;
  auto rec = [&](const std::string& s) {{
    std::lock_guard<std::mutex> lk(mu);
    order.push_back(s);
  }};

  // Test 1: Chained dependency edge + hit-ordinal + barrier + one-shot errno injection
  // Plan:
  //   dep stepA -> same_fn#1
  //   dep same_fn#1 -> stepC
  //   barrier meet 2
  //   fail same_fn#1 -110
  std::thread tC([&] {{
    OCTO_SYNC_POINT("stepC", "obj1");
    rec("C");
    OCTO_SYNC_POINT("meet", "obj1");
  }});
  std::thread tB1([&] {{
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    int rc = OCTO_SYNC_INJECT("same_fn", "obj1");
    assert(rc == -110);
    rec("B1");
    OCTO_SYNC_POINT("meet", "obj1");
  }});
  std::thread tA([&] {{
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    rec("A");
    OCTO_SYNC_POINT("stepA", "obj1");
    // Second hit of same_fn should NOT inject -110 (one-shot on #1)
    int rc2 = OCTO_SYNC_INJECT("same_fn", "obj1");
    assert(rc2 == 0);
  }});

  tA.join();
  tB1.join();
  tC.join();

  // Exact deterministic order despite reversed start delays!
  assert(order.size() == 3);
  assert(order[0] == "A");
  assert(order[1] == "B1");
  assert(order[2] == "C");
  return 0;
}}
""",
                encoding="utf-8",
            )

            subprocess.run(
                [cxx, "-std=c++17", "-Wall", "-Wextra", "-Werror", "-pthread", str(cpp_src), "-o", str(cpp_bin)],
                check=True,
                capture_output=True,
                text=True,
            )

            plan_path = base / "enforced.plan"
            witness_path = base / "enforced.jsonl"
            plan = SyncPlan(
                timeout_ms=3000,
                deps=[("stepA", "same_fn#1"), ("same_fn#1", "stepC")],
                barriers=[("meet", 2)],
                faults=[("same_fn#1", -110)],
            )
            plan.write(plan_path)
            # Round-trip load check
            loaded = SyncPlan.load(plan_path)
            self.assertEqual(loaded, plan)

            env = os.environ.copy()
            env["OCTOSTRANGE_SYNC_CONFIG"] = str(plan_path)
            env["OCTOSTRANGE_SYNC_TRACE"] = str(witness_path)
            subprocess.run([str(cpp_bin)], env=env, check=True, timeout=15)

            rep = verify_witness(plan_path, witness_path)
            self.assertEqual(rep.soundness_verdict, "ENFORCED")
            self.assertTrue(rep.interleaving_enforced)
            self.assertEqual(len(rep.edges_satisfied), 3)
            self.assertEqual(len(rep.faults_injected), 1)
            self.assertEqual(rep.faults_injected[0]["rc"], -110)
            self.assertIn("ENFORCED", render_witness_markdown(rep))

            eff, note = check_cegar_soundness("HELD_MODEL_SPURIOUS", rep)
            self.assertEqual(eff, "HELD_MODEL_SPURIOUS")
            self.assertIn("APPROVED", note)

            # Test 2: Lock-blocked timeout witness (dep never_fired -> blocked_pt)
            cpp_to = base / "test_timeout.cc"
            bin_to = base / "test_timeout"
            cpp_to.write_text(
                f"""\
#include "{SYNC_HEADER_SRC}"
int main() {{
  OCTO_SYNC_POINT("blocked_pt", "k");
  return 0;
}}
""",
                encoding="utf-8",
            )
            subprocess.run(
                [cxx, "-std=c++17", "-pthread", str(cpp_to), "-o", str(bin_to)],
                check=True,
                capture_output=True,
            )
            to_plan = base / "timeout.plan"
            to_wit = base / "timeout.jsonl"
            SyncPlan(timeout_ms=120, deps=[("never_fired", "blocked_pt")]).write(to_plan)
            env["OCTOSTRANGE_SYNC_CONFIG"] = str(to_plan)
            env["OCTOSTRANGE_SYNC_TRACE"] = str(to_wit)
            subprocess.run([str(bin_to)], env=env, check=True, timeout=10)

            rep_to = verify_witness(to_plan, to_wit)
            self.assertEqual(rep_to.soundness_verdict, "LOCK_BLOCKED")
            self.assertEqual(len(rep_to.edges_timed_out), 1)
            eff_to, note_to = check_cegar_soundness("HELD_MODEL_SPURIOUS", rep_to)
            self.assertEqual(eff_to, "HELD_MODEL_SPURIOUS")
            self.assertIn("LOCK_BLOCKED", note_to)

            # Test 3: Unreached witness blocks HELD_MODEL_SPURIOUS
            un_plan = base / "unreached.plan"
            SyncPlan(timeout_ms=120, deps=[("ghostA", "ghostB")]).write(un_plan)
            rep_un = verify_witness(un_plan, to_wit)
            self.assertEqual(rep_un.soundness_verdict, "UNREACHED")
            eff_un, note_un = check_cegar_soundness("HELD_MODEL_SPURIOUS", rep_un)
            self.assertEqual(eff_un, "INJECTOR_GAP")
            self.assertIn("BLOCKED", note_un)

    def test_seastar_syncpoint_delays_and_actions_witness(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            plan_path = base / "crimson.plan"
            plan = SyncPlan(
                timeout_ms=10000,
                deps=[("repop_after_clear_obc#1@obj_rr", "cr_after_can_serve_read#1@obj_rr")],
                delays=[("repop_in_do_txn@obj_slow", 5000)],
                actions=[("drop_conn", "cr_before_send_reply@obj_err")],
            )
            plan.write(plan_path)
            self.assertEqual(SyncPlan.load(plan_path), plan)

            # 1) All dep + delay + action fired -> ENFORCED
            wit_ok = base / "crimson_ok.jsonl"
            wit_ok.write_text(
                "\n".join(
                    json.dumps(ev)
                    for ev in [
                        {"action": "entered", "point": "repop_after_clear_obc", "key": "obj_rr", "hit": 1},
                        {
                            "action": "signaled",
                            "point": "repop_after_clear_obc",
                            "key": "obj_rr",
                            "hit": 1,
                            "edge": "repop_after_clear_obc#1@obj_rr->cr_after_can_serve_read#1@obj_rr",
                        },
                        {"action": "entered", "point": "cr_after_can_serve_read", "key": "obj_rr", "hit": 1},
                        {
                            "action": "resumed",
                            "point": "cr_after_can_serve_read",
                            "key": "obj_rr",
                            "hit": 1,
                            "edge": "repop_after_clear_obc#1@obj_rr->cr_after_can_serve_read#1@obj_rr",
                            "waited_ms": 12,
                        },
                        {"action": "entered", "point": "repop_in_do_txn", "key": "obj_slow", "hit": 1},
                        {
                            "action": "delayed",
                            "point": "repop_in_do_txn",
                            "key": "obj_slow",
                            "hit": 1,
                            "edge": "repop_in_do_txn@obj_slow",
                            "waited_ms": 5002,
                        },
                        {
                            "action": "action_fired",
                            "point": "cr_before_send_reply",
                            "key": "obj_err",
                            "hit": 1,
                            "edge": "drop_conn:cr_before_send_reply@obj_err",
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            rep_ok = verify_witness(plan_path, wit_ok)
            self.assertEqual(rep_ok.soundness_verdict, "ENFORCED")
            self.assertEqual(len(rep_ok.edges_satisfied), 1)
            self.assertEqual(len(rep_ok.delays_triggered), 1)
            self.assertEqual(rep_ok.delays_triggered[0]["waited_ms"], 5002)
            self.assertEqual(len(rep_ok.actions_triggered), 1)
            md = render_witness_markdown(rep_ok)
            self.assertIn("Delays Triggered", md)
            self.assertIn("Actions Triggered", md)
            self.assertIn("drop_conn:cr_before_send_reply@obj_err", md)

            # 2) Missing delay or action -> UNREACHED (blocks unsound HELD_MODEL_SPURIOUS)
            wit_miss = base / "crimson_miss.jsonl"
            wit_miss.write_text(
                json.dumps({"action": "entered", "point": "repop_in_do_txn", "key": "obj_slow", "hit": 1}) + "\n",
                encoding="utf-8",
            )
            rep_miss = verify_witness(plan_path, wit_miss)
            self.assertEqual(rep_miss.soundness_verdict, "UNREACHED")
            self.assertEqual(rep_miss.delays_missed, ["repop_in_do_txn@obj_slow"])
            self.assertEqual(rep_miss.actions_missed, ["drop_conn:cr_before_send_reply@obj_err"])
            self.assertEqual(check_cegar_soundness("HELD_MODEL_SPURIOUS", rep_miss)[0], "INJECTOR_GAP")


class PostMergeSyncAndReplayTests(unittest.TestCase):
    def test_real_anchors_and_replay_cases_integrity(self) -> None:
        from strange.replay import load_replay_cases
        from strange.runner import parse_expect_file
        from strange.sync import discover_model_anchors, load_baseline

        anchors = discover_model_anchors(REPO_ROOT)
        models_with_anchors = {a.model for a in anchors}
        expected_models = {
            "rgw_overwrite",
            "rgw_olh",
            "rgw_iam_sts",
            "rgw_multisite_sync",
            "cephfs_rados_fsync",
            "pg_peering",
            "pg_statechart",
            "rados_percolator",
            "crimson_seastore_rbm",
            "crimson_osd_pipeline",
            "objecter_client",
            "msgr_v2",
            "rbd_exclusive_lock",
            "rbd_layering_snap",
            "cephfs_mds_multirank",
            "osd_fast_ec",
        }
        self.assertEqual(models_with_anchors, expected_models)
        self.assertGreaterEqual(len(anchors), 100)

        baseline = load_baseline(REPO_ROOT / "baseline.yaml")
        self.assertEqual(set(baseline["models"].keys()), expected_models)

        cases = load_replay_cases(REPO_ROOT / "replay_cases.yaml")
        self.assertGreaterEqual(len(cases), 7)
        for c in cases:
            expected = {tc for tc, _w, _t in parse_expect_file(REPO_ROOT / c.model)}
            if c.pre_test:
                self.assertIn(c.pre_test, expected, f"{c.id} pre_test missing from {c.model}/expect.txt")
            self.assertIn(c.post_test, expected, f"{c.id} post_test missing from {c.model}/expect.txt")
            if c.fix_test:
                self.assertIn(c.fix_test, expected, f"{c.id} fix_test missing from {c.model}/expect.txt")

    def test_sync_gate_catches_regression_and_silent_spec_weakening(self) -> None:
        from strange.sync import evaluate_sync_gate

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mdir = root / "mini_model"
            (mdir / "PTst").mkdir(parents=True)
            (mdir / "PTst" / "Tests.p").write_text(
                "test tcSafeA [main=M1]: assert S in {M1};\n"
                "test tcSafeB [main=M2]: assert S in {M2};\n"
                "test tcOldBug [main=M3]: assert S in {M3};\n",
                encoding="utf-8",
            )
            (mdir / "expect.txt").write_text(
                "tcSafeA holds\n"
                "tcSafeB holds\n"
                "tcOldBug violated bad stuff\n",
                encoding="utf-8",
            )
            pre_expect = {
                "tcSafeA": ("holds", ""),
                "tcSafeB": ("holds", ""),
                "tcOldBug": ("violated", "bad stuff"),
            }

            # Case 1: Clean sync where tcOldBug is fixed (violated -> holds)
            outs_clean = [
                TestOutcome("tcSafeA", "holds", "", "holds", "ok"),
                TestOutcome("tcSafeB", "holds", "", "holds", "ok"),
                TestOutcome("tcOldBug", "violated", "bad stuff", "holds", "UNEXPECTED"),
            ]
            g1 = evaluate_sync_gate("mini_model", pre_expect, outs_clean, octostrange_root=root)
            self.assertTrue(g1.passed)
            self.assertEqual(g1.ok_to_bug_flips, [])
            self.assertEqual(g1.bug_to_ok_fixes, ["tcOldBug"])

            # Case 2: Post-merge regression (holds -> violated) MUST fail gate
            outs_reg = [
                TestOutcome("tcSafeA", "holds", "", "violated", "UNEXPECTED", error_log="assertion failed"),
                TestOutcome("tcSafeB", "holds", "", "holds", "ok"),
                TestOutcome("tcOldBug", "violated", "bad stuff", "violated", "ok"),
            ]
            g2 = evaluate_sync_gate("mini_model", pre_expect, outs_reg, octostrange_root=root)
            self.assertFalse(g2.passed)
            self.assertEqual(len(g2.ok_to_bug_flips), 1)
            self.assertEqual(g2.ok_to_bug_flips[0].test_case, "tcSafeA")

            # Case 3: Silent spec weakening (agent edits expect.txt holds -> violated) MUST ALSO fail gate
            (mdir / "expect.txt").write_text(
                "tcSafeA violated sneaky\n"
                "tcSafeB holds\n"
                "tcOldBug violated bad stuff\n",
                encoding="utf-8",
            )
            outs_sneaky = [
                TestOutcome("tcSafeA", "violated", "sneaky", "violated", "ok"),
                TestOutcome("tcSafeB", "holds", "", "holds", "ok"),
                TestOutcome("tcOldBug", "violated", "bad stuff", "violated", "ok"),
            ]
            g3 = evaluate_sync_gate("mini_model", pre_expect, outs_sneaky, octostrange_root=root)
            self.assertFalse(g3.passed)
            self.assertEqual(len(g3.ok_to_bug_flips), 1)
            self.assertIn("Silent spec weakening", g3.ok_to_bug_flips[0].reason)

            # Case 4: Explicitly tracked known_regression is allowed
            g4 = evaluate_sync_gate(
                "mini_model",
                pre_expect,
                outs_sneaky,
                octostrange_root=root,
                allowed_known_regressions={"tcSafeA"},
            )
            self.assertTrue(g4.passed)

    def test_sync_fast_forward_and_anchor_drift_on_git_repo(self) -> None:
        from strange.sync import (
            SyncOptions,
            check_baseline_freshness,
            load_baseline,
            run_sync,
            save_baseline,
        )

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            ceph = base / "ceph"
            octo = base / "octo"
            ceph.mkdir()
            octo.mkdir()

            def git_c(*args: str) -> str:
                return subprocess.run(
                    ["git", "-C", str(ceph), *args],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            git_c("init", "-b", "main")
            git_c("config", "user.email", "test@example.com")
            git_c("config", "user.name", "Test")
            (ceph / "src" / "rgw").mkdir(parents=True)
            (ceph / "src" / "rgw" / "helper.cc").write_text("int special_guard() { return 0; }\n", encoding="utf-8")
            (ceph / "README.md").write_text("init\n", encoding="utf-8")
            git_c("add", ".")
            git_c("commit", "-m", "initial")
            sha0 = git_c("rev-parse", "HEAD")

            # Commit 1: irrelevant doc change (should fast-forward for free)
            (ceph / "README.md").write_text("init\ndoc tweak\n", encoding="utf-8")
            git_c("add", "README.md")
            git_c("commit", "-m", "doc: unrelated tweak (#90001)")
            sha1 = git_c("rev-parse", "HEAD")

            # Build minimal OctoStrange repo with an @ceph-anchor pointing to helper.cc:special_guard
            (octo / "classifier.yaml").write_text("domains: {}\n", encoding="utf-8")
            mdir = octo / "mini_model"
            (mdir / "PSrc").mkdir(parents=True)
            (mdir / "PTst").mkdir(parents=True)
            (mdir / "PSrc" / "Rgw.p").write_text(
                "// @ceph-anchor src/rgw/helper.cc:special_guard\nmachine Rgw {}\n",
                encoding="utf-8",
            )
            (mdir / "PTst" / "Tests.p").write_text("test tcOne [main=M]: assert S in {M};\n", encoding="utf-8")
            (mdir / "expect.txt").write_text("tcOne holds\n", encoding="utf-8")
            bpath = octo / "baseline.yaml"
            save_baseline(
                {"repo": "ceph/ceph", "branch": "main", "models": {"mini_model": {"synced_commit": sha0}}},
                bpath,
            )

            # Sync past irrelevant commit -> fast-forwards watermark automatically
            outs1 = run_sync(
                SyncOptions(
                    ceph_repo=ceph,
                    target_ref="HEAD",
                    octostrange_root=octo,
                    baseline_path=bpath,
                    config_path=octo / "classifier.yaml",
                )
            )
            self.assertEqual(len(outs1), 1)
            self.assertEqual(outs1[0].action, "fast_forwarded")
            self.assertEqual(load_baseline(bpath)["models"]["mini_model"]["synced_commit"], sha1)

            # Commit 2: touches anchored function outside classifier.yaml globs!
            (ceph / "src" / "rgw" / "helper.cc").write_text(
                "int special_guard() { return -1; }\n", encoding="utf-8"
            )
            git_c("add", "src/rgw/helper.cc")
            git_c("commit", "-m", "Merge pull request #90002 from dev/wip-guard")

            fresh = check_baseline_freshness(
                ceph_repo=ceph,
                models=["mini_model"],
                octostrange_root=octo,
                baseline_path=bpath,
                target_ref="HEAD",
            )
            self.assertEqual(len(fresh), 1)
            self.assertTrue(fresh[0].needs_model_update)
            self.assertEqual(fresh[0].relevant_commits[0].commit.pr_number, 90002)
            self.assertIn(
                "src/rgw/helper.cc:special_guard",
                fresh[0].relevant_commits[0].matched_anchors["mini_model"],
            )

    def test_diff_leading_context_and_generic_anchor_leaf_precision(self) -> None:
        from strange.classifier import parse_diff_hunks
        from strange.sync import CephAnchor, MergedCommit, classify_merged_commit

        # Regression test for PR #56275 (tracker #81980): @@ header names the
        # preceding function (read_attrs), while the modified function signature
        # (set_obj_attrs) is in leading context and get_obj_attrs is trailing context.
        diff = (
            "diff --git a/src/rgw/driver/rados/rgw_sal_rados.cc b/src/rgw/driver/rados/rgw_sal_rados.cc\n"
            "--- a/src/rgw/driver/rados/rgw_sal_rados.cc\n"
            "+++ b/src/rgw/driver/rados/rgw_sal_rados.cc\n"
            "@@ -2289,12 +2289,15 @@ int RadosObject::read_attrs(const DoutPrefixProvider* dpp)\n"
            " int RadosObject::set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs)\n"
            " {\n"
            "   Attrs empty;\n"
            "+  const auto mtime = state.mtime + std::chrono::nanoseconds(1);\n"
            "   return store->getRados()->set_attrs(dpp, rados_ctx,\n"
            "-      y);\n"
            "+      y, mtime);\n"
            " }\n"
            " \n"
            " int RadosObject::get_obj_attrs(optional_yield y)\n"
        )
        file_lines, funcs = parse_diff_hunks(diff)
        self.assertEqual(funcs, ["int RadosObject::set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs)"])
        joined = "\n".join(file_lines["src/rgw/driver/rados/rgw_sal_rados.cc"])
        self.assertIn("RadosObject::set_obj_attrs", joined)
        self.assertIn("set_attrs", joined)
        self.assertNotIn("read_attrs", joined)
        self.assertNotIn("get_obj_attrs", joined)

        # Generic method leaf `execute` in `RGWCopyObj::execute` MUST NOT match
        # an unrelated `RGWOtherOp::execute` diff in the same file.
        unrelated_diff = (
            "diff --git a/src/rgw/rgw_op.cc b/src/rgw/rgw_op.cc\n"
            "--- a/src/rgw/rgw_op.cc\n"
            "+++ b/src/rgw/rgw_op.cc\n"
            "@@ -100,4 +100,5 @@ void RGWOtherOp::execute(optional_yield y)\n"
            "   int r = 0;\n"
            "+  r = helper();\n"
            "   return;\n"
        )
        mc = MergedCommit(
            sha="abcdef1234567890",
            parent_sha="1234567890abcdef",
            subject="rgw: tweak unrelated op",
            pr_number=99999,
            author="dev",
            date="2026-01-01T00:00:00Z",
            files=["src/rgw/rgw_op.cc"],
            diff_text=unrelated_diff,
        )
        anc = CephAnchor(
            model="rgw_olh",
            path="src/rgw/rgw_op.cc",
            symbol="RGWCopyObj::execute",
            source_file="rgw_olh/PSrc/Rgw.p",
            line=10,
        )
        rel = classify_merged_commit(mc, {"domains": {}}, [anc])
        self.assertEqual(rel.matched_anchors, {})

        # Pre-Zipper relocated path (src/rgw/rgw_rados.cc) matches modern
        # @ceph-anchor src/rgw/driver/rados/rgw_rados.cc:RGWRados::guard_reshard.
        legacy_diff = (
            "diff --git a/src/rgw/rgw_rados.cc b/src/rgw/rgw_rados.cc\n"
            "--- a/src/rgw/rgw_rados.cc\n"
            "+++ b/src/rgw/rgw_rados.cc\n"
            "@@ -50,4 +50,5 @@ int RGWRados::guard_reshard(const DoutPrefixProvider *dpp)\n"
            "   if (ret == -ERR_BUSY_RESHARDING)\n"
            "+    return retry();\n"
            "   return ret;\n"
        )
        mc_leg = MergedCommit(
            sha="1111222233334444",
            parent_sha="4444333322221111",
            subject="Merge pull request #25142 from dev/wip-reshard",
            pr_number=25142,
            author="dev",
            date="2018-12-06T00:00:00Z",
            files=["src/rgw/rgw_rados.cc"],
            diff_text=legacy_diff,
        )
        anc_leg = CephAnchor(
            model="rgw_overwrite",
            path="src/rgw/driver/rados/rgw_rados.cc",
            symbol="RGWRados::guard_reshard",
            source_file="rgw_overwrite/PSrc/Rgw.p",
            line=10,
        )
        rel_leg = classify_merged_commit(mc_leg, {"domains": {}}, [anc_leg])
        self.assertIn(
            "src/rgw/driver/rados/rgw_rados.cc:RGWRados::guard_reshard",
            rel_leg.matched_anchors.get("rgw_overwrite", []),
        )


class MergeQueueTests(unittest.TestCase):
    def test_risk_gated_queue_serialization_and_fresh_head_review(self) -> None:
        from strange.queue import (
            QueueEntry,
            complete_pr,
            enqueue_entry,
            evaluate_merge_gate,
            record_verification,
            verify_queue_head,
        )
        from strange.sync import save_baseline

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            ceph = base / "ceph"
            octo = base / "octo"
            ceph.mkdir()
            octo.mkdir()
            qpath = octo / "queue.yaml"
            bpath = octo / "baseline.yaml"

            def git_c(*args: str) -> str:
                return subprocess.run(
                    ["git", "-C", str(ceph), *args],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            git_c("init", "-b", "main")
            git_c("config", "user.email", "t@example.com")
            git_c("config", "user.name", "Test")
            (ceph / "src" / "rgw").mkdir(parents=True)
            (ceph / "src" / "rgw" / "rgw_rados.cc").write_text("int set_olh() { return 0; }\n", encoding="utf-8")
            git_c("add", ".")
            git_c("commit", "-m", "base")
            sha0 = git_c("rev-parse", "HEAD")

            (octo / "classifier.yaml").write_text("domains: {}\n", encoding="utf-8")
            for mname, sym in [("rgw_olh", "set_olh"), ("cephfs_rados_fsync", "check_inode_max_size")]:
                mdir = octo / mname
                (mdir / "PSrc").mkdir(parents=True)
                (mdir / "PTst").mkdir(parents=True)
                (mdir / "PSrc" / "M.p").write_text(
                    f"// @ceph-anchor src/rgw/rgw_rados.cc:{sym}\n", encoding="utf-8"
                )
                (mdir / "PTst" / "T.p").write_text("test tcA [main=M]: assert S in {M};\n", encoding="utf-8")
                (mdir / "expect.txt").write_text("tcA holds\n", encoding="utf-8")

            save_baseline(
                {
                    "repo": "ceph/ceph",
                    "branch": "main",
                    "models": {
                        "rgw_olh": {"synced_commit": sha0},
                        "cephfs_rados_fsync": {"synced_commit": sha0},
                    },
                },
                bpath,
            )

            # 1. Low-risk PR bypasses merge queue completely
            act_low, _ = enqueue_entry(
                QueueEntry(pr=80001, title="doc fix", author="a", head_sha="aaa", risk="low"),
                queue_path=qpath,
            )
            self.assertEqual(act_low, "BYPASS_LOW_RISK")

            # 2. Enqueue PR A (critical, rgw_olh), PR B (critical, rgw_olh - overlaps A!),
            #    and PR C (high, cephfs_rados_fsync - disjoint from A/B!)
            act_a, _ = enqueue_entry(
                QueueEntry(
                    pr=70051, title="PR A", author="a", head_sha="aaaa1111", risk="critical",
                    domains=["rgw_olh_null_version"], models=["rgw_olh"],
                ),
                queue_path=qpath,
            )
            act_b, _ = enqueue_entry(
                QueueEntry(
                    pr=72101, title="PR B", author="b", head_sha="bbbb2222", risk="critical",
                    domains=["rgw_olh_null_version"], models=["rgw_olh"],
                ),
                queue_path=qpath,
            )
            act_c, _ = enqueue_entry(
                QueueEntry(
                    pr=70356, title="PR C", author="c", head_sha="cccc3333", risk="high",
                    domains=["cephfs_rados_fsync"], models=["cephfs_rados_fsync"],
                ),
                queue_path=qpath,
            )
            self.assertEqual((act_a, act_b, act_c), ("ENQUEUED", "ENQUEUED", "ENQUEUED"))

            # Simulate PR B getting a CLEAN pre-merge review on sha0 while STILL BEHIND PR A
            record_verification(
                72101, verdict="CLEAN", base_sha=sha0, head_sha="bbbb2222",
                at_queue_head=False, queue_path=qpath,
            )
            dec_b0 = evaluate_merge_gate(
                72101, current_main_sha=sha0, queue_path=qpath, baseline_path=bpath,
                ceph_repo=ceph, target_ref="HEAD", octostrange_root=octo,
            )
            self.assertFalse(dec_b0.allowed)
            self.assertEqual(dec_b0.status, "WAITING_BEHIND")
            self.assertEqual(dec_b0.blocking_prs, [70051])

            # 3. Verify front-of-queue: BOTH PR A (rgw_olh) and disjoint PR C (cephfs)
            #    get verified concurrently, while PR B remains WAITING_BEHIND!
            called: list[tuple[int, str]] = []
            def mock_verify(entry: QueueEntry, base_sha: str) -> str:
                called.append((entry.pr, base_sha))
                return "CLEAN"

            decs1 = verify_queue_head(
                ceph_repo=ceph, target_ref="HEAD", queue_path=qpath, baseline_path=bpath,
                octostrange_root=octo, verifier=mock_verify,
            )
            by_pr = {d.pr: d for d in decs1}
            self.assertEqual(sorted(p for p, _ in called), [70051, 70356])
            self.assertTrue(by_pr[70051].allowed)
            self.assertEqual(by_pr[70051].status, "READY_TO_MERGE")
            self.assertTrue(by_pr[70356].allowed)
            self.assertEqual(by_pr[70356].status, "READY_TO_MERGE")
            self.assertEqual(by_pr[72101].status, "WAITING_BEHIND")

            # 4. PR A merges -> main advances sha0 -> sha1 touching set_olh!
            (ceph / "src" / "rgw" / "rgw_rados.cc").write_text("int set_olh() { return 1; }\n", encoding="utf-8")
            git_c("add", ".")
            git_c("commit", "-m", "Merge pull request #70051 from dev/wip-a")
            sha1 = git_c("rev-parse", "HEAD")

            _, inv = complete_pr(70051, merge_sha=sha1, queue_path=qpath)
            self.assertEqual(inv, [72101])

            # 5. Even though PR B previously had verdict=CLEAN on sha0, at queue head on sha1:
            #    (a) First blocked by BASELINE_DRIFT (rgw_olh not synced to sha1 yet!)
            dec_b_drift = evaluate_merge_gate(
                72101, current_main_sha=sha1, queue_path=qpath, baseline_path=bpath,
                ceph_repo=ceph, target_ref="HEAD", octostrange_root=octo,
            )
            self.assertFalse(dec_b_drift.allowed)
            self.assertEqual(dec_b_drift.status, "BASELINE_DRIFT")
            self.assertEqual(dec_b_drift.drifted_models, ["rgw_olh"])

            #    (b) After post-merge sync advances rgw_olh watermark to sha1, PR B is STILL
            #        blocked by STALE_BASE (cannot land on stale sha0 clean review!)
            save_baseline(
                {
                    "repo": "ceph/ceph",
                    "branch": "main",
                    "models": {
                        "rgw_olh": {"synced_commit": sha1},
                        "cephfs_rados_fsync": {"synced_commit": sha1},
                    },
                },
                bpath,
            )
            dec_b_stale = evaluate_merge_gate(
                72101, current_main_sha=sha1, queue_path=qpath, baseline_path=bpath,
                ceph_repo=ceph, target_ref="HEAD", octostrange_root=octo,
            )
            self.assertFalse(dec_b_stale.allowed)
            self.assertEqual(dec_b_stale.status, "STALE_BASE")

            #    (c) Fresh head-of-queue verification runs on sha1 -> NOW READY_TO_MERGE!
            called.clear()
            decs2 = verify_queue_head(
                ceph_repo=ceph, target_ref="HEAD", queue_path=qpath, baseline_path=bpath,
                octostrange_root=octo, verifier=mock_verify,
            )
            by_pr2 = {d.pr: d for d in decs2}
            self.assertIn((72101, sha1), called)
            self.assertTrue(by_pr2[72101].allowed)
            self.assertEqual(by_pr2[72101].status, "READY_TO_MERGE")

            #    (d) New commit pushed to PR B immediately revokes READY_TO_MERGE -> STALE_HEAD
            dec_b_push = evaluate_merge_gate(
                72101, current_main_sha=sha1, current_head_sha="bbbb9999",
                queue_path=qpath, baseline_path=bpath,
                ceph_repo=ceph, target_ref="HEAD", octostrange_root=octo,
            )
            self.assertFalse(dec_b_push.allowed)
            self.assertEqual(dec_b_push.status, "STALE_HEAD")


if __name__ == "__main__":
    unittest.main()
