"""Command-line entry point for OctoStrange (`./octostrange`)."""

from __future__ import annotations

import argparse
from dataclasses import asdict
import json
from pathlib import Path
import sys

from .agent import AgentOptions, run_cegar_agent
from .backends import SUPPORTED_BACKENDS, BackendConfig, check_backend_available
from .classifier import classify_pr
from .config import REPO_ROOT, load_config
from .queue import (
    DEFAULT_QUEUE_PATH,
    complete_pr,
    enqueue_pr_from_github,
    evaluate_merge_gate,
    queue_status,
    render_queue_markdown,
    verify_queue_head,
)
from .report import render_markdown_report
from .replay import (
    DEFAULT_REPLAY_PATH,
    load_replay_cases,
    render_replay_markdown,
    run_replay,
)
from .runner import (
    find_expect_coverage_gaps,
    find_prefix_collisions,
    run_model,
)
from .siblings import RULE_REGISTRY, run_sibling_checks
from .sync import (
    DEFAULT_BASELINE_PATH,
    SyncOptions,
    check_baseline_freshness,
    render_freshness_markdown,
    resolve_git_ref,
    run_sync,
)
from .syncpoint import render_witness_markdown, verify_witness
from .trace import find_counterexample_traces, parse_trace_file, render_trace_markdown
from .vstart import (
    VstartConfig,
    apply_pr_patches,
    build_targets,
    check_build_dir_compat,
    ensure_worktree,
    run_repro_script,
    stop_vstart,
)


def cmd_classify(args: argparse.Namespace) -> int:
    cfg = load_config(Path(args.config) if args.config else None)
    results = []
    for pr_num in args.prs:
        cls, _diff = classify_pr(
            pr_num, cfg, repo=args.repo, check_cluster=not args.no_cluster
        )
        if args.json:
            results.append(asdict(cls))
        else:
            print(render_markdown_report(cls))
    if args.json:
        print(json.dumps(results, indent=2))
    return 0


def cmd_siblings(args: argparse.Namespace) -> int:
    cfg = load_config(Path(args.config) if args.config else None)
    ceph_root = Path(args.ceph).resolve()
    diff_text = ""
    if args.pr:
        cls, diff_text = classify_pr(args.pr, cfg, repo=args.repo, check_cluster=False)
        rule_ids = list(RULE_REGISTRY.keys()) if args.all_rules else cls.sibling_rules
    else:
        rule_ids = list(RULE_REGISTRY.keys())

    findings = run_sibling_checks(rule_ids, ceph_root, diff_text=diff_text)
    if args.json:
        print(json.dumps([asdict(f) for f in findings], indent=2))
    else:
        if not findings:
            print(f"No findings across rules: {', '.join(rule_ids) or '(none)'}")
        for f in findings:
            print(f"[{f.severity.upper()}] {f.rule_id}  {f.path}:{f.line} ({f.function})")
            print(f"    {f.message}")
    return 1 if findings and args.fail_on_findings else 0


def cmd_run(args: argparse.Namespace) -> int:
    prefixes = [p for p in args.prefix.split(",") if p] if args.prefix else None
    outcomes = run_model(
        args.model,
        prefixes=prefixes,
        schedules=args.schedules,
        jobs=args.jobs,
        scheduler=args.scheduler,
        check_collisions=not args.no_collision_check,
    )
    bad = sum(1 for o in outcomes if o.status != "ok")
    if args.json:
        print(json.dumps([asdict(o) for o in outcomes], indent=2))
    else:
        for o in outcomes:
            print(f"{o.test_case:<36s} {o.got:<9s} {o.status:<13s} {o.error_log}")
        print(f"\nSummary: {len(outcomes) - bad}/{len(outcomes)} ok")
    return 1 if bad else 0


def cmd_check_names(args: argparse.Namespace) -> int:
    models = args.models or [
        p.name for p in sorted(REPO_ROOT.iterdir())
        if p.is_dir() and (p / "expect.txt").is_file()
    ]
    failed = False
    for m in models:
        mdir = REPO_ROOT / m
        collisions = find_prefix_collisions(mdir)
        miss_exp, miss_ptst = find_expect_coverage_gaps(mdir)
        if collisions or miss_exp or miss_ptst:
            failed = True
            print(f"[FAIL] {m}:")
            for a, b in collisions:
                print(f"  prefix collision: {a} -> {b}")
            for tc in miss_exp:
                print(f"  missing from expect.txt: {tc}")
            for tc in miss_ptst:
                print(f"  in expect.txt but not declared in PTst/: {tc}")
        else:
            print(f"[OK]   {m}: 0 prefix collisions, expect.txt matches PTst/")
    return 1 if failed else 0


def cmd_trace(args: argparse.Namespace) -> int:
    target = Path(args.target)
    if target.is_file():
        trace_path = target
    elif args.test_case:
        traces = find_counterexample_traces(REPO_ROOT / args.target, args.test_case)
        if not traces:
            print(f"No counterexample trace found for {args.target}/{args.test_case}", file=sys.stderr)
            return 1
        trace_path = traces[0]
    else:
        print(f"Not a trace file (or pass --test-case <tc> with model name): {args.target}", file=sys.stderr)
        return 1

    summary = parse_trace_file(trace_path)
    if args.json:
        print(json.dumps(summary.to_dict(), indent=2))
    else:
        print(
            render_trace_markdown(
                summary,
                max_steps=args.max_steps,
                include_replies=not args.no_replies,
            )
        )
    return 0


def cmd_triage(args: argparse.Namespace) -> int:
    cfg = load_config(Path(args.config) if args.config else None)
    cls, diff_text = classify_pr(
        args.pr, cfg, repo=args.repo, check_cluster=not args.no_cluster
    )
    findings = None
    if args.ceph:
        ceph_root = Path(args.ceph).resolve()
        findings = run_sibling_checks(cls.sibling_rules, ceph_root, diff_text=diff_text)
    elif cls.sibling_rules:
        findings = run_sibling_checks(cls.sibling_rules, Path("/nonexistent"), diff_text=diff_text)

    p_runs = {}
    if args.run_p and cls.models:
        for model_name, prefixes in cls.models.items():
            p_runs[model_name] = run_model(
                model_name,
                prefixes=prefixes,
                schedules=args.schedules,
                jobs=args.jobs,
            )

    print(render_markdown_report(cls, findings=findings, p_runs=p_runs or None))
    return 0


def _make_vstart_cfg(args: argparse.Namespace) -> VstartConfig:
    return VstartConfig(
        ceph_repo=Path(args.ceph).resolve(),
        worktree_dir=Path(args.worktree).resolve() if args.worktree else None,
        build_dir=Path(args.build_dir).resolve() if args.build_dir else None,
        rgw_port=getattr(args, "port", 8000),
        jobs=getattr(args, "jobs", 8),
        base_ref=getattr(args, "base_ref", "") or "",
        crimson=bool(getattr(args, "crimson", False)),
        objectstore=getattr(args, "store", "") or "",
        num_osds=getattr(args, "osds", None),
        num_rgws=getattr(args, "rgw", None),
        crimson_smp=getattr(args, "crimson_smp", 1),
        reactor_backend=getattr(args, "reactor_backend", "epoll"),
        seastore_device_size=getattr(args, "seastore_device_size", 8589934592),
    )


def cmd_vstart(args: argparse.Namespace) -> int:
    vcfg = _make_vstart_cfg(args)
    action = args.vstart_cmd

    if action == "prep":
        branch = args.branch or (f"octostrange/pr-{args.pr}" if args.pr else "octostrange/work")
        wt = ensure_worktree(vcfg, branch, fetch_remote=args.fetch)
        print(f"Worktree ready: {wt}")
        compat = check_build_dir_compat(vcfg)
        print(f"Build dir ({compat.status}): {compat.message}")
        prs = ([args.pr] if args.pr else []) + list(args.cluster_pr or [])
        if prs:
            res = apply_pr_patches(
                wt,
                prs,
                repo=args.repo or "ceph/ceph",
                extra_patches=[Path(p) for p in (args.patch or [])],
            )
            if not res.ok:
                print(f"Patch apply failed at {res.failed_item}:\n{res.error}", file=sys.stderr)
                return 1
            print(f"Applied PRs: {res.applied_prs}")
        return 0

    if action == "build":
        res = build_targets(
            vcfg,
            targets=args.target or None,
            configure_if_missing=args.configure,
            log_path=Path(args.log) if args.log else None,
        )
        if not res.ok:
            print(f"Build failed ({res.elapsed_sec}s):\n{res.error_tail}", file=sys.stderr)
            return 1
        print(f"Built {', '.join(res.targets)} in {res.elapsed_sec}s")
        return 0

    if action == "run":
        if args.build:
            bres = build_targets(vcfg, configure_if_missing=args.configure)
            if not bres.ok:
                print(f"Build failed:\n{bres.error_tail}", file=sys.stderr)
                return 1
        rres = run_repro_script(
            vcfg,
            Path(args.script).resolve(),
            rgw_conf_extra=args.rgw_conf or None,
            timeout_sec=args.timeout,
            keep_running=args.keep_running,
            log_dir=Path(args.log_dir).resolve() if args.log_dir else None,
            sync_plan=Path(args.sync_plan).resolve() if args.sync_plan else None,
            sync_dir=Path(args.sync_dir).resolve() if getattr(args, "sync_dir", None) else None,
        )
        if args.json:
            print(json.dumps(rres.to_dict(), indent=2))
        else:
            print(f"Verdict: {rres.verdict} (exit={rres.exit_code}, {rres.elapsed_sec}s)")
            if rres.summary:
                print(f"Summary: {rres.summary}")
            if rres.soundness_note:
                print(f"Soundness: {rres.soundness_note}")
            if rres.log_path:
                print(f"Log: {rres.log_path}")
        return 0 if rres.verdict in ("REPRODUCED", "HELD_MODEL_SPURIOUS") else 1

    if action == "stop":
        stop_vstart(vcfg)
        print("Stopped vstart daemons.")
        return 0

    return 1


def cmd_witness(args: argparse.Namespace) -> int:
    report = verify_witness(Path(args.plan).resolve(), Path(args.witness).resolve())
    if args.json:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(render_witness_markdown(report))
    return 0 if report.soundness_verdict in ("ENFORCED", "LOCK_BLOCKED") else 1


def cmd_backends(_args: argparse.Namespace) -> int:
    for name in SUPPORTED_BACKENDS:
        avail, detail = check_backend_available(BackendConfig(backend=name))
        mark = "OK  " if avail else "MISS"
        print(f"[{mark}] {name:<10s} {detail}")
    return 0


def cmd_agent(args: argparse.Namespace) -> int:
    bcfg = BackendConfig(
        backend=args.backend,
        model=args.model or "",
        effort=args.effort or "",
        auto_approve=args.auto_approve,
        timeout_sec=args.backend_timeout,
        cmd_template=args.agent_cmd or "",
        max_turns=args.max_turns,
        max_cost=args.max_cost,
        extra_args=args.backend_arg or [],
    )
    opts = AgentOptions(
        pr_number=args.pr,
        repo=args.repo or "ceph/ceph",
        config_path=Path(args.config) if args.config else None,
        ceph_repo=Path(args.ceph).resolve() if args.ceph else None,
        ceph_worktree=Path(args.worktree).resolve() if args.worktree else None,
        ceph_build_dir=Path(args.build_dir).resolve() if args.build_dir else None,
        rgw_port=args.port,
        cluster_prs=list(args.cluster_pr or []),
        backend_cfg=bcfg,
        max_iters=args.max_iters,
        schedules_fast=args.schedules_fast,
        schedules_deep=args.schedules_deep,
        jobs=args.jobs,
        scheduler=args.scheduler,
        no_vstart=args.no_vstart,
        no_cluster=args.no_cluster,
        in_place_models=args.in_place,
        force=args.force,
        resume=args.resume,
        run_dir=Path(args.run_dir).resolve() if args.run_dir else None,
    )
    state = run_cegar_agent(opts)
    if args.json:
        print(json.dumps(state, indent=2))
    else:
        print(f"PR #{state['pr_number']} | Verdict: {state.get('final_verdict')} | Phase: {state.get('phase')} | Iter: {state.get('iteration')}/{state.get('max_iters')}")
        if state.get("status") == "waiting_for_manual":
            print(f"\nManual handoff ready:")
            print(f"  Prompt file : {state['waiting_prompt']}")
            print(f"  Verdict file: {state['waiting_verdict_file']}")
            print(f"\nRun that prompt in your interactive session (agy/claude/codex/bobshell), then resume:")
            print(f"  ./octostrange agent {state['pr_number']} --backend manual --resume" + (f" --ceph {args.ceph}" if args.ceph else ""))
        else:
            rdir = opts.run_dir or (REPO_ROOT / ".octostrange" / "runs" / f"pr-{state['pr_number']}")
            print(f"  Review draft: {rdir / 'review-draft.md'}")
            print(f"  State JSON  : {rdir / 'state.json'}")
    return 0 if state.get("final_verdict") != "FAILED" else 1


def cmd_baseline_check(args: argparse.Namespace) -> int:
    ceph_repo = Path(args.ceph).resolve()
    cfg = load_config(Path(args.config) if args.config else None)
    models = [m for m in args.models.split(",") if m] if args.models else None
    freshness = check_baseline_freshness(
        ceph_repo=ceph_repo,
        models=models,
        cfg=cfg,
        octostrange_root=REPO_ROOT,
        baseline_path=Path(args.baseline) if args.baseline else DEFAULT_BASELINE_PATH,
        target_ref=args.ref,
        max_commits=args.max_commits,
    )
    if args.json:
        print(json.dumps([asdict(f) for f in freshness], indent=2))
    else:
        print(render_freshness_markdown(freshness))
    has_drift = any(f.needs_model_update for f in freshness)
    return 2 if (args.fail_on_drift and has_drift) else 0


def cmd_sync(args: argparse.Namespace) -> int:
    bcfg = BackendConfig(
        backend=args.backend,
        model=args.model_llm,
        effort=args.effort,
        auto_approve=args.auto_approve,
        timeout_sec=args.backend_timeout,
        cmd_template=args.agent_cmd,
        max_turns=args.max_turns,
        max_cost=args.max_cost,
        extra_args=args.backend_arg or [],
    )
    models = [m for m in args.models.split(",") if m] if args.models else None
    opts = SyncOptions(
        ceph_repo=Path(args.ceph).resolve(),
        target_ref=args.ref,
        since_sha=args.since,
        models=models,
        pr_filter=args.pr,
        check_only=args.check_only,
        fast_forward_only=args.fast_forward_only,
        backend_cfg=bcfg,
        schedules=args.schedules,
        jobs=args.jobs,
        scheduler=args.scheduler,
        open_pr=args.open_pr,
        octostrange_root=REPO_ROOT,
        baseline_path=Path(args.baseline) if args.baseline else DEFAULT_BASELINE_PATH,
        config_path=Path(args.config) if args.config else None,
        max_commits=args.max_commits,
    )
    outcomes = run_sync(opts)
    if args.json:
        print(json.dumps([asdict(o) for o in outcomes], indent=2))
    else:
        for o in outcomes:
            prs = f" prs={o.relevant_prs}" if o.relevant_prs else ""
            fp = f" fast_path={o.fast_path_prs}" if o.fast_path_prs else ""
            print(
                f"[{o.action.upper()}] {o.model}: "
                f"{o.old_commit[:12]} -> {o.new_commit[:12]}{prs}{fp}"
            )
            if o.notes:
                print(f"    {o.notes}")
            if o.alert_report_path:
                print(f"    regression report: {o.alert_report_path}")
    if any(o.action in ("regression_detected", "error") for o in outcomes):
        return 1
    if args.fail_on_drift and any(o.action == "drift_detected" for o in outcomes):
        return 2
    return 0


def cmd_replay(args: argparse.Namespace) -> int:
    cases = load_replay_cases(Path(args.cases_file) if args.cases_file else DEFAULT_REPLAY_PATH)
    if args.only:
        wanted = {x.strip() for x in args.only.split(",") if x.strip()}
        cases = [
            c for c in cases
            if c.id in wanted or str(c.pr) in wanted or any(c.id.startswith(w) for w in wanted)
        ]
    results = run_replay(
        cases,
        ceph_repo=Path(args.ceph).resolve() if args.ceph else None,
        schedules=args.schedules,
        jobs=args.jobs,
        scheduler=args.scheduler,
        octostrange_root=REPO_ROOT,
        config_path=Path(args.config) if args.config else None,
        skip_pcheck=args.triage_only,
    )
    if args.json:
        print(json.dumps([r.to_dict() for r in results], indent=2))
    else:
        print(render_replay_markdown(results))
    return 0 if all(r.passed for r in results) else 1


def cmd_queue(args: argparse.Namespace) -> int:
    qpath = Path(args.queue) if getattr(args, "queue", None) else DEFAULT_QUEUE_PATH
    bpath = Path(args.baseline) if getattr(args, "baseline", None) else DEFAULT_BASELINE_PATH
    ceph_repo = Path(args.ceph).resolve() if getattr(args, "ceph", None) else None

    if args.queue_cmd == "enqueue":
        action, entry = enqueue_pr_from_github(
            args.pr,
            ceph_repo=ceph_repo,
            target_ref=args.ref,
            queue_path=qpath,
            config_path=Path(args.config) if args.config else None,
            repo=args.repo,
        )
        if args.json:
            print(json.dumps({"action": action, "entry": entry.to_dict()}, indent=2))
        else:
            print(f"[{action}] PR #{entry.pr} risk={entry.risk} models={entry.models} domains={entry.domains}")
        return 0

    if args.queue_cmd == "status":
        main_sha = resolve_git_ref(ceph_repo, args.ref) if ceph_repo else (args.main_sha or "")
        decs = queue_status(
            current_main_sha=main_sha,
            queue_path=qpath,
            baseline_path=bpath,
            ceph_repo=ceph_repo,
            target_ref=args.ref,
            octostrange_root=REPO_ROOT,
        )
        if args.json:
            print(json.dumps([d.to_dict() for d in decs], indent=2))
        else:
            print(render_queue_markdown(decs))
        return 0

    if args.queue_cmd == "check":
        main_sha = resolve_git_ref(ceph_repo, args.ref) if ceph_repo else (args.main_sha or "")
        dec = evaluate_merge_gate(
            args.pr,
            current_main_sha=main_sha,
            current_head_sha=args.head_sha,
            queue_path=qpath,
            baseline_path=bpath,
            ceph_repo=ceph_repo,
            target_ref=args.ref,
            octostrange_root=REPO_ROOT,
        )
        if args.json:
            print(json.dumps(dec.to_dict(), indent=2))
        else:
            tag = "ALLOW" if dec.allowed else "BLOCK"
            print(f"[{tag}:{dec.status}] PR #{dec.pr}: {dec.reason}")
        return 0 if dec.allowed else 2

    if args.queue_cmd == "verify-head":
        bcfg = BackendConfig(
            backend=args.backend,
            model=args.model_llm,
            effort=args.effort,
            auto_approve=args.auto_approve,
            timeout_sec=args.backend_timeout,
            cmd_template=args.agent_cmd,
            max_turns=args.max_turns,
            max_cost=args.max_cost,
            extra_args=args.backend_arg or [],
        )
        decs = verify_queue_head(
            ceph_repo=ceph_repo,
            target_ref=args.ref,
            queue_path=qpath,
            baseline_path=bpath,
            octostrange_root=REPO_ROOT,
            backend_cfg=bcfg,
            schedules_fast=args.schedules_fast,
            schedules_deep=args.schedules_deep,
            jobs=args.jobs,
            no_vstart=args.no_vstart,
            dry_run=args.dry_run,
        )
        if args.json:
            print(json.dumps([d.to_dict() for d in decs], indent=2))
        else:
            print(render_queue_markdown(decs))
        return 0 if all(d.status in ("READY_TO_MERGE", "WAITING_BEHIND") for d in decs) else 2

    if args.queue_cmd == "complete":
        merged, inv = complete_pr(args.pr, merge_sha=args.merge_sha, queue_path=qpath)
        if args.json:
            print(json.dumps({"merged": merged.to_dict(), "invalidated_prs": inv}, indent=2))
        else:
            print(f"[MERGED] PR #{merged.pr} ({args.merge_sha[:10]}); invalidated overlapping queued PRs: {inv}")
        return 0

    return 2


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="octostrange",
        description="OctoStrange — CEGAR formal verification & PR triage for Ceph RGW",
    )
    p.add_argument("--config", help="Path to classifier.yaml")
    p.add_argument("--repo", help="GitHub repository (default: ceph/ceph)")
    sub = p.add_subparsers(dest="cmd", required=True)

    # classify
    pc = sub.add_parser("classify", help="Classify one or more PRs and find open-PR cluster overlaps")
    pc.add_argument("prs", type=int, nargs="+", help="GitHub PR number(s)")
    pc.add_argument("--no-cluster", action="store_true", help="Skip querying open PRs for cluster overlap")
    pc.add_argument("--json", action="store_true", help="Emit JSON")
    pc.set_defaults(func=cmd_classify)

    # siblings
    ps = sub.add_parser("siblings", help="Run sibling-site and C++ lifetime invariant checks")
    ps.add_argument("--pr", type=int, help="Optional PR number (selects matching rules + inspects PR diff)")
    ps.add_argument("--ceph", required=True, help="Path to local Ceph checkout")
    ps.add_argument("--all-rules", action="store_true", help="Run all sibling rules regardless of PR domain")
    ps.add_argument("--fail-on-findings", action="store_true", help="Exit 1 if any findings are reported")
    ps.add_argument("--json", action="store_true", help="Emit JSON")
    ps.set_defaults(func=cmd_siblings)

    # run
    prun = sub.add_parser("run", help="Compile and check a P formal model against expect.txt")
    prun.add_argument("model", help="Model directory name (e.g., rgw_overwrite, rgw_olh, rgw_iam_sts)")
    prun.add_argument("--prefix", help="Comma-separated test case name prefixes to filter")
    prun.add_argument("--schedules", type=int, default=20000, help="Schedules per test case (default: 20000)")
    prun.add_argument("--jobs", type=int, default=8, help="Parallel worker processes (default: 8)")
    prun.add_argument("--scheduler", choices=["pct", "random", "pos"], default="pct")
    prun.add_argument("--no-collision-check", action="store_true", help="Skip P -tc prefix collision check")
    prun.add_argument("--json", action="store_true", help="Emit JSON")
    prun.set_defaults(func=cmd_run)

    # check-names
    pcn = sub.add_parser("check-names", help="Check P test-case prefix collisions and expect.txt coverage")
    pcn.add_argument("models", nargs="*", help="Model directories to verify (default: all)")
    pcn.set_defaults(func=cmd_check_names)

    # trace
    ptr = sub.add_parser("trace", help="Parse and format a P counterexample trace into a compact timeline")
    ptr.add_argument("target", help="Path to a PChecker *_0_0.txt file, OR a model name with --test-case")
    ptr.add_argument("--test-case", help="Test case name when target is a model directory name")
    ptr.add_argument("--max-steps", type=int, default=80, help="Maximum timeline steps to display")
    ptr.add_argument("--no-replies", action="store_true", help="Omit Store->Rgw reply lines for brevity")
    ptr.add_argument("--json", action="store_true", help="Emit JSON")
    ptr.set_defaults(func=cmd_trace)

    # triage
    pt = sub.add_parser("triage", help="Full static PR triage: classify + cluster overlap + sibling audit + optional P run")
    pt.add_argument("pr", type=int, help="GitHub PR number")
    pt.add_argument("--ceph", help="Optional path to local Ceph checkout for full sibling sweep")
    pt.add_argument("--no-cluster", action="store_true", help="Skip open-PR cluster overlap lookup")
    pt.add_argument("--run-p", action="store_true", help="Also run matching P model test cases")
    pt.add_argument("--schedules", type=int, default=5000, help="P schedules per test case (default: 5000)")
    pt.add_argument("--jobs", type=int, default=8, help="Parallel P jobs (default: 8)")
    pt.set_defaults(func=cmd_triage)

    # vstart
    pv = sub.add_parser("vstart", help="Manage persistent Ceph worktree, incremental build, and vstart repro runs")
    vsub = pv.add_subparsers(dest="vstart_cmd", required=True)

    def _add_vstart_common(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--ceph", required=True, help="Path to local persistent Ceph git checkout")
        sp.add_argument("--worktree", help="Persistent worktree path (default: <ceph>-octostrange)")
        sp.add_argument("--build-dir", help="Persistent build directory (default: <worktree>/build)")
        sp.add_argument("--jobs", type=int, default=8, help="Parallel build jobs (default: 8)")
        sp.add_argument("--base-ref", help="Base git ref (default: origin/main -> main -> HEAD)")
        sp.add_argument("--crimson", action="store_true", help="Use crimson-osd (Seastar) instead of classic ceph-osd")
        sp.add_argument(
            "--store",
            choices=["seastore", "cyanstore", "bluestore"],
            help="OSD objectstore backend (default: seastore with --crimson, bluestore otherwise)",
        )
        sp.add_argument("--osds", type=int, help="Number of OSDs (default: 3 with --crimson, 1 otherwise)")
        sp.add_argument("--rgw", type=int, help="Number of RGW daemons (default: 0 with --crimson, 1 otherwise)")
        sp.add_argument("--crimson-smp", type=int, default=1, help="Seastar cores per crimson-osd (default: 1)")
        sp.add_argument(
            "--reactor-backend",
            default="epoll",
            help="Seastar reactor backend for --crimson (default: epoll)",
        )
        sp.add_argument(
            "--seastore-device-size",
            type=int,
            default=8589934592,
            help="Sparse SeaStore device size in bytes (default: 8 GiB)",
        )

    pvp = vsub.add_parser("prep", help="Create/reset persistent Ceph worktree and apply PR patch(es)")
    _add_vstart_common(pvp)
    pvp.add_argument("--pr", type=int, help="Primary GitHub PR number to apply")
    pvp.add_argument("--cluster-pr", type=int, action="append", help="Additional cluster PR(s) to stack")
    pvp.add_argument("--patch", action="append", help="Optional extra local .patch/.diff file(s)")
    pvp.add_argument("--branch", help="Worktree branch name")
    pvp.add_argument("--fetch", action="store_true", help="Fetch origin/main before resetting worktree")
    pvp.set_defaults(func=cmd_vstart)

    pvb = vsub.add_parser("build", help="Incrementally build radosgw / affected targets in the worktree build dir")
    _add_vstart_common(pvb)
    pvb.add_argument("--target", action="append", help="Explicit ninja/cmake build target(s)")
    pvb.add_argument("--configure", action="store_true", help="Run ./do_cmake.sh if CMakeCache.txt is missing")
    pvb.add_argument("--log", help="Write build output to this log file")
    pvb.set_defaults(func=cmd_vstart)

    pvr = vsub.add_parser("run", help="Boot vstart, run a reproducer script, collect verdict, and tear down")
    _add_vstart_common(pvr)
    pvr.add_argument("--script", required=True, help="Reproducer script (.py or executable)")
    pvr.add_argument("--port", type=int, default=8000, help="RGW beast port (default: 8000)")
    pvr.add_argument("--rgw-conf", "--extra-conf", dest="rgw_conf", action="append", help="Extra vstart -o 'key = val' option(s)")
    pvr.add_argument("--build", action="store_true", help="Run incremental build before starting vstart")
    pvr.add_argument("--configure", action="store_true", help="Run ./do_cmake.sh if CMakeCache.txt is missing")
    pvr.add_argument("--timeout", type=int, default=300, help="Repro script timeout in seconds (default: 300)")
    pvr.add_argument("--keep-running", action="store_true", help="Leave vstart running after script exits")
    pvr.add_argument("--log-dir", help="Directory for vstart/repro logs and verdict JSON")
    pvr.add_argument("--sync-plan", help="Deterministic SyncPoint latch/fault plan file (enables witness soundness gate)")
    pvr.add_argument("--sync-dir", help="Shared directory for cross-process / cross-OSD SyncPoint signals")
    pvr.add_argument("--json", action="store_true", help="Emit JSON")
    pvr.set_defaults(func=cmd_vstart)

    pvs = vsub.add_parser("stop", help="Stop vstart daemons in the worktree build dir")
    _add_vstart_common(pvs)
    pvs.set_defaults(func=cmd_vstart)

    # witness
    pw = sub.add_parser("witness", help="Verify a SyncPoint witness JSONL log against a latch plan")
    pw.add_argument("plan", help="Path to SyncPoint .plan file")
    pw.add_argument("witness", help="Path to witness .jsonl file")
    pw.add_argument("--json", action="store_true", help="Emit JSON")
    pw.set_defaults(func=cmd_witness)

    # backends
    pb = sub.add_parser("backends", help="Check availability of supported coding-agent backends")
    pb.set_defaults(func=cmd_backends)

    # agent (CEGAR loop)
    pa = sub.add_parser("agent", help="Run the closed-loop CEGAR verification agent on a Ceph PR")
    pa.add_argument("pr", type=int, help="GitHub PR number to analyze")
    pa.add_argument(
        "--backend",
        choices=list(SUPPORTED_BACKENDS),
        default="agy",
        help="Coding agent backend: agy | claude | codex | bobshell | cmd | manual (default: agy)",
    )
    pa.add_argument("--ceph", help="Path to local persistent Ceph git checkout (enables sibling sweep + vstart repro)")
    pa.add_argument("--worktree", help="Persistent Ceph worktree path (default: <ceph>-octostrange)")
    pa.add_argument("--build-dir", help="Persistent Ceph build dir (default: <worktree>/build)")
    pa.add_argument("--port", type=int, default=8000, help="RGW beast port for vstart (default: 8000)")
    pa.add_argument("--cluster-pr", type=int, action="append", help="Additional overlapping PR(s) to test together")
    pa.add_argument("--max-iters", type=int, default=3, help="Max CEGAR refine-and-recheck iterations (default: 3)")
    pa.add_argument("--schedules-fast", type=int, default=2000, help="Fast P schedule pass (default: 2000)")
    pa.add_argument("--schedules-deep", type=int, default=20000, help="Deep P schedule pass (default: 20000)")
    pa.add_argument("--jobs", type=int, default=8, help="Parallel P / ninja jobs (default: 8)")
    pa.add_argument("--scheduler", choices=["pct", "random", "pos"], default="pct")
    pa.add_argument("--no-vstart", action="store_true", help="Skip live vstart repro (model + static verification only)")
    pa.add_argument("--no-cluster", action="store_true", help="Skip querying GitHub for overlapping open PRs")
    pa.add_argument("--in-place", action="store_true", help="Edit P models in-place instead of an isolated git worktree")
    pa.add_argument("--force", action="store_true", help="Run CEGAR loop even if PR does not match high-risk domains")
    pa.add_argument("--resume", action="store_true", help="Resume an interrupted or manual-mode CEGAR run")
    pa.add_argument("--run-dir", help="Override run directory (default: .octostrange/runs/pr-<N>)")
    pa.add_argument("--model", help="LLM model override passed to the coding-agent backend")
    pa.add_argument("--effort", help="Reasoning effort override (for agy)")
    pa.add_argument("--auto-approve", action="store_true", help="Enable non-interactive full tool execution in backend")
    pa.add_argument("--backend-timeout", type=int, default=1800, help="Per-phase backend timeout in seconds (default: 1800)")
    pa.add_argument("--agent-cmd", help="Custom shell command template for --backend cmd")
    pa.add_argument("--max-turns", type=int, help="Max turns override (for bobshell)")
    pa.add_argument("--max-cost", type=float, help="Max spend override (for bobshell)")
    pa.add_argument("--backend-arg", action="append", help="Extra raw CLI flag(s) forwarded to backend")
    pa.add_argument("--json", action="store_true", help="Emit final state JSON")
    pa.set_defaults(func=cmd_agent)

    # baseline-check
    pbc = sub.add_parser(
        "baseline-check",
        help="Check whether baseline.yaml watermarks are behind ceph/ceph main",
    )
    pbc.add_argument("--ceph", required=True, help="Path to local Ceph git checkout")
    pbc.add_argument("--ref", default="origin/main", help="Target git ref in Ceph repo (default: origin/main)")
    pbc.add_argument("--models", help="Comma-separated subset of models to check")
    pbc.add_argument("--baseline", help="Override baseline.yaml path")
    pbc.add_argument("--max-commits", type=int, default=200, help="Max commits to scan (default: 200)")
    pbc.add_argument("--fail-on-drift", action="store_true", help="Exit 2 if relevant drift is detected")
    pbc.add_argument("--json", action="store_true", help="Emit JSON")
    pbc.set_defaults(func=cmd_baseline_check)

    # sync (post-merge model co-evolution)
    psy = sub.add_parser(
        "sync",
        help="Synchronize P models with newly merged ceph/ceph main commits (post-merge co-evolution)",
    )
    psy.add_argument("--ceph", required=True, help="Path to local Ceph git checkout")
    psy.add_argument("--ref", default="origin/main", help="Target git ref in Ceph repo (default: origin/main)")
    psy.add_argument("--since", help="Override starting commit SHA instead of baseline.yaml")
    psy.add_argument("--models", help="Comma-separated subset of models to sync")
    psy.add_argument("--pr", type=int, help="Only sync a specific merged PR number")
    psy.add_argument("--check-only", action="store_true", help="Dry run: detect drift without modifying files")
    psy.add_argument("--fast-forward-only", action="store_true", help="Fast-forward irrelevant commits only; do not invoke an agent")
    psy.add_argument("--fail-on-drift", action="store_true", help="Exit 2 if relevant drift remains unsynced")
    psy.add_argument("--open-pr", action="store_true", help="Open a sync PR against OctoStrange after gate passes")
    psy.add_argument(
        "--backend",
        choices=list(SUPPORTED_BACKENDS),
        default="manual",
        help="Coding agent backend for relevant merges (default: manual)",
    )
    psy.add_argument("--schedules", type=int, default=5000, help="Schedules per test for sync gate (default: 5000)")
    psy.add_argument("--jobs", type=int, default=8, help="Parallel P jobs (default: 8)")
    psy.add_argument("--scheduler", choices=["pct", "random", "pos"], default="pct")
    psy.add_argument("--baseline", help="Override baseline.yaml path")
    psy.add_argument("--max-commits", type=int, default=200, help="Max commits to scan (default: 200)")
    psy.add_argument("--model-llm", help="LLM model override passed to the coding-agent backend")
    psy.add_argument("--effort", help="Reasoning effort override (for agy)")
    psy.add_argument("--auto-approve", action="store_true", help="Enable non-interactive tool execution in backend")
    psy.add_argument("--backend-timeout", type=int, default=1800, help="Backend timeout in seconds (default: 1800)")
    psy.add_argument("--agent-cmd", help="Custom shell command template for --backend cmd")
    psy.add_argument("--max-turns", type=int, help="Max turns override (for bobshell)")
    psy.add_argument("--max-cost", type=float, help="Max spend override (for bobshell)")
    psy.add_argument("--backend-arg", action="append", help="Extra raw CLI flag(s) forwarded to backend")
    psy.add_argument("--json", action="store_true", help="Emit JSON")
    psy.set_defaults(func=cmd_sync)

    # replay (historical pre-merge -> post-merge regression replay)
    prp = sub.add_parser(
        "replay",
        help="Replay historical bug-introducing Ceph merges (M^1 -> M) to verify regression detection",
    )
    prp.add_argument("--ceph", help="Path to local Ceph git checkout (verifies real git diff M^1..M triage + anchors)")
    prp.add_argument("--cases-file", help="Path to replay_cases.yaml (default: repo replay_cases.yaml)")
    prp.add_argument("--only", help="Comma-separated case IDs, prefixes, or PR numbers to replay")
    prp.add_argument("--schedules", type=int, default=5000, help="Schedules per P test (default: 5000)")
    prp.add_argument("--jobs", type=int, default=8, help="Parallel P jobs (default: 8)")
    prp.add_argument("--scheduler", choices=["pct", "random", "pos"], default="pct")
    prp.add_argument("--triage-only", action="store_true", help="Only run git diff classifier + anchor routing (skip p check)")
    prp.add_argument("--json", action="store_true", help="Emit JSON")
    prp.set_defaults(func=cmd_replay)

    # queue (risk-gated serializing merge queue with head-of-queue freshness gate)
    pq = sub.add_parser(
        "queue",
        help="Risk-gated serializing merge queue requiring fresh head-of-queue clean review",
    )
    pq.add_argument("--queue", help="Path to queue.yaml (default: repo queue.yaml)")
    pq.add_argument("--baseline", help="Override baseline.yaml path")
    qsub = pq.add_subparsers(dest="queue_cmd", required=True)

    pq_enq = qsub.add_parser("enqueue", help="Classify and enqueue a high/critical-risk PR")
    pq_enq.add_argument("pr", type=int, help="GitHub PR number")
    pq_enq.add_argument("--ceph", help="Path to local Ceph git checkout")
    pq_enq.add_argument("--ref", default="origin/main")
    pq_enq.add_argument("--json", action="store_true")
    pq_enq.set_defaults(func=cmd_queue)

    pq_st = qsub.add_parser("status", help="Show queued PRs, serialization blocks, and freshness")
    pq_st.add_argument("--ceph", help="Path to local Ceph git checkout")
    pq_st.add_argument("--ref", default="origin/main")
    pq_st.add_argument("--main-sha", help="Explicit main SHA if --ceph not provided")
    pq_st.add_argument("--json", action="store_true")
    pq_st.set_defaults(func=cmd_queue)

    pq_chk = qsub.add_parser("check", help="Strict CI merge gate: exit 0 only if READY_TO_MERGE at queue head")
    pq_chk.add_argument("pr", type=int, help="GitHub PR number")
    pq_chk.add_argument("--ceph", help="Path to local Ceph git checkout")
    pq_chk.add_argument("--ref", default="origin/main")
    pq_chk.add_argument("--main-sha", help="Explicit main SHA if --ceph not provided")
    pq_chk.add_argument("--head-sha", help="Current PR head SHA to verify against reviewed head")
    pq_chk.add_argument("--json", action="store_true")
    pq_chk.set_defaults(func=cmd_queue)

    pq_vh = qsub.add_parser("verify-head", help="Run fresh verification for unblocked front-of-queue PR(s)")
    pq_vh.add_argument("--ceph", required=True, help="Path to local Ceph git checkout")
    pq_vh.add_argument("--ref", default="origin/main")
    pq_vh.add_argument("--backend", choices=list(SUPPORTED_BACKENDS), default="manual")
    pq_vh.add_argument("--schedules-fast", type=int, default=2000)
    pq_vh.add_argument("--schedules-deep", type=int, default=20000)
    pq_vh.add_argument("--jobs", type=int, default=8)
    pq_vh.add_argument("--no-vstart", action="store_true")
    pq_vh.add_argument("--dry-run", action="store_true")
    pq_vh.add_argument("--model-llm")
    pq_vh.add_argument("--effort")
    pq_vh.add_argument("--auto-approve", action="store_true")
    pq_vh.add_argument("--backend-timeout", type=int, default=1800)
    pq_vh.add_argument("--agent-cmd")
    pq_vh.add_argument("--max-turns", type=int)
    pq_vh.add_argument("--max-cost", type=float)
    pq_vh.add_argument("--backend-arg", action="append")
    pq_vh.add_argument("--json", action="store_true")
    pq_vh.set_defaults(func=cmd_queue)

    pq_cmp = qsub.add_parser("complete", help="Mark head PR merged and invalidate overlapping queued PRs")
    pq_cmp.add_argument("pr", type=int, help="Merged PR number")
    pq_cmp.add_argument("--merge-sha", required=True, help="Resulting merge commit SHA on main")
    pq_cmp.add_argument("--json", action="store_true")
    pq_cmp.set_defaults(func=cmd_queue)

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
