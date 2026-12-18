"""Markdown and JSON report formatter for OctoStrange."""

from .classifier import ClassificationResult
from .runner import TestOutcome
from .siblings import Finding


def render_markdown_report(
    cls: ClassificationResult,
    findings: list[Finding] | None = None,
    p_runs: dict[str, list[TestOutcome]] | None = None,
) -> str:
    lines: list[str] = []
    pr = cls.pr
    lines.append(f"## OctoStrange Triage — PR #{pr.number}: {pr.title}")
    lines.append("")
    lines.append(f"- **Author:** `@{pr.author}` | **Head:** `{pr.head_sha[:11]}` | **Overall Risk:** **{cls.overall_risk.upper()}**")
    if cls.domains:
        dom_str = ", ".join(f"`{d.domain}` ({d.risk})" for d in cls.domains)
        lines.append(f"- **Matched Risk Domains:** {dom_str}")
    else:
        lines.append("- **Matched Risk Domains:** none (no high-risk RGW state-machine paths matched)")
    if cls.models:
        mod_str = ", ".join(
            f"`{m}` ({', '.join(p for p in ps if p) or 'all'})"
            for m, ps in cls.models.items()
        )
        lines.append(f"- **Recommended P Models:** {mod_str}")
    if cls.injection_hooks:
        lines.append(f"- **Relevant vstart Injection Hooks:** {', '.join(f'`{h}`' for h in cls.injection_hooks)}")

    if cls.cluster_overlaps:
        lines.append("")
        lines.append("### Open PR Cluster Overlaps (test together!)")
        lines.append("| Open PR | Author | Shared Domains | Shared Files |")
        lines.append("|---|---|---|---|")
        for ov in cls.cluster_overlaps[:10]:
            doms = ", ".join(f"`{d}`" for d in ov.shared_domains)
            files = ", ".join(f"`{f.split('/')[-1]}`" for f in ov.shared_files)
            lines.append(f"| [#{ov.pr_number}]({ov.url}) {ov.title} | `@{ov.author}` | {doms} | {files} |")

    if findings is not None:
        lines.append("")
        lines.append("### Sibling-Site & Lifetime Audit")
        if not findings:
            lines.append("No sibling-site or lifetime invariant violations found.")
        else:
            for f in findings:
                lines.append(
                    f"- **[{f.severity.upper()}] `{f.rule_id}`** at `{f.path}:{f.line}` (`{f.function}`): {f.message}"
                )

    if p_runs:
        lines.append("")
        lines.append("### P Formal Model Results")
        for model_name, outcomes in p_runs.items():
            total = len(outcomes)
            ok = sum(1 for o in outcomes if o.status == "ok")
            unexpected = [o for o in outcomes if o.status != "ok"]
            lines.append(f"- **`{model_name}`**: {ok}/{total} matched `expect.txt`")
            for o in unexpected:
                lines.append(
                    f"  - `{o.test_case}`: expected `{o.want}`, got `{o.got}` (`{o.status}`) {o.error_log}"
                )

    return "\n".join(lines) + "\n"
