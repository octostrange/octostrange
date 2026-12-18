"""Classify Ceph PRs into high-risk RGW domains, P models, and open-PR clusters."""

from dataclasses import dataclass, field
import fnmatch
import re
from typing import Any

from .github import PRInfo, fetch_open_rgw_prs, fetch_pr, fetch_pr_diff


@dataclass
class DomainMatch:
    domain: str
    risk: str
    description: str
    matched_files: list[str] = field(default_factory=list)
    matched_symbols: list[str] = field(default_factory=list)
    models: list[dict[str, Any]] = field(default_factory=list)
    injection_hooks: list[str] = field(default_factory=list)
    sibling_rules: list[str] = field(default_factory=list)


@dataclass
class ClusterOverlap:
    pr_number: int
    title: str
    author: str
    url: str
    shared_files: list[str]
    shared_domains: list[str]


@dataclass
class ClassificationResult:
    pr: PRInfo
    overall_risk: str
    domains: list[DomainMatch]
    changed_functions: list[str]
    cluster_overlaps: list[ClusterOverlap] = field(default_factory=list)

    @property
    def models(self) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for d in self.domains:
            for m in d.models:
                name = m["name"]
                prefixes = out.setdefault(name, [])
                for p in m.get("prefixes", []):
                    if p not in prefixes:
                        prefixes.append(p)
        return out

    @property
    def sibling_rules(self) -> list[str]:
        rules: list[str] = []
        for d in self.domains:
            for r in d.sibling_rules:
                if r not in rules:
                    rules.append(r)
        return rules

    @property
    def injection_hooks(self) -> list[str]:
        hooks: list[str] = []
        for d in self.domains:
            for h in d.injection_hooks:
                if h not in hooks:
                    hooks.append(h)
        return hooks


RISK_ORDER = {"none": 0, "low": 1, "medium": 2, "high": 3, "critical": 4}


_FUNC_HDR_SKIP_PREFIXES = (
    "#", "//", "/*", "*", "{", "}", ";", ":",
    "if ", "if(", "for ", "for(", "while ", "while(",
    "switch ", "switch(", "else", "return ", "case ", "default:",
    "public:", "private:", "protected:", "using ", "typedef ",
)


def _looks_like_cpp_func_header(line: str) -> bool:
    """True when an unindented diff line looks like a C/C++ function signature."""
    if not line or line[0].isspace():
        return False
    stripped = line.strip()
    if not stripped or "(" not in stripped:
        return False
    if stripped.startswith(_FUNC_HDR_SKIP_PREFIXES):
        return False
    # Ignore plain function calls ending in ';'
    if stripped.endswith(";"):
        return False
    return True


def parse_diff_hunks(diff_text: str) -> tuple[dict[str, list[str]], list[str]]:
    """Return (file -> changed/header/enclosing lines, touched C++ function headers).

    In unified diffs (`-U3`), when an edit starts within 3 lines of a function
    signature, git's `@@ ... @@` header names the *preceding* function while
    the actual modified function signature sits in the hunk's leading context.
    We therefore:
      - prefer any unindented C++ function header in leading context over the
        stale `@@` header,
      - include leading context (after any preceding closing `}`) and internal
        context between the first and last changed line (capturing multi-line
        call targets like `set_attrs(...)` when only an argument line changes),
      - exclude trailing context after the last changed line so the next
        function in the file never leaks into the match.
    """
    file_lines: dict[str, list[str]] = {}
    functions: list[str] = []
    cur_file: str | None = None
    cur_hdr: str = ""
    cur_hunk: list[tuple[str, str]] = []
    hunk_re = re.compile(r"^@@ [^@]+ @@\s*(.*)$")

    def _flush_hunk() -> None:
        nonlocal cur_hdr, cur_hunk
        if cur_file is None or not cur_hunk:
            cur_hdr = ""
            cur_hunk = []
            return

        chg_indices = [i for i, (tag, _) in enumerate(cur_hunk) if tag in ("+", "-")]
        if not chg_indices:
            cur_hdr = ""
            cur_hunk = []
            return

        first_chg = chg_indices[0]
        last_chg = chg_indices[-1]

        # Start leading context after any top-level '}' that closed a previous function.
        ctx_start = 0
        for i in range(first_chg):
            tag, content = cur_hunk[i]
            if tag == " " and content.startswith("}"):
                ctx_start = i + 1

        # If leading context contains the real enclosing function header, prefer it
        # over the stale @@ hunk header.
        effective_hdr = cur_hdr
        for i in range(ctx_start, first_chg):
            tag, content = cur_hunk[i]
            if tag == " " and _looks_like_cpp_func_header(content):
                effective_hdr = content.strip()
                ctx_start = i

        fl = file_lines.setdefault(cur_file, [])
        if effective_hdr:
            fl.append(effective_hdr)
            if effective_hdr not in functions:
                functions.append(effective_hdr)

        for i in range(ctx_start, last_chg + 1):
            tag, content = cur_hunk[i]
            fl.append(content)
            if tag in ("+", " ") and _looks_like_cpp_func_header(content):
                s = content.strip()
                if s not in functions:
                    functions.append(s)

        cur_hdr = ""
        cur_hunk = []

    for line in diff_text.splitlines():
        if line.startswith("diff --git "):
            _flush_hunk()
            cur_file = None
        elif line.startswith("+++ b/"):
            _flush_hunk()
            cur_file = line[6:].strip()
            file_lines.setdefault(cur_file, [])
        elif line.startswith("+++ /dev/null"):
            _flush_hunk()
            cur_file = None
        elif line.startswith("@@ ") and cur_file is not None:
            _flush_hunk()
            m = hunk_re.match(line)
            cur_hdr = m.group(1).strip() if (m and m.group(1).strip()) else ""
        elif cur_file is not None and (cur_hdr or cur_hunk or line.startswith(("+", "-", " "))):
            if line.startswith("+") and not line.startswith("+++"):
                cur_hunk.append(("+", line[1:]))
            elif line.startswith("-") and not line.startswith("---"):
                cur_hunk.append(("-", line[1:]))
            elif line.startswith(" "):
                cur_hunk.append((" ", line[1:]))

    _flush_hunk()
    return file_lines, functions


def _match_files(files: list[str], patterns: list[str]) -> list[str]:
    matched = []
    for f in files:
        if any(fnmatch.fnmatch(f, pat) for pat in patterns):
            matched.append(f)
    return matched


def classify_pr_data(
    pr: PRInfo,
    diff_text: str,
    cfg: dict[str, Any],
) -> ClassificationResult:
    file_lines, changed_funcs = parse_diff_hunks(diff_text)
    matches: list[DomainMatch] = []

    for dom_name, dom_cfg in cfg.get("domains", {}).items():
        m_files = _match_files(pr.files, dom_cfg.get("files", []))
        if not m_files:
            continue

        # Search matched files' changed lines + hunk headers for risk symbols
        haystack = "\n".join(
            line for f in m_files for line in file_lines.get(f, [])
        )
        m_syms = []
        for sym_pat in dom_cfg.get("symbols", []):
            if re.search(sym_pat, haystack):
                m_syms.append(sym_pat)

        # Require symbol match for multi-purpose catch-all files (rgw_rados.cc, rgw_sal_rados.cc,
        # rgw_op.cc, rgw_lc.cc, cls_rgw.cc) unless the PR touches a domain-dedicated file
        # (e.g. rgw_reshard.cc, rgw_dedup*, rgw_sts.cc).
        dedicated_only = any(
            not f.endswith((
                "rgw_rados.cc", "rgw_rados.h",
                "rgw_sal_rados.cc", "rgw_sal_rados.h",
                "rgw_bucket.cc", "rgw_bucket.h",
                "rgw_op.cc", "rgw_lc.cc",
                "rgw_rest_s3.cc", "rgw_auth.cc",
                "rgw_rest_iam.cc", "rgw_rest_conn.cc",
                "rgw_cr_rados.cc", "rgw_sync.cc", "rgw_data_sync.cc",
                "cls_rgw.cc", "cls_rgw_client.cc",
                "Client.cc", "Client.h", "Inode.h", "ObjecterWriteback.h",
                "Locker.cc", "Locker.h", "RecoveryQueue.cc", "RecoveryQueue.h",
                "cephfs_features.h",
                "Filer.cc", "Filer.h", "ObjectCacher.cc", "ObjectCacher.h",
                "Objecter.h",
            ))
            for f in m_files
        )
        if not m_syms and not dedicated_only:
            continue

        matches.append(DomainMatch(
            domain=dom_name,
            risk=dom_cfg.get("risk", "medium"),
            description=dom_cfg.get("description", ""),
            matched_files=m_files,
            matched_symbols=m_syms,
            models=dom_cfg.get("models", []),
            injection_hooks=dom_cfg.get("injection_hooks", []),
            sibling_rules=dom_cfg.get("sibling_rules", []),
        ))

    overall = "none"
    for m in matches:
        if RISK_ORDER.get(m.risk, 0) > RISK_ORDER.get(overall, 0):
            overall = m.risk

    return ClassificationResult(
        pr=pr,
        overall_risk=overall,
        domains=matches,
        changed_functions=changed_funcs,
    )


def detect_cluster_overlaps(
    result: ClassificationResult,
    cfg: dict[str, Any],
    repo: str = "ceph/ceph",
    limit: int = 80,
) -> list[ClusterOverlap]:
    """Find other open RGW PRs touching the same high-risk files/domains."""
    if not result.domains:
        return []

    target_files = {f for d in result.domains for f in d.matched_files}
    target_domains = {d.domain for d in result.domains}
    open_prs = fetch_open_rgw_prs(repo=repo, limit=limit)
    overlaps: list[ClusterOverlap] = []

    for opr in open_prs:
        num = opr["number"]
        if num == result.pr.number:
            continue
        opr_files = [f["path"] for f in opr.get("files", [])]
        shared_files = sorted(target_files.intersection(opr_files))
        if not shared_files:
            continue

        shared_domains = []
        for dom_name in target_domains:
            pats = cfg["domains"][dom_name].get("files", [])
            if _match_files(shared_files, pats):
                shared_domains.append(dom_name)

        if shared_domains:
            overlaps.append(ClusterOverlap(
                pr_number=num,
                title=opr["title"],
                author=opr["author"]["login"],
                url=opr["url"],
                shared_files=shared_files,
                shared_domains=sorted(shared_domains),
            ))

    overlaps.sort(key=lambda o: (-len(o.shared_files), -o.pr_number))
    return overlaps


def classify_pr(
    pr_number: int,
    cfg: dict[str, Any],
    repo: str | None = None,
    check_cluster: bool = True,
) -> tuple[ClassificationResult, str]:
    target_repo = repo or cfg.get("repo", "ceph/ceph")
    pr = fetch_pr(pr_number, repo=target_repo)
    diff_text = fetch_pr_diff(pr_number, repo=target_repo)
    result = classify_pr_data(pr, diff_text, cfg)
    if check_cluster and result.domains:
        result.cluster_overlaps = detect_cluster_overlaps(result, cfg, repo=target_repo)
    return result, diff_text
