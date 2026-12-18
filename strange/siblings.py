"""Sibling-site and C++ lifetime invariant auditor for Ceph RGW trees and PR diffs."""

from dataclasses import dataclass
from pathlib import Path
import re


@dataclass
class Finding:
    rule_id: str
    severity: str
    path: str
    line: int
    function: str
    message: str


# Simple, practical C++ top-level function splitter for src/rgw/driver/rados/*.cc.
_FUNC_SIG_RE = re.compile(
    r"^(?:static\s+|inline\s+|virtual\s+|auto\s+|int\s+|void\s+|bool\s+|std::\S+\s+)?"
    r"[A-Za-z0-9_:~<>]+\s*\([^;]*\)(?:\s*const)?(?:\s*->\s*[^\{]+)?\s*$",
    re.MULTILINE,
)


def _extract_functions(text: str) -> list[tuple[str, int, int, str]]:
    """Extract (func_name, start_line, end_line, body) for C++ function definitions."""
    lines = text.splitlines()
    results: list[tuple[str, int, int, str]] = []
    i = 0
    n = len(lines)
    while i < n:
        line = lines[i]
        # Match either a standalone `{` at col 0 or a top-level signature ending with `) {`
        is_open = (line == "{" and i > 0) or (
            line.endswith("{")
            and not line.startswith((" ", "\t", "//", "/*", "*", "#"))
            and "(" in line
        ) or (
            line.rstrip().endswith(") {")
            and not line.lstrip().startswith(("if", "for", "while", "switch", "catch", "else", "//", "/*", "*"))
        )
        if is_open:
            # Walk back up to 45 lines to capture long multi-line Ceph C++ signatures
            sig_start = max(0, i - 45)
            sig_lines = []
            start_scan = i if line != "{" else i - 1
            for j in range(start_scan, sig_start - 1, -1):
                s = lines[j].strip()
                if not s or s.startswith(("#", "}", ";")):
                    if sig_lines:
                        break
                    continue
                if s.startswith(("//", "/*", "*")):
                    if sig_lines:
                        break
                    continue
                sig_lines.append(lines[j])
            sig = " ".join(reversed(sig_lines)).strip()
            # Skip non-function blocks (namespaces, structs, classes, lambdas)
            if sig.startswith(("namespace ", "struct ", "class ", "enum ", "extern ")):
                i += 1
                continue
            # Find matching closing brace
            depth = 0
            end = i
            for k in range(i, n):
                depth += lines[k].count("{") - lines[k].count("}")
                if depth <= 0:
                    end = k
                    break
            m = re.search(r"([A-Za-z0-9_~]+(?:::[A-Za-z0-9_~]+)+|[A-Za-z0-9_~]+)\s*\(", sig)
            fname = m.group(1) if m else "<unknown>"
            body = "\n".join(lines[i : end + 1])
            results.append((fname, i + 1, end + 1, body))
            i = end + 1
        else:
            i += 1
    return results


def _read_if_exists(ceph_root: Path, rel: str) -> str | None:
    p = ceph_root / rel
    if not p.is_file():
        return None
    return p.read_text(encoding="utf-8", errors="replace")


def check_null_instance_ctx_copy(ceph_root: Path) -> list[Finding]:
    """Find functions converting instance=='null' to '' before writing without copying RGWObjectCtx state."""
    findings: list[Finding] = []
    targets = [
        "src/rgw/driver/rados/rgw_rados.cc",
        "src/rgw/driver/rados/rgw_sal_rados.cc",
    ]
    for rel in targets:
        text = _read_if_exists(ceph_root, rel)
        if not text:
            continue
        for fname, start_ln, _end_ln, body in _extract_functions(text):
            if 'instance == "null"' not in body or ".instance.clear()" not in body:
                continue
            # Only flag functions that write a head after reading through an RGWObjectCtx
            writes_head = any(
                tok in body
                for tok in ("write_meta(", "copy_obj_data(", "AtomicObjectProcessor")
            )
            if not writes_head:
                continue
            # Check if cached RGWObjStateManifest is copied from "null" key to "" key
            copies_ctx = "get_state(" in body and "write_sm->state" in body
            if not copies_ctx:
                # Locate exact line of `instance == "null"` inside body
                offset = 0
                for idx, bl in enumerate(body.splitlines()):
                    if 'instance == "null"' in bl:
                        offset = idx
                        break
                line_no = start_ln + offset
                findings.append(Finding(
                    rule_id="null_instance_ctx_copy",
                    severity="high",
                    path=rel,
                    line=line_no,
                    function=fname,
                    message=(
                        f"{fname}() clears instance==\"null\" to \"\" before writing through "
                        "RGWObjectCtx without copying the cached \"null\" state; write_meta() "
                        "will re-read and guard against the live head instead of the head read."
                    ),
                ))
    return findings


def check_olh_attrs_head_rewrite(ceph_root: Path) -> list[Finding]:
    """Find head-rewriting functions that fail to strip all RGW_ATTR_OLH_PREFIX attrs unconditionally."""
    findings: list[Finding] = []
    targets = [
        ("src/rgw/driver/rados/rgw_rados.cc", {
            "RGWRados::transition_obj",
            "RGWRados::restore_obj_from_cloud",
            "RGWRados::rewrite_obj",
            "RGWRados::copy_obj",
        }),
        ("src/rgw/driver/rados/rgw_sal_rados.cc", {
            "RadosObject::handle_obj_expiry",
            "RadosObject::write_cloud_tier",
        }),
    ]
    for rel, watch_funcs in targets:
        text = _read_if_exists(ceph_root, rel)
        if not text:
            continue
        for fname, start_ln, _end_ln, body in _extract_functions(text):
            if fname not in watch_funcs:
                continue
            has_full_erase = (
                "erase_olh_attrs(" in body
                or "RGW_ATTR_OLH_PREFIX" in body
            )
            if not has_full_erase:
                if "RGW_ATTR_OLH_ID_TAG" in body:
                    msg = (
                        f"{fname}() erases individual OLH attrs conditionally instead of calling "
                        "erase_olh_attrs() unconditionally (misses RGW_ATTR_OLH_PENDING_PREFIX "
                        "and/or versioned destinations)."
                    )
                else:
                    msg = (
                        f"{fname}() rewrites a head with attrs read from the object without "
                        "calling erase_olh_attrs(); rewriting a null version whose head is also "
                        "the OLH can write back stale OLH xattrs and undo concurrent versioned ops."
                    )
                findings.append(Finding(
                    rule_id="olh_attrs_head_rewrite",
                    severity="high",
                    path=rel,
                    line=start_ln,
                    function=fname,
                    message=msg,
                ))
    return findings


def check_mp_completion_tag_clear_guard(ceph_root: Path, diff_text: str = "") -> list[Finding]:
    """Check that clearing RGW_ATTR_MP_COMPLETION_TAG checks !head_written as well as != -ETIMEDOUT."""
    findings: list[Finding] = []
    rel = "src/rgw/driver/rados/rgw_sal_rados.cc"
    sources: list[tuple[str, str]] = []
    if diff_text and "RGW_ATTR_MP_COMPLETION_TAG" in diff_text:
        sources.append(("PR diff", diff_text))
    text = _read_if_exists(ceph_root, rel)
    if text and "rmxattr(RGW_ATTR_MP_COMPLETION_TAG)" in text:
        sources.append((rel, text))

    seen = set()
    for src_label, content in sources:
        lines = content.splitlines()
        for idx, line in enumerate(lines):
            if "rmxattr(RGW_ATTR_MP_COMPLETION_TAG)" not in line:
                continue
            window = "\n".join(lines[max(0, idx - 15) : idx + 1])
            if "ETIMEDOUT" in window and "head_written" not in window:
                key = (src_label, idx)
                if key in seen:
                    continue
                seen.add(key)
                findings.append(Finding(
                    rule_id="mp_completion_tag_clear_guard",
                    severity="critical",
                    path=rel if src_label == "PR diff" else src_label,
                    line=idx + 1,
                    function="RadosMultipartUpload::complete",
                    message=(
                        f"[{src_label}] Clears RGW_ATTR_MP_COMPLETION_TAG on `ret != -ETIMEDOUT` "
                        "without checking `!obj_op.meta.head_written`; PR #74065 returns "
                        "-ERR_INTERNAL_ERROR after writing the head, enabling data loss on retry/abort."
                    ),
                ))
    return findings


def check_mp_check_completed_tail_tag_and_lifetime(ceph_root: Path, diff_text: str = "") -> list[Finding]:
    """Check check_completed() for RGW_ATTR_ID_TAG (vs TAIL_TAG) and std::optional<RadosObject> UAF."""
    findings: list[Finding] = []
    rel = "src/rgw/driver/rados/rgw_sal_rados.cc"
    sources: list[tuple[str, str]] = []
    if diff_text and "check_completed(" in diff_text:
        sources.append(("PR diff", diff_text))
    text = _read_if_exists(ceph_root, rel)
    if text and "RadosMultipartUpload::check_completed(" in text:
        sources.append((rel, text))

    for src_label, content in sources:
        m = re.search(r"RadosMultipartUpload::check_completed\([\s\S]{0,1200}", content)
        if not m:
            continue
        snippet = m.group(0)
        line_no = content[: m.start()].count("\n") + 1
        if "std::optional<RadosObject>" in snippet:
            findings.append(Finding(
                rule_id="mp_check_completed_tail_tag_and_lifetime",
                severity="critical",
                path=rel,
                line=line_no,
                function="RadosMultipartUpload::check_completed",
                message=(
                    f"[{src_label}] check_completed() returns std::optional<RadosObject> by value; "
                    "RadosObject's copy ctor shallow-copies rados_ctx/manifest with rados_ctx_owned=false "
                    "and local head's destructor frees rados_ctx -> heap UAF in get_manifest_prefixes()."
                ),
            ))
        if "RGW_ATTR_ID_TAG" in snippet and "RGW_ATTR_TAIL_TAG" not in snippet:
            findings.append(Finding(
                rule_id="mp_check_completed_tail_tag_and_lifetime",
                severity="critical",
                path=rel,
                line=line_no,
                function="RadosMultipartUpload::check_completed",
                message=(
                    f"[{src_label}] check_completed() compares RGW_ATTR_ID_TAG instead of RGW_ATTR_TAIL_TAG; "
                    "PutObjectTagging/ACL (set_attrs) and copy_itself rotate ID_TAG while preserving parts, "
                    "causing a retried CompleteMultipartUpload to overwrite and GC live parts."
                ),
            ))
    return findings


def check_mp_cleanup_part_history_order(ceph_root: Path, diff_text: str = "") -> list[Finding]:
    """Check whether cleanup_part_history() runs before check_completed() / write_meta()."""
    findings: list[Finding] = []
    rel = "src/rgw/driver/rados/rgw_sal_rados.cc"
    text = _read_if_exists(ceph_root, rel)
    if not text:
        return findings
    for fname, start_ln, _end_ln, body in _extract_functions(text):
        if fname != "RadosMultipartUpload::complete":
            continue
        cph_idx = body.find("cleanup_part_history(")
        wm_idx = body.find("obj_op.write_meta(")
        if cph_idx != -1 and wm_idx != -1 and cph_idx < wm_idx:
            findings.append(Finding(
                rule_id="mp_cleanup_part_history_order",
                severity="high",
                path=rel,
                line=start_ln,
                function=fname,
                message=(
                    "cleanup_part_history() is called inside the list_parts loop before "
                    "check_completed() and write_meta(); a retried completion after a part "
                    "re-upload will GC live parts moved to past_prefixes."
                ),
            ))
    return findings


def check_write_meta_cancel_prepared_timeout(ceph_root: Path, diff_text: str = "") -> list[Finding]:
    """Check cancel_prepared() for conditional -ETIMEDOUT mapping."""
    findings: list[Finding] = []
    rel = "src/rgw/driver/rados/rgw_rados.cc"
    sources: list[tuple[str, str]] = []
    if diff_text and "cancel_prepared" in diff_text:
        sources.append(("PR diff", diff_text))
    text = _read_if_exists(ceph_root, rel)
    if text and "cancel_prepared" in text:
        sources.append((rel, text))

    for src_label, content in sources:
        for idx, line in enumerate(content.splitlines()):
            if "r == -ETIMEDOUT && head_write_failed" in line:
                findings.append(Finding(
                    rule_id="write_meta_cancel_prepared_timeout",
                    severity="medium",
                    path=rel,
                    line=idx + 1,
                    function="RGWRados::Object::Write::_do_write_meta",
                    message=(
                        f"[{src_label}] cancel_prepared() only maps -ETIMEDOUT to -EIO when "
                        "head_write_failed is true; a pre-head get_state() timeout on attempt 1 "
                        "still leaks tails / strands RGW_ATTR_MP_COMPLETION_TAG."
                    ),
                ))
    return findings


def check_rados_object_optional_return(ceph_root: Path, diff_text: str = "") -> list[Finding]:
    """Flag any std::optional<RadosObject> return type across src/rgw/driver/rados/ or PR diff."""
    findings: list[Finding] = []
    pat = re.compile(r"std::optional<\s*(?:rgw::sal::)?RadosObject\s*>")
    if diff_text:
        for idx, line in enumerate(diff_text.splitlines()):
            if line.startswith("+") and not line.startswith("+++") and pat.search(line):
                findings.append(Finding(
                    rule_id="rados_object_optional_return",
                    severity="critical",
                    path="(PR diff)",
                    line=idx + 1,
                    function="<diff>",
                    message=(
                        "Returning std::optional<RadosObject> by value invokes RadosObject's shallow "
                        "copy ctor (rados_ctx_owned=false) and frees rados_ctx/manifest on return (heap UAF)."
                    ),
                ))
    rados_dir = ceph_root / "src/rgw/driver/rados"
    if rados_dir.is_dir():
        for p in sorted(rados_dir.glob("*.cc")) + sorted(rados_dir.glob("*.h")):
            text = p.read_text(encoding="utf-8", errors="replace")
            for idx, line in enumerate(text.splitlines()):
                if pat.search(line):
                    findings.append(Finding(
                        rule_id="rados_object_optional_return",
                        severity="critical",
                        path=str(p.relative_to(ceph_root)),
                        line=idx + 1,
                        function="<rados>",
                        message=(
                            "std::optional<RadosObject> risks heap UAF via RadosObject's shallow "
                            "copy constructor (rados_ctx_owned=false); prefer std::unique_ptr<RadosObject>."
                        ),
                    ))
    return findings


def check_iam_delete_group_single_item(ceph_root: Path, _diff_text: str = "") -> list[Finding]:
    """Flag RGWDeleteGroup_IAM::check_empty listing max_items=1 without looping next_marker (#81351)."""
    findings: list[Finding] = []
    rel = "src/rgw/rgw_rest_iam_group.cc"
    text = _read_if_exists(ceph_root, rel)
    if not text:
        return findings
    for fname, start_ln, _end_ln, body in _extract_functions(text):
        if "check_empty" not in fname:
            continue
        if "list_group_users(" in body and "next_marker" not in body:
            findings.append(Finding(
                rule_id="iam_delete_group_single_item_check",
                severity="high",
                path=rel,
                line=start_ln,
                function=fname,
                message=(
                    "check_empty() calls list_group_users(..., 1, listing) without looping on "
                    "listing.next_marker; a stale deleted member sorting before a live member "
                    "hides the live member and lets DeleteGroup delete a non-empty group (#81351)."
                ),
            ))
    return findings


def check_iam_link_account_unconditional_rollback(_ceph_root: Path, diff_text: str = "") -> list[Finding]:
    """Flag PutOperation::link_account_exclusive pre-linking/rolling back when !exclusive && !old_info (#75002)."""
    findings: list[Finding] = []
    if not diff_text:
        return findings
    added = "\n".join(
        line[1:] for line in diff_text.splitlines()
        if line.startswith("+") and not line.startswith("+++")
    )
    if "link_account_exclusive" in added and "account_link_reserved = true" in added:
        has_guard = bool(
            re.search(r"if\s*\(\s*!exclusive\s*&&\s*!old_info\s*\)", added)
            or re.search(r"if\s*\(\s*!old_info\s*&&\s*!exclusive\s*\)", added)
        )
        if not has_guard:
            findings.append(Finding(
                rule_id="iam_link_account_unconditional_rollback",
                severity="critical",
                path="src/rgw/services/svc_user_rados.cc",
                line=1,
                function="PutOperation::link_account_exclusive",
                message=(
                    "link_account_exclusive() pre-links and sets account_link_reserved=true even when "
                    "!exclusive && !old_info (all 4 user policy ops); on any -ECANCELED race, rollback "
                    "unlinks the live user from the account's IX_USERS omap (#75002 blocker)."
                ),
            ))
    return findings


def check_iam_group_write_name_deletes_info(_ceph_root: Path, diff_text: str = "") -> list[Finding]:
    """Flag group::write rollback deleting live group_obj on write_name failure when old_info != nullptr."""
    findings: list[Finding] = []
    if not diff_text:
        return findings
    lines = diff_text.splitlines()
    for idx, raw in enumerate(lines):
        if not (raw.startswith("+") and not raw.startswith("+++")):
            continue
        if "rgw_delete_system_obj(" in raw and "group_obj" in raw:
            window = "\n".join(lines[max(0, idx - 25) : idx + 2])
            if "write_name" in window or "failed to write name obj" in window:
                guarded = bool(re.search(r"if\s*\(\s*(?:exclusive|!old_info)", window))
                if not guarded:
                    findings.append(Finding(
                        rule_id="iam_group_write_name_deletes_info",
                        severity="critical",
                        path="src/rgw/driver/rados/group.cc",
                        line=idx + 1,
                        function="rgwrados::group::write",
                        message=(
                            "write_name() failure rollback unconditionally calls rgw_delete_system_obj(group_obj) "
                            "even during UpdateGroup rename (old_info != nullptr), permanently destroying a live "
                            "group and its policies (#75002 / #72468)."
                        ),
                    ))
    return findings


def check_etag_prefix_compare_drivers(ceph_root: Path, _diff_text: str = "") -> list[Finding]:
    """Find RGW driver ReadOp::prepare sites still using prefix .compare(0, etag...) matching (#72117)."""
    findings: list[Finding] = []
    targets = [
        "src/rgw/driver/d4n/rgw_sal_d4n.cc",
        "src/rgw/driver/posix/rgw_sal_posix.cc",
        "src/rgw/driver/dbstore/common/dbstore.cc",
    ]
    pat = re.compile(r"\.compare\(\s*0\s*,\s*(?:etag|c)\w*\.length\(\)")
    for rel in targets:
        text = _read_if_exists(ceph_root, rel)
        if not text:
            continue
        for idx, line in enumerate(text.splitlines()):
            if pat.search(line):
                findings.append(Finding(
                    rule_id="etag_prefix_compare_drivers",
                    severity="medium",
                    path=rel,
                    line=idx + 1,
                    function="ReadOp::prepare",
                    message=(
                        "Uses prefix .compare(0, etag.length(), ...) instead of rgw_etag_matches(); "
                        "matches any prefix of the ETag and may also miss '*' wildcard handling (#72117 / #73201)."
                    ),
                ))
    return findings


RULE_REGISTRY = {
    "null_instance_ctx_copy": lambda root, diff: check_null_instance_ctx_copy(root),
    "olh_attrs_head_rewrite": lambda root, diff: check_olh_attrs_head_rewrite(root),
    "mp_completion_tag_clear_guard": check_mp_completion_tag_clear_guard,
    "mp_check_completed_tail_tag_and_lifetime": check_mp_check_completed_tail_tag_and_lifetime,
    "mp_cleanup_part_history_order": check_mp_cleanup_part_history_order,
    "write_meta_cancel_prepared_timeout": check_write_meta_cancel_prepared_timeout,
    "rados_object_optional_return": check_rados_object_optional_return,
    "iam_delete_group_single_item_check": check_iam_delete_group_single_item,
    "iam_link_account_unconditional_rollback": check_iam_link_account_unconditional_rollback,
    "iam_group_write_name_deletes_info": check_iam_group_write_name_deletes_info,
    "etag_prefix_compare_drivers": check_etag_prefix_compare_drivers,
}


def run_sibling_checks(
    rule_ids: list[str],
    ceph_root: Path,
    diff_text: str = "",
) -> list[Finding]:
    findings: list[Finding] = []
    seen: set[tuple[str, str, int, str]] = set()
    for rid in rule_ids:
        fn = RULE_REGISTRY.get(rid)
        if not fn:
            continue
        for f in fn(ceph_root, diff_text):
            key = (f.rule_id, f.path, f.line, f.message[:48])
            if key not in seen:
                seen.add(key)
                findings.append(f)
    return findings
