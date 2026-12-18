"""Thin GitHub CLI (gh) wrapper for fetching PR metadata, diffs, and open PR clusters."""

from dataclasses import dataclass
import json
import subprocess
from typing import Any


@dataclass
class PRInfo:
    number: int
    title: str
    author: str
    state: str
    url: str
    head_sha: str
    files: list[str]
    body: str


def _gh(args: list[str]) -> str:
    proc = subprocess.run(
        ["gh", *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout


def fetch_pr(pr_number: int, repo: str = "ceph/ceph") -> PRInfo:
    raw = _gh([
        "pr", "view", str(pr_number), "--repo", repo,
        "--json", "number,title,author,state,url,headRefOid,files,body",
    ])
    data = json.loads(raw)
    return PRInfo(
        number=data["number"],
        title=data["title"],
        author=data["author"]["login"],
        state=data["state"],
        url=data["url"],
        head_sha=data["headRefOid"],
        files=[f["path"] for f in data.get("files", [])],
        body=data.get("body", "") or "",
    )


def fetch_pr_diff(pr_number: int, repo: str = "ceph/ceph") -> str:
    return _gh(["pr", "diff", str(pr_number), "--repo", repo])


def fetch_open_rgw_prs(
    repo: str = "ceph/ceph",
    limit: int = 80,
) -> list[dict[str, Any]]:
    """Fetch recent open RGW PRs (with their touched files) for cluster collision detection."""
    raw = _gh([
        "pr", "list", "--repo", repo, "--state", "open",
        "--search", "rgw in:title",
        "--limit", str(limit),
        "--json", "number,title,author,url,files",
    ])
    return json.loads(raw)
