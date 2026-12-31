"""Compare local clones with their remote: ahead/behind, commit dates and branches.

Read-only: nothing is fetched into the clones and no working tree is touched. The branch tips come
from GitHub; commits are counted with the local git, and GitHub only has to count when the remote tip
is a commit the clone does not have yet. Without GitHub (offline, other hosts) the clone is compared
with its remote-tracking branches, i.e. the remote as it was at the last fetch.

Clones whose git objects are (partly) gone still know which commit they are on, so GitHub counts for them.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from collections import Counter, defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from loguru import logger
from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from .github import Comparison, GitHub, GitHubError, parse_time
from .gitlocal import read_git_info
from .models import LocalClone, Repo, utcnow

UP_TO_DATE = "up_to_date"
AHEAD = "ahead"
BEHIND = "behind"
DIVERGED = "diverged"
LOCAL_ONLY = "local_only"  # no such branch on the remote
UNKNOWN = "unknown"  # cannot tell: no commits yet, or offline with a detached HEAD or a shallow/incomplete clone
# When a repo has several clones, the one that needs attention most stands for all of them
STATE_PRIORITY = (DIVERGED, BEHIND, AHEAD, LOCAL_ONLY, UNKNOWN, UP_TO_DATE)

MAX_REMOTE_BRANCHES = 100


@dataclass
class Branch:
    name: str
    sha: str
    date: int | None  # commit time, unix; None if the clone lacks the commit itself
    remote_name: str | None = None  # the branch of the linked remote it is compared with
    current: bool = False
    ahead: int | None = None
    behind: int | None = None
    state: str = UNKNOWN
    remote_sha: str | None = None  # None: remote_name does not exist on the remote
    remote_date: datetime | None = None


@dataclass
class LocalGit:
    """What one clone knows about itself."""

    path: str
    head: Branch | None  # the checked out branch, or a stand-in when HEAD is detached
    detached: bool = False
    shallow: bool = False
    incomplete: bool = False  # git objects are missing
    branches: list[Branch] = field(default_factory=list)
    tracking: dict[str, tuple[str, int | None]] = field(default_factory=dict)  # remote branch -> (sha, commit time)
    fetched_at: datetime | None = None

    @property
    def to_compare(self) -> list[Branch]:
        return [*self.branches, self.head] if self.detached and self.head else self.branches


def _git(path: str, *args: str) -> str | None:
    """Run a git plumbing command; None if it fails. It can neither use the network nor prompt."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env |= {
        "GIT_CEILING_DIRECTORIES": os.path.dirname(path),  # a broken .git must not resolve to a parent repo
        "GIT_ALLOW_PROTOCOL": "none",
        "GIT_NO_LAZY_FETCH": "1",
        "GIT_OPTIONAL_LOCKS": "0",
        "GIT_TERMINAL_PROMPT": "0",
    }
    try:
        r = subprocess.run(
            ["git", "-C", path, *args], env=env, stdin=subprocess.DEVNULL, capture_output=True, encoding="utf-8", errors="replace", timeout=120
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        logger.warning(f"git {args[0]} failed in {path}: {e}")
        return None
    if r.returncode:
        logger.debug(f"git {args[0]} in {path}: exit {r.returncode} {r.stderr.strip()[:200]}")
        return None
    return r.stdout.rstrip("\n")  # tabs matter: a trailing field can be empty


def _utc(timestamp: float | None) -> datetime | None:
    if timestamp is None:
        return None
    return datetime.fromtimestamp(timestamp, UTC).replace(tzinfo=None)


def read_clone(path: str) -> LocalGit | None:
    """Branches, checked out commit and last fetch time; None if path is not a readable checkout."""
    info = read_git_info(Path(path))
    if info is None:
        return None
    clone = LocalGit(path, None, shallow=(info.common_dir / "shallow").is_file())
    list_refs = lambda date: _git(path, "for-each-ref", f"--format=%(refname)%09%(objectname)%09{date}%09%(upstream)", "refs/heads", "refs/remotes")  # noqa: E731
    refs = list_refs("%(committerdate:unix)")
    if refs is None:  # a commit is missing: the ids can still be listed
        clone.incomplete = True
        refs = list_refs("")
        if refs is None:
            return None
    prefix = f"refs/remotes/{info.remote}/"
    upstreams: dict[str, str] = {}
    for line in refs.splitlines():
        ref, sha, date, upstream = line.split("\t")
        if not date and not clone.incomplete:  # not a commit
            continue
        timestamp = int(date) if date else None
        if ref.startswith("refs/heads/"):
            name = ref.removeprefix("refs/heads/")
            clone.branches.append(Branch(name, sha, timestamp, current=name == info.branch))
            upstreams[name] = upstream
        elif info.remote and ref.startswith(prefix) and ref != prefix + "HEAD":
            clone.tracking[ref.removeprefix(prefix)] = (sha, timestamp)
    for b in clone.branches:
        # an upstream on another remote says nothing about the repo this clone is linked to
        b.remote_name = upstreams[b.name].removeprefix(prefix) if upstreams[b.name].startswith(prefix) else b.name

    clone.head = next((b for b in clone.branches if b.current), None)
    if clone.head is None and (sha := _git(path, "rev-parse", "--verify", "--quiet", "HEAD")):
        dated = _git(path, "rev-list", "-1", "--timestamp", sha, "--")
        clone.incomplete |= dated is None
        clone.detached = True
        clone.head = Branch(f"({sha[:12]})", sha, int(dated.split()[0]) if dated else None, current=True)

    # cloning writes no FETCH_HEAD, but it does log the creation of the remote HEAD
    for f in (info.git_dir / "FETCH_HEAD", info.common_dir / "FETCH_HEAD", info.common_dir / "logs" / prefix / "HEAD"):
        if f.is_file():
            clone.fetched_at = _utc(f.stat().st_mtime)
            break
    return clone


def _count(path: str, a: str, b: str) -> tuple[int, int] | None:
    """(commits only in a, commits only in b)"""
    out = _git(path, "rev-list", "--count", "--left-right", f"{a}...{b}", "--")
    if out is None:
        return None
    left, right = out.split()
    return int(left), int(right)


def _state(ahead: int | None, behind: int | None) -> str:
    """For commits that differ, so an unknown count means "at least one"."""
    if ahead == 0 and behind == 0:
        return UP_TO_DATE
    if ahead == 0:
        return BEHIND
    return AHEAD if behind == 0 else DIVERGED


def compare_branch(clone: LocalGit, b: Branch, tip: str) -> str | None:
    """Fill in ahead/behind of b against the remote commit `tip`.

    Returns a commit if GitHub has to count from there: `tip` is not in this clone, or the clone is
    shallow or incomplete and cannot count. Until then the counts are partial (see add_github_count).
    """
    b.ahead = b.behind = None
    if b.sha == tip:
        b.ahead = b.behind = 0
    elif clone.shallow or clone.incomplete:
        b.state = UNKNOWN
        return b.sha
    elif _git(clone.path, "cat-file", "-e", f"{tip}^{{commit}}") is not None:
        if counts := _count(clone.path, b.sha, tip):
            b.ahead, b.behind = counts
    else:
        # Count local commits since the last commit shared with the remote; GitHub counts the rest.
        base = b.sha
        if tracked := clone.tracking.get(b.remote_name or ""):
            base = _git(clone.path, "merge-base", b.sha, tracked[0]) or b.sha
        if counts := _count(clone.path, b.sha, base):
            b.ahead = counts[0]
        b.state = _state(b.ahead, None)
        return base
    b.state = _state(b.ahead, b.behind)
    return None


def add_github_count(clone: LocalGit, b: Branch, base: str, found: Comparison | None) -> None:
    """found: the remote branch compared with base; None if GitHub does not know base (never pushed,
    or gone after a force push)."""
    if found is None:
        if not b.ahead:  # so this very commit is not on GitHub
            b.ahead = None
            remote_moved = clone.tracking.get(b.remote_name or "", (None,))[0] != b.remote_sha
            b.state = DIVERGED if remote_moved else AHEAD
        return
    b.behind = found.ahead
    b.ahead = (b.ahead or 0) + found.behind
    if b.date is None and base == b.sha and found.base_date:
        b.date = int(found.base_date.replace(tzinfo=UTC).timestamp())
    b.state = _state(b.ahead, b.behind)


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() + "Z" if dt else None


def _store(row: LocalClone, clone: LocalGit, live: bool, now: datetime) -> None:
    head = clone.head
    row.checked_at = now
    row.compared_live = live
    row.fetched_at = clone.fetched_at
    row.local_branch_count = len(clone.branches)
    row.tracking_branch_count = len(clone.tracking)
    row.sync_state = head.state if head else UNKNOWN
    row.ahead = head.ahead if head else None
    row.behind = head.behind if head else None
    row.head_sha = head.sha if head else None
    row.head_at = _utc(head.date) if head else None
    row.remote_head_at = head.remote_date if head else None
    row.remote_branch = head.remote_name if head and head.remote_sha else None
    if head and not clone.detached:
        row.branch = head.name
    elif head:
        row.branch = head.sha[:12]
    row.branches = {
        "incomplete": clone.incomplete,
        "local": [
            {
                "name": b.name,
                "current": b.current,
                "date": _iso(_utc(b.date)),
                "state": b.state,
                "ahead": b.ahead,
                "behind": b.behind,
                "remote": b.remote_name if b.remote_sha else None,
                "remote_date": _iso(b.remote_date),
            }
            for b in clone.to_compare
        ],
        "remote": [
            {"name": name, "date": _iso(_utc(date))}
            for name, (_, date) in sorted(clone.tracking.items(), key=lambda t: -(t[1][1] or 0))[:MAX_REMOTE_BRANCHES]
        ],
    }


def check_clones(session: Session, gh: GitHub | None, repo_id: int | None = None, paths: Iterable[str] | None = None, workers: int = 8) -> dict:
    """Compare clones with their remote and store the result (all clones, or those of a repo / at paths).

    gh=None compares with the last fetch. So does a GitHub failure, which is reported as "error".
    """
    query = select(LocalClone).where(LocalClone.missing.is_(False)).options(selectinload(LocalClone.repo))
    if repo_id is not None:
        query = query.where(LocalClone.repo_id == repo_id)
    rows = list(session.scalars(query))
    if paths is not None:
        wanted_paths = set(paths)
        rows = [r for r in rows if r.path in wanted_paths]
    result: dict = {"checked": 0, "unreadable": 0, "incomplete": 0, "live": 0}
    if not rows:
        return result
    if not shutil.which("git"):
        logger.warning("git is not installed: cannot check clones")
        return result | {"unreadable": len(rows), "error": "git is not installed"}

    logger.info(f"checking {len(rows)} clones...")
    now = utcnow()
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        read = list(zip(rows, pool.map(lambda r: read_clone(r.path), rows), strict=True))
        clones = [(row, clone) for row, clone in read if clone]
        # e.g. a folder on a drive that is not mounted: keep what the last check found
        result["unreadable"] = len(read) - len(clones)
        result["checked"] = len(clones)

        remote: dict[str, dict | str] = {}
        if gh:
            wanted: dict[str, set[str]] = defaultdict(set)
            for row, clone in clones:
                if row.repo and row.repo.host == "github.com":
                    wanted[row.repo.full_name].update(b.remote_name for b in clone.branches if b.remote_name)
            try:
                remote = gh.branches({name: sorted(branches) for name, branches in wanted.items()})
            except GitHubError as e:
                logger.warning(f"cannot get branches from GitHub, comparing with the last fetch instead: {e}")
                result["error"] = str(e)

        def compare(item: tuple[LocalClone, LocalGit]) -> bool:
            row, clone = item
            info = remote.get(row.repo.full_name) if row.repo and row.repo.host == "github.com" else None
            live = isinstance(info, dict)
            tips = {b["name"]: (b["sha"], parse_time(b["date"])) for b in info["branches"]} if live else {
                name: (sha, _utc(date)) for name, (sha, date) in clone.tracking.items()
            }
            if clone.detached and clone.head and live:
                clone.head.remote_name = info["default"]
            for b in clone.to_compare:
                tip = tips.get(b.remote_name or "")
                if tip is None:
                    b.state = UNKNOWN if b is clone.head and clone.detached else LOCAL_ONLY
                    continue
                b.remote_sha, b.remote_date = tip
                if b.date is None and b.sha == b.remote_sha and b.remote_date:
                    b.date = int(b.remote_date.replace(tzinfo=UTC).timestamp())
                base = compare_branch(clone, b, tip[0])
                if base and live:
                    try:
                        add_github_count(clone, b, base, gh.compare(row.repo.full_name, base, b.remote_name))
                    except GitHubError as e:
                        logger.warning(f"cannot compare {row.repo.full_name} {b.remote_name}: {e}")
            return live

        for (row, clone), live in zip(clones, pool.map(compare, clones), strict=True):
            _store(row, clone, live, now)
            result["live"] += live
            result["incomplete"] += clone.incomplete

    for repo in {row.repo for row, _ in clones if row.repo}:
        if isinstance(info := remote.get(repo.full_name), dict) and repo.host == "github.com":
            repo.branch_count = info["count"]
            repo.remote_branches = [{"name": b["name"], "date": b["date"]} for b in info["branches"]]
    session.commit()
    result |= Counter(row.sync_state for row, _ in clones)
    logger.info(f"clones checked: {result}")
    return result


def refresh_parents(session: Session, gh: GitHub) -> int:
    """Look up what each fork was forked from. Returns the number of forks with a known parent."""
    forks = session.scalars(select(Repo).where(Repo.is_fork, Repo.host == "github.com", Repo.gh_status == "ok")).all()
    if not forks:
        return 0
    parents = gh.parents([r.full_name for r in forks])
    found = 0
    for repo in forks:
        parent = parents.get(repo.full_name)
        if not parent:  # deleted, private, or the token may not read it
            continue
        repo.parent_full_name = parent["nameWithOwner"]
        repo.parent_stars = parent.get("stargazerCount")
        repo.parent_pushed_at = parse_time(parent.get("pushedAt"))
        found += 1
    session.commit()
    logger.info(f"fork parents: {found} of {len(forks)} known")
    return found
