"""Forks of the repos we track, and the parents of the repos that are forks themselves.

A popular repo can have 100,000 forks, so only the most starred and the most recently pushed ones are
kept. Every request is committed: a sync that is cut short continues where it stopped. Counting the commits a fork is ahead or behind takes a request per fork, so that is only
done for the forks someone looks at.
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from loguru import logger
from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from .github import Comparison, GitHub, GitHubError, parse_time
from .models import Repo, utcnow

# GitHub needs about 40 ms per fork and gives up after 10 s
SYNC_EACH = 10  # most starred + most recently pushed, per repo
REFRESH_EACH = 50  # the same, when one repo is loaded on request
FORKS_PER_REQUEST = 80
REPOS_PER_REQUEST = 20
MAX_AGE = timedelta(days=30)


def sync_forks(session: Session, gh: GitHub, seconds: float = 30) -> dict:
    """Load the forks of repos that have none loaded yet, or not lately, for about `seconds`.

    Commits after every request. Returns {"loaded", "failed", "remaining"}; call again while there are repos remaining.
    """
    started = time.monotonic()
    due = (
        Repo.host == "github.com",
        Repo.gh_status == "ok",
        Repo.forks > 0,
        or_(Repo.forks_fetched_at.is_(None), Repo.forks_fetched_at < utcnow() - MAX_AGE),
    )
    order = (Repo.forks_fetched_at.is_not(None), Repo.forks_fetched_at, Repo.is_starred.desc(), Repo.id)
    repos = list(session.scalars(select(Repo).where(*due).order_by(*order)))
    result = {"loaded": 0, "failed": 0, "remaining": len(repos)}
    logger.debug(f'syncforks: {len(repos)} repos to check, batches: {len(list(_batches(repos)))}')
    for batch in _batches(repos):
        if result["loaded"] + result["failed"] and time.monotonic() - started > seconds:
            logger.warning(f'syncforks: time limit reached after {time.monotonic() - started:.2f} seconds')
            break
        found = gh.fork_lists({r.full_name: r.forks for r in batch}, SYNC_EACH)
        logger.debug(f'syncforks: found forks for batch: {found.keys()} ... batch size: {len(batch)}')
        for repo in batch:
            forks = found.get(repo.full_name)
            # a failure counts as fetched too, or the same repo would be asked for forever
            repo.forks_fetched_at = utcnow()
            if isinstance(forks, list):
                repo.fork_list = forks
                result["loaded"] += 1
            else:
                logger.warning(f"no forks loaded for {repo.full_name}: {forks}")
                result["failed"] += 1
            result["remaining"] -= 1
        session.commit()
    logger.info(f"forks synced: {result}")
    return result


def _batches(repos: list[Repo]) -> Iterator[list[Repo]]:
    """Group repos so that each request returns about FORKS_PER_REQUEST forks."""
    batch: list[Repo] = []
    size = 0
    for repo in repos:
        expected = repo.forks if repo.forks <= SYNC_EACH else 2 * SYNC_EACH
        if batch and (size + expected > FORKS_PER_REQUEST or len(batch) == REPOS_PER_REQUEST):
            yield batch
            batch, size = [], 0
        batch.append(repo)
        size += expected
    if batch:
        yield batch


def refresh_forks(session: Session, gh: GitHub, repo: Repo) -> None:
    """Load the forks of one repo now."""
    forks = gh.fork_lists({repo.full_name: repo.forks or 0}, REFRESH_EACH)[repo.full_name]
    if not isinstance(forks, list):
        raise GitHubError(f"cannot load the forks of {repo.full_name}: {forks}")
    repo.fork_list = forks
    repo.forks_fetched_at = utcnow()
    session.commit()


def compare_forks(session: Session, gh: GitHub, repo: Repo, names: Iterable[str]) -> dict[str, dict]:
    """Count the commits these forks are ahead of and behind repo; None where GitHub cannot tell."""
    wanted = set(names)
    forks = [f for f in repo.fork_list or [] if f["name"] in wanted and f["branch"]]
    if not repo.default_branch or not forks:
        return {}
    found = _compare_all(gh, [(repo.full_name, repo.default_branch, f["name"], f["branch"]) for f in forks])
    result = {
        f["name"]: {"compared": True, "ahead": c.ahead if c else None, "behind": c.behind if c else None} for f, c in zip(forks, found, strict=True)
    }
    session.refresh(repo, ["fork_list"])  # another request may have stored counts meanwhile
    repo.fork_list = [f | result.get(f["name"], {}) for f in repo.fork_list or []]
    session.commit()
    return result


def _compare_all(gh: GitHub, pairs: list[tuple[str, str, str, str]], workers: int = 8) -> list[Comparison | None]:
    """Compare forks with their upstream: [(upstream, branch, fork, branch)]. Raises only if every request failed."""
    errors: list[GitHubError] = []

    def compare(pair: tuple[str, str, str, str]) -> Comparison | None:
        upstream, base, fork, branch = pair
        try:
            return gh.compare(upstream, base, f"{fork.split('/')[0]}:{branch}")
        except GitHubError as e:
            logger.warning(f"cannot compare {fork} with {upstream}: {e}")
            errors.append(e)
            return None

    with ThreadPoolExecutor(max_workers=workers) as pool:
        found = list(pool.map(compare, pairs))
    if errors and len(errors) == len(pairs):
        raise errors[0]
    return found


def refresh_parents(session: Session, gh: GitHub) -> int:
    """Look up what each fork was forked from and how far it is ahead/behind. Returns the number of known parents."""
    forks = session.scalars(select(Repo).where(Repo.is_fork, Repo.host == "github.com", Repo.gh_status == "ok")).all()
    if not forks:
        return 0
    parents = gh.parents([r.full_name for r in forks])
    known = [(repo, parent) for repo in forks if (parent := parents.get(repo.full_name))]  # else deleted, private or no access
    for repo, parent in known:
        repo.parent_full_name = parent["name"]
        repo.parent_stars = parent["stars"]
        repo.parent_pushed_at = parse_time(parent["pushed_at"])
    comparable = [(repo, parent) for repo, parent in known if parent["branch"] and repo.default_branch]
    try:
        found = _compare_all(gh, [(p["name"], p["branch"], r.full_name, r.default_branch) for r, p in comparable])
        for (repo, _), c in zip(comparable, found, strict=True):
            repo.parent_ahead = c.ahead if c else None
            repo.parent_behind = c.behind if c else None
    except GitHubError as e:
        logger.warning(f"cannot compare forks with their parents: {e}")
    session.commit()
    logger.info(f"fork parents: {len(known)} of {len(forks)} known")
    return len(known)
