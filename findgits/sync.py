"""Bring the database in line with GitHub (stars, lists, metadata) and the local disk (clones)."""

from __future__ import annotations

import os
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta

from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.orm import Session, selectinload

from .github import NO_ACCESS, NOT_FOUND, GitHub, parse_time, repo_to_row
from .gitlocal import parse_remote, repo_key
from .models import LocalClone, Repo, StarList, utcnow
from .scanner import ScanResult


class RepoIndex:
    """Find-or-create Repo rows by key or GitHub node id, with an in-memory index for bulk work."""

    def __init__(self, session: Session):
        self.session = session
        repos = session.scalars(select(Repo)).all()
        self.by_key = {r.key: r for r in repos}
        self.by_node = {r.node_id: r for r in repos if r.node_id}
        logger.debug(f"repo index: {len(self.by_key)} repos, {len(self.by_node)} with GitHub ids")

    def get(self, host: str, path: str, node_id: str | None = None) -> Repo:
        key = repo_key(host, path)
        repo = (self.by_node.get(node_id) if node_id else None) or self.by_key.get(key)
        if repo is None:
            repo = Repo(key=key, host=host, full_name=path, node_id=node_id)
            logger.debug(f"new repo {key}" + (f" ({node_id})" if node_id else ""))
            self.session.add(repo)
            self.by_key[key] = repo
            if node_id:
                self.by_node[node_id] = repo
        return repo

    def get_github(self, full_name: str, node_id: str | None = None) -> Repo:
        return self.get("github.com", full_name, node_id)

    def apply(self, repo: Repo, node: dict) -> Repo:
        """Copy GitHub metadata onto repo. Handles renames: if the node belongs to another row, merge into it."""
        row = repo_to_row(node)
        other = self.by_node.get(row["node_id"]) if row["node_id"] else None
        if other is not None and other is not repo:
            self.merge(repo, other)
            repo = other
        new_key = repo_key("github.com", row["full_name"])
        if new_key != repo.key and new_key not in self.by_key:  # renamed on GitHub
            logger.info(f"renamed on GitHub: {repo.key} -> {new_key}")
            self.by_key.pop(repo.key, None)
            repo.key = new_key
            self.by_key[new_key] = repo
        for k, v in row.items():
            setattr(repo, k, v)
        repo.gh_status = "ok"
        repo.fetched_at = utcnow()
        if repo.node_id:
            self.by_node[repo.node_id] = repo
        return repo

    def merge(self, src: Repo, dst: Repo) -> None:
        """Move clones, list memberships and star state from src to dst, then delete src."""
        logger.info(f"merging {src.key} into {dst.key} (same GitHub repo, {len(src.clones)} clones, {len(src.lists)} lists moved)")
        for clone in list(src.clones):
            clone.repo = dst
        for lst in list(src.lists):
            if lst not in dst.lists:
                dst.lists.append(lst)
        dst.is_starred = dst.is_starred or src.is_starred
        dst.starred_at = dst.starred_at or src.starred_at
        self.by_key.pop(src.key, None)
        if src.node_id and self.by_node.get(src.node_id) is src:
            self.by_node.pop(src.node_id)
        if src in self.session.new:
            self.session.expunge(src)
        else:
            self.session.delete(src)
        self.session.flush()


def sync_stars(session: Session, gh: GitHub) -> dict:
    """Mark every starred repo, refresh its metadata, and unmark repos that are no longer starred."""
    starred = gh.starred()  # before reading the DB, see sync_lists
    index = RepoIndex(session)
    seen: set[int] = set()
    new = 0
    for starred_at, node in starred:
        repo = index.get_github(node["nameWithOwner"], node["id"])
        if repo.id is None:
            new += 1
        repo = index.apply(repo, node)
        repo.is_starred = True
        repo.starred_at = parse_time(starred_at)
        session.flush()
        seen.add(repo.id)
    unstarred = 0
    for repo in session.scalars(select(Repo).where(Repo.is_starred)):
        if repo.id not in seen:
            logger.debug(f"no longer starred: {repo.full_name}")
            repo.is_starred = False
            repo.starred_at = None
            unstarred += 1
    session.commit()
    result = {"starred": len(starred), "new": new, "unstarred": unstarred}
    logger.info(f"stars synced: {result}")
    return result


def sync_lists(session: Session, gh: GitHub) -> dict:
    """Mirror GitHub star lists and their memberships. GitHub is the source of truth."""
    # Fetching takes a minute, in which the web UI can change lists too. Read the DB only afterwards, or
    # rows added meanwhile would be inserted twice.
    fetched = gh.lists()
    index = RepoIndex(session)
    query = select(StarList).options(selectinload(StarList.repos)).execution_options(populate_existing=True)
    local = session.scalars(query).all()
    by_node = {lst.node_id: lst for lst in local if lst.node_id}
    by_name = {lst.name.lower(): lst for lst in local if not lst.node_id}  # migrated, never synced
    keep: set[int] = set()
    memberships = 0
    for data in fetched:
        lst = by_node.get(data["id"])
        if lst is None and (lst := by_name.pop(data["name"].lower(), None)) is not None:
            logger.debug(f"list {data['name']!r}: linking migrated local list to GitHub id {data['id']}")
        if lst is None:
            logger.debug(f"list {data['name']!r}: new")
            lst = StarList(name=data["name"])
            session.add(lst)
        before = {r.key for r in lst.repos}
        lst.node_id = data["id"]
        lst.name = data["name"]
        lst.slug = data.get("slug")
        lst.description = data.get("description") or None
        lst.is_private = bool(data.get("isPrivate"))
        lst.created_at = parse_time(data.get("createdAt"))
        lst.updated_at = parse_time(data.get("updatedAt"))
        lst.repos = [index.get_github(item["nameWithOwner"], item["id"]) for item in data["items"]]
        after = {r.key for r in lst.repos}
        added, dropped = sorted(after - before), sorted(before - after)
        logger.debug(
            f"list {lst.name!r}: {len(after)} repos, +{len(added)} -{len(dropped)}"
            + (f" added: {_names(added)}" if added else "")
            + (f" removed: {_names(dropped)}" if dropped else "")
        )
        memberships += len(lst.repos)
        session.flush()
        keep.add(lst.id)
    removed = 0
    for lst in local:
        if lst.id not in keep:
            logger.debug(f"list {lst.name!r}: gone from GitHub, deleting locally")
            session.delete(lst)
            removed += 1
    session.commit()
    result = {"lists": len(keep), "memberships": memberships, "removed": removed}
    logger.info(f"lists synced: {result}")
    return result


def refresh_metadata(session: Session, gh: GitHub, max_age_hours: float | None = None, only_missing: bool = True) -> dict:
    """Fetch GitHub metadata for repos that have none (or older than max_age_hours)."""
    query = select(Repo).where(Repo.host == "github.com")
    if only_missing:
        query = query.where(Repo.fetched_at.is_(None))
    elif max_age_hours is not None:
        cutoff = utcnow() - timedelta(hours=max_age_hours)
        query = query.where((Repo.fetched_at.is_(None)) | (Repo.fetched_at < cutoff))
    repos = session.scalars(query).all()
    mode = "without metadata" if only_missing else f"older than {max_age_hours}h" if max_age_hours is not None else "all"
    logger.debug(f"metadata refresh: {len(repos)} GitHub repos {mode}")
    result = {"checked": len(repos), "found": 0, NOT_FOUND: 0, NO_ACCESS: 0}
    if not repos:
        return result
    index = RepoIndex(session)
    nodes = gh.repos([r.full_name for r in repos])
    for repo in repos:
        node = nodes.get(repo.full_name)
        if isinstance(node, dict):
            index.apply(repo, node)
            result["found"] += 1
        else:
            # NOT_FOUND: deleted, private or renamed away; NO_ACCESS: the token may not read it.
            # fetched_at is set either way, so a plain sync does not ask again (refresh --max-age does).
            repo.gh_status = node if node == NO_ACCESS else NOT_FOUND
            repo.fetched_at = utcnow()
            result[repo.gh_status] += 1
    session.commit()
    logger.info(f"metadata refreshed: {result}")
    return result


def _under(path: str, roots: list[str]) -> bool:
    p = os.path.normcase(path)
    for root in roots:
        try:
            if os.path.commonpath([p, root]) == root:
                return True
        except ValueError as e:  # different drives
            logger.warning(f'Failed to compare paths {p} and {root}: {e}')
            continue
    return False


def record_scan(session: Session, results: Iterable[ScanResult], roots: Iterable[str], prune: bool = False) -> dict:
    """Upsert clones from a scan and link them to repos. Clones under the scanned roots that
    were not found are flagged missing (or deleted with prune=True)."""
    index = RepoIndex(session)
    clones = {os.path.normcase(c.path): c for c in session.scalars(select(LocalClone))}
    now = utcnow()
    seen: set[str] = set()
    new = 0
    for r in results:
        norm = os.path.normcase(r.path)
        seen.add(norm)
        clone = clones.get(norm)
        if clone is None:
            clone = LocalClone(path=r.path, first_seen=now)
            session.add(clone)
            new += 1
        clone.remote_url = r.remote_url
        clone.branch = r.branch
        clone.last_scan = now
        clone.missing = False
        if r.stats is not None:
            clone.size_bytes = r.stats.size_bytes
            clone.file_count = r.stats.file_count
            clone.dir_count = r.stats.dir_count
            clone.last_modified = datetime.fromtimestamp(r.stats.last_modified, UTC).replace(tzinfo=None) if r.stats.last_modified else None
        parsed = parse_remote(r.remote_url)
        clone.repo = index.get(*parsed) if parsed else None
        logger.debug(
            f"{'new ' if clone.id is None else ''}clone {r.path} [{r.branch or '?'}] -> "
            + (clone.repo.key if clone.repo else f"no repo (remote: {r.remote_url or 'none'})")
        )

    norm_roots = [os.path.normcase(os.path.abspath(r)) for r in roots]
    missing = 0
    for norm, clone in clones.items():
        if norm not in seen and _under(clone.path, norm_roots):
            logger.debug(f"{'pruning' if prune else 'missing'}: {clone.path}")
            missing += 1
            if prune:
                session.delete(clone)
            else:
                clone.missing = True
    session.commit()
    result = {"found": len(seen), "new": new, "missing": missing, "pruned": missing if prune else 0}
    logger.info(f"scan recorded: {result}")
    return result


def _names(keys: list[str], limit: int = 10) -> str:
    return ", ".join(keys[:limit]) + (f" (+{len(keys) - limit} more)" if len(keys) > limit else "")


def find_dupes(session: Session) -> list[Repo]:
    """Repos with more than one (present) local clone."""
    counts = (
        select(LocalClone.repo_id)
        .where(LocalClone.repo_id.is_not(None), LocalClone.missing.is_(False))
        .group_by(LocalClone.repo_id)
        .having(func.count() > 1)
    )
    return list(session.scalars(select(Repo).where(Repo.id.in_(counts)).options(selectinload(Repo.clones)).order_by(Repo.key)))
