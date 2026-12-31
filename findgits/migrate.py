"""One-off import from the legacy findgits database (gitrepo.db) so nothing has to be re-fetched.

Imports: starred repos + repo metadata from the old API cache, local folders (git_path),
star lists, and every list membership from the cached list pages (the old schema could only
store one list per repo, but the cache kept them all).
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from typing import Any

from loguru import logger
from sqlalchemy.orm import Session

from .gitlocal import parse_remote
from .models import LocalClone, StarList, utcnow
from .sync import RepoIndex


def rest_to_node(d: dict[str, Any]) -> dict[str, Any]:
    """Convert a GitHub REST repo object to the GraphQL shape that repo_to_row understands."""
    lic = d.get("license") or {}
    return {
        "id": d.get("node_id"),
        "nameWithOwner": d["full_name"],
        "url": d.get("html_url"),
        "description": d.get("description"),
        "homepageUrl": d.get("homepage"),
        "primaryLanguage": {"name": d["language"]} if d.get("language") else None,
        "repositoryTopics": {"nodes": [{"topic": {"name": t}} for t in d.get("topics") or []]},
        "licenseInfo": {"spdxId": lic.get("spdx_id"), "name": lic.get("name")} if lic else None,
        "stargazerCount": d.get("stargazers_count"),
        "forkCount": d.get("forks_count"),
        "issues": {"totalCount": d.get("open_issues_count")},
        "diskUsage": d.get("size"),
        "defaultBranchRef": {"name": d["default_branch"]} if d.get("default_branch") else None,
        "isFork": d.get("fork"),
        "isArchived": d.get("archived"),
        "isPrivate": d.get("private"),
        "isTemplate": d.get("is_template"),
        "createdAt": d.get("created_at"),
        "updatedAt": d.get("updated_at"),
        "pushedAt": d.get("pushed_at"),
    }


def _cache(old: sqlite3.Connection, cache_type: str) -> list[Any]:
    out = []
    for (data,) in old.execute("SELECT data FROM cache_entries WHERE cache_type = ?", (cache_type,)):
        try:
            out.append(json.loads(data))
        except (TypeError, json.JSONDecodeError) as e:
            logger.warning(f'Failed to decode cache entry for {cache_type}: {e}')
            continue
    return out


def _has_table(old: sqlite3.Connection, name: str) -> bool:
    return old.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def migrate_legacy(session: Session, old_db: str) -> dict:
    old = sqlite3.connect(f"file:{old_db}?mode=ro", uri=True)
    index = RepoIndex(session)
    stats = {"starred": 0, "metadata": 0, "clones": 0, "lists": 0, "memberships": 0}

    def import_rest(d: dict) -> Any:
        if not isinstance(d, dict) or not d.get("full_name") or d.get("_unavailable"):
            return None
        node = rest_to_node(d)
        repo = index.get_github(node["nameWithOwner"], node["id"])
        repo = index.apply(repo, node)
        repo.fetched_at = None  # legacy data: let the next refresh/sync update it
        return repo

    # starred repos (one big cached list) and per-repo metadata cache
    for blob in _cache(old, "starred_repos"):
        for d in blob:
            if (repo := import_rest(d)) is not None:
                repo.is_starred = True
                stats["starred"] += 1
    for blob in _cache(old, "repo_data"):
        for d in blob if isinstance(blob, list) else [blob]:
            if import_rest(d) is not None:
                stats["metadata"] += 1
    session.flush()

    # local folders
    if _has_table(old, "git_path"):
        rows = old.execute(
            "SELECT gp.git_path, gr.git_url, gr.branch, gp.folder_size, gp.file_count, gp.subdir_count, "
            "gp.git_path_mtime, gp.first_scan, gp.last_scan "
            "FROM git_path gp LEFT JOIN gitrepo gr ON gr.id = gp.gitrepo_id WHERE gp.git_path IS NOT NULL"
        ).fetchall()
        existing = {c.path for c in session.query(LocalClone)}
        for path, url, branch, size, files, dirs, mtime, first, last in rows:
            if path in existing:
                continue
            existing.add(path)
            parsed = parse_remote(url)
            session.add(
                LocalClone(
                    path=path,
                    remote_url=url,
                    branch=branch,
                    size_bytes=size,
                    file_count=files,
                    dir_count=dirs,
                    last_modified=_dt(mtime),
                    first_seen=_dt(first) or utcnow(),
                    last_scan=_dt(last) or utcnow(),
                    repo=index.get(*parsed) if parsed else None,
                )
            )
            stats["clones"] += 1

    # star lists and memberships
    lists: dict[str, StarList] = {lst.name.lower(): lst for lst in session.query(StarList)}

    def get_list(name: str, description: str | None = None, slug: str | None = None) -> StarList:
        lst = lists.get(name.lower())
        if lst is None:
            lst = StarList(name=name, description=description or None, slug=slug)
            session.add(lst)
            lists[name.lower()] = lst
            stats["lists"] += 1
        return lst

    for blob in _cache(old, "list_metadata"):
        for meta in blob:
            get_list(meta["name"], meta.get("description"), (meta.get("list_url") or "").rstrip("/").split("/")[-1] or None)
    for blob in _cache(old, "list_stars"):
        for name, data in blob.items():
            lst = get_list(name, data.get("description"))
            members = set(lst.repos)
            for href in data.get("hrefs", []):
                full_name = href.strip("/").split("github.com/")[-1]
                if full_name.count("/") != 1:
                    continue
                repo = index.get_github(full_name)
                if repo not in members:
                    lst.repos.append(repo)
                    members.add(repo)
                    stats["memberships"] += 1

    session.commit()
    old.close()
    logger.info(f"migrated from {old_db}: {stats}")
    return stats


def _dt(value) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value))
    except ValueError as e:
        logger.warning(f'Failed to parse datetime value {value}: {e}')
        return None
