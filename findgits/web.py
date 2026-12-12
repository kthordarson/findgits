"""Small Flask app: JSON API + a single-page UI (static/index.html).

Edits to lists and stars are written to GitHub first, then to the local DB, so the two never drift.
Binds to 127.0.0.1 by default. Mutating endpoints only accept application/json bodies, which a
cross-site page cannot send without a CORS preflight (which this app never grants).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from pathlib import Path

from flask import Flask, abort, jsonify, request, send_from_directory
from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from .github import GitHub, GitHubError
from .models import LocalClone, Repo, StarList, list_membership
from .reports import summary
from .sync import refresh_metadata, sync_lists, sync_stars

STATIC = Path(__file__).parent / "static"


def iso(dt) -> str | None:
    return dt.isoformat() + "Z" if dt else None


def repo_json(r: Repo, list_ids: list[int], clone_count: int, clone_size: int | None) -> dict:
    return {
        "id": r.id,
        "full_name": r.full_name,
        "host": r.host,
        "url": r.url or f"https://{r.host}/{r.full_name}",
        "description": r.description,
        "language": r.language,
        "topics": r.topic_list,
        "license": r.license,
        "stars": r.stars,
        "forks": r.forks,
        "open_issues": r.open_issues,
        "size_kb": r.size_kb,
        "fork": r.is_fork,
        "archived": r.is_archived,
        "private": r.is_private,
        "starred": r.is_starred,
        "starred_at": iso(r.starred_at),
        "pushed_at": iso(r.pushed_at),
        "updated_at": iso(r.updated_at),
        "created_at": iso(r.created_at),
        "gh_status": r.gh_status,
        "list_ids": list_ids,
        "clones": clone_count,
        "clone_size": clone_size,
    }


def list_json(lst: StarList, count: int) -> dict:
    return {
        "id": lst.id,
        "name": lst.name,
        "description": lst.description,
        "private": lst.is_private,
        "synced": lst.node_id is not None,
        "count": count,
    }


def create_app(Session: sessionmaker, github_factory: Callable[[], GitHub] = GitHub.from_env) -> Flask:
    app = Flask(__name__, static_folder=None)

    def gh() -> GitHub:
        try:
            return github_factory()
        except GitHubError as e:
            abort(_error(400, str(e)))

    def body() -> dict:
        if not request.is_json:
            abort(_error(415, "expected application/json"))
        return request.get_json(silent=True) or {}

    @app.errorhandler(GitHubError)
    def github_error(e: GitHubError):
        logger.warning(f"GitHub error: {e}")
        return jsonify(error=f"GitHub: {e}"), 502

    @app.get("/")
    def index():
        return send_from_directory(STATIC, "index.html")

    @app.get("/static/<path:name>")
    def static_files(name: str):
        return send_from_directory(STATIC, name)

    @app.get("/api/summary")
    def api_summary():
        with Session() as s:
            return jsonify(summary(s))

    @app.get("/api/repos")
    def api_repos():
        with Session() as s:
            memberships: dict[int, list[int]] = defaultdict(list)
            for list_id, repo_id in s.execute(select(list_membership.c.list_id, list_membership.c.repo_id)):
                memberships[repo_id].append(list_id)
            clones = {
                repo_id: (n, size)
                for repo_id, n, size in s.execute(
                    select(LocalClone.repo_id, func.count(), func.sum(LocalClone.size_bytes))
                    .where(LocalClone.missing.is_(False), LocalClone.repo_id.is_not(None))
                    .group_by(LocalClone.repo_id)
                )
            }
            repos = s.scalars(select(Repo)).all()
            return jsonify([repo_json(r, memberships.get(r.id, []), *clones.get(r.id, (0, None))) for r in repos])

    @app.get("/api/repos/<int:repo_id>")
    def api_repo(repo_id: int):
        with Session() as s:
            r = s.get(Repo, repo_id) or abort(404)
            clones = list(r.clones)
            data = repo_json(
                r,
                [lst.id for lst in r.lists],
                sum(not c.missing for c in clones),
                sum(c.size_bytes or 0 for c in clones if not c.missing) or None,
            )
            data["homepage"] = r.homepage
            data["default_branch"] = r.default_branch
            data["fetched_at"] = iso(r.fetched_at)
            data["clone_list"] = [
                {
                    "path": c.path,
                    "branch": c.branch,
                    "remote_url": c.remote_url,
                    "size_bytes": c.size_bytes,
                    "file_count": c.file_count,
                    "last_modified": iso(c.last_modified),
                    "last_scan": iso(c.last_scan),
                    "missing": c.missing,
                }
                for c in sorted(clones, key=lambda c: c.path)
            ]
            return jsonify(data)

    @app.put("/api/repos/<int:repo_id>/lists")
    def api_set_repo_lists(repo_id: int):
        wanted = set(body().get("list_ids", []))
        with Session() as s:
            repo = s.get(Repo, repo_id) or abort(404)
            lists = s.scalars(select(StarList).where(StarList.id.in_(wanted))).all() if wanted else []
            if len(lists) != len(wanted):
                abort(_error(400, "unknown list id"))
            if not repo.node_id or any(not lst.node_id for lst in lists):
                abort(_error(409, "repo or list not synced with GitHub yet - run `findgits sync`"))
            logger.debug(f"set lists of {repo.full_name}: {sorted(lst.name for lst in repo.lists)} -> {sorted(lst.name for lst in lists)}")
            with gh() as client:
                client.set_item_lists(repo.node_id, [lst.node_id for lst in lists])
            repo.lists = list(lists)
            s.commit()
            return jsonify(list_ids=[lst.id for lst in lists])

    @app.put("/api/repos/<int:repo_id>/star")
    def api_set_star(repo_id: int):
        starred = bool(body().get("starred"))
        with Session() as s:
            repo = s.get(Repo, repo_id) or abort(404)
            if not repo.node_id:
                abort(_error(409, "repo has no GitHub id - run `findgits sync` or `findgits refresh`"))
            logger.debug(f"{'star' if starred else 'unstar'} {repo.full_name}")
            with gh() as client:
                client.set_star(repo.node_id, starred)
            repo.is_starred = starred
            s.commit()
            return jsonify(starred=starred)

    @app.get("/api/lists")
    def api_lists():
        with Session() as s:
            counts = dict(s.execute(select(list_membership.c.list_id, func.count()).group_by(list_membership.c.list_id)).all())
            lists = s.scalars(select(StarList).order_by(func.lower(StarList.name))).all()
            return jsonify([list_json(lst, counts.get(lst.id, 0)) for lst in lists])

    @app.post("/api/lists")
    def api_create_list():
        data = body()
        name = (data.get("name") or "").strip()
        if not name:
            abort(_error(400, "name is required"))
        logger.debug(f"create list {name!r}")
        with gh() as client:
            node = client.create_list(name, data.get("description"), bool(data.get("private")))
        with Session() as s:
            lst = StarList(
                node_id=node["id"],
                name=node["name"],
                slug=node.get("slug"),
                description=node.get("description") or None,
                is_private=bool(node.get("isPrivate")),
            )
            s.add(lst)
            s.commit()
            return jsonify(list_json(lst, 0)), 201

    @app.patch("/api/lists/<int:list_id>")
    def api_update_list(list_id: int):
        data = body()
        with Session() as s:
            lst = s.get(StarList, list_id) or abort(404)
            if not lst.node_id:
                abort(_error(409, "list not synced with GitHub yet - run `findgits sync`"))
            logger.debug(f"update list {lst.name!r}: {data}")
            with gh() as client:
                node = client.update_list(lst.node_id, data.get("name"), data.get("description"), data.get("private"))
            lst.name = node["name"]
            lst.slug = node.get("slug")
            lst.description = node.get("description") or None
            lst.is_private = bool(node.get("isPrivate"))
            s.commit()
            return jsonify(list_json(lst, len(lst.repos)))

    @app.delete("/api/lists/<int:list_id>")
    def api_delete_list(list_id: int):
        body()
        with Session() as s:
            lst = s.get(StarList, list_id) or abort(404)
            logger.debug(f"delete list {lst.name!r} ({len(lst.repos)} repos)")
            if lst.node_id:
                with gh() as client:
                    client.delete_list(lst.node_id)
            s.delete(lst)
            s.commit()
            return "", 204

    @app.post("/api/sync")
    def api_sync():
        body()
        with gh() as client, Session() as s:
            result = {"stars": sync_stars(s, client), "lists": sync_lists(s, client), "metadata": refresh_metadata(s, client)}
            return jsonify(result)

    return app


def _error(status: int, message: str):
    response = jsonify(error=message)
    response.status_code = status
    return response


def serve(Session: sessionmaker, host: str = "127.0.0.1", port: int = 5000, debug: bool = False) -> None:
    app = create_app(Session)
    logger.info(f"findgits web UI on http://{host}:{port}/")
    app.run(host=host, port=port, debug=debug)
