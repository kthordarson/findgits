"""Test doubles: an in-memory GitHub and a throwaway database."""

from __future__ import annotations

import itertools

from findgits.models import make_sessionmaker

_ids = itertools.count(1)


def node(full_name: str, node_id: str | None = None, **extra) -> dict:
    return {
        "id": node_id or f"R_{full_name}",
        "nameWithOwner": full_name,
        "url": f"https://github.com/{full_name}",
        "description": f"desc {full_name}",
        "homepageUrl": "",
        "primaryLanguage": {"name": "Python"},
        "repositoryTopics": {"nodes": [{"topic": {"name": "cli"}}]},
        "licenseInfo": {"spdxId": "MIT", "name": "MIT License"},
        "stargazerCount": 10,
        "forkCount": 1,
        "issues": {"totalCount": 2},
        "diskUsage": 100,
        "defaultBranchRef": {"name": "main"},
        "isFork": False,
        "isArchived": False,
        "isPrivate": False,
        "isTemplate": False,
        "createdAt": "2020-01-01T00:00:00Z",
        "updatedAt": "2024-01-01T00:00:00Z",
        "pushedAt": "2024-01-01T00:00:00Z",
        **extra,
    }


class FakeGitHub:
    def __init__(self, starred=None, lists=None, repos=None):
        self.starred_data = starred or []  # [(starredAt, node)]
        self.lists_data = lists or []  # [{"id", "name", ..., "items": [{"id", "nameWithOwner"}]}]
        self.repos_data = repos or {}  # full_name -> node
        self.calls: list[tuple] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def starred(self):
        return list(self.starred_data)

    def lists(self):
        return [dict(lst, items=list(lst["items"])) for lst in self.lists_data]

    def repos(self, full_names):
        self.calls.append(("repos", tuple(full_names)))
        return {n: self.repos_data.get(n) for n in full_names}

    def set_item_lists(self, item_id, list_ids):
        self.calls.append(("set_item_lists", item_id, tuple(list_ids)))
        return list_ids

    def set_star(self, item_id, starred):
        self.calls.append(("set_star", item_id, starred))

    def create_list(self, name, description=None, is_private=False):
        self.calls.append(("create_list", name))
        return {"id": f"UL_{next(_ids)}", "name": name, "slug": name.lower(), "description": description, "isPrivate": is_private}

    def update_list(self, list_id, name=None, description=None, is_private=None):
        self.calls.append(("update_list", list_id, name))
        return {"id": list_id, "name": name, "slug": (name or "").lower(), "description": description, "isPrivate": bool(is_private)}

    def delete_list(self, list_id):
        self.calls.append(("delete_list", list_id))


def memory_db():
    return make_sessionmaker("sqlite://")
