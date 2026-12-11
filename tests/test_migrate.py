import json
import os
import sqlite3
import tempfile
import unittest

from sqlalchemy import select

from findgits.migrate import migrate_legacy
from findgits.models import LocalClone, Repo, StarList

from .fakes import memory_db


def rest(full_name, **extra):
    return {
        "node_id": f"MDE_{full_name}",
        "full_name": full_name,
        "html_url": f"https://github.com/{full_name}",
        "language": "C",
        "topics": ["x"],
        "stargazers_count": 5,
        "license": {"spdx_id": "MIT", "name": "MIT"},
        "pushed_at": "2023-01-01T00:00:00Z",
        **extra,
    }


class MigrateTest(unittest.TestCase):
    def test_imports_everything_including_multi_list_memberships(self):
        path = os.path.join(tempfile.mkdtemp(), "old.db")
        old = sqlite3.connect(path)
        old.executescript("""
            CREATE TABLE cache_entries (id INTEGER PRIMARY KEY, cache_key TEXT, cache_type TEXT, data TEXT);
            CREATE TABLE gitrepo (id INTEGER PRIMARY KEY, git_url TEXT, branch TEXT);
            CREATE TABLE git_path (id INTEGER PRIMARY KEY, gitrepo_id INT, git_path TEXT, folder_size INT, file_count INT,
                subdir_count INT, git_path_mtime TEXT, first_scan TEXT, last_scan TEXT);
        """)
        add = lambda t, d: old.execute("INSERT INTO cache_entries (cache_type, data) VALUES (?, ?)", (t, json.dumps(d)))  # noqa: E731
        add("starred_repos", [rest("a/one"), rest("b/two")])
        add("repo_data", [rest("me/tool")])
        add("list_metadata", [{"name": "Tools", "description": "t", "list_url": "/stars/me/lists/tools"}])
        add("list_stars", {"Tools": {"hrefs": ["/a/one", "/b/two"]}, "C": {"hrefs": ["/a/one", "/c/new"]}})
        old.execute("INSERT INTO gitrepo VALUES (1, 'git://github.com/me/tool.git', 'main')")
        old.execute(
            "INSERT INTO git_path VALUES (1, 1, '/src/tool', 100, 3, 1, '2024-01-01 00:00:00', '2024-01-01 00:00:00', '2024-02-01 00:00:00')"
        )
        old.execute("INSERT INTO git_path VALUES (2, 1, '/backup/tool', 100, 3, 1, NULL, NULL, NULL)")
        old.commit()
        old.close()

        session = memory_db()()
        stats = migrate_legacy(session, path)
        self.assertEqual(stats, {"starred": 2, "metadata": 1, "clones": 2, "lists": 2, "memberships": 4})
        one = session.scalars(select(Repo).where(Repo.full_name == "a/one")).one()
        self.assertTrue(one.is_starred)
        self.assertEqual(sorted(lst.name for lst in one.lists), ["C", "Tools"])
        tool = session.scalars(select(Repo).where(Repo.full_name == "me/tool")).one()
        self.assertEqual(len(tool.clones), 2)
        self.assertEqual(session.scalars(select(StarList).where(StarList.name == "Tools")).one().slug, "tools")
        self.assertIsNone(session.scalars(select(Repo).where(Repo.full_name == "c/new")).one().fetched_at)

        # idempotent
        again = migrate_legacy(session, path)
        self.assertEqual((again["clones"], again["memberships"], again["lists"]), (0, 0, 0))
        self.assertEqual(len(session.scalars(select(LocalClone)).all()), 2)


if __name__ == "__main__":
    unittest.main()
