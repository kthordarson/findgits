import itertools
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from sqlalchemy import create_engine, inspect, select, text

from findgits.clonecheck import check_clones, refresh_parents
from findgits.github import Comparison, GitHubError
from findgits.models import LocalClone, Repo, make_engine
from findgits.scanner import ScanResult
from findgits.sync import record_scan, sync_stars
from findgits.web import create_app

from .fakes import FakeGitHub, memory_db, node

URL = "https://github.com/o/r"


def git(cwd, *args) -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")} | {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
    ident = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "init.defaultBranch=main"]
    return subprocess.run(["git", *ident, *args], cwd=cwd, env=env, check=True, capture_output=True, text=True).stdout.strip()


_messages = itertools.count()


def commit(cwd, n=1):
    for _ in range(n):  # equal commits in the same second would get the same id
        git(cwd, "commit", "-q", "--allow-empty", "-m", f"commit {next(_messages)}")


class UpstreamGitHub(FakeGitHub):
    """Answers from a real git repo that plays the part of o/r on GitHub."""

    def __init__(self, upstream):
        super().__init__(starred=[("2024-01-01T00:00:00Z", node("o/r"))])
        self.upstream = upstream

    def branches(self, wanted):
        refs = git(self.upstream, "for-each-ref", "--format=%(refname:short) %(objectname) %(committerdate:iso-strict)", "refs/heads")
        tips = [dict(zip(("name", "sha", "date"), line.split(), strict=True)) for line in refs.splitlines()]
        return {name: {"default": "main", "count": len(tips), "branches": tips} for name in wanted}

    def compare(self, full_name, base, head):
        self.calls.append(("compare", base, head))
        try:
            behind, ahead = git(self.upstream, "rev-list", "--left-right", "--count", f"{base}...{head}").split()
        except subprocess.CalledProcessError:
            return None
        return Comparison(int(ahead), int(behind))


@unittest.skipUnless(shutil.which("git"), "needs git")
class CloneCheckTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.upstream = self.tmp / "upstream"
        self.clone = self.tmp / "clones" / "r"
        git(self.tmp, "init", "-q", str(self.upstream))
        commit(self.upstream, 3)
        git(self.tmp, "clone", "-q", str(self.upstream), str(self.clone))
        git(self.clone, "remote", "set-url", "origin", URL)
        self.gh = UpstreamGitHub(self.upstream)
        self.Session = memory_db()
        self.session = self.Session()
        sync_stars(self.session, self.gh)
        record_scan(self.session, [ScanResult(str(self.clone), URL, "main", None)], [str(self.clone.parent)])

    def check(self, gh="live") -> LocalClone:
        self.result = check_clones(self.session, self.gh if gh == "live" else gh)
        return self.session.scalars(select(LocalClone)).one()

    def assertStatus(self, clone, state, ahead, behind):
        self.assertEqual((clone.sync_state, clone.ahead, clone.behind), (state, ahead, behind))

    def test_up_to_date(self):
        c = self.check()
        self.assertStatus(c, "up_to_date", 0, 0)
        self.assertTrue(c.compared_live)
        self.assertEqual((c.remote_branch, c.head_at), ("main", c.remote_head_at))
        self.assertIsNotNone(c.fetched_at)
        self.assertFalse(any(call[0] == "compare" for call in self.gh.calls))

    def test_behind_without_fetching(self):
        commit(self.upstream, 2)
        refs = git(self.clone, "for-each-ref")
        self.assertStatus(self.check(), "behind", 0, 2)
        self.assertEqual(git(self.clone, "for-each-ref"), refs)  # the clone is left alone

    def test_ahead_needs_no_github_count(self):
        commit(self.clone, 2)
        self.assertStatus(self.check(), "ahead", 2, 0)
        self.assertFalse(any(call[0] == "compare" for call in self.gh.calls))

    def test_diverged(self):
        commit(self.upstream, 2)
        commit(self.clone, 1)
        self.assertStatus(self.check(), "diverged", 1, 2)

    def test_force_pushed_remote(self):
        git(self.upstream, "reset", "-q", "--hard", "HEAD~1")
        git(self.upstream, "commit", "-q", "--allow-empty", "-m", "rewritten")
        self.assertStatus(self.check(), "diverged", 1, 1)

    def test_branches(self):
        git(self.clone, "branch", "only-here")
        git(self.clone, "branch", "renamed", "origin/main")
        git(self.clone, "branch", "-q", "--set-upstream-to=origin/main", "renamed")
        git(self.upstream, "branch", "only-there")
        c = self.check()
        local = {b["name"]: (b["state"], b["remote"]) for b in c.branches["local"]}
        self.assertEqual(local, {"main": ("up_to_date", "main"), "only-here": ("local_only", None), "renamed": ("up_to_date", "main")})
        self.assertEqual({b["name"] for b in c.repo.remote_branches}, {"main", "only-there"})
        self.assertEqual((c.local_branch_count, c.repo.branch_count), (3, 2))

    def test_detached_head_is_compared_with_default_branch(self):
        git(self.clone, "checkout", "-q", "--detach", "HEAD~1")
        self.assertStatus(self.check(), "behind", 0, 1)
        self.assertStatus(self.check(None), "unknown", None, None)

    def test_offline_and_github_failure_use_the_last_fetch(self):
        commit(self.upstream, 2)
        c = self.check(None)
        self.assertStatus(c, "up_to_date", 0, 0)
        self.assertFalse(c.compared_live)

        def boom(wanted):
            raise GitHubError("bad token")

        self.gh.branches = boom
        self.assertFalse(self.check().compared_live)
        self.assertEqual(self.result["error"], "bad token")

    def test_clone_without_objects_is_counted_by_github(self):
        commit(self.upstream, 2)
        shutil.rmtree(self.clone / ".git" / "objects")
        (self.clone / ".git" / "objects").mkdir()
        c = self.check()
        self.assertStatus(c, "behind", 0, 2)
        self.assertTrue(c.branches["incomplete"])

    def test_shallow_clone(self):
        shutil.rmtree(self.clone)
        git(self.tmp, "clone", "-q", "--depth=1", self.upstream.as_uri(), str(self.clone))
        git(self.clone, "remote", "set-url", "origin", URL)
        commit(self.upstream, 2)
        self.assertStatus(self.check(), "behind", 0, 2)
        commit(self.clone)  # not pushed, so GitHub cannot count it
        self.assertStatus(self.check(), "diverged", None, None)

    def test_vanished_folder_keeps_last_result(self):
        self.check()
        shutil.rmtree(self.clone)
        self.assertStatus(self.check(), "up_to_date", 0, 0)
        self.assertEqual(self.result["unreadable"], 1)

    def test_web(self):
        commit(self.upstream, 2)
        client = create_app(self.Session, lambda: self.gh).test_client()
        self.assertNotIn("sync_state", client.get("/api/repos").get_json()[0])
        self.assertEqual(client.post("/api/clones/check", json={}).get_json()["behind"], 1)
        repo = client.get("/api/repos").get_json()[0]
        self.assertEqual((repo["sync_state"], repo["behind"], repo["remote_branches"]), ("behind", 2, 1))
        self.assertGreaterEqual(repo["age_diff"], 0)
        detail = client.get(f"/api/repos/{repo['id']}").get_json()
        self.assertEqual(detail["clone_list"][0]["branches"]["local"][0]["behind"], 2)

        def no_token():
            raise GitHubError("no GitHub token")

        offline = create_app(self.Session, no_token).test_client().post("/api/clones/check", json={"repo_id": repo["id"]}).get_json()
        self.assertEqual((offline["checked"], offline["error"]), (1, "no GitHub token"))


class ForksAndSchemaTest(unittest.TestCase):
    def test_parents(self):
        gh = FakeGitHub(starred=[("2024-01-01T00:00:00Z", node("me/fork", isFork=True)), ("2024-01-01T00:00:00Z", node("a/b"))])
        gh.parents = lambda names: {n: {"nameWithOwner": "up/stream", "stargazerCount": 5, "pushedAt": "2024-02-01T00:00:00Z"} for n in names}
        session = memory_db()()
        sync_stars(session, gh)
        self.assertEqual(refresh_parents(session, gh), 1)
        parents = {r.full_name: r.parent_full_name for r in session.scalars(select(Repo))}
        self.assertEqual(parents, {"me/fork": "up/stream", "a/b": None})

    def test_old_database_gets_new_columns(self):
        path = Path(tempfile.mkdtemp()) / "old.db"
        engine = make_engine(str(path))
        with engine.begin() as conn:
            conn.execute(text("INSERT INTO local_clone (path, first_seen, last_scan, missing) VALUES ('/x', '2024-01-01', '2024-01-01', 0)"))
            conn.execute(text("ALTER TABLE local_clone DROP COLUMN sync_state"))
            conn.execute(text("ALTER TABLE local_clone DROP COLUMN branches"))
        engine.dispose()
        make_engine(str(path)).dispose()
        engine = create_engine(f"sqlite:///{path}")
        self.assertLessEqual({"sync_state", "branches"}, {c["name"] for c in inspect(engine).get_columns("local_clone")})
        with engine.connect() as conn:
            self.assertEqual(conn.execute(text("SELECT path FROM local_clone")).scalar(), "/x")


if __name__ == "__main__":
    unittest.main()
