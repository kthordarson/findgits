import json
import unittest
from datetime import timedelta
from unittest.mock import patch

import httpx
from sqlalchemy import select

from findgits.forks import _batches, refresh_parents, sync_forks
from findgits.github import NO_ACCESS, TIMED_OUT, Comparison, GitHub, GitHubError, fork_to_row
from findgits.models import Repo, utcnow
from findgits.sync import sync_stars
from findgits.web import create_app

from .fakes import FakeGitHub, memory_db, node


class ForkGitHub(FakeGitHub):
    counts: dict = {}  # noqa: RUF012
    fail_after = None

    def fork_lists(self, counts, each):
        names = list(counts)
        if self.fail_after is not None and sum(c[0] == "fork_lists" for c in self.calls) >= self.fail_after:
            raise GitHubError("gone")
        self.calls.append(("fork_lists", tuple(names), each))
        return {n: NO_ACCESS if n == "b/blocked" else [fork_to_row(node(f"fan{i}/x", stargazerCount=9 - i)) for i in range(3)] for n in names}

    def parents(self, names):
        return {n: {"name": "up/stream", "stars": 5, "pushed_at": "2024-02-01T00:00:00Z", "branch": "main"} for n in names}

    def compare(self, full_name, base, head):
        self.calls.append(("compare", full_name, base, head))
        found = self.counts.get(head)
        if isinstance(found, Exception):
            raise found
        return found


def stars(*nodes):
    return [("2024-01-01T00:00:00Z", n) for n in nodes]


class ForksTest(unittest.TestCase):
    def setUp(self):
        self.gh = ForkGitHub(starred=stars(node("a/one"), node("b/blocked"), node("c/none", forkCount=0), node("me/fork", isFork=True)))
        self.Session = memory_db()
        self.session = self.Session()
        sync_stars(self.session, self.gh)

    def repo(self, name) -> Repo:
        return self.session.scalars(select(Repo).where(Repo.full_name == name)).one()

    @patch("findgits.forks.REPOS_PER_REQUEST", 2)
    def test_sync_in_steps_until_done_then_only_after_a_month(self):
        first = sync_forks(self.session, self.gh, seconds=0)
        self.assertEqual(first, {"loaded": 1, "failed": 1, "remaining": 1})
        self.assertEqual(sync_forks(self.session, self.gh, seconds=0), {"loaded": 1, "failed": 0, "remaining": 0})
        self.assertEqual(sync_forks(self.session, self.gh), {"loaded": 0, "failed": 0, "remaining": 0})
        asked = [n for call in self.gh.calls if call[0] == "fork_lists" for n in call[1]]
        self.assertEqual(sorted(asked), ["a/one", "b/blocked", "me/fork"])  # each once, and not the one without forks
        self.assertEqual([f["stars"] for f in self.repo("a/one").fork_list], [9, 8, 7])

        self.repo("a/one").forks_fetched_at = utcnow() - timedelta(days=31)
        self.session.commit()
        self.assertEqual(sync_forks(self.session, self.gh)["loaded"], 1)

    @patch("findgits.forks.REPOS_PER_REQUEST", 1)
    def test_an_error_keeps_what_was_loaded_before_it(self):
        self.gh.fail_after = 1
        with self.assertRaises(GitHubError):
            sync_forks(self.session, self.gh)
        self.session.rollback()
        self.gh.fail_after = None
        self.assertEqual(sync_forks(self.session, self.gh), {"loaded": 1, "failed": 1, "remaining": 0})  # 3 repos in all

    def test_requests_are_sized_by_expected_forks(self):
        def repo(forks):
            return Repo(forks=forks)

        sizes = [[r.forks for r in batch] for batch in _batches([repo(n) for n in (5000, 11, 10, 30, 1, 9, 9999, 3)])]
        self.assertEqual(sizes, [[5000, 11, 10, 30, 1, 9], [9999, 3]])  # 20 + 20 + 10 + 20 + 1 + 9 = 80
        self.assertEqual([len(b) for b in _batches([repo(1)] * 45)], [20, 20, 5])

    def test_parents(self):
        self.gh.counts = {"me:main": Comparison(2, 30)}
        self.assertEqual(refresh_parents(self.session, self.gh), 1)
        fork = self.repo("me/fork")
        self.assertEqual((fork.parent_full_name, fork.parent_stars, fork.parent_ahead, fork.parent_behind), ("up/stream", 5, 2, 30))
        self.assertIsNone(self.repo("a/one").parent_full_name)

    def test_web(self):
        client = create_app(self.Session, lambda: self.gh).test_client()
        rid = self.repo("a/one").id
        url = f"/api/repos/{rid}/forks"
        self.assertIsNone(client.get(url).get_json()["forks"])
        self.assertEqual(client.post("/api/forks/sync", json={}).get_json()["remaining"], 0)
        self.assertEqual([f["name"] for f in client.get(url).get_json()["forks"]], ["fan0/x", "fan1/x", "fan2/x"])

        self.gh.counts = {"fan0:main": Comparison(3, 1), "fan1:main": GitHubError("boom")}
        found = client.post(f"{url}/compare", json={"names": ["fan0/x", "fan1/x", "not/listed"]}).get_json()
        self.assertEqual(found["fan0/x"], {"compared": True, "ahead": 3, "behind": 1})
        self.assertIsNone(found["fan1/x"]["ahead"])
        self.assertNotIn("not/listed", found)
        stored = {f["name"]: f for f in client.get(url).get_json()["forks"]}
        self.assertEqual((stored["fan0/x"]["ahead"], stored["fan2/x"].get("compared")), (3, None))

        self.assertEqual(client.post(f"{url}/compare", json={"names": ["fan1/x"]}).status_code, 502)  # nothing worked: say so
        self.assertEqual(client.post(f"{url}/compare", json={"names": []}).status_code, 400)
        self.assertEqual(client.post(url, data="x").status_code, 415)
        self.assertNotIn("compared", client.post(url, json={}).get_json()["forks"][0])  # a reload starts afresh
        self.assertEqual(client.post(f"/api/repos/{self.repo('b/blocked').id}/forks", json={}).status_code, 502)


@patch("findgits.github.time.sleep")
class ForkListsTest(unittest.TestCase):
    def test_merges_both_orders_and_skips_a_repo_that_always_times_out(self, _sleep):
        def handler(request):
            query = json.loads(request.content)["query"]
            if '"huge"' in query:
                return httpx.Response(502)
            starred = {"nodes": [node("x/r", stargazerCount=5), None]}
            active = {"nodes": [node("x/r", stargazerCount=5), node("y/r", stargazerCount=7)]}
            aliases = query.count("repository(")
            return httpx.Response(200, json={"data": {f"r{i}": {"id": i, "starred": starred, "active": active} for i in range(aliases)}})

        gh = GitHub("token", transport=httpx.MockTransport(handler))
        found = gh.fork_lists({"o/a": 99, "o/huge": 99, "o/b": 99}, 25)
        self.assertEqual(found["o/huge"], TIMED_OUT)
        self.assertEqual([f["name"] for f in found["o/a"]], ["y/r", "x/r"])
        self.assertEqual(found["o/b"], found["o/a"])

    def test_second_order_is_only_asked_for_when_it_can_add_forks(self, _sleep):
        def handler(request):
            query = json.loads(request.content)["query"]
            self.assertEqual((query.count("STARGAZERS"), query.count("PUSHED_AT")), (2, 1))
            return httpx.Response(200, json={"data": {f"r{i}": {"id": i, "starred": {"nodes": [node("x/r")]}} for i in range(2)}})

        found = GitHub("token", transport=httpx.MockTransport(handler)).fork_lists({"o/few": 25, "o/many": 26}, 25)
        self.assertEqual([len(f) for f in found.values()], [1, 1])

    def test_something_went_wrong_is_retried(self, _sleep):
        replies = []

        def handler(request):
            replies.append(json.loads(request.content)["query"].count("repository("))
            if len(replies) < 4:  # status 200, no path: seen when a query is too heavy
                error = {"message": "Something went wrong while executing your query on 2026-12-31T11:31:08Z."}
                return httpx.Response(200, json={"data": None, "errors": [error]})
            return httpx.Response(200, json={"data": {f"r{i}": {"id": i} for i in range(replies[-1])}})

        found = GitHub("token", transport=httpx.MockTransport(handler)).fork_lists({"o/a": 9, "o/b": 9}, 25)
        self.assertEqual((found, replies), ({"o/a": [], "o/b": []}, [2, 1, 1, 1, 1]))

    def test_mutations_are_not_repeated(self, _sleep):
        calls = []

        def handler(request):
            calls.append(1)
            return httpx.Response(200, json={"errors": [{"message": "Something went wrong while executing your query"}]})

        with self.assertRaisesRegex(GitHubError, "Something went wrong"):
            GitHub("token", transport=httpx.MockTransport(handler)).create_list("x")
        self.assertEqual(len(calls), 1)

    def test_resource_limit_is_retried_with_fewer_repos(self, _sleep):
        def handler(request):
            aliases = json.loads(request.content)["query"].count("repository(")
            if aliases > 2:
                error = {"type": "RESOURCE_LIMITS_EXCEEDED", "message": "Resource limits for this query exceeded.", "path": ["r0"]}
                return httpx.Response(200, json={"data": {}, "errors": [error]})
            return httpx.Response(200, json={"data": {f"r{i}": {"id": i, "starred": None, "active": None} for i in range(aliases)}})

        gh = GitHub("token", transport=httpx.MockTransport(handler))
        self.assertEqual(gh.fork_lists({f"o/{i}": 99 for i in range(8)}, 25), {f"o/{i}": [] for i in range(8)})


if __name__ == "__main__":
    unittest.main()
