import json
import unittest
from unittest import mock

import httpx
from loguru import logger

from findgits.github import GitHub, GitHubError, GitHubTimeout

from .fakes import node

STARS = [(f"2024-01-{i % 28 + 1:02d}T00:00:00Z", node(f"o/r{i}")) for i in range(95)]
BAD_GATEWAY = "<html><head><title>502 Bad Gateway</title></head><body>nginx</body></html>"


class FakeGraphQL:
    """Serves viewer.starredRepositories; answers 502 when a page is bigger than max_ok."""

    def __init__(self, max_ok: int):
        self.max_ok = max_ok
        self.page_sizes: list[int] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        v = body["variables"]
        self.page_sizes.append(v["first"])
        if v["first"] > self.max_ok:
            return httpx.Response(502, text=BAD_GATEWAY, headers={"content-type": "text/html"})
        start = int(v["cursor"] or 0)
        page = STARS[start : start + v["first"]]
        end = start + len(page)
        return httpx.Response(
            200,
            json={
                "data": {
                    "viewer": {
                        "starredRepositories": {
                            "totalCount": len(STARS),
                            "pageInfo": {"hasNextPage": end < len(STARS), "endCursor": str(end)},
                            "edges": [{"starredAt": at, "node": n} for at, n in page],
                        }
                    }
                }
            },
        )


def client(handler) -> GitHub:
    return GitHub("token", transport=httpx.MockTransport(handler))


@mock.patch("findgits.github.time.sleep")  # no real backoff waits in tests
class PaginationTest(unittest.TestCase):
    def test_halves_page_size_on_502_without_losing_pages(self, _sleep):
        api = FakeGraphQL(max_ok=15)
        stars = client(api).starred()
        self.assertEqual([n["nameWithOwner"] for _, n in stars], [n["nameWithOwner"] for _, n in STARS])
        self.assertEqual(api.page_sizes[:3], [100, 50, 25, 12])  # one try per size, no repeated heavy queries
        self.assertTrue(all(size == 12 for size in api.page_sizes[3:]))  # keeps the size that worked

    def test_gives_up_with_clear_error_at_minimum_size(self, _sleep):
        api = FakeGraphQL(max_ok=0)
        with self.assertRaises(GitHubTimeout) as ctx:
            client(api).starred()
        self.assertIn("502 Bad Gateway", str(ctx.exception))
        self.assertNotIn("<html>", str(ctx.exception))
        self.assertEqual(api.page_sizes, [100, 50, 25, 12, 10, 10, 10, 10])  # min size gets backoff retries

    def test_batch_metadata_splits_on_timeout(self, _sleep):
        def handler(request):
            query = json.loads(request.content)["query"]
            names = query.count("repository(")
            if names > 10:
                return httpx.Response(504, text="timeout")
            return httpx.Response(200, json={"data": {f"r{i}": None for i in range(names)}})

        names = [f"o/r{i}" for i in range(30)]
        out = client(handler).repos(names)
        self.assertEqual(sorted(out), sorted(names))

    def test_batch_metadata_per_repo_errors_do_not_fail_the_batch(self, _sleep):
        def handler(request):
            return httpx.Response(
                200,
                json={
                    "data": {"r0": node("o/ok"), "r1": None, "r2": None},
                    "errors": [
                        {"type": "NOT_FOUND", "path": ["r1"], "message": "Could not resolve to a Repository with the name 'o/gone'."},
                        {"type": "FORBIDDEN", "path": ["r2"], "message": "Resource not accessible by personal access token"},
                    ],
                },
            )

        out = client(handler).repos(["o/ok", "o/gone", "org/locked"])
        self.assertEqual(out["o/ok"]["nameWithOwner"], "o/ok")
        self.assertEqual((out["o/gone"], out["org/locked"]), ("not_found", "no_access"))

    def test_batch_metadata_raises_on_errors_not_about_one_repo(self, _sleep):
        def handler(request):
            errors = [{"message": "Something went wrong"}, {"message": "Something went wrong"}]
            return httpx.Response(200, json={"data": None, "errors": errors})

        with self.assertRaises(GitHubError) as ctx:
            client(handler).repos(["o/a"])
        self.assertEqual(str(ctx.exception), "Something went wrong (x2)")

    def test_lists_fetched_without_items_then_items_per_list(self, _sleep):
        members = {"L1": [f"o/a{i}" for i in range(130)], "L2": ["o/b"], "L3": []}
        queries = []

        def handler(request):
            body = json.loads(request.content)
            v, q = body["variables"], body["query"]
            queries.append(q)
            if "viewer" in q:
                self.assertNotIn("items", q)  # nesting items in the list page is what timed out
                nodes = [{"id": lid, "name": lid.lower(), "slug": lid.lower()} for lid in members]
                return httpx.Response(200, json={"data": {"viewer": {"lists": {"pageInfo": {"hasNextPage": False}, "nodes": nodes}}}})
            start = int(v["cursor"] or 0)
            names = members[v["id"]][start : start + v["first"]]
            end = start + len(names)
            items = {
                "pageInfo": {"hasNextPage": end < len(members[v["id"]]), "endCursor": str(end)},
                "nodes": [{"id": f"R_{n}", "nameWithOwner": n} for n in names],
            }
            return httpx.Response(200, json={"data": {"node": {"items": items}}})

        lists = client(handler).lists()
        self.assertEqual({lst["id"]: [i["nameWithOwner"] for i in lst["items"]] for lst in lists}, members)
        self.assertEqual(len(queries), 1 + 2 + 1 + 1)  # lists page + L1 in two pages + L2 + L3

    def test_other_errors_are_not_retried_as_timeouts(self, _sleep):
        calls = []

        def handler(request):
            calls.append(1)
            return httpx.Response(401, json={"message": "Bad credentials"})

        with self.assertRaises(GitHubError) as ctx:
            client(handler).starred()
        self.assertNotIsInstance(ctx.exception, GitHubTimeout)
        self.assertEqual(len(calls), 1)

    def test_refused_list_edit_says_which_token_to_use(self, _sleep):
        error = {"type": "FORBIDDEN", "message": "Resource not accessible by personal access token"}
        gh = client(lambda request: httpx.Response(200, json={"data": None, "errors": [error]}))
        with self.assertRaisesRegex(GitHubError, "not accessible.*classic token"):
            gh.set_item_lists("R_1", ["L_1"])
        with self.assertRaises(GitHubError) as ctx:
            gh.set_star("R_1", True)
        self.assertNotIn("classic token", str(ctx.exception))


class CompareAndBranchesTest(unittest.TestCase):
    def test_compare(self):
        def handler(request):
            self.assertEqual(request.url.raw_path.split(b"?")[0], b"/repos/o/r/compare/abc...feat/a%23b")
            self.assertEqual(request.url.params["page"], "2")  # page 1 carries the whole diff
            base = {"commit": {"committer": {"date": "2024-01-02T03:04:05Z"}}}
            return httpx.Response(200, json={"ahead_by": 3, "behind_by": 1, "base_commit": base})

        found = client(handler).compare("o/r", "abc", "feat/a#b")
        self.assertEqual((found.ahead, found.behind, found.base_date.isoformat()), (3, 1, "2024-01-02T03:04:05"))

    def test_compare_unknown_commit(self):
        self.assertIsNone(client(lambda _: httpx.Response(404, json={"message": "Not Found"})).compare("o/r", "abc", "main"))

    def test_compare_logs_unrelated_histories_as_debug(self):
        for response, level in (
            (httpx.Response(404, json={"message": "No common ancestor between main and x:main."}), "DEBUG"),
            (httpx.Response(404, json={"message": "Not Found"}), "WARNING"),
            (httpx.Response(404, text="<html>"), "WARNING"),
        ):
            logged = []
            sink = logger.add(lambda m: logged.append(m.record), level="DEBUG")
            try:
                self.assertIsNone(client(lambda _, r=response: r).compare("o/r", "main", "x:main"))
            finally:
                logger.remove(sink)
            self.assertEqual([r["level"].name for r in logged if "cannot compare" in r["message"]], [level])

    def test_branches_include_wanted_ones_beyond_the_first_page(self):
        def ref(name, date):
            return {"name": name, "target": {"oid": f"sha-{name}", "committedDate": date}}

        def handler(request):
            self.assertIn('w0: ref(qualifiedName: "refs/heads/zzz")', json.loads(request.content)["query"])
            main = ref("main", "2024-01-01T00:00:00Z")
            repo = {"defaultBranchRef": main, "refs": {"totalCount": 150, "nodes": [main]}, "w0": ref("zzz", "2024-02-01T00:00:00Z"), "w1": None}
            return httpx.Response(200, json={"data": {"r0": repo}})

        info = client(handler).branches({"o/r": ["zzz", "gone"]})["o/r"]
        self.assertEqual((info["default"], info["count"]), ("main", 150))
        self.assertEqual([(b["name"], b["sha"]) for b in info["branches"]], [("zzz", "sha-zzz"), ("main", "sha-main")])


if __name__ == "__main__":
    unittest.main()
