import json
import unittest
from unittest import mock

import httpx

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
        self.assertEqual(api.page_sizes[:3], [50, 25, 12])  # one try per size, no repeated heavy queries
        self.assertTrue(all(size == 12 for size in api.page_sizes[3:]))  # keeps the size that worked

    def test_gives_up_with_clear_error_at_minimum_size(self, _sleep):
        api = FakeGraphQL(max_ok=0)
        with self.assertRaises(GitHubTimeout) as ctx:
            client(api).starred()
        self.assertIn("502 Bad Gateway", str(ctx.exception))
        self.assertNotIn("<html>", str(ctx.exception))
        self.assertEqual(api.page_sizes, [50, 25, 12, 10, 10, 10, 10])  # min size gets backoff retries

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

    def test_other_errors_are_not_retried_as_timeouts(self, _sleep):
        calls = []

        def handler(request):
            calls.append(1)
            return httpx.Response(401, json={"message": "Bad credentials"})

        with self.assertRaises(GitHubError) as ctx:
            client(handler).starred()
        self.assertNotIsInstance(ctx.exception, GitHubTimeout)
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
