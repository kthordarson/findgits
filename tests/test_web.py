import unittest

from sqlalchemy import select

from findgits.github import GitHubError
from findgits.models import LocalClone, StarList
from findgits.sync import sync_lists, sync_stars
from findgits.web import create_app

from .fakes import FakeGitHub, memory_db, node


class WebTest(unittest.TestCase):
    def setUp(self):
        self.Session = memory_db()
        self.gh = FakeGitHub(
            starred=[("2024-01-01T00:00:00Z", node("a/one")), ("2024-01-02T00:00:00Z", node("b/two"))],
            lists=[
                {"id": "L1", "name": "Tools", "items": [{"id": "R_a/one", "nameWithOwner": "a/one"}]},
                {"id": "L2", "name": "Fun", "items": []},
            ],
        )
        with self.Session() as s:
            sync_stars(s, self.gh)
            sync_lists(s, self.gh)
        self.client = create_app(self.Session, lambda: self.gh).test_client()

    def ids(self):
        repos = {r["full_name"]: r for r in self.client.get("/api/repos").get_json()}
        lists = {lst["name"]: lst["id"] for lst in self.client.get("/api/lists").get_json()}
        return repos, lists

    def test_index_and_listing(self):
        self.assertEqual(self.client.get("/").status_code, 200)
        self.assertEqual(self.client.get("/static/app.js").status_code, 200)
        repos, lists = self.ids()
        self.assertEqual(repos["a/one"]["list_ids"], [lists["Tools"]])
        self.assertTrue(repos["a/one"]["starred"])
        self.assertEqual(self.client.get("/api/summary").get_json()["starred_unlisted"], 1)
        detail = self.client.get(f"/api/repos/{repos['a/one']['id']}").get_json()
        self.assertEqual(detail["clone_list"], [])

    def test_listing_has_paths_of_present_clones(self):
        rid = self.ids()[0]["a/one"]["id"]
        with self.Session() as s:
            s.add_all([
                LocalClone(path="/src/two", repo_id=rid),
                LocalClone(path="/src/one", repo_id=rid),
                LocalClone(path="/gone/one", repo_id=rid, missing=True),
            ])
            s.commit()
        repos, _ = self.ids()
        self.assertEqual(repos["a/one"]["paths"], ["/src/one", "/src/two"])
        self.assertEqual(repos["b/two"]["paths"], [])

    def test_set_lists_writes_through_to_github(self):
        repos, lists = self.ids()
        rid = repos["b/two"]["id"]
        r = self.client.put(f"/api/repos/{rid}/lists", json={"list_ids": [lists["Tools"], lists["Fun"]]})
        self.assertEqual(r.status_code, 200, r.get_json())
        self.assertIn(("set_item_lists", "R_b/two", ("L1", "L2")), self.gh.calls)
        self.assertEqual(sorted(self.ids()[0]["b/two"]["list_ids"]), sorted([lists["Tools"], lists["Fun"]]))

    def test_mutations_require_json(self):
        repos, _ = self.ids()
        r = self.client.put(f"/api/repos/{repos['a/one']['id']}/lists", data="list_ids=1")
        self.assertEqual(r.status_code, 415)
        self.assertEqual(self.client.delete("/api/lists/1").status_code, 415)

    def test_unsynced_list_is_rejected(self):
        with self.Session() as s:
            s.add(StarList(name="local-only"))
            s.commit()
        repos, lists = self.ids()
        r = self.client.put(f"/api/repos/{repos['a/one']['id']}/lists", json={"list_ids": [lists["local-only"]]})
        self.assertEqual(r.status_code, 409)
        self.assertFalse(any(c[0] == "set_item_lists" for c in self.gh.calls))

    def test_list_crud(self):
        created = self.client.post("/api/lists", json={"name": "New", "description": "d"})
        self.assertEqual(created.status_code, 201)
        lid = created.get_json()["id"]
        self.assertEqual(self.client.patch(f"/api/lists/{lid}", json={"name": "Renamed"}).get_json()["name"], "Renamed")
        self.assertEqual(self.client.delete(f"/api/lists/{lid}", json={}).status_code, 204)
        with self.Session() as s:
            self.assertIsNone(s.scalars(select(StarList).where(StarList.name == "Renamed")).first())

    def test_star_toggle_and_github_error(self):
        repos, _ = self.ids()
        rid = repos["a/one"]["id"]
        self.assertEqual(self.client.put(f"/api/repos/{rid}/star", json={"starred": False}).get_json(), {"starred": False})
        self.assertFalse(self.ids()[0]["a/one"]["starred"])

        def boom(*a):
            raise GitHubError("Resource not accessible by personal access token")

        self.gh.set_star = boom
        r = self.client.put(f"/api/repos/{rid}/star", json={"starred": True})
        self.assertEqual(r.status_code, 502)
        self.assertIn("not accessible", r.get_json()["error"])
        self.assertFalse(self.ids()[0]["a/one"]["starred"])  # DB unchanged when GitHub refuses


if __name__ == "__main__":
    unittest.main()
