import os
import tempfile
import unittest

from sqlalchemy import select

from findgits.models import LocalClone, Repo, StarList, make_sessionmaker
from findgits.scanner import ScanResult
from findgits.sync import find_dupes, record_scan, refresh_metadata, sync_lists, sync_stars

from .fakes import FakeGitHub, memory_db, node


def item(full_name):
    return {"id": f"R_{full_name}", "nameWithOwner": full_name}


class SyncTest(unittest.TestCase):
    def setUp(self):
        self.session = memory_db()()

    def repo(self, full_name) -> Repo:
        return self.session.scalars(select(Repo).where(Repo.full_name == full_name)).one()

    def test_stars_then_unstar(self):
        gh = FakeGitHub(starred=[("2024-05-01T10:00:00Z", node("a/one")), ("2024-04-01T10:00:00Z", node("b/two"))])
        self.assertEqual(sync_stars(self.session, gh), {"starred": 2, "new": 2, "unstarred": 0})
        one = self.repo("a/one")
        self.assertTrue(one.is_starred)
        self.assertEqual(one.starred_at.isoformat(), "2024-05-01T10:00:00")  # real starred date, not "now"
        self.assertEqual((one.language, one.topics, one.license, one.stars, one.gh_status), ("Python", "cli", "MIT", 10, "ok"))

        gh.starred_data = gh.starred_data[:1]
        self.assertEqual(sync_stars(self.session, gh)["unstarred"], 1)
        self.assertFalse(self.repo("b/two").is_starred)

    def test_repo_in_multiple_lists(self):
        gh = FakeGitHub(
            starred=[("2024-01-01T00:00:00Z", node("a/one")), ("2024-01-01T00:00:00Z", node("b/two"))],
            lists=[
                {"id": "L1", "name": "Tools", "slug": "tools", "items": [item("a/one"), item("b/two")]},
                {"id": "L2", "name": "Python", "slug": "python", "items": [item("a/one")]},
            ],
        )
        sync_stars(self.session, gh)
        self.assertEqual(sync_lists(self.session, gh), {"lists": 2, "memberships": 3, "removed": 0})
        self.assertEqual(sorted(lst.name for lst in self.repo("a/one").lists), ["Python", "Tools"])

        gh.lists_data = gh.lists_data[:1]  # list deleted on GitHub
        self.assertEqual(sync_lists(self.session, gh)["removed"], 1)
        self.assertEqual([lst.name for lst in self.repo("a/one").lists], ["Tools"])

    def test_changes_made_elsewhere_while_fetching(self):
        path = os.path.join(tempfile.mkdtemp(), "x.db")
        Session = make_sessionmaker(path)
        starred = [("2024-01-01T00:00:00Z", node("a/one")), ("2024-01-01T00:00:00Z", node("b/two"))]
        gh = FakeGitHub(starred=starred, lists=[{"id": "L1", "name": "Tools", "items": [item("a/one")]}])
        with Session() as session:
            sync_stars(session, gh)
            sync_lists(session, gh)

        fetch_stars, fetch_lists = gh.starred, gh.lists

        def starred_meanwhile():  # e.g. a scan in another process finds a repo that was just starred
            with Session() as other:
                other.add(Repo(key="github.com/c/three", host="github.com", full_name="c/three"))
                other.commit()
            gh.starred_data = [*starred, ("2024-01-02T00:00:00Z", node("c/three"))]
            return fetch_stars()

        def lists_meanwhile():  # e.g. the web UI adds a repo to a list
            with Session() as other:
                repo = other.scalars(select(Repo).where(Repo.full_name == "b/two")).one()
                tools = other.scalars(select(StarList)).one()
                tools.repos.append(repo)
                other.commit()
            gh.lists_data[0]["items"].append(item("b/two"))
            return fetch_lists()

        gh.starred, gh.lists = starred_meanwhile, lists_meanwhile
        with Session() as session:
            self.assertEqual(sync_stars(session, gh)["starred"], 3)
            self.assertEqual(sync_lists(session, gh)["memberships"], 2)

    def test_lists_adopt_unsynced_local_list_by_name(self):
        self.session.add(StarList(name="tools"))
        self.session.commit()
        sync_lists(self.session, FakeGitHub(lists=[{"id": "L1", "name": "Tools", "items": []}]))
        lists = self.session.scalars(select(StarList)).all()
        self.assertEqual([(lst.name, lst.node_id) for lst in lists], [("Tools", "L1")])

    def test_scan_links_clones_and_flags_dupes(self):
        root = tempfile.mkdtemp()
        p1, p2, p3 = (os.path.join(root, n) for n in ("x", "y", "z"))
        results = [
            ScanResult(p1, "git@github.com:Owner/Proj.git", "main", None),
            ScanResult(p2, "https://github.com/owner/proj", "dev", None),  # same repo, different URL form/case
            ScanResult(p3, None, "main", None),  # no remote
        ]
        self.assertEqual(record_scan(self.session, results, [root])["new"], 3)
        repos = self.session.scalars(select(Repo)).all()
        self.assertEqual([r.key for r in repos], ["github.com/owner/proj"])
        self.assertEqual([r.key for r in find_dupes(self.session)], ["github.com/owner/proj"])

        # rescan without p2: it is flagged missing and no longer counts as a dupe
        record_scan(self.session, [results[0], results[2]], [root])
        self.assertTrue(self.session.scalars(select(LocalClone).where(LocalClone.path == p2)).one().missing)
        self.assertEqual(find_dupes(self.session), [])

        record_scan(self.session, [results[0], results[2]], [root], prune=True)
        self.assertEqual(len(self.session.scalars(select(LocalClone)).all()), 2)

    def test_scan_of_other_root_does_not_touch_clones_elsewhere(self):
        a, b = tempfile.mkdtemp(), tempfile.mkdtemp()
        record_scan(self.session, [ScanResult(os.path.join(a, "r"), "https://github.com/o/r", None, None)], [a])
        record_scan(self.session, [], [b])
        self.assertFalse(self.session.scalars(select(LocalClone)).one().missing)

    def test_refresh_metadata_marks_not_found(self):
        root = tempfile.mkdtemp()
        record_scan(
            self.session,
            [
                ScanResult(os.path.join(root, "a"), "https://github.com/o/exists", None, None),
                ScanResult(os.path.join(root, "b"), "https://github.com/o/gone", None, None),
                ScanResult(os.path.join(root, "c"), "https://gitlab.com/o/elsewhere", None, None),
            ],
            [root],
        )
        gh = FakeGitHub(repos={"o/exists": node("o/exists")})
        self.assertEqual(refresh_metadata(self.session, gh), {"checked": 2, "found": 1, "not_found": 1, "no_access": 0})
        self.assertEqual(self.repo("o/gone").gh_status, "not_found")
        self.assertEqual(refresh_metadata(self.session, gh)["checked"], 0)  # nothing left to fetch

    def test_renamed_repo_merges_into_existing_row(self):
        sync_stars(self.session, FakeGitHub(starred=[("2024-01-01T00:00:00Z", node("o/new-name", "R_1"))]))
        root = tempfile.mkdtemp()
        record_scan(self.session, [ScanResult(os.path.join(root, "old"), "https://github.com/o/old-name", None, None)], [root])
        # GitHub resolves the old name to the renamed repo (same node id)
        refresh_metadata(self.session, FakeGitHub(repos={"o/old-name": node("o/new-name", "R_1")}))
        repos = self.session.scalars(select(Repo)).all()
        self.assertEqual([r.full_name for r in repos], ["o/new-name"])
        self.assertEqual(len(repos[0].clones), 1)


if __name__ == "__main__":
    unittest.main()
