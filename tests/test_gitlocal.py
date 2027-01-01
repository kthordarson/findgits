import shutil
import tempfile
import unittest
from pathlib import Path

from findgits.gitlocal import parse_remote, read_git_info, repo_key, tree_stats
from findgits.scanner import find_worktrees, scan


def make_repo(path: Path, url: str | None = "https://github.com/Owner/Name.git", branch: str = "main") -> Path:
    git = path / ".git"
    for d in ("objects", "refs"):  # without these git does not see a repository
        (git / d).mkdir(parents=True)
    remote = f'[remote "origin"]\n\turl = {url}\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n' if url else ""
    (git / "config").write_text(f"[core]\n\tbare = false\n{remote}")
    (git / "HEAD").write_text(f"ref: refs/heads/{branch}\n")
    return path


class ParseRemoteTest(unittest.TestCase):
    def test_github_forms(self):
        for url in [
            "https://github.com/Owner/Name.git",
            "https://github.com/Owner/Name",
            "https://github.com/Owner/Name/",
            "git@github.com:Owner/Name.git",
            "ssh://git@github.com/Owner/Name.git",
            "git://github.com/Owner/Name.git",
            "https://user:tok@github.com/Owner/Name.git",
            "https://www.github.com/Owner/Name/tree/main",
        ]:
            with self.subTest(url=url):
                self.assertEqual(parse_remote(url), ("github.com", "Owner/Name"))

    def test_suffix_not_char_strip(self):  # the old code used rstrip(".git") which mangled "legit"
        self.assertEqual(parse_remote("https://github.com/a/legit.git"), ("github.com", "a/legit"))
        self.assertEqual(parse_remote("https://github.com/a/digit"), ("github.com", "a/digit"))

    def test_other_hosts_keep_full_path(self):
        self.assertEqual(parse_remote("git@gitlab.com:group/sub/proj.git"), ("gitlab.com", "group/sub/proj"))

    def test_local_and_invalid(self):
        for url in [
            None,
            "",
            "/srv/git/repo.git",
            "C:\\repos\\x",
            "C:/repos/x",
            "file:///srv/repo.git",
            "../other",
            "https://github.com/onlyowner",
        ]:
            with self.subTest(url=url):
                self.assertIsNone(parse_remote(url))

    def test_repo_key_lowercase(self):
        self.assertEqual(repo_key("github.com", "Owner/Name"), "github.com/owner/name")


class GitInfoTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)

    def test_reads_origin_and_branch(self):
        make_repo(self.tmp / "a", "git@github.com:x/y.git", "dev")
        info = read_git_info(self.tmp / "a")
        self.assertEqual((info.remote_url, info.branch), ("git@github.com:x/y.git", "dev"))

    def test_prefers_origin_over_other_remotes(self):
        repo = make_repo(self.tmp / "a", None)
        (repo / ".git" / "config").write_text(
            '[remote "upstream"]\n\turl = https://github.com/up/r\n[remote "origin"]\n\turl = https://github.com/me/r\n'
        )
        self.assertEqual(read_git_info(repo).remote_url, "https://github.com/me/r")

    def test_no_remote_and_detached_head(self):
        repo = make_repo(self.tmp / "a", None)
        (repo / ".git" / "HEAD").write_text("0123456789abcdef0123456789abcdef01234567\n")
        info = read_git_info(repo)
        self.assertIsNone(info.remote_url)
        self.assertEqual(info.branch, "0123456789ab")

    def test_gitdir_file(self):  # submodules / worktrees use a .git file
        real = make_repo(self.tmp / "store", "https://github.com/s/m").joinpath(".git")
        wt = self.tmp / "wt"
        wt.mkdir()
        (wt / ".git").write_text(f"gitdir: {real}\n")
        self.assertEqual(read_git_info(wt).remote_url, "https://github.com/s/m")

    def test_not_a_repo(self):
        (self.tmp / "plain").mkdir()
        self.assertIsNone(read_git_info(self.tmp / "plain"))

    def test_tree_stats_counts_and_skips_git_for_mtime(self):
        repo = make_repo(self.tmp / "a")
        (repo / "src").mkdir()
        (repo / "src" / "f.txt").write_text("hello")
        s = tree_stats(repo)
        self.assertEqual(s.file_count, 3)  # config, HEAD, f.txt
        self.assertEqual(s.dir_count, 4)  # .git, objects, refs, src
        self.assertEqual(s.size_bytes, sum(p.stat().st_size for p in repo.rglob("*") if p.is_file()))
        self.assertAlmostEqual(s.last_modified, (repo / "src" / "f.txt").stat().st_mtime)


class ScannerTest(unittest.TestCase):
    def test_finds_nested_and_skips_excluded(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        make_repo(tmp / "one")
        make_repo(tmp / "one" / "vendor" / "nested", "https://github.com/n/n")
        make_repo(tmp / "proj" / "node_modules" / "dep")
        (tmp / "empty").mkdir()
        found = sorted(p.relative_to(tmp).as_posix() for p in find_worktrees(tmp))
        self.assertEqual(found, ["one", "one/vendor/nested"])
        results = scan([tmp], with_stats=False)
        self.assertEqual(len(results), 2)
        self.assertTrue(all(r.stats is None for r in results))

    def test_scan_skips_invalid_checkouts(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        make_repo(tmp / "good")
        for name in ("objects", "refs"):
            (make_repo(tmp / f"no-{name}") / ".git" / name).rmdir()
        for name in ("HEAD", "config"):
            (make_repo(tmp / f"no-{name}") / ".git" / name).unlink()
        (make_repo(tmp / "bad-head") / ".git" / "HEAD").write_text("garbage\n")
        store = make_repo(tmp / "store")
        (store / ".git" / "objects").rmdir()
        for name, target in (("wt-invalid", store / ".git"), ("wt-gone", tmp / "gone")):
            (tmp / name).mkdir()
            (tmp / name / ".git").write_text(f"gitdir: {target}\n")
        self.assertEqual([r.path for r in scan([tmp], with_stats=False)], [str(tmp / "good")])


if __name__ == "__main__":
    unittest.main()
