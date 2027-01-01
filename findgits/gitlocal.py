"""Read local git checkouts without spawning git: remote URL, current branch, folder stats.

Reading .git/config and .git/HEAD directly is ~100x faster than `git remote -v` / `git branch`
and never touches the process working directory, so it is safe to run from many threads.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit
from loguru import logger

_SCP_RE = re.compile(r"^(?:[^@/\s]+@)?([^:/\s]+):(.+)$")  # git@github.com:owner/name.git
_HEAD_RE = re.compile(r"ref:\s*refs/|[0-9a-f]{40}")
_SECTION_RE = re.compile(r'^\[\s*([^\]\s"]+)(?:\s+"((?:[^"\\]|\\.)*)")?\s*\]')


def parse_remote(url: str | None) -> tuple[str, str] | None:
    """Normalize a git remote URL to (host, "owner/name").

    Handles https, ssh://, git://, scp-style (git@host:owner/name) and trailing .git or slashes.
    Returns None for local paths, file:// URLs and anything unrecognised.
    """
    url = (url or "").strip()
    if not url:
        return None
    if "://" in url:
        parts = urlsplit(url)
        if parts.scheme == "file":
            return None
        host, path = (parts.hostname or "").lower(), parts.path
    else:
        m = _SCP_RE.match(url)
        if not m or len(m.group(1)) == 1:  # a single letter is a Windows drive, not a host
            return None
        host, path = m.group(1).lower(), m.group(2)
    path = path.strip("/")
    if path.endswith(".git"):
        path = path[:-4].rstrip("/")
    if not host or "/" not in path:
        return None
    if host in ("www.github.com", "ssh.github.com"):
        host = "github.com"
    if host == "github.com":
        path = "/".join(path.split("/")[:2])
    return host, path


def repo_key(host: str, path: str) -> str:
    return f"{host}/{path}".lower()


def read_git_config(path: Path) -> dict[tuple[str, str | None], dict[str, str]]:
    """Minimal git-config parser: {(section, subsection): {key: value}}. Section and key names are lowercased."""
    result: dict[tuple[str, str | None], dict[str, str]] = {}
    current: dict[str, str] | None = None
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as e:
        logger.warning(f'Failed to read git config from {path}: {e}')
        return result
    for raw in lines:
        line = raw.strip()
        if not line or line[0] in "#;":
            continue
        if m := _SECTION_RE.match(line):
            current = result.setdefault((m.group(1).lower(), m.group(2)), {})
            continue
        if current is None or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] == '"':
            value = value[1:-1]
        current.setdefault(key.strip().lower(), value)  # first value wins (e.g. multiple urls)
    return result


def find_git_dir(worktree: Path) -> Path | None:
    """Return the git dir of a worktree, following `.git` files used by submodules and worktrees."""
    dotgit = worktree / ".git"
    if dotgit.is_dir():
        return dotgit
    if dotgit.is_file():
        try:
            text = dotgit.read_text(encoding="utf-8", errors="replace").strip()
        except OSError as e:
            logger.warning(f'Failed to read gitdir from {dotgit}: {e}')
            return None
        if text.startswith("gitdir:"):
            gitdir = Path(text[len("gitdir:") :].strip())
            if not gitdir.is_absolute():
                gitdir = worktree / gitdir
            return gitdir if gitdir.is_dir() else None
    return None


def is_git_dir(git_dir: Path, common_dir: Path) -> bool:
    """Whether git itself would accept this as a repository: a valid HEAD, objects/ and refs/.

    The objects may be gone (see clonecheck.py), but not the folder. Also needs a config, to find the remote.
    """
    try:
        head = (git_dir / "HEAD").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False
    return bool(_HEAD_RE.match(head)) and (common_dir / "objects").is_dir() and (common_dir / "refs").is_dir() and (common_dir / "config").is_file()


@dataclass
class GitInfo:
    remote_url: str | None
    branch: str | None
    remote: str | None  # name of the remote that remote_url belongs to
    git_dir: Path
    common_dir: Path  # differs from git_dir for linked worktrees: refs and config live here


def read_git_info(worktree: Path) -> GitInfo | None:
    """Remote URL (origin, else the first remote) and current branch, or None if not a valid git checkout."""
    gitdir = find_git_dir(worktree)
    if gitdir is None:
        return None
    common = gitdir
    commondir_file = gitdir / "commondir"  # linked worktrees keep config in the main repo's git dir
    if commondir_file.is_file():
        common = (gitdir / commondir_file.read_text(encoding="utf-8").strip()).resolve()
    if not is_git_dir(gitdir, common):
        return None
    config = read_git_config(common / "config")
    remotes = {sub: vals["url"] for (sec, sub), vals in config.items() if sec == "remote" and sub and "url" in vals}
    remote = "origin" if remotes.get("origin") else next(iter(remotes), None)
    remote_url = remotes[remote] if remote else None

    branch = None
    try:
        head = (gitdir / "HEAD").read_text(encoding="utf-8").strip()
        if head.startswith("ref: refs/heads/"):
            branch = head[len("ref: refs/heads/") :]
        elif head:
            branch = head[:12]  # detached HEAD: abbreviated sha
    except OSError as e:
        logger.warning(f'Failed to read HEAD from {gitdir}: {e}')
    return GitInfo(remote_url, branch, remote, gitdir, common)


@dataclass
class TreeStats:
    size_bytes: int = 0
    file_count: int = 0
    dir_count: int = 0
    last_modified: float = 0.0  # newest mtime outside .git (unix time)


def tree_stats(root: Path) -> TreeStats:
    """Size, file and dir counts in one pass. Symlinks are skipped, not followed."""
    stats = TreeStats()
    stack: list[tuple[str, bool]] = [(str(root), False)]
    while stack:
        directory, in_git = stack.pop()
        try:
            entries = os.scandir(directory)
        except OSError as e:
            logger.warning(f'Failed to scan directory {directory}: {e}')
            continue
        with entries:
            for entry in entries:
                try:
                    if entry.is_symlink():
                        continue
                    if entry.is_dir():
                        stats.dir_count += 1
                        stack.append((entry.path, in_git or entry.name == ".git"))
                    elif entry.is_file():
                        st = entry.stat()
                        stats.file_count += 1
                        stats.size_bytes += st.st_size
                        if not in_git and st.st_mtime > stats.last_modified:
                            stats.last_modified = st.st_mtime
                except OSError as e:
                    logger.warning(f'Failed to process entry {entry.path}: {e}')
                    continue
    return stats
