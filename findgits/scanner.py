"""Find git checkouts below one or more root folders."""

from __future__ import annotations

import os
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

from loguru import logger

from .gitlocal import TreeStats, read_git_info, tree_stats

DEFAULT_EXCLUDES = frozenset(
    {
        ".git",
        "node_modules",
        ".cargo",
        ".venv",
        "venv",
        "__pycache__",
        ".tox",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        "site-packages",
    }
)


@dataclass
class ScanResult:
    path: str
    remote_url: str | None
    branch: str | None
    stats: TreeStats | None


def find_worktrees(root: Path, excludes: Iterable[str] = DEFAULT_EXCLUDES) -> Iterator[Path]:
    """Yield every folder below root that has a .git entry (dir or file). Nested repos are included."""
    excludes = frozenset(excludes)
    stack = [str(root)]
    while stack:
        directory = stack.pop()
        try:
            with os.scandir(directory) as it:
                entries = list(it)
        except OSError as e:
            logger.debug(f"skip {directory}: {e}")
            continue
        if any(e.name == ".git" for e in entries):
            yield Path(directory)
        for entry in entries:
            if entry.name in excludes:
                continue
            try:
                if entry.is_dir(follow_symlinks=False):
                    stack.append(entry.path)
            except OSError:
                continue


def _inspect(path: Path, with_stats: bool) -> ScanResult | None:
    info = read_git_info(path)
    if info is None:
        logger.warning(f"not a valid git checkout: {path}")
        return None
    return ScanResult(str(path), info.remote_url, info.branch, tree_stats(path) if with_stats else None)


def scan(roots: Iterable[Path], excludes: Iterable[str] = DEFAULT_EXCLUDES, with_stats: bool = True, workers: int = 8) -> list[ScanResult]:
    paths: dict[str, Path] = {}
    for root in roots:
        for p in find_worktrees(Path(os.path.abspath(root)), excludes):
            paths.setdefault(os.path.normcase(str(p)), p)
    logger.info(f"found {len(paths)} git checkouts, inspecting{' (with folder stats)' if with_stats else ''}...")
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        results = pool.map(lambda p: _inspect(p, with_stats), paths.values())
        return [r for r in results if r is not None]
