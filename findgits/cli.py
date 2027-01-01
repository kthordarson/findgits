"""findgits command line.

findgits sync                 fetch stars + lists from GitHub, fill in missing metadata
findgits scan PATH [PATH..]   find local git checkouts, link them to repos, flag duplicates
findgits check                compare clones with GitHub: ahead/behind, age, branches
findgits refresh              re-fetch GitHub metadata (missing, or older than --max-age hours)
findgits stats | dupes | lists | dates | ratelimit
findgits web                  start the web UI
findgits migrate OLD_DB       import data from the legacy gitrepo.db
"""

from __future__ import annotations

import argparse
import os
import platform
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from loguru import logger

from . import reports
from .clonecheck import check_clones
from .forks import refresh_parents, sync_forks
from .github import GitHub, GitHubError, get_token
from .models import make_sessionmaker
from .scanner import DEFAULT_EXCLUDES, scan
from .sync import record_scan, refresh_metadata, sync_lists, sync_stars


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="findgits", description="Manage GitHub stars, star lists and local git clones.")
    p.add_argument(
        "--db",
        default=os.getenv("FINDGITS_DB", "findgits.db"),
        help="SQLite file or SQLAlchemy URL (env FINDGITS_DB, default: findgits.db)",
    )
    p.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    p.add_argument(
        "--log-file",
        default=os.getenv("FINDGITS_LOG"),
        metavar="FILE",
        help="also write full debug logs (with tracebacks) to FILE, rotated at 5 MB (env FINDGITS_LOG)",
    )
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("sync", help="fetch stars and lists from GitHub")
    s.add_argument("--no-lists", action="store_true", help="skip star lists")
    s.add_argument("--no-stars", action="store_true", help="skip starred repos")
    s.add_argument("--no-metadata", action="store_true", help="skip fetching metadata for non-starred repos")
    s.add_argument("--no-forks", action="store_true", help="skip loading the forks of each repo (slow the first time)")
    s.add_argument("--forks", action="store_true", help="load the forks of each repo (slow the first time)")

    s = sub.add_parser("scan", help="scan folders for git checkouts")
    s.add_argument("paths", nargs="+", type=Path)
    s.add_argument("--exclude", action="append", default=[], metavar="NAME", help="extra folder name to skip (repeatable)")
    s.add_argument("--no-stats", action="store_true", help="skip folder size/file counts (much faster)")
    s.add_argument("--offline", action="store_true", help="do not fetch GitHub metadata for newly found repos")
    s.add_argument("--prune", action="store_true", help="delete clones that no longer exist instead of flagging them")
    s.add_argument("--workers", type=int, default=8, help="threads for folder stats (default 8)")

    s = sub.add_parser("check", help="compare known clones with GitHub (nothing is fetched into them)")
    s.add_argument("--offline", action="store_true", help="compare with the last git fetch instead of GitHub")

    s = sub.add_parser("refresh", help="re-fetch GitHub metadata")
    s.add_argument(
        "--max-age",
        type=float,
        metavar="HOURS",
        help="refresh repos whose metadata is older than this (default: only repos without metadata)",
    )

    sub.add_parser("stats", help="summary, list sizes, languages, topics").add_argument("--top", type=int, default=20)
    sub.add_parser("dupes", help="repos cloned in more than one folder")
    s = sub.add_parser("lists", help="starred repos grouped by list")
    s.add_argument("name", nargs="?", help="only this list")
    s.add_argument("--top", type=int, default=20)
    s = sub.add_parser("dates", help="clones behind/ahead of GitHub, long-untouched clones")
    s.add_argument("--top", type=int, default=20)
    sub.add_parser("ratelimit", help="show GitHub API rate limits")

    s = sub.add_parser("web", help="start the web UI")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=5000)
    s.add_argument("--debug", action="store_true")

    s = sub.add_parser("migrate", help="import a legacy gitrepo.db")
    s.add_argument("old_db", type=Path)

    # accept -v after the subcommand too (findgits sync -v); SUPPRESS keeps a top-level -v intact
    for command in sub.choices.values():
        command.add_argument("-v", "--verbose", action="store_true", default=argparse.SUPPRESS, help="debug logging")
    return p


VERBOSE_FORMAT = "<green>{time:HH:mm:ss.SSS}</green> <level>{level: <7}</level> <cyan>{name}:{function}:{line}</cyan> {message}"


def setup_logging(verbose: bool, log_file: str | None) -> None:
    for stream in (sys.stdout, sys.stderr):  # Windows consoles default to cp1252
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    logger.remove()
    if verbose:
        logger.add(sys.stderr, level="DEBUG", format=VERBOSE_FORMAT, backtrace=True, diagnose=False)
    else:
        logger.add(sys.stderr, level="INFO", format="<level>{level: <7}</level> {message}")
    if log_file:
        # diagnose=False: never dump local variables (they could include the token) into the file
        logger.add(log_file, level="DEBUG", rotation="5 MB", retention=3, encoding="utf-8", backtrace=True, diagnose=False)


def describe_db(db: str) -> str:
    if "://" not in db:
        return f"sqlite file {os.path.abspath(db)}"
    from sqlalchemy.engine import make_url

    return make_url(db).render_as_string(hide_password=True)


@contextmanager
def step(name: str) -> Iterator[None]:
    """Log how long a step took, and which step was running when something failed."""
    started = time.monotonic()
    logger.debug(f"{name}: start")
    try:
        yield
    except BaseException as e:
        logger.error(f"{name}: failed after {time.monotonic() - started:.1f}s ({type(e).__name__})")
        raise
    logger.debug(f"{name}: done in {time.monotonic() - started:.1f}s")


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    setup_logging(args.verbose, args.log_file)
    # logger.debug(f"findgits {args.command} | python {platform.python_version()} on {platform.platform()} | db: {describe_db(args.db)}")
    # logger.debug(f"arguments: {vars(args)}")
    # logger.debug(f"GitHub token: {'set' if get_token() else 'not set'}")

    started = time.monotonic()
    Session = make_sessionmaker(args.db)
    try:
        with Session() as session:
            match args.command:
                case "sync":
                    with GitHub.from_env() as gh:
                        if args.forks:
                            with step("load forks"):
                                while sync_forks(session, gh)["remaining"]:
                                    pass
                        if not args.no_stars:
                            with step("sync stars"):
                                sync_stars(session, gh)
                        if not args.no_lists:
                            with step("sync lists"):
                                sync_lists(session, gh)
                        if not args.no_metadata:
                            with step("refresh metadata"):
                                refresh_metadata(session, gh)
                                refresh_parents(session, gh)
                        if not args.no_forks:
                            with step("load forks"):
                                while sync_forks(session, gh)["remaining"]:
                                    pass
                case "scan":
                    with step("scan folders"):
                        results = scan(args.paths, DEFAULT_EXCLUDES | set(args.exclude), not args.no_stats, args.workers)
                    with step("record scan"):
                        record_scan(session, results, [str(p) for p in args.paths], prune=args.prune)
                    scanned = [r.path for r in results]
                    if args.offline or not get_token():
                        if not args.offline:
                            logger.warning("no GitHub token set: skipping metadata fetch (use --offline to silence)")
                        with step("check clones"):
                            check_clones(session, None, paths=scanned, workers=args.workers)
                    else:
                        with GitHub.from_env() as gh:
                            with step("refresh metadata"):
                                refresh_metadata(session, gh)
                                refresh_parents(session, gh)
                            with step("check clones"):
                                check_clones(session, gh, paths=scanned, workers=args.workers)
                    reports.print_dupes(session)
                case "check":
                    if args.offline:
                        check_clones(session, None)
                    else:
                        with GitHub.from_env() as gh:
                            check_clones(session, gh)
                case "refresh":
                    with GitHub.from_env() as gh:
                        refresh_metadata(session, gh, args.max_age, only_missing=args.max_age is None)
                        refresh_parents(session, gh)
                case "stats":
                    reports.print_stats(session, args.top)
                case "dupes":
                    reports.print_dupes(session)
                case "lists":
                    reports.print_lists(session, args.name, args.top)
                case "dates":
                    reports.print_dates(session, args.top)
                case "ratelimit":
                    with GitHub.from_env() as gh:
                        reports.print_rate_limit(gh.rate_limit())
                case "web":
                    from .web import serve

                    serve(Session, args.host, args.port, args.debug)
                case "migrate":
                    from .migrate import migrate_legacy

                    if not args.old_db.is_file():
                        logger.error(f"{args.old_db} not found")
                        return 1
                    migrate_legacy(session, str(args.old_db))
                    reports.print_stats(session, top=5)
    except GitHubError as e:
        logger.error(str(e))
        logger.opt(exception=True).debug("GitHub error details")
        return 1
    except KeyboardInterrupt:
        logger.warning("interrupted")
        return 130
    except Exception as e:
        logger.exception(f"unexpected error in {args.command!r}: {e}")
        return 1
    logger.debug(f"{args.command} finished in {time.monotonic() - started:.1f}s")
    return 0
