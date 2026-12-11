"""findgits command line.

findgits sync                 fetch stars + lists from GitHub, fill in missing metadata
findgits scan PATH [PATH..]   find local git checkouts, link them to repos, flag duplicates
findgits refresh              re-fetch GitHub metadata (missing, or older than --max-age hours)
findgits stats | dupes | lists | dates | ratelimit
findgits web                  start the web UI
findgits migrate OLD_DB       import data from the legacy gitrepo.db
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from loguru import logger

from . import reports
from .github import GitHub, GitHubError, get_token
from .models import make_sessionmaker
from .scanner import DEFAULT_EXCLUDES, scan
from .sync import record_scan, refresh_metadata, sync_lists, sync_stars


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="findgits",
        description="Manage GitHub stars, star lists and local git clones.",
    )
    p.add_argument(
        "--db",
        default=os.getenv("FINDGITS_DB", "findgits.db"),
        help="SQLite file or SQLAlchemy URL (env FINDGITS_DB, default: findgits.db)",
    )
    p.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("sync", help="fetch stars and lists from GitHub")
    s.add_argument("--no-lists", action="store_true", help="skip star lists")
    s.add_argument(
        "--no-metadata",
        action="store_true",
        help="skip fetching metadata for non-starred repos",
    )

    s = sub.add_parser("scan", help="scan folders for git checkouts")
    s.add_argument("paths", nargs="+", type=Path)
    s.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="NAME",
        help="extra folder name to skip (repeatable)",
    )
    s.add_argument(
        "--no-stats",
        action="store_true",
        help="skip folder size/file counts (much faster)",
    )
    s.add_argument(
        "--offline",
        action="store_true",
        help="do not fetch GitHub metadata for newly found repos",
    )
    s.add_argument(
        "--prune",
        action="store_true",
        help="delete clones that no longer exist instead of flagging them",
    )
    s.add_argument(
        "--workers", type=int, default=8, help="threads for folder stats (default 8)"
    )

    s = sub.add_parser("refresh", help="re-fetch GitHub metadata")
    s.add_argument(
        "--max-age",
        type=float,
        metavar="HOURS",
        help="refresh repos whose metadata is older than this (default: only repos without metadata)",
    )

    sub.add_parser("stats", help="summary, list sizes, languages, topics").add_argument(
        "--top", type=int, default=20
    )
    sub.add_parser("dupes", help="repos cloned in more than one folder")
    s = sub.add_parser("lists", help="starred repos grouped by list")
    s.add_argument("name", nargs="?", help="only this list")
    s.add_argument("--top", type=int, default=20)
    s = sub.add_parser(
        "dates", help="clones behind/ahead of GitHub, long-untouched clones"
    )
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
        command.add_argument(
            "-v", "--verbose", action="store_true", default=argparse.SUPPRESS, help="debug logging"
        )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    for stream in (sys.stdout, sys.stderr):  # Windows consoles default to cp1252
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    logger.remove()
    logger.add(
        sys.stderr,
        level="DEBUG" if args.verbose else "INFO",
        format="<level>{level: <7}</level> {message}",
    )

    Session = make_sessionmaker(args.db)
    try:
        with Session() as session:
            match args.command:
                case "sync":
                    with GitHub.from_env() as gh:
                        sync_stars(session, gh)
                        if not args.no_lists:
                            sync_lists(session, gh)
                        if not args.no_metadata:
                            refresh_metadata(session, gh)
                case "scan":
                    results = scan(
                        args.paths,
                        DEFAULT_EXCLUDES | set(args.exclude),
                        not args.no_stats,
                        args.workers,
                    )
                    record_scan(
                        session, results, [str(p) for p in args.paths], prune=args.prune
                    )
                    if not args.offline:
                        if get_token():
                            with GitHub.from_env() as gh:
                                refresh_metadata(session, gh)
                        else:
                            logger.warning(
                                "no GitHub token set: skipping metadata fetch (use --offline to silence)"
                            )
                    reports.print_dupes(session)
                case "refresh":
                    with GitHub.from_env() as gh:
                        refresh_metadata(
                            session, gh, args.max_age, only_missing=args.max_age is None
                        )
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
        return 1
    except KeyboardInterrupt:
        return 130
    return 0
