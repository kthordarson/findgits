"""Plain-text reports for the CLI."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session, selectinload

from .models import LocalClone, Repo, StarList, list_membership, utcnow
from .sync import find_dupes


def human_size(n: int | None) -> str:
    if n is None:
        return "?"
    size = float(n)
    for unit in ("B", "K", "M", "G"):
        if size < 1024 or unit == "G":
            return f"{size:.0f}{unit}" if unit == "B" else f"{size:.1f}{unit}"
        size /= 1024
    return f"{size:.1f}T"  # pragma: no cover


def bar(value: int, maximum: int, width: int = 20) -> str:
    filled = int(width * value / maximum) if maximum else 0
    return "█" * filled + "░" * (width - filled)


def summary(session: Session) -> dict:
    count = lambda q: session.scalar(select(func.count()).select_from(q.subquery()))  # noqa: E731
    listed = select(list_membership.c.repo_id).distinct()
    return {
        "repos": count(select(Repo.id)),
        "starred": count(select(Repo.id).where(Repo.is_starred)),
        "starred_unlisted": count(select(Repo.id).where(Repo.is_starred, Repo.id.not_in(listed))),
        "lists": count(select(StarList.id)),
        "clones": count(select(LocalClone.id).where(LocalClone.missing.is_(False))),
        "missing_clones": count(select(LocalClone.id).where(LocalClone.missing)),
        "cloned_repos": count(select(LocalClone.repo_id).where(LocalClone.missing.is_(False), LocalClone.repo_id.is_not(None)).distinct()),
        "dupes": len(find_dupes(session)),
        "no_metadata": count(select(Repo.id).where(Repo.host == "github.com", Repo.gh_status.is_(None))),
    }


def print_stats(session: Session, top: int = 20) -> None:
    s = summary(session)
    print("\nSUMMARY")
    print("-" * 50)
    for k, v in s.items():
        print(f"  {k.replace('_', ' '):<20} {v:>8,}")

    rows = session.execute(
        select(StarList.name, func.count(list_membership.c.repo_id))
        .outerjoin(list_membership, list_membership.c.list_id == StarList.id)
        .group_by(StarList.id)
        .order_by(func.count(list_membership.c.repo_id).desc())
    ).all()
    if rows:
        biggest = max(c for _, c in rows) or 1
        print(f"\nSTAR LISTS ({len(rows)})")
        print("-" * 50)
        for name, c in rows:
            print(f"  {name[:24]:<24} {c:>5}  {bar(c, biggest)}")
        print(f"  {'(not in any list)':<24} {s['starred_unlisted']:>5}")

    langs = Counter(session.scalars(select(Repo.language).where(Repo.is_starred, Repo.language.is_not(None))))
    if langs:
        print(f"\nTOP {top} LANGUAGES (starred)")
        print("-" * 50)
        biggest = langs.most_common(1)[0][1]
        for lang, c in langs.most_common(top):
            print(f"  {lang[:24]:<24} {c:>5}  {bar(c, biggest)}")

    topics = Counter(t for ts in session.scalars(select(Repo.topics).where(Repo.topics.is_not(None))) for t in ts.split(","))
    if topics:
        print(f"\nTOP {top} TOPICS")
        print("-" * 50)
        print("  " + ", ".join(f"{t} ({c})" for t, c in topics.most_common(top)))


def print_dupes(session: Session) -> None:
    dupes = find_dupes(session)
    if not dupes:
        print("No duplicate clones found.")
        return
    wasted = 0
    print(f"\n{len(dupes)} repos are cloned more than once:\n")
    for repo in dupes:
        clones = sorted((c for c in repo.clones if not c.missing), key=lambda c: c.last_modified or datetime.min, reverse=True)
        print(f"{repo.full_name}  ({repo.host})")
        for i, c in enumerate(clones):
            when = c.last_modified.strftime("%Y-%m-%d") if c.last_modified else "?"
            print(f"   {'*' if i == 0 else ' '} {c.path}  [{c.branch or '?'}]  {human_size(c.size_bytes)}  modified {when}")
            if i:
                wasted += c.size_bytes or 0
        print()
    print(f"(* = most recently modified) — removing the others would free about {human_size(wasted)}")


def print_lists(session: Session, list_name: str | None = None, top: int = 20) -> None:
    query = select(StarList).options(selectinload(StarList.repos)).order_by(StarList.name)
    if list_name:
        query = query.where(func.lower(StarList.name) == list_name.lower())
    lists = session.scalars(query).all()
    if not lists:
        print("No lists found." + ("" if list_name else " Run `findgits sync` first."))
        return
    for lst in lists:
        repos = sorted(lst.repos, key=lambda r: r.stars or 0, reverse=True)
        print(f"\n{lst.name} ({len(repos)} repos){' [private]' if lst.is_private else ''}")
        if lst.description:
            print(f"  {lst.description}")
        print("-" * 100)
        for r in repos[:top]:
            desc = (r.description or "").replace("\n", " ")
            print(f"{r.stars or 0:>8,}  {(r.language or '-')[:12]:<12}  {r.full_name[:40]:<40}  {desc[:60]}")
        if len(repos) > top:
            print(f"  ... and {len(repos) - top} more")


def print_dates(session: Session, top: int = 20, slack_days: int = 7) -> None:
    """Compare local clone activity with GitHub push dates."""
    clones = session.scalars(
        select(LocalClone).where(LocalClone.missing.is_(False), LocalClone.repo_id.is_not(None)).options(selectinload(LocalClone.repo))
    ).all()
    slack = timedelta(days=slack_days)
    behind, ahead, idle = [], [], []
    now = utcnow()
    for c in clones:
        pushed = c.repo.pushed_at if c.repo else None
        if c.last_modified and pushed:
            if pushed > c.last_modified + slack:
                behind.append((pushed - c.last_modified, c))
            elif c.last_modified > pushed + slack:
                ahead.append((c.last_modified - pushed, c))
        if c.last_modified:
            idle.append((now - c.last_modified, c))

    def show(title: str, rows: list, label: str) -> None:
        print(f"\n{title} ({len(rows)})")
        print("-" * 90)
        for delta, c in sorted(rows, key=lambda x: x[0], reverse=True)[:top]:
            print(f"  {delta.days:>6} days {label:<12} {c.repo.full_name if c.repo else '-':<35} {c.path}")

    show("REMOTE HAS NEWER PUSHES (consider git pull)", behind, "behind")
    show("LOCAL CHANGES NEWER THAN LAST PUSH (unpushed work?)", ahead, "ahead")
    show("LONGEST UNTOUCHED CLONES", idle, "idle")


def print_rate_limit(data: dict) -> None:
    print("\nGITHUB API RATE LIMITS")
    print("-" * 70)
    for name, r in sorted(data.get("resources", {}).items()):
        limit, used = r.get("limit", 0), r.get("used", 0)
        if not limit or (not used and limit >= 5000 and name != "graphql" and name != "core"):
            continue
        reset = datetime.fromtimestamp(r.get("reset", 0), UTC).astimezone().strftime("%H:%M:%S")
        print(f"  {name:<28} {used:>6}/{limit:<6} {bar(used, limit, 20)}  resets {reset}")
