"""Database schema.

repo           one row per remote repository, keyed by "host/owner/name" (lowercase)
local_clone    one row per local folder containing a git checkout; >1 clone of a repo = duplicate
star_list      a GitHub star list ("Lists" on your stars page)
list_membership  many-to-many: a repo can be in any number of lists
"""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import BigInteger, Column, DateTime, ForeignKey, String, Table, Text, create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, sessionmaker


def utcnow() -> datetime:
    """Naive UTC timestamp; every datetime in the DB is naive UTC."""
    return datetime.now(UTC).replace(tzinfo=None)


class Base(DeclarativeBase):
    type_annotation_map = {str: String(255), datetime: DateTime()}  # noqa: RUF012 (SQLAlchemy idiom)


list_membership = Table(
    "list_membership",
    Base.metadata,
    Column("list_id", ForeignKey("star_list.id", ondelete="CASCADE"), primary_key=True),
    Column("repo_id", ForeignKey("repo.id", ondelete="CASCADE"), primary_key=True, index=True),
)


class Repo(Base):
    __tablename__ = "repo"

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(String(300), unique=True)  # "github.com/owner/name", lowercase
    host: Mapped[str] = mapped_column(String(100))
    full_name: Mapped[str]  # "Owner/Name" as the host spells it
    node_id: Mapped[str | None] = mapped_column(String(100), index=True)  # GitHub GraphQL id

    # GitHub metadata
    url: Mapped[str | None]
    description: Mapped[str | None] = mapped_column(Text)
    homepage: Mapped[str | None] = mapped_column(String(1024))
    language: Mapped[str | None] = mapped_column(String(100))
    topics: Mapped[str | None] = mapped_column(Text)  # comma separated
    license: Mapped[str | None] = mapped_column(String(100))
    stars: Mapped[int | None]
    forks: Mapped[int | None]
    open_issues: Mapped[int | None]
    size_kb: Mapped[int | None] = mapped_column(BigInteger)
    default_branch: Mapped[str | None]
    is_fork: Mapped[bool | None]
    is_archived: Mapped[bool | None]
    is_private: Mapped[bool | None]
    is_template: Mapped[bool | None]
    created_at: Mapped[datetime | None]
    updated_at: Mapped[datetime | None]
    pushed_at: Mapped[datetime | None]

    # our own tracking
    is_starred: Mapped[bool] = mapped_column(default=False, index=True)
    starred_at: Mapped[datetime | None]
    gh_status: Mapped[str | None] = mapped_column(String(20))  # "ok", "not_found", None = never fetched
    fetched_at: Mapped[datetime | None]  # when metadata was last fetched
    first_seen: Mapped[datetime] = mapped_column(default=utcnow)

    clones: Mapped[list[LocalClone]] = relationship(back_populates="repo")
    lists: Mapped[list[StarList]] = relationship(secondary=list_membership, back_populates="repos")

    @property
    def topic_list(self) -> list[str]:
        return [t for t in (self.topics or "").split(",") if t]

    def __repr__(self) -> str:
        return f"<Repo {self.id} {self.key}>"


class LocalClone(Base):
    __tablename__ = "local_clone"

    id: Mapped[int] = mapped_column(primary_key=True)
    path: Mapped[str] = mapped_column(String(512), unique=True)
    repo_id: Mapped[int | None] = mapped_column(ForeignKey("repo.id", ondelete="SET NULL"), index=True)
    remote_url: Mapped[str | None] = mapped_column(String(1024))
    branch: Mapped[str | None]
    size_bytes: Mapped[int | None] = mapped_column(BigInteger)
    file_count: Mapped[int | None]
    dir_count: Mapped[int | None]
    last_modified: Mapped[datetime | None]  # newest file mtime in the working tree (excluding .git)
    first_seen: Mapped[datetime] = mapped_column(default=utcnow)
    last_scan: Mapped[datetime] = mapped_column(default=utcnow)
    missing: Mapped[bool] = mapped_column(default=False)  # path was gone on the last scan of its root

    repo: Mapped[Repo | None] = relationship(back_populates="clones")

    def __repr__(self) -> str:
        return f"<LocalClone {self.id} {self.path}>"


class StarList(Base):
    __tablename__ = "star_list"

    id: Mapped[int] = mapped_column(primary_key=True)
    node_id: Mapped[str | None] = mapped_column(String(100), unique=True)  # None until synced with GitHub
    name: Mapped[str]
    slug: Mapped[str | None]
    description: Mapped[str | None] = mapped_column(Text)
    is_private: Mapped[bool] = mapped_column(default=False)
    created_at: Mapped[datetime | None]
    updated_at: Mapped[datetime | None]

    repos: Mapped[list[Repo]] = relationship(secondary=list_membership, back_populates="lists")

    def __repr__(self) -> str:
        return f"<StarList {self.id} {self.name}>"


def make_engine(db: str) -> Engine:
    """db is either an SQLAlchemy URL (contains '://') or a path to an SQLite file."""
    url = db if "://" in db else f"sqlite:///{db}"
    engine = create_engine(url)
    if engine.dialect.name == "sqlite":

        @event.listens_for(engine, "connect")
        def _sqlite_pragmas(dbapi_conn, _record):
            cur = dbapi_conn.cursor()
            cur.execute("PRAGMA foreign_keys=ON")
            cur.execute("PRAGMA journal_mode=WAL")
            cur.close()

    Base.metadata.create_all(engine)
    return engine


def make_sessionmaker(db: str) -> sessionmaker:
    return sessionmaker(bind=make_engine(db), expire_on_commit=False)
