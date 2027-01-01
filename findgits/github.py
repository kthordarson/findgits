"""GitHub GraphQL client: starred repos, star lists, repo metadata, and list/star mutations.

Token: FINDGITSTOKEN or GITHUB_TOKEN. Editing star lists needs a classic token with the "user"
scope; fine-grained tokens are refused. Starring needs "public_repo" ("repo" for private repos).
"""

from __future__ import annotations

import json
import os
import time
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

import httpx
from loguru import logger

API = "https://api.github.com"

REPO_FIELDS = """
fragment RepoFields on Repository {
  id nameWithOwner url description homepageUrl
  primaryLanguage { name }
  repositoryTopics(first: 20) { nodes { topic { name } } }
  licenseInfo { spdxId name }
  stargazerCount forkCount
  issues(states: OPEN) { totalCount }
  diskUsage
  defaultBranchRef { name }
  isFork isArchived isPrivate isTemplate
  createdAt updatedAt pushedAt
}
"""

BRANCH_FIELDS = "name target { oid ... on Commit { committedDate } }"

FORK_FIELDS = """
fragment ForkFields on Repository {
  nameWithOwner description stargazerCount forkCount
  issues(states: OPEN) { totalCount }
  diskUsage isArchived createdAt pushedAt
  defaultBranchRef { name }
}
"""

LIST_FIELDS = "id name slug description isPrivate createdAt updatedAt"
LIST_ITEMS = "pageInfo { hasNextPage endCursor } nodes { ... on Repository { id nameWithOwner } }"

STARS_QUERY = (
    REPO_FIELDS
    + """
query($cursor: String, $first: Int!) {
  viewer {
    starredRepositories(first: $first, after: $cursor, orderBy: {field: STARRED_AT, direction: DESC}) {
      totalCount
      pageInfo { hasNextPage endCursor }
      edges { starredAt node { ...RepoFields } }
    }
  }
}
"""
)

# Lists without their items: nesting items(first: 100) in a page of lists made GitHub time out (502).
LISTS_QUERY = f"""
query($cursor: String, $first: Int!) {{
  viewer {{ lists(first: $first, after: $cursor) {{ pageInfo {{ hasNextPage endCursor }} nodes {{ {LIST_FIELDS} }} }} }}
}}
"""

LIST_ITEMS_QUERY = f"""
query($id: ID!, $cursor: String, $first: Int!) {{
  node(id: $id) {{ ... on UserList {{ items(first: $first, after: $cursor) {{ {LIST_ITEMS} }} }} }}
}}
"""


class GitHubError(Exception):
    pass


class GitHubNotFound(GitHubError):
    """404 from the REST API."""


class GitHubTimeout(GitHubError):
    """502/503/504: GitHub gave up building the response (usually a query that is too heavy)."""


# Repo.gh_status values for repos GitHub gave no data for
NOT_FOUND = "not_found"
NO_ACCESS = "no_access"
TIMED_OUT = "timed_out"  # only from _repo_batches with skip_timeouts
# Errors that come with status 200 when a query is too heavy; asking again, or for less, helps
OVERLOAD_MESSAGES = ("something went wrong while executing your query", "resource limits")
LIST_MUTATIONS = {"createUserList", "updateUserList", "deleteUserList", "updateUserListsForItem"}
LIST_TOKEN_HINT = 'to edit star lists, use a classic token with the "user" scope, then restart findgits'


def _error_text(errors: list[dict]) -> str:
    """GraphQL errors as one message, repeats counted instead of listed."""
    counts = Counter(e.get("message") or str(e) for e in errors)
    return "; ".join(msg if n == 1 else f"{msg} (x{n})" for msg, n in counts.items())


def get_token() -> str | None:
    return os.getenv("FINDGITSTOKEN") or os.getenv("GITHUB_TOKEN")


@dataclass
class Comparison:
    """How `head` relates to `base`, in commits."""

    ahead: int
    behind: int
    base_date: datetime | None = None  # commit date of base


class GitHub:
    def __init__(self, token: str, timeout: float = 60.0, max_retries: int = 3, transport: httpx.BaseTransport | None = None):
        self.max_retries = max_retries
        self.client = httpx.Client(base_url=API, timeout=timeout, transport=transport, headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "findgits",},)

    @classmethod
    def from_env(cls) -> GitHub:
        token = get_token()
        if not token:
            raise GitHubError("no GitHub token: set FINDGITSTOKEN or GITHUB_TOKEN")
        return cls(token)

    def close(self) -> None:
        self.client.close()

    def __enter__(self) -> GitHub:
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # --- transport -----------------------------------------------------------------

    def _request(self, method: str, url: str, retry_gateway: bool = True, label: str = "", **kwargs) -> httpx.Response:
        """retry_gateway=False raises GitHubTimeout on the first 502/503/504 so the caller can
        retry with a smaller query instead of repeating the same one."""
        what = f"{method} {url}" + (f" [{label}]" if label else "")
        for attempt in range(self.max_retries + 1):
            started = time.monotonic()
            # logger.debug(f"-> {what} " + (f" (attempt {attempt + 1}/{self.max_retries + 1})" if attempt else ""))
            try:
                r = self.client.request(method, url, **kwargs)
            except httpx.TransportError as e:
                logger.warning(f"{what} failed after {time.monotonic() - started:.2f}s: {type(e).__name__}: {e}")
                if attempt == self.max_retries:
                    raise GitHubError(f"network error: {e}") from e
                logger.warning(f"network error on {what} ({type(e).__name__}), retrying in {2**attempt}s")
                time.sleep(2**attempt)
                continue
            elapsed = time.monotonic() - started
            if r.status_code in (502, 503, 504):
                logger.warning(f"GitHub {r.status_code} on {what} after {elapsed:.1f}s, retrying in {2**attempt}s" + (f" (attempt {attempt + 1}/{self.max_retries + 1})" if attempt else ""))
                if retry_gateway and attempt < self.max_retries:
                    time.sleep(2**attempt)
                    continue
                raise GitHubTimeout(f"GitHub {r.status_code} {r.reason_phrase} after {elapsed:.1f}s (GitHub timed out building the response)")
            if r.status_code in (403, 429):
                wait = self._rate_limit_wait(r)
                logger.warning(f"{r.status_code} headers: {self._headers_of_interest(r)} body: {r.text[:500]} waiting: {wait}")
                if wait is not None and wait <= 60 and attempt < self.max_retries:
                    logger.warning(f"rate limited, waiting {wait:.0f}s")
                    time.sleep(wait)
                    continue
            if r.status_code == 401:
                raise GitHubError("GitHub rejected the token (401)")
            if r.status_code == 404:
                raise GitHubNotFound(f"GitHub 404: {self._error_message(r)}: {url}")
            if r.status_code >= 400:
                logger.warning(f"{what} error body: {r.text[:1000]} for url {url}")
                detail = r.reason_phrase if "html" in r.headers.get("content-type", "") else r.text[:300]
                raise GitHubError(f"GitHub {r.status_code}: {detail}")
            logger.debug(f"{what} {r.status_code} in {elapsed:.2f}s, {len(r.content) / 1024:.1f} KB {self._quota(r)}" + (f" (attempt {attempt + 1}/{self.max_retries + 1})" if attempt else ""))
            return r
        raise GitHubError("retries exhausted")  # pragma: no cover

    @staticmethod
    def _error_message(r: httpx.Response) -> str:
        """What GitHub says went wrong, or the HTTP reason if the body is not the usual JSON."""
        try:
            return str(r.json()["message"])
        except (ValueError, KeyError, TypeError):
            return r.reason_phrase

    @staticmethod
    def _quota(r: httpx.Response) -> str:
        h = r.headers
        if "x-ratelimit-remaining" not in h:
            return ""
        return f", {h.get('x-ratelimit-resource', 'api')} quota {h['x-ratelimit-remaining']}/{h.get('x-ratelimit-limit', '?')}"

    @staticmethod
    def _headers_of_interest(r: httpx.Response) -> dict:
        return {k: v for k, v in r.headers.items() if k.startswith("x-ratelimit") or k in ("retry-after", "x-github-request-id")}

    @staticmethod
    def _rate_limit_wait(r: httpx.Response) -> float | None:
        if retry_after := r.headers.get("retry-after"):
            return float(retry_after)
        if r.headers.get("x-ratelimit-remaining") == "0" and (reset := r.headers.get("x-ratelimit-reset")):
            return max(0.0, float(reset) - time.time()) + 1
        return None

    def graphql_partial(self, query: str, variables: dict | None = None, retry_gateway: bool = True, label: str = "") -> tuple[dict, list[dict]]:
        """Run a query and return (data, errors): GraphQL can answer with data and errors together.

        Raises GitHubTimeout if GitHub was overloaded by the query, after a few retries if retry_gateway is set.
        """
        # if variables:
        #     logger.debug(f"graphql [{label}] vars: {variables['cursor']} {variables['first']}")
        # never repeat a mutation: it may have worked in spite of the error
        attempts = self.max_retries if retry_gateway and not query.lstrip().startswith("mutation") else 1
        for attempt in range(attempts):
            try:
                rawbody = self._request("POST", "/graphql", retry_gateway=retry_gateway, label=label, json={"query": query, "variables": variables or {}})
                body = rawbody.json()
                errors = body.get("errors") or []
                if errors:
                    logger.warning(f"graphql [{label}] returned {len(errors)} error(s): {json.dumps(errors)[:1500]}")
                if not any(m in str(e.get("message")).lower() for e in errors for m in OVERLOAD_MESSAGES):
                    return body.get("data") or {}, errors
                if attempt + 1 < attempts:
                    time.sleep(2**attempt)
            except Exception as e:
                logger.error(f"graphql [{label}] attempt {attempt + 1} failed: {e}")
                return None, [{"message": str(e)}]
        raise GitHubTimeout(_error_text(errors))

    def graphql(self, query: str, variables: dict | None = None, retry_gateway: bool = True, label: str = "") -> dict:
        data, errors = self.graphql_partial(query, variables, retry_gateway=retry_gateway, label=label)
        if errors:
            msg = _error_text(errors)
            if label in LIST_MUTATIONS and "not accessible by personal access token" in msg:
                msg = f"{msg} ({LIST_TOKEN_HINT})"
            raise GitHubError(msg)
        return data

    def _paginate(
        self,
        query: str,
        path: list[str],
        variables: dict | None = None,
        cursor: str | None = None,
        page_size: int = 100,
        min_page_size: int = 10,
        label: str = "",
    ) -> Iterator[dict]:
        """Yield each page's connection object; path leads from data to the connection.

        GitHub answers 502 when a page takes too long to build. Then the same page is asked for
        again at half the size (down to min_page_size), so nothing fetched so far is lost.
        """
        size = page_size
        page = 0
        while True:
            page += 1
            try:
                data = self.graphql(query, {**(variables or {}), "cursor": cursor, "first": size}, retry_gateway=size <= min_page_size, label=f"{label} p{page}",)
            except (GitHubTimeout, GitHubError) as e:
                logger.warning(f"[{label}] GitHub error, retrying page with {size} per page")
                if size <= min_page_size:
                    logger.error(f"[{label}] page {page} still times out at the minimum page size {size}: {e}")
                    raise
                page -= 1
                # size = max(min_page_size, size // 2)
                size = max(min_page_size, size - min_page_size)
                continue
            conn = data
            for key in path:
                conn = conn[key]
            n = len(conn.get("edges") or conn.get("nodes") or [])
            logger.debug(f"[{label}] page {page}: {n} items (page size {size}), more: {conn['pageInfo']['hasNextPage']}")
            yield conn
            if not conn["pageInfo"]["hasNextPage"]:
                return
            cursor = conn["pageInfo"]["endCursor"]

    # --- reads ---------------------------------------------------------------------

    def starred(self) -> list[tuple[str, dict]]:
        """All starred repos as (starredAt, repo node), newest first."""
        result: list[tuple[str, dict]] = []
        for page in self._paginate(STARS_QUERY, ["viewer", "starredRepositories"], label="starredRepositories"):
            result.extend((e["starredAt"], e["node"]) for e in page["edges"])
            logger.info(f"fetched {len(result)}/{page['totalCount']} starred repos")
        return result

    def lists(self) -> list[dict]:
        """All of the viewer's star lists, each with a complete `items` list of {id, nameWithOwner}."""
        result = [lst for page in self._paginate(LISTS_QUERY, ["viewer", "lists"], label="lists") for lst in page["nodes"]]
        logger.info(f"fetched {len(result)} star lists, fetching their repos...")
        for n, lst in enumerate(result, 1):
            items: list[dict] = []
            for page in self._paginate(LIST_ITEMS_QUERY, ["node", "items"], {"id": lst["id"]}, page_size=100, label=f"list {lst['name']}"):
                items.extend(i for i in page["nodes"] if i)
            lst["items"] = items
            logger.debug(f"list {n}/{len(result)} {lst['name']!r}: {len(items)} repos")
        logger.info(f"fetched {sum(len(lst['items']) for lst in result)} list memberships")
        return result

    def repos(self, full_names: list[str], batch: int = 50) -> dict[str, dict | str]:
        """Metadata for many repos, `batch` per request (halved on GitHub timeouts).

        Each name maps to its repo node, or to a status string when GitHub has none for it:
        NOT_FOUND (deleted, renamed away or private) or NO_ACCESS (the token may not read it,
        e.g. an organization that blocks fine-grained tokens). One such repo does not fail the batch;
        an error that is not about one repo (bad token, bad query) still raises.
        """
        return self._repo_batches(full_names, lambda _: "...RepoFields", REPO_FIELDS, batch, "metadata")

    def _repo_batches(self, full_names: list[str], fields_of: Callable[[str], str], fragments: str, batch: int, what: str, skip_timeouts: bool = False) -> dict[str, dict | str]:
        """Query fields_of(full_name) for every repo; see repos() for batching and errors.

        With skip_timeouts, a repo that times out even on its own maps to TIMED_OUT instead of raising.
        """
        out: dict[str, dict | str] = {}
        i, size, min_size = 0, batch, 1 if skip_timeouts else 5
        while i < len(full_names):
            chunk = full_names[i : i + size]
            fields = []
            for n, full_name in enumerate(chunk):
                owner, _, name = full_name.partition("/")
                fields.append(f"r{n}: repository(owner: {json.dumps(owner)}, name: {json.dumps(name)}) {{ {fields_of(full_name)} }}")
            try:
                data, errors = self.graphql_partial(fragments + "query {\n" + "\n".join(fields) + "\n}", retry_gateway=size <= min_size, label=f"repository x{len(chunk)} from #{i + 1}",)
            except GitHubTimeout as e:
                logger.warning(f"GitHub timed out for batch starting at #{i + 1}: {e} size: {size} chunk: {chunk} full_names: {len(full_names)} fragments: {fragments} what: {what} batch: {i // size + 1} {batch}")
                if size <= min_size:
                    if not skip_timeouts:
                        raise
                    out[chunk[0]] = TIMED_OUT
                    i += 1
                    continue
                size = max(min_size, size // 2)
                # logger.warning(f"[repository batch] GitHub timed out, retrying with batches size {size}")
                continue
            per_repo: dict[str, dict] = {}
            general = []
            for e in errors:
                logger.warning(f'GraphQL error: {e}')
                alias = (e.get("path") or [None])[0]
                if isinstance(alias, str) and alias.startswith("r") and alias[1:].isdigit() and int(alias[1:]) < len(chunk):
                    per_repo[alias] = e
                else:
                    general.append(e)
            if general:
                raise GitHubError(_error_text(general))
            for n, full_name in enumerate(chunk):
                if node := data.get(f"r{n}"):
                    out[full_name] = node
                    continue
                e = per_repo.get(f"r{n}", {})
                out[full_name] = NOT_FOUND if e.get("type", "NOT_FOUND") == "NOT_FOUND" else NO_ACCESS
                if e.get("type") not in (None, "NOT_FOUND"):
                    logger.warning(f"no access to {full_name}: {e.get('type')} {e.get('message')}")
            for status in (NOT_FOUND, NO_ACCESS):
                if names := [name for name in chunk if out[name] == status]:
                    logger.warning(f"{status} ({len(names)}): {', '.join(names)}")
            i += len(chunk)
            logger.info(f"fetched {what} for {i}/{len(full_names)} repos. ")
        return out

    def branches(self, wanted: dict[str, list[str]], batch: int = 25) -> dict[str, dict | str]:
        """Branch tips per repo: {"default": name, "count": total, "branches": [{name, sha, date}]}, newest first.

        Lists at most 100 branches per repo, but always includes the `wanted` ones that exist.
        Repos without data map to NOT_FOUND or NO_ACCESS, as in repos().
        """

        def fields(full_name: str) -> str:
            extra = " ".join(
                f"w{i}: ref(qualifiedName: {json.dumps('refs/heads/' + name)}) {{ {BRANCH_FIELDS} }}" for i, name in enumerate(wanted[full_name])
            )
            return f'defaultBranchRef {{ {BRANCH_FIELDS} }} refs(refPrefix: "refs/heads/", first: 100) {{ totalCount nodes {{ {BRANCH_FIELDS} }} }} {extra}'

        out: dict[str, dict | str] = {}
        logger.debug(f'fetching branches for repos: {len(wanted)} batch size: {batch}')
        for full_name, node in self._repo_batches(list(wanted), fields, "", batch, "branches").items():
            if isinstance(node, str):
                out[full_name] = node
                continue
            refs = node.get("refs") or {"totalCount": 0, "nodes": []}
            default = node.get("defaultBranchRef")
            found = [*refs["nodes"], default, *(node.get(f"w{i}") for i in range(len(wanted[full_name])))]
            tips = {r["name"]: {"name": r["name"], "sha": r["target"]["oid"], "date": r["target"].get("committedDate")} for r in found if r}
            out[full_name] = {
                "default": default["name"] if default else None,
                "count": refs["totalCount"],
                "branches": sorted(tips.values(), key=lambda b: b["date"] or "", reverse=True),
            }
        return out

    def parents(self, full_names: list[str]) -> dict[str, dict | None]:
        """The repo each fork was forked from: {name, stars, pushed_at, branch}; None if there is none or it cannot be read."""
        fields = "id parent { nameWithOwner stargazerCount pushedAt defaultBranchRef { name } }"
        out: dict[str, dict | None] = {}
        logger.debug(f'fetching parents for repos: {len(full_names)}')
        for full_name, node in self._repo_batches(full_names, lambda _: fields, "", 50, "fork parents").items():
            parent = node.get("parent") if isinstance(node, dict) else None
            out[full_name] = parent and {
                "name": parent["nameWithOwner"],
                "stars": parent["stargazerCount"],
                "pushed_at": parent["pushedAt"],
                "branch": (parent.get("defaultBranchRef") or {}).get("name"),
            }
        return out

    def fork_lists(self, fork_counts: dict[str, int], each: int) -> dict[str, list[dict] | str]:
        """The `each` most starred and `each` most recently pushed forks per repo, most starred first.

        fork_counts: full name -> number of forks. Asks for all repos in one request, less at a time if that is too much.
        Repos without data map to NOT_FOUND, NO_ACCESS or TIMED_OUT.
        """

        def fields(full_name: str) -> str:
            orders = [("starred", "STARGAZERS"), ("active", "PUSHED_AT")]
            if fork_counts[full_name] <= each:  # the first order already has them all
                orders.pop()
            return "id " + " ".join(
                f"{alias}: forks(first: {each}, orderBy: {{field: {order}, direction: DESC}}) {{ nodes {{ ...ForkFields }} }}" for alias, order in orders
            )

        out: dict[str, list[dict] | str] = {}
        logger.debug(f'fetching forks for repos: {len(fork_counts)} batch size: {max(1, len(fork_counts))}')
        for full_name, node in self._repo_batches(list(fork_counts), fields, FORK_FIELDS, max(1, len(fork_counts)), "forks", skip_timeouts=True).items():
            if isinstance(node, str):
                out[full_name] = node
                continue
            nodes = [n for key in ("starred", "active") for n in (node.get(key) or {}).get("nodes") or [] if n]
            forks = {n["nameWithOwner"]: fork_to_row(n) for n in nodes}
            out[full_name] = sorted(forks.values(), key=lambda f: (f["stars"], f["pushed_at"] or ""), reverse=True)
        return out

    def compare(self, full_name: str, base: str, head: str) -> Comparison | None:
        """Count the commits between base and head; None if GitHub does not know one of them or their histories are unrelated.

        base and head are branches or commit ids; head can be "owner:branch" in a fork.
        """
        refs = f"{quote(base, safe='/')}...{quote(head, safe='/:')}"
        try:
            # the first page includes the whole diff, so ask for the second
            r = self._request("GET", f"/repos/{full_name}/compare/{refs}", label="compare", params={"per_page": 1, "page": 2}, follow_redirects=True)
        except GitHubNotFound as e:
            # also a 404: both exist, but one side's history was rewritten or started afresh
            level = "DEBUG" if "no common ancestor" in str(e).lower() else "WARNING"
            logger.log(level, f"cannot compare {full_name} {refs}: {e}")
            return None
        data = r.json()
        return Comparison(data["ahead_by"], data["behind_by"], parse_time(data["base_commit"]["commit"]["committer"]["date"]))

    def rate_limit(self) -> dict:
        return self._request("GET", "/rate_limit", label="rate_limit").json()

    # --- writes --------------------------------------------------------------------

    def create_list(self, name: str, description: str | None = None, is_private: bool = False) -> dict:
        q = f"mutation($i: CreateUserListInput!) {{ createUserList(input: $i) {{ list {{ {LIST_FIELDS} }} }} }}"
        data = self.graphql(q, {"i": {"name": name, "description": description or "", "isPrivate": is_private}}, label="createUserList")
        return data["createUserList"]["list"]

    def update_list(self, list_id: str, name: str | None = None, description: str | None = None, is_private: bool | None = None) -> dict:
        fields = {"listId": list_id, "name": name, "description": description, "isPrivate": is_private}
        q = f"mutation($i: UpdateUserListInput!) {{ updateUserList(input: $i) {{ list {{ {LIST_FIELDS} }} }} }}"
        data = self.graphql(q, {"i": {k: v for k, v in fields.items() if v is not None}}, label="updateUserList")
        return data["updateUserList"]["list"]

    def delete_list(self, list_id: str) -> None:
        q = "mutation($i: DeleteUserListInput!) { deleteUserList(input: $i) { clientMutationId } }"
        self.graphql(q, {"i": {"listId": list_id}}, label="deleteUserList")

    def set_item_lists(self, item_id: str, list_ids: list[str]) -> list[str]:
        """Make `list_ids` the complete set of lists the repo belongs to. Returns the resulting list ids."""
        q = "mutation($i: UpdateUserListsForItemInput!) { updateUserListsForItem(input: $i) { lists { id } } }"
        data = self.graphql(q, {"i": {"itemId": item_id, "listIds": list_ids}}, label="updateUserListsForItem")
        return [lst["id"] for lst in data["updateUserListsForItem"]["lists"] or []]

    def set_star(self, item_id: str, starred: bool) -> None:
        op = "addStar" if starred else "removeStar"
        q = f"mutation($i: {op[0].upper() + op[1:]}Input!) {{ {op}(input: $i) {{ clientMutationId }} }}"
        self.graphql(q, {"i": {"starrableId": item_id}}, label=op)


def repo_to_row(node: dict[str, Any]) -> dict[str, Any]:
    """Map a GraphQL Repository node (RepoFields) to Repo column values."""
    lic = node.get("licenseInfo") or {}
    return {
        "node_id": node.get("id"),
        "full_name": node["nameWithOwner"],
        "url": node.get("url"),
        "description": node.get("description"),
        "homepage": node.get("homepageUrl") or None,
        "language": (node.get("primaryLanguage") or {}).get("name"),
        "topics": ",".join(t["topic"]["name"] for t in (node.get("repositoryTopics") or {}).get("nodes", [])) or None,
        "license": (lic.get("spdxId") if lic.get("spdxId") not in (None, "NOASSERTION") else lic.get("name")),
        "stars": node.get("stargazerCount"),
        "forks": node.get("forkCount"),
        "open_issues": (node.get("issues") or {}).get("totalCount"),
        "size_kb": node.get("diskUsage"),
        "default_branch": (node.get("defaultBranchRef") or {}).get("name"),
        "is_fork": node.get("isFork"),
        "is_archived": node.get("isArchived"),
        "is_private": node.get("isPrivate"),
        "is_template": node.get("isTemplate"),
        "created_at": parse_time(node.get("createdAt")),
        "updated_at": parse_time(node.get("updatedAt")),
        "pushed_at": parse_time(node.get("pushedAt")),
    }


def fork_to_row(node: dict[str, Any]) -> dict[str, Any]:
    """Map a GraphQL Repository node (ForkFields) to an entry of Repo.fork_list."""
    return {
        "name": node["nameWithOwner"],
        "description": node.get("description"),
        "branch": (node.get("defaultBranchRef") or {}).get("name"),
        "stars": node.get("stargazerCount") or 0,
        "forks": node.get("forkCount") or 0,
        "issues": (node.get("issues") or {}).get("totalCount"),
        "size_kb": node.get("diskUsage"),
        "archived": bool(node.get("isArchived")),
        "created_at": node.get("createdAt"),
        "pushed_at": node.get("pushedAt"),
    }


def parse_time(value: str | None) -> datetime | None:
    """GitHub ISO-8601 ("2024-01-02T03:04:05Z") -> naive UTC datetime."""
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC).replace(tzinfo=None)
