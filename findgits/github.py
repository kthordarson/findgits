"""GitHub GraphQL client: starred repos, star lists, repo metadata, and list/star mutations.

Token: FINDGITSTOKEN or GITHUB_TOKEN. Editing lists or stars needs a token allowed to write
your starring data (fine-grained: "Starring: read and write").
"""
from __future__ import annotations

import json
import os
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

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

LIST_FIELDS = "id name slug description isPrivate createdAt updatedAt"
LIST_ITEMS = "pageInfo { hasNextPage endCursor } nodes { ... on Repository { id nameWithOwner } }"

STARS_QUERY = REPO_FIELDS + """
query($cursor: String) {
  viewer {
    starredRepositories(first: 100, after: $cursor, orderBy: {field: STARRED_AT, direction: DESC}) {
      totalCount
      pageInfo { hasNextPage endCursor }
      edges { starredAt node { ...RepoFields } }
    }
  }
}
"""

LISTS_QUERY = f"""
query($cursor: String) {{
  viewer {{
    lists(first: 50, after: $cursor) {{
      pageInfo {{ hasNextPage endCursor }}
      nodes {{ {LIST_FIELDS} items(first: 100) {{ {LIST_ITEMS} }} }}
    }}
  }}
}}
"""

LIST_ITEMS_QUERY = f"""
query($id: ID!, $cursor: String) {{
  node(id: $id) {{ ... on UserList {{ items(first: 100, after: $cursor) {{ {LIST_ITEMS} }} }} }}
}}
"""


class GitHubError(Exception):
	pass


def get_token() -> str | None:
	return os.getenv("FINDGITSTOKEN") or os.getenv("GITHUB_TOKEN")


class GitHub:
	def __init__(self, token: str, timeout: float = 60.0, max_retries: int = 3):
		self.max_retries = max_retries
		self.client = httpx.Client(
			base_url=API,
			timeout=timeout,
			headers={
				"Authorization": f"Bearer {token}",
				"Accept": "application/vnd.github+json",
				"X-GitHub-Api-Version": "2022-11-28",
				"User-Agent": "findgits",
			},
		)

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

	def _request(self, method: str, url: str, **kwargs) -> httpx.Response:
		for attempt in range(self.max_retries + 1):
			try:
				r = self.client.request(method, url, **kwargs)
			except httpx.TransportError as e:
				if attempt == self.max_retries:
					raise GitHubError(f"network error: {e}") from e
				time.sleep(2 ** attempt)
				continue
			if r.status_code in (502, 503, 504) and attempt < self.max_retries:
				time.sleep(2 ** attempt)
				continue
			if r.status_code in (403, 429):
				wait = self._rate_limit_wait(r)
				if wait is not None and wait <= 60 and attempt < self.max_retries:
					logger.warning(f"rate limited, waiting {wait:.0f}s")
					time.sleep(wait)
					continue
			if r.status_code == 401:
				raise GitHubError("GitHub rejected the token (401)")
			if r.status_code >= 400:
				raise GitHubError(f"GitHub {r.status_code}: {r.text[:300]}")
			return r
		raise GitHubError("retries exhausted")  # pragma: no cover

	@staticmethod
	def _rate_limit_wait(r: httpx.Response) -> float | None:
		if retry_after := r.headers.get("retry-after"):
			return float(retry_after)
		if r.headers.get("x-ratelimit-remaining") == "0" and (reset := r.headers.get("x-ratelimit-reset")):
			return max(0.0, float(reset) - time.time()) + 1
		return None

	def graphql(self, query: str, variables: dict | None = None, allow_not_found: bool = False) -> dict:
		body = self._request("POST", "/graphql", json={"query": query, "variables": variables or {}}).json()
		errors = body.get("errors") or []
		if allow_not_found:
			errors = [e for e in errors if e.get("type") != "NOT_FOUND"]
		if errors:
			raise GitHubError("; ".join(e.get("message", str(e)) for e in errors))
		return body.get("data") or {}

	def _paginate(self, query: str, path: list[str], variables: dict | None = None, cursor: str | None = None) -> Iterator[dict]:
		"""Yield each page's connection object; path leads from data to the connection."""
		while True:
			data = self.graphql(query, {**(variables or {}), "cursor": cursor})
			conn = data
			for key in path:
				conn = conn[key]
			yield conn
			if not conn["pageInfo"]["hasNextPage"]:
				return
			cursor = conn["pageInfo"]["endCursor"]

	# --- reads ---------------------------------------------------------------------

	def starred(self) -> list[tuple[str, dict]]:
		"""All starred repos as (starredAt, repo node), newest first."""
		result: list[tuple[str, dict]] = []
		for page in self._paginate(STARS_QUERY, ["viewer", "starredRepositories"]):
			result.extend((e["starredAt"], e["node"]) for e in page["edges"])
			logger.info(f"fetched {len(result)}/{page['totalCount']} starred repos")
		return result

	def lists(self) -> list[dict]:
		"""All of the viewer's star lists, each with a complete `items` list of {id, nameWithOwner}."""
		result = []
		for page in self._paginate(LISTS_QUERY, ["viewer", "lists"]):
			for lst in page["nodes"]:
				items = lst.pop("items")
				nodes = [n for n in items["nodes"] if n]
				if items["pageInfo"]["hasNextPage"]:
					for more in self._paginate(LIST_ITEMS_QUERY, ["node", "items"], {"id": lst["id"]}, items["pageInfo"]["endCursor"]):
						nodes.extend(n for n in more["nodes"] if n)
				lst["items"] = nodes
				result.append(lst)
		logger.info(f"fetched {len(result)} star lists")
		return result

	def repos(self, full_names: list[str], batch: int = 50) -> dict[str, dict | None]:
		"""Metadata for many repos, `batch` per request. Missing/inaccessible repos map to None."""
		out: dict[str, dict | None] = {}
		for i in range(0, len(full_names), batch):
			chunk = full_names[i:i + batch]
			fields = []
			for n, full_name in enumerate(chunk):
				owner, _, name = full_name.partition("/")
				fields.append(f"r{n}: repository(owner: {json.dumps(owner)}, name: {json.dumps(name)}) {{ ...RepoFields }}")
			data = self.graphql(REPO_FIELDS + "query {\n" + "\n".join(fields) + "\n}", allow_not_found=True)
			for n, full_name in enumerate(chunk):
				out[full_name] = data.get(f"r{n}")
			logger.info(f"fetched metadata for {min(i + batch, len(full_names))}/{len(full_names)} repos")
		return out

	def rate_limit(self) -> dict:
		return self._request("GET", "/rate_limit").json()

	# --- writes --------------------------------------------------------------------

	def create_list(self, name: str, description: str | None = None, is_private: bool = False) -> dict:
		q = f"mutation($i: CreateUserListInput!) {{ createUserList(input: $i) {{ list {{ {LIST_FIELDS} }} }} }}"
		data = self.graphql(q, {"i": {"name": name, "description": description or "", "isPrivate": is_private}})
		return data["createUserList"]["list"]

	def update_list(self, list_id: str, name: str | None = None, description: str | None = None, is_private: bool | None = None) -> dict:
		fields = {"listId": list_id, "name": name, "description": description, "isPrivate": is_private}
		q = f"mutation($i: UpdateUserListInput!) {{ updateUserList(input: $i) {{ list {{ {LIST_FIELDS} }} }} }}"
		data = self.graphql(q, {"i": {k: v for k, v in fields.items() if v is not None}})
		return data["updateUserList"]["list"]

	def delete_list(self, list_id: str) -> None:
		q = "mutation($i: DeleteUserListInput!) { deleteUserList(input: $i) { clientMutationId } }"
		self.graphql(q, {"i": {"listId": list_id}})

	def set_item_lists(self, item_id: str, list_ids: list[str]) -> list[str]:
		"""Make `list_ids` the complete set of lists the repo belongs to. Returns the resulting list ids."""
		q = "mutation($i: UpdateUserListsForItemInput!) { updateUserListsForItem(input: $i) { lists { id } } }"
		data = self.graphql(q, {"i": {"itemId": item_id, "listIds": list_ids}})
		return [lst["id"] for lst in data["updateUserListsForItem"]["lists"] or []]

	def set_star(self, item_id: str, starred: bool) -> None:
		op = "addStar" if starred else "removeStar"
		q = f"mutation($i: {op[0].upper() + op[1:]}Input!) {{ {op}(input: $i) {{ clientMutationId }} }}"
		self.graphql(q, {"i": {"starrableId": item_id}})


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
		"license": lic.get("spdxId") if lic.get("spdxId") not in (None, "NOASSERTION") else lic.get("name"),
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


def parse_time(value: str | None) -> datetime | None:
	"""GitHub ISO-8601 ("2024-01-02T03:04:05Z") -> naive UTC datetime."""
	if not value:
		return None
	return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC).replace(tzinfo=None)
