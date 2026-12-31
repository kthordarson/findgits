# findgits

Keep track of your GitHub stars and star lists, find every local git checkout on disk,
spot duplicate clones, and browse or edit it all in a small local web UI.

## Setup

```sh
pip install -e .            # or: pip install sqlalchemy httpx flask loguru
export FINDGITSTOKEN=ghp_…  # or GITHUB_TOKEN
```

Editing star lists needs a **classic** token with the `user` scope; GitHub refuses fine-grained
tokens (`github_pat_…`) for this. Starring/unstarring needs `public_repo` (`repo` to include private
repos). Restart `findgits web` after changing the token.

## Usage

```sh
python -m findgits sync                      # stars (with real starred dates) + lists + metadata
python -m findgits scan C:/apps ~/src        # find checkouts, link to repos, report duplicates
python -m findgits web                       # http://127.0.0.1:5000
python -m findgits stats | dupes | lists [NAME] | dates | ratelimit
python -m findgits refresh --max-age 168     # re-fetch metadata older than a week
```

Global options: `--db PATH_OR_URL` (default `findgits.db`, or env `FINDGITS_DB`; any SQLAlchemy URL
works, e.g. `postgresql://user:pw@host/db`), `-v` for debug logging.

`scan` options: `--no-stats` (skip size/file counts, much faster), `--offline`, `--prune` (delete
clones that disappeared instead of flagging them missing), `--exclude NAME`, `--workers N`.

### Coming from the old version

The old `gitrepo.db` can be imported without re-fetching anything, including the list memberships
the old schema could not store (it kept only one list per repo):

```sh
python -m findgits migrate gitrepo.db
python -m findgits sync          # attaches GitHub ids to lists so they become editable
```

## Web UI

- Sort by any column, filter by text / starred / cloned / language / minimum stars / duplicates / archived,
  and group by list, language, owner, clone status or push year.
- When grouping by owner, set a min and/or max number of repos per owner.
- Sidebar views: all, starred, starred-but-unlisted, cloned, duplicate clones, and each list.
- Click a repo for details, its local clones, and checkboxes to change its lists.
- In any view, tick several repos (shift-click for a range) and add them all to one or more lists,
  or unstar them all (asks for confirmation first).
- Create, rename and delete lists; star or unstar repos.

List and star edits go to GitHub first and are saved locally only if GitHub accepts them.
Lists marked `local` came from a migration and become editable after the next `sync`.

## Layout

| module | role |
|---|---|
| `models.py` | schema: `repo`, `local_clone`, `star_list`, `list_membership` (many-to-many) |
| `gitlocal.py` | remote URL normalisation, reads `.git/config`/`HEAD` directly, one-pass folder stats |
| `scanner.py` | finds checkouts, inspects them in a thread pool |
| `github.py` | GraphQL client: stars, lists, batched metadata, list/star mutations |
| `sync.py` | upserts from GitHub and scans, rename handling, duplicate detection |
| `reports.py` | CLI reports |
| `web.py`, `static/` | Flask JSON API and single-page UI |
| `migrate.py` | legacy `gitrepo.db` import |

Tests: `python -m unittest discover -s tests -t .`
