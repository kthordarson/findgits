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
python -m findgits check                     # which clones are behind/ahead of GitHub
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

- Sort by any column, filter by text / starred / cloned / language / topic / local path / stars and forks (min and/or max) / duplicates / archived,
  and group by list, language, topic (biggest first), owner, clone status, local path, or the year of the last push, last update, creation or starring.
- Choose which columns are shown under Options (remembered per browser): everything known about a repo,
  its local clone and its forks. Drag the edge of a column header to resize it, double-click it to reset.
- "Check clones" shows how each clone relates to GitHub, see below.
- When grouping by topic, choose one or more topics to get a group for each of them; repos with none of them
  end up in "(other repos)". A repo with several of the topics is shown in each group.
- Tick the checkbox of a group to select all its repos, also when the group is collapsed.
- The path filter takes a folder, for the clones in and below it, or any part of a path. Grouping by local path
  makes a group for each folder that holds clones; a repo cloned in several folders is shown in each group.
- When grouping by owner, set a min and/or max number of repos per owner.
- Sidebar views: all, starred, starred-but-unlisted, cloned, duplicate clones, and each list.
- Click a repo for details, its local clones and their branches, its remote branches, its parent and
  forks, and checkboxes to change its lists.
- In any view, tick several repos (shift-click for a range) and add them all to one or more lists,
  or unstar them all (asks for confirmation first).
- Create, rename and delete lists; star or unstar repos.

List and star edits go to GitHub first and are saved locally only if GitHub accepts them.
Lists marked `local` came from a migration and become editable after the next `sync`.

### Forks

A sync loads the forks of every repo: the 10 most starred and the 10 most recently pushed ones, with their
stars, forks, open issues, size and last push. The first time is slow, GitHub needs
roughly 25 minutes for 2,500 repos. Progress is saved all the time, so an interrupted sync continues with
the next one. Forks are loaded again after 30 days. `sync --no-forks`
skips it.

"Show forks…" in a repo's details, or a number in the Forks column, opens them in a table that can be
searched and sorted, much like [active-forks](https://techgaun.github.io/active-forks/index.html). Commits
ahead/behind take a GitHub request per fork, so they are counted when you look: the first 24 by themselves,
the rest with "Compare all shown". "Reload from GitHub" fetches up to 100 forks of that one repo.

### Clones compared with GitHub

`findgits check`, the "Check clones" button and `scan` compare every branch of a clone with the same
branch on GitHub (or its upstream, if that is set) and show commits ahead (↑) and behind (↓), plus the
difference in age between the last commits. With several clones of a repo, the table shows the one that
needs attention most.

- The clones are only read. Nothing is fetched or pulled, so `git status` may still say "up to date"
  until you run `git fetch`.
- Uncommitted changes are not looked at.
- With `--offline`, without a working token and for other hosts, clones are compared with the remote as
  it was at the last fetch.
- Needs `git` on the PATH.

## Layout

| module | role |
|---|---|
| `models.py` | schema: `repo`, `local_clone`, `star_list`, `list_membership` (many-to-many) |
| `gitlocal.py` | remote URL normalisation, reads `.git/config`/`HEAD` directly, one-pass folder stats |
| `scanner.py` | finds checkouts, inspects them in a thread pool |
| `clonecheck.py` | compares clones with their remote using git (read-only) and GitHub |
| `forks.py` | loads forks and fork parents, counts commits ahead/behind |
| `github.py` | GraphQL client: stars, lists, batched metadata, branches, forks, list/star mutations |
| `sync.py` | upserts from GitHub and scans, rename handling, duplicate detection |
| `reports.py` | CLI reports |
| `web.py`, `static/` | Flask JSON API and single-page UI |
| `migrate.py` | legacy `gitrepo.db` import |

Tests: `python -m unittest discover -s tests -t .`
