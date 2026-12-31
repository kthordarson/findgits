"use strict";
// findgits web UI: loads all repos once, then filters/sorts/groups client-side.

const state = {
  repos: [], lists: [], listById: new Map(),
  view: "all",            // "all" | "starred" | "unlisted" | "dupes" | "cloned" | list id (number)
  sort: { key: "starred_at", desc: true },
  collapsed: new Set(),
  selected: null,
  picked: new Set(),      // repo ids ticked for bulk actions
  lastPicked: null,       // row (tr) last ticked: anchor for shift-click ranges
  bulkRunning: false,
};

const $ = (sel) => document.querySelector(sel);

// Build DOM nodes without innerHTML so repo data is never interpreted as HTML.
function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v == null || v === false) continue;
    if (k === "class") node.className = v;
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else if (k in node && k !== "list") node[k] = v;
    else node.setAttribute(k, v);
  }
  for (const c of children.flat()) if (c != null && c !== false) node.append(c instanceof Node ? c : String(c));
  return node;
}

async function api(method, url, body) {
  const opts = { method, headers: {} };
  if (method !== "GET") {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body ?? {});
  }
  const r = await fetch(url, opts);
  if (r.status === 204) return null;
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw Object.assign(new Error(data.error || `${r.status} ${r.statusText}`), { status: r.status });
  return data;
}

function setStatus(msg, isError = false) {
  const s = $("#status");
  s.textContent = msg;
  s.classList.toggle("error", isError);
  if (msg && !isError) setTimeout(() => { if (s.textContent === msg) s.textContent = ""; }, 4000);
}

async function guarded(label, fn) {
  setStatus(label + "…");
  try { const r = await fn(); setStatus(""); return r; }
  catch (e) { setStatus(e.message, true); throw e; }
}

const fmtSize = (n) => {
  if (n == null) return "";
  const u = ["B", "K", "M", "G", "T"]; let i = 0;
  while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return (i ? n.toFixed(1) : n) + u[i];
};
const fmtDate = (s) => (s ? s.slice(0, 10) : "");
const owner = (r) => r.full_name.split("/")[0];

// ---------------------------------------------------------------- loading

async function loadAll() {
  const [repos, lists, summary] = await Promise.all([api("GET", "/api/repos"), api("GET", "/api/lists"), api("GET", "/api/summary")]);
  state.repos = repos;
  state.lists = lists;
  state.listById = new Map(lists.map((l) => [l.id, l]));
  renderSummary(summary);
  renderLanguages();
  renderSidebar();
  render();
}

function renderSummary(s) {
  const item = (label, n) => el("span", {}, el("b", {}, n.toLocaleString()), " " + label);
  $("#summary").replaceChildren(
    item("repos", s.repos), item("starred", s.starred), item("lists", s.lists),
    item("cloned", s.cloned_repos), item("duplicates", s.dupes),
    s.no_metadata ? item("without metadata", s.no_metadata) : null,
  );
}

function renderLanguages() {
  const counts = new Map();
  for (const r of state.repos) if (r.language) counts.set(r.language, (counts.get(r.language) || 0) + 1);
  const sel = $("#f-lang"), current = sel.value;
  sel.replaceChildren(el("option", { value: "" }, "any"),
    ...[...counts].sort((a, b) => b[1] - a[1]).map(([lang, n]) => el("option", { value: lang }, `${lang} (${n})`)));
  sel.value = current;
}

// ---------------------------------------------------------------- sidebar

const VIEWS = [
  ["all", "All repos", () => true],
  ["starred", "Starred", (r) => r.starred],
  ["unlisted", "Starred, not in a list", (r) => r.starred && r.list_ids.length === 0],
  ["cloned", "Cloned locally", (r) => r.clones > 0],
  ["dupes", "Duplicate clones", (r) => r.clones > 1],
];

function renderSidebar() {
  const navItem = (key, label, n, extra) => el("li", {
    class: state.view === key ? "active" : "", onclick: () => { if (state.view !== key) clearPicked(); state.view = key; renderSidebar(); render(); },
  }, el("span", { class: "name", title: label }, label), extra, el("span", { class: "n" }, n));

  $("#views").replaceChildren(...VIEWS.map(([key, label, fn]) => navItem(key, label, state.repos.filter(fn).length)));
  $("#lists").replaceChildren(...state.lists.map((l) => navItem(l.id, l.name, l.count, [
    l.synced ? null : el("span", { class: "tag", title: "Not synced with GitHub yet: run sync" }, "local"),
    el("button", { class: "edit", title: "Edit list", "aria-label": `Edit ${l.name}`,
      onclick: (e) => { e.stopPropagation(); openListDialog(l); } }, "✎"),
  ])));
}

// ---------------------------------------------------------------- filtering, sorting, grouping

const viewFilter = () => (typeof state.view === "number"
  ? (r) => r.list_ids.includes(state.view)
  : VIEWS.find(([k]) => k === state.view)[2]);

function filtered() {
  const q = $("#q").value.trim().toLowerCase();
  const starred = $("#f-starred").value, cloned = $("#f-cloned").value, lang = $("#f-lang").value;
  const dupes = $("#f-dupes").checked, hideArchived = $("#f-archived").checked;
  const minStars = Number($("#f-stars").value) || 0;
  const viewFn = viewFilter();
  const repos = state.repos.filter((r) =>
    viewFn(r)
    && (!starred || r.starred === (starred === "yes"))
    && (!cloned || (r.clones > 0) === (cloned === "yes"))
    && (!lang || r.language === lang)
    && (!minStars || r.stars >= minStars)  // an unknown star count never matches
    && (!dupes || r.clones > 1)
    && (!hideArchived || !r.archived)
    && (!q || r.full_name.toLowerCase().includes(q) || (r.description || "").toLowerCase().includes(q)
        || r.topics.some((t) => t.includes(q))));
  return $("#group").value === "owner" ? filterByOwnerCount(repos) : repos;
}

// Counts what the other filters left over, so it matches the number shown on each owner group.
function filterByOwnerCount(repos) {
  const min = Number($("#f-min").value) || 0, max = Number($("#f-max").value) || Infinity;
  if (!min && max === Infinity) return repos;
  const counts = new Map();
  for (const r of repos) counts.set(owner(r), (counts.get(owner(r)) || 0) + 1);
  return repos.filter((r) => counts.get(owner(r)) >= min && counts.get(owner(r)) <= max);
}

function sortValue(r, key) {
  switch (key) {
    case "lists": return r.list_ids.length;
    case "starred": return r.starred ? 1 : 0;
    case "full_name": case "description": case "language": return (r[key] || "").toLowerCase();
    default: return r[key] ?? "";
  }
}

function sortRepos(repos) {
  const { key, desc } = state.sort, dir = desc ? -1 : 1;
  return repos.sort((a, b) => {
    const va = sortValue(a, key), vb = sortValue(b, key);
    if (va === vb) return a.full_name.localeCompare(b.full_name);
    if (va === "") return 1;  // blanks last in either direction
    if (vb === "") return -1;
    return (va < vb ? -1 : 1) * dir;
  });
}

function groupKeys(r, by) {
  switch (by) {
    case "list": return r.list_ids.length ? r.list_ids.map((id) => state.listById.get(id)?.name ?? "?") : ["(no list)"];
    case "language": return [r.language || "(none)"];
    case "owner": return [owner(r)];
    case "cloned": return [r.clones > 1 ? "Duplicate clones" : r.clones === 1 ? "Cloned" : "Not cloned"];
    case "year": return [r.pushed_at ? r.pushed_at.slice(0, 4) : "(unknown)"];
    default: return [""];
  }
}

// ---------------------------------------------------------------- table

function repoRow(r) {
  return el("tr", { class: "repo" + (state.selected === r.id ? " selected" : ""), "data-id": r.id, onclick: () => openDetail(r.id) },
    el("td", { class: "c-sel", onclick: (e) => e.stopPropagation() },
      el("input", { type: "checkbox", checked: state.picked.has(r.id), "aria-label": `Select ${r.full_name}`,
        disabled: !canPick(r), title: canPick(r) ? "" : "Not on GitHub, so it can't be in a star list",
        onclick: (e) => pick(e.target.closest("tr"), e.target.checked, e.shiftKey) })),
    el("td", { class: "c-star" }, r.starred ? "★" : ""),
    el("td", { class: "name", title: r.full_name },
      el("a", { href: r.url, target: "_blank", rel: "noopener", onclick: (e) => e.stopPropagation() }, r.full_name),
      r.archived ? el("span", { class: "flag" }, "archived") : null,
      r.fork ? el("span", { class: "flag" }, "fork") : null,
      r.gh_status === "not_found" ? el("span", { class: "flag" }, "gone") : null,
      r.gh_status === "no_access" ? el("span", { class: "flag", title: "the GitHub token may not read this repo" }, "no access") : null),
    el("td", { class: "c-desc", title: r.description || "" }, r.description || ""),
    el("td", {}, r.language || ""),
    el("td", { class: "num" }, r.stars != null ? r.stars.toLocaleString() : ""),
    el("td", { class: "lists" }, r.list_ids.map((id) => el("span", { class: "chip" }, state.listById.get(id)?.name ?? "?"))),
    el("td", { class: "num" }, r.clones ? [r.clones > 1 ? el("span", { class: "flag dupe" }, `${r.clones}×`) : "", " ", fmtSize(r.clone_size)] : ""),
    el("td", { class: "num muted" }, fmtDate(r.pushed_at)),
  );
}

function render() {
  const repos = sortRepos(filtered());
  const by = $("#group").value;
  $("#owner-count").hidden = by !== "owner";
  const body = document.createDocumentFragment();
  if (!by) {
    for (const r of repos) body.append(repoRow(r));
  } else {
    const groups = new Map();
    for (const r of repos) for (const k of groupKeys(r, by)) (groups.get(k) || groups.set(k, []).get(k)).push(r);
    const names = [...groups.keys()].sort((a, b) => (a.startsWith("(") - b.startsWith("(")) || a.localeCompare(b));
    for (const name of names) {
      const items = groups.get(name), key = by + ":" + name, closed = state.collapsed.has(key);
      body.append(el("tr", { class: "group", onclick: () => { closed ? state.collapsed.delete(key) : state.collapsed.add(key); render(); } },
        el("td", { colSpan: 9 }, closed ? "▸ " : "▾ ", name, " ", el("span", { class: "n" }, `(${items.length})`))));
      if (!closed) for (const r of items) body.append(repoRow(r));
    }
  }
  $("#repos tbody").replaceChildren(body);
  renderBulk(repos);
  $("#count").textContent = `${repos.length.toLocaleString()} of ${state.repos.length.toLocaleString()} repos`;
  for (const th of document.querySelectorAll("th[data-sort]")) {
    th.classList.toggle("sorted", th.dataset.sort === state.sort.key);
    th.classList.toggle("desc", th.dataset.sort === state.sort.key && state.sort.desc);
  }
}

// ---------------------------------------------------------------- bulk actions

const canPick = (r) => r.host === "github.com";

function clearPicked() {
  state.picked.clear();
  state.lastPicked = null;
}

// Shift-click applies the new state to every row between the previous click and this one.
function pick(row, on, range) {
  const rows = [...document.querySelectorAll("tr.repo")];
  // after a re-render the anchor row is gone: use the new row of the same repo
  const from = range && state.lastPicked
    ? rows.findIndex((tr) => (state.lastPicked.isConnected ? tr === state.lastPicked : tr.dataset.id === state.lastPicked.dataset.id)) : -1;
  const to = rows.indexOf(row);
  const [lo, hi] = from < 0 ? [to, to] : [Math.min(from, to), Math.max(from, to)];
  for (const tr of rows.slice(lo, hi + 1)) {
    if (tr.querySelector(".c-sel input").disabled) continue;
    const id = Number(tr.dataset.id);
    on ? state.picked.add(id) : state.picked.delete(id);
  }
  // grouped by list, one repo can have several rows
  for (const tr of rows) tr.querySelector(".c-sel input").checked = state.picked.has(Number(tr.dataset.id));
  state.lastPicked = row;
  renderBulk(filtered());
}

function renderBulk(shown) {
  // drop repos that have left this view, e.g. got a list while in "not in a list"
  const inView = new Set(state.repos.filter(viewFilter()).map((r) => r.id));
  for (const id of state.picked) if (!inView.has(id)) state.picked.delete(id);

  const pickable = shown.filter(canPick);
  const n = state.picked.size, visible = pickable.filter((r) => state.picked.has(r.id)).length;
  $("#bulk").hidden = !n;
  $("#bulk-count").textContent = `${n.toLocaleString()} selected` + (visible < n ? ` (${(n - visible).toLocaleString()} hidden by filters)` : "");
  $("#bulk-add").disabled = state.bulkRunning;
  const starred = pickedStarred().length;
  $("#bulk-unstar").disabled = state.bulkRunning || !starred;
  $("#bulk-unstar").textContent = starred && starred < n ? `Unstar ${starred.toLocaleString()} starred` : "Unstar";
  const all = $("#pick-all");
  all.checked = visible > 0 && visible === pickable.length;
  all.indeterminate = visible > 0 && visible < pickable.length;
}

function openBulkDialog() {
  const n = state.picked.size;
  $("#bulk-dialog-title").textContent = `Add ${n.toLocaleString()} ${n === 1 ? "repo" : "repos"} to lists`;
  $("#bulk-lists").replaceChildren(...(state.lists.length
    ? state.lists.map((l) => el("label", { class: "check" },
      el("input", { type: "checkbox", value: l.id, disabled: !l.synced }), l.name, l.synced ? null : " (run sync first)"))
    : [el("div", { class: "muted" }, "No lists yet. Create one with + in the sidebar.")]));
  $("#bulk-save").disabled = true;
  $("#bulk-dialog").returnValue = "";
  $("#bulk-dialog").showModal();
}

const bulkChoice = () => [...document.querySelectorAll("#bulk-lists input:checked")].map((i) => Number(i.value));

// One request per repo: GitHub has no bulk call. Repos that fail stay selected so they can be retried.
// change(repo) sends the request and returns the fields to update on the repo, or null if there is nothing to do.
async function runBulk(ids, progress, summarize, change) {
  let done = 0, failed = 0, inRow = 0, firstError = "";
  state.bulkRunning = true;
  $("#bulk-add").disabled = $("#bulk-unstar").disabled = $("#sync-btn").disabled = true;
  try {
    for (const id of ids) {
      const repo = state.repos.find((r) => r.id === id);
      if (!repo) continue;
      setStatus(`${progress}: ${done + failed + 1} of ${ids.length}…`);
      try {
        const fields = await change(repo);
        // look it up again: the repos may have been reloaded while waiting
        const current = state.repos.find((r) => r.id === id);
        if (current && fields) Object.assign(current, fields);
        state.picked.delete(id);
        done++; inRow = 0;
      } catch (e) {
        firstError ||= `${repo.full_name}: ${e.message}`;
        failed++;
        // 409 is about this one repo (no GitHub id yet); anything else three times is likely the token or network
        if (e.status !== 409 && ++inRow === 3) break;
      }
    }
  } finally {
    state.bulkRunning = false;
    $("#sync-btn").disabled = false;
    recountLists();
    render();
  }
  if (state.selected != null && ids.includes(state.selected)) openDetail(state.selected);
  if (failed) setStatus(`${summarize(`${done} of ${ids.length} repos`)}. ${firstError}`, true);
  else setStatus(summarize(`${done} ${done === 1 ? "repo" : "repos"}`));
}

const addPickedToLists = (listIds) => runBulk([...state.picked], "Adding to lists", (n) => `Added ${n} to lists`, (repo) => (
  listIds.every((l) => repo.list_ids.includes(l)) ? null
    : api("PUT", `/api/repos/${repo.id}/lists`, { list_ids: [...new Set([...repo.list_ids, ...listIds])] })));

const pickedStarred = () => state.repos.filter((r) => r.starred && state.picked.has(r.id));

async function unstarPicked() {
  const repos = pickedStarred(), n = repos.length;
  if (!n) return;
  const names = repos.slice(0, 10).map((r) => r.full_name).join("\n") + (n > 10 ? `\n… and ${(n - 10).toLocaleString()} more` : "");
  if (!confirm(`Unstar ${n.toLocaleString()} ${n === 1 ? "repo" : "repos"} on GitHub?\n\n${names}`)) return;
  await runBulk(repos.map((r) => r.id), "Unstarring", (count) => `Unstarred ${count}`,
    (repo) => api("PUT", `/api/repos/${repo.id}/star`, { starred: false }));
  api("GET", "/api/summary").then(renderSummary, () => {});  // the header count is cosmetic: ignore errors
}

$("#bulk-add").addEventListener("click", openBulkDialog);
$("#bulk-unstar").addEventListener("click", unstarPicked);
$("#bulk-clear").addEventListener("click", () => { clearPicked(); render(); });
$("#bulk-lists").addEventListener("change", () => { $("#bulk-save").disabled = !bulkChoice().length; });
$("#bulk-dialog").addEventListener("close", () => {
  if ($("#bulk-dialog").returnValue === "save" && bulkChoice().length) addPickedToLists(bulkChoice());
});
$("#pick-all").addEventListener("change", (e) => {
  for (const r of filtered().filter(canPick)) e.target.checked ? state.picked.add(r.id) : state.picked.delete(r.id);
  render();
});

// ---------------------------------------------------------------- detail panel

async function openDetail(id) {
  state.selected = id;
  history.replaceState(null, "", `#repo=${id}`);
  for (const tr of document.querySelectorAll("tr.repo")) tr.classList.toggle("selected", Number(tr.dataset.id) === id);
  const r = await api("GET", `/api/repos/${id}`);
  const panel = $("#detail");
  const row = (label, value) => (value == null || value === "" ? null : [el("dt", {}, label), el("dd", {}, value)]);
  const link = (url) => (url ? el("a", { href: url, target: "_blank", rel: "noopener" }, url) : null);

  const checks = state.lists.map((l) => el("label", { class: "check" },
    el("input", { type: "checkbox", value: l.id, checked: r.list_ids.includes(l.id) }), l.name));
  const saveBtn = el("button", { class: "primary", onclick: () => saveLists(r.id, checks) }, "Save lists");

  panel.replaceChildren(...[
    el("button", { class: "close", title: "Close (Esc)", "aria-label": "Close", onclick: closeDetail }, "×"),
    el("h2", {}, el("a", { href: r.url, target: "_blank", rel: "noopener" }, r.full_name)),
    el("div", { class: "muted" }, r.description || ""),
    el("div", { class: "actions" },
      r.host === "github.com" ? el("button", { onclick: () => toggleStar(r) }, r.starred ? "★ Unstar" : "☆ Star") : null),
    r.topics.length ? el("div", {}, r.topics.map((t) => el("span", { class: "chip" }, t))) : null,
    el("h3", {}, "GitHub"),
    el("dl", {},
      row("Language", r.language), row("Stars", r.stars?.toLocaleString()), row("Forks", r.forks?.toLocaleString()),
      row("Open issues", r.open_issues?.toLocaleString()), row("Size", r.size_kb != null ? fmtSize(r.size_kb * 1024) : null),
      row("License", r.license), row("Default branch", r.default_branch), row("Homepage", link(r.homepage)),
      row("Created", fmtDate(r.created_at)), row("Last push", fmtDate(r.pushed_at)), row("Starred", fmtDate(r.starred_at)),
      row("Flags", [r.archived && "archived", r.fork && "fork", r.private && "private"].filter(Boolean).join(", ")),
      row("Metadata", r.gh_status === "not_found" ? "not found on GitHub" : r.gh_status === "no_access" ? "the GitHub token has no access (e.g. an organization that blocks fine-grained tokens)" : r.fetched_at ? `fetched ${fmtDate(r.fetched_at)}` : "never fetched"),
    ),
    el("h3", {}, `Lists (${r.list_ids.length})`),
    state.lists.length ? [el("div", { class: "list-checks" }, checks), saveBtn] : el("div", { class: "muted" }, "No lists yet."),
    el("h3", {}, `Local clones (${r.clone_list.length})`),
    r.clone_list.length ? r.clone_list.map((c) => el("div", { class: "clone" + (c.missing ? " missing" : "") },
      el("div", { class: "path" }, c.path),
      el("div", { class: "muted" }, [
        c.missing ? "MISSING" : null, c.branch && `branch ${c.branch}`, c.size_bytes != null && fmtSize(c.size_bytes),
        c.file_count != null && `${c.file_count.toLocaleString()} files`, c.last_modified && `modified ${fmtDate(c.last_modified)}`,
      ].filter(Boolean).join(" · ")),
      c.remote_url ? el("div", { class: "muted" }, c.remote_url) : null,
    )) : el("div", { class: "muted" }, "Not cloned."),
  ].flat().filter(Boolean));
  panel.hidden = false;
}

function closeDetail() {
  $("#detail").hidden = true;
  history.replaceState(null, "", location.pathname);
  state.selected = null;
  for (const tr of document.querySelectorAll("tr.selected")) tr.classList.remove("selected");
}

async function saveLists(id, checks) {
  const list_ids = checks.map((c) => c.firstChild).filter((i) => i.checked).map((i) => Number(i.value));
  const res = await guarded("Saving lists", () => api("PUT", `/api/repos/${id}/lists`, { list_ids }));
  const repo = state.repos.find((r) => r.id === id);
  repo.list_ids = res.list_ids;
  recountLists();
  setStatus("Lists saved");
  render();
  openDetail(id);
}

async function toggleStar(r) {
  const res = await guarded(r.starred ? "Unstarring" : "Starring", () => api("PUT", `/api/repos/${r.id}/star`, { starred: !r.starred }));
  state.repos.find((x) => x.id === r.id).starred = res.starred;
  renderSidebar();
  render();
  openDetail(r.id);
}

function recountLists() {
  for (const l of state.lists) l.count = 0;
  for (const r of state.repos) for (const id of r.list_ids) { const l = state.listById.get(id); if (l) l.count++; }
  renderSidebar();
}

// ---------------------------------------------------------------- list dialog

let editingList = null;

function openListDialog(list = null) {
  editingList = list;
  const form = $("#list-form");
  form.reset();
  $("#list-dialog-title").textContent = list ? `Edit list "${list.name}"` : "New list";
  form.elements.name.value = list?.name ?? "";
  form.elements.description.value = list?.description ?? "";
  form.elements.private.checked = !!list?.private;
  $("#list-delete").hidden = !list;
  $("#list-dialog").showModal();
}

$("#list-dialog").addEventListener("close", async () => {
  if ($("#list-dialog").returnValue !== "save") return;
  const f = $("#list-form").elements;
  const payload = { name: f.name.value.trim(), description: f.description.value.trim(), private: f.private.checked };
  if (editingList) await guarded("Updating list", () => api("PATCH", `/api/lists/${editingList.id}`, payload));
  else await guarded("Creating list", () => api("POST", "/api/lists", payload));
  await loadAll();
  setStatus(editingList ? "List updated" : "List created");
});

$("#list-delete").addEventListener("click", async () => {
  const list = editingList;
  if (!list || !confirm(`Delete list "${list.name}"${list.synced ? " on GitHub" : ""}? The repos stay starred.`)) return;
  $("#list-dialog").close("cancel");
  await guarded("Deleting list", () => api("DELETE", `/api/lists/${list.id}`));
  if (state.view === list.id) state.view = "all";
  await loadAll();
  setStatus("List deleted");
});

// ---------------------------------------------------------------- wiring

let searchTimer;
for (const id of ["#q", "#f-stars", "#f-min", "#f-max"]) {
  $(id).addEventListener("input", () => { clearTimeout(searchTimer); searchTimer = setTimeout(render, 120); });
}
for (const id of ["#f-starred", "#f-cloned", "#f-lang", "#group", "#f-dupes", "#f-archived"]) $(id).addEventListener("change", render);

for (const th of document.querySelectorAll("th[data-sort]")) {
  th.addEventListener("click", () => {
    const key = th.dataset.sort;
    state.sort = { key, desc: state.sort.key === key ? !state.sort.desc : ["stars", "clones", "pushed_at", "starred", "lists"].includes(key) };
    render();
  });
}

$("#new-list-btn").addEventListener("click", () => openListDialog());

$("#sync-btn").addEventListener("click", async () => {
  const btn = $("#sync-btn");
  btn.disabled = true;
  try {
    const res = await guarded("Syncing with GitHub (this can take a minute)", () => api("POST", "/api/sync"));
    await loadAll();
    setStatus(`Synced: ${res.stars.starred} stars, ${res.lists.lists} lists`);
  } finally { btn.disabled = false; }
});

document.addEventListener("keydown", (e) => {
  if (e.key === "/" && document.activeElement.tagName !== "INPUT" && document.activeElement.tagName !== "TEXTAREA") {
    e.preventDefault(); $("#q").focus();
  } else if (e.key === "Escape" && !$("#detail").hidden && !document.querySelector("dialog[open]")) closeDetail();
});

loadAll()
  .then(() => { const m = location.hash.match(/^#repo=(\d+)$/); if (m) openDetail(Number(m[1])); })
  .catch((e) => setStatus(e.message, true));
