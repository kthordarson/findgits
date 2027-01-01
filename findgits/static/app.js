"use strict";
// findgits web UI: loads all repos once, then filters/sorts/groups client-side.

const state = {
  repos: [], lists: [], listById: new Map(), topics: new Set(),
  folders: new Map(),      // folders that hold clones: pathKey -> name to show
  view: "all",            // "all" | "starred" | "unlisted" | "dupes" | "cloned" | list id (number)
  sort: { key: "starred_at", desc: true },
  collapsed: new Set(),
  groupTopics: new Set(),  // topics chosen for "group by topic", empty = every topic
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
const plural = (n, word) => `${n.toLocaleString()} ${word}${n === 1 ? "" : "s"}`;
// Repo data comes from strangers: only link to web pages, never to javascript: and the like.
const link = (url, text = url) => (!url ? null : /^https?:\/\//i.test(url)
  ? el("a", { href: url, target: "_blank", rel: "noopener", onclick: (e) => e.stopPropagation() }, text) : text);
const githubLink = (fullName) => fullName && link(`https://github.com/${fullName}`, fullName);
const owner = (r) => r.full_name.split("/")[0];

// ---------------------------------------------------------------- loading

async function loadAll() {
  const [repos, lists, summary] = await Promise.all([api("GET", "/api/repos"), api("GET", "/api/lists"), api("GET", "/api/summary")]);
  state.repos = repos;
  state.lists = lists;
  state.listById = new Map(lists.map((l) => [l.id, l]));
  renderSummary(summary);
  renderLanguages();
  renderTopics();
  renderFolders();
  renderSidebar();
  render();
}

function renderSummary(s) {
  const item = (label, n) => el("span", {}, el("b", {}, n.toLocaleString()), " " + label);
  $("#summary").replaceChildren(
    item("repos", s.repos), item("starred", s.starred), item("lists", s.lists),
    item("cloned", s.cloned_repos), item("duplicates", s.dupes),
    ...(s.no_metadata ? [item("without metadata", s.no_metadata)] : []),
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

function renderTopics() {
  const counts = new Map();
  for (const r of state.repos) for (const t of r.topics) counts.set(t, (counts.get(t) || 0) + 1);
  state.topics = new Set(counts.keys());
  $("#topics").replaceChildren(...[...counts].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([topic, n]) => el("option", { value: topic }, `${topic} (${n})`)));
}

// A known topic matches exactly, anything else (such as a half typed one) matches part of a topic.
function topicFilter() {
  const topic = $("#f-topic").value.trim().toLowerCase();
  if (!topic) return () => true;
  return state.topics.has(topic) ? (r) => r.topics.includes(topic) : (r) => r.topics.some((t) => t.includes(topic));
}

// Windows ignores case in paths, and scans may have stored the same folder as both C:\ and c:\.
const pathKey = (path) => (/^[a-z]:|^\\\\/i.test(path) ? path.toLowerCase().replaceAll("\\", "/") : path);
const parentFolder = (path) => path.replace(/[\\/][^\\/]*$/, "") || "/";

function renderFolders() {
  const counts = new Map();
  state.folders = new Map();
  for (const r of state.repos) for (const folder of r.paths.map(parentFolder)) {
    const key = pathKey(folder);
    if (!state.folders.has(key)) state.folders.set(key, folder);
    counts.set(key, (counts.get(key) || 0) + 1);
  }
  $("#folders").replaceChildren(...[...state.folders].sort((a, b) => a[1].localeCompare(b[1]))
    .map(([key, folder]) => el("option", { value: folder }, `${folder} (${counts.get(key)})`)));
}

// A known folder matches the clones in and below it, anything else matches part of a path.
function pathFilter() {
  const text = $("#f-path").value.trim();
  if (!text) return () => true;
  const key = pathKey(text);
  if (state.folders.has(key)) {
    const prefix = key.endsWith("/") ? key : key + "/";
    return (r) => r.paths.some((p) => pathKey(p).startsWith(prefix));
  }
  const fold = (s) => s.toLowerCase().replaceAll("\\", "/"), part = fold(text);
  return (r) => r.paths.some((p) => fold(p).includes(part));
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

// An empty box is no limit, but a maximum of 0 is one. An unknown count never matches a limit.
function rangeFilter(key, minId, maxId) {
  const min = Number($(minId).value) || 0, max = $(maxId).value === "" ? Infinity : Number($(maxId).value);
  if (!min && max === Infinity) return () => true;
  return (r) => r[key] != null && r[key] >= min && r[key] <= max;
}

function filtered() {
  const q = $("#q").value.trim().toLowerCase();
  const starred = $("#f-starred").value, cloned = $("#f-cloned").value, lang = $("#f-lang").value;
  const dupes = $("#f-dupes").checked, hideArchived = $("#f-archived").checked;
  const starsFn = rangeFilter("stars", "#f-stars", "#f-stars-max"), forksFn = rangeFilter("forks", "#f-forks", "#f-forks-max");
  const viewFn = viewFilter(), topicFn = topicFilter(), pathFn = pathFilter();
  const repos = state.repos.filter((r) =>
    viewFn(r)
    && (!starred || r.starred === (starred === "yes"))
    && (!cloned || (r.clones > 0) === (cloned === "yes"))
    && (!lang || r.language === lang)
    && topicFn(r)
    && pathFn(r)
    && starsFn(r)
    && forksFn(r)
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
  const column = COLUMNS.find((c) => c.key === key);
  const v = column.sort ? column.sort(r) : r[key];
  if (typeof v === "boolean") return v ? 1 : 0;
  return typeof v === "string" ? v.toLowerCase() : v ?? "";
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

const yearOf = (date) => (date ? date.slice(0, 4) : "(unknown)");

function groupKeys(r, by) {
  switch (by) {
    case "list": return r.list_ids.length ? r.list_ids.map((id) => state.listById.get(id)?.name ?? "?") : ["(no list)"];
    case "language": return [r.language || "(none)"];
    case "topic": {
      if (!state.groupTopics.size) return r.topics.length ? r.topics : ["(no topic)"];
      const chosen = r.topics.filter((t) => state.groupTopics.has(t));
      return chosen.length ? chosen : ["(other repos)"];
    }
    case "owner": return [owner(r)];
    case "cloned": return [r.clones > 1 ? "Duplicate clones" : r.clones === 1 ? "Cloned" : "Not cloned"];
    case "path": return r.paths.length  // the folder the clone is in; a Set, as it can hold several clones of a repo
      ? [...new Set(r.paths.map((p) => state.folders.get(pathKey(parentFolder(p)))))] : ["(not cloned)"];
    case "year": return [yearOf(r.pushed_at)];
    case "updated": return [yearOf(r.updated_at)];
    case "created": return [yearOf(r.created_at)];
    case "starred": return [r.starred ? yearOf(r.starred_at) : "(not starred)"];
    default: return [""];
  }
}

// Accepts several topics separated by commas or spaces. Unknown ones stay in the box to be corrected.
function addGroupTopics() {
  const input = $("#group-topic"), unknown = [];
  for (const t of input.value.toLowerCase().split(/[\s,]+/).filter(Boolean)) {
    state.topics.has(t) ? state.groupTopics.add(t) : unknown.push(t);
  }
  input.value = unknown.join(", ");
  if (unknown.length) setStatus(`No repo has the topic ${unknown.join(", ")}`);
  renderGroupTopics();
  render();
}

function renderGroupTopics() {
  $("#group-topics-chosen").replaceChildren(...[...state.groupTopics].map((t) => el("button", {
    type: "button", class: "chip", title: `Remove ${t}`, "aria-label": `Remove topic ${t}`,
    onclick: () => { state.groupTopics.delete(t); renderGroupTopics(); render(); $("#group-topic").focus(); },
  }, t, " ×")));
}

// ---------------------------------------------------------------- clone status

const SYNC_STATES = {  // most urgent first, also the sort order
  diverged: "diverged", behind: "behind", ahead: "ahead", local_only: "not on remote", unknown: "unknown", up_to_date: "up to date",
};
const SYNC_ORDER = Object.keys(SYNC_STATES);

// c: a repo, a clone or a branch. Counts can be missing when git and GitHub cannot tell how many.
function syncBadge(c) {
  const state = c.sync_state ?? c.state;
  if (!state) return null;
  const counts = [c.behind && `↓${c.behind.toLocaleString()}`, c.ahead && `↑${c.ahead.toLocaleString()}`].filter(Boolean).join(" ");
  return el("span", { class: `sync ${state}`, title: syncTitle(c, state) }, counts || SYNC_STATES[state]);
}

function syncTitle(c, state) {
  const parts = [SYNC_STATES[state]];
  if (c.behind) parts.push(`the remote has ${plural(c.behind, "commit")} the clone lacks`);
  if (c.ahead) parts.push(`the clone has ${plural(c.ahead, "commit")} the remote lacks`);
  if (c.compared_live != null) parts.push(c.compared_live ? "compared with GitHub" : "compared with the last fetch");
  return parts.join(", ");
}

function fmtDuration(seconds) {
  const units = [["y", 31557600], ["mo", 2629800], ["d", 86400], ["h", 3600], ["min", 60]];
  const [unit, size] = units.find(([, n]) => seconds >= n) ?? ["s", 1];
  return `${Math.floor(seconds / size)} ${unit}`;
}
// positive = the remote's newest commit is newer than the clone's
const fmtAgeDiff = (s) => (s == null ? "" : s === 0 ? "same" : `${fmtDuration(Math.abs(s))} ${s > 0 ? "older" : "newer"}`);

// ---------------------------------------------------------------- columns

// type: text (default), num, date, bool or list; sets alignment, formatting and the first sort direction.
// cell: custom content; sort: custom sort value; width in px, the elastic column takes what is left.
const COLUMN_GROUPS = [
  ["Repository", [
    { key: "starred", label: "Starred", head: "★", type: "bool", width: 28, class: "c-star", on: true, cell: (r) => (r.starred ? "★" : "") },
    { key: "full_name", label: "Repository", width: 280, class: "name", on: true, locked: true, cell: nameCell },
    { key: "description", label: "Description", width: 200, class: "c-desc", on: true },
    { key: "language", label: "Language", width: 110, on: true },
    { key: "stars", label: "Stars", type: "num", width: 72, on: true },
    { key: "lists", label: "Lists", type: "list", width: 190, class: "lists", on: true, sort: (r) => r.list_ids.length,
      cell: (r) => r.list_ids.map((id) => el("span", { class: "chip" }, state.listById.get(id)?.name ?? "?")) },
    { key: "topics", label: "Topics", width: 220, sort: (r) => r.topics.join(), cell: (r) => r.topics.map((t) => el("span", { class: "chip" }, t)) },
    { key: "license", label: "License", width: 110 },
    { key: "homepage", label: "Homepage", width: 200, cell: (r) => link(r.homepage) },
    { key: "open_issues", label: "Open issues", type: "num", width: 100 },
    { key: "size_kb", label: "Size on GitHub", type: "num", width: 120, cell: (r) => (r.size_kb == null ? "" : fmtSize(r.size_kb * 1024)) },
    { key: "default_branch", label: "Default branch", width: 120 },
    { key: "pushed_at", label: "Pushed", type: "date", on: true },
    { key: "updated_at", label: "Updated", type: "date" },
    { key: "created_at", label: "Created", type: "date" },
    { key: "starred_at", label: "Starred on", type: "date", width: 100 },
    { key: "archived", label: "Archived", type: "bool" },
    { key: "private", label: "Private", type: "bool" },
    { key: "template", label: "Template", type: "bool" },
  ]],
  ["Local clone", [
    { key: "clones", label: "Local clones", head: "Local", type: "num", width: 96, on: true,
      cell: (r) => (r.clones ? [r.clones > 1 ? el("span", { class: "flag dupe" }, `${r.clones}×`) : "", " ", fmtSize(r.clone_size)] : "") },
    { key: "paths", label: "Local path", width: 260, sort: (r) => r.paths.join(),
      cell: (r) => el("span", { title: r.paths.join("\n") }, r.paths.join(", ")) },
    { key: "sync_state", label: "Sync status", head: "Sync", width: 110, on: true, cell: syncBadge,
      sort: (r) => (r.sync_state ? String(SYNC_ORDER.indexOf(r.sync_state)) : null) },
    { key: "age_diff", label: "Age vs remote", type: "num", width: 120, on: true, cell: (r) => fmtAgeDiff(r.age_diff) },
    { key: "behind", label: "Commits behind", head: "Behind", type: "num", width: 80 },
    { key: "ahead", label: "Commits ahead", head: "Ahead", type: "num", width: 80 },
    { key: "local_branch", label: "Checked out branch", width: 160 },
    { key: "remote_branch", label: "Compared with branch", width: 180 },
    { key: "local_branches", label: "Local branches", type: "num", width: 120 },
    { key: "remote_branches", label: "Remote branches", type: "num", width: 130 },
    { key: "local_commit_at", label: "Local commit", type: "date", width: 110 },
    { key: "remote_commit_at", label: "Remote commit", type: "date", width: 120 },
    { key: "last_fetch_at", label: "Last fetch", type: "date" },
    { key: "checked_at", label: "Clone checked", type: "date", width: 115 },
  ]],
  ["Forks", [
    { key: "forks", label: "Forks", type: "num", width: 72, cell: (r) => (r.forks && canPick(r) ? el("button", { class: "link", title: "Show the forks",
      onclick: (e) => { e.stopPropagation(); openForks(r); } }, r.forks.toLocaleString()) : r.forks ?? "") },
    { key: "fork", label: "Is a fork", type: "bool" },
    { key: "parent", label: "Forked from", width: 220, cell: (r) => githubLink(r.parent) },
    { key: "parent_stars", label: "Parent stars", type: "num", width: 105 },
    { key: "parent_pushed_at", label: "Parent pushed", type: "date", width: 115 },
    { key: "parent_behind", label: "Behind parent", type: "num", width: 115 },
    { key: "parent_ahead", label: "Ahead of parent", type: "num", width: 125 },
    { key: "forks_fetched_at", label: "Forks loaded", type: "date", width: 110 },
  ]],
  ["Internal", [
    { key: "host", label: "Host", width: 130 },
    { key: "url", label: "URL", width: 280, cell: (r) => link(r.url) },
    { key: "gh_status", label: "GitHub status", width: 110 },
    { key: "fetched_at", label: "Metadata fetched", type: "date", width: 135 },
    { key: "first_seen", label: "First seen", type: "date" },
    { key: "id", label: "Id", type: "num", width: 60 },
    { key: "key", label: "Key", width: 280 },
    { key: "node_id", label: "GitHub id", width: 180 },
  ]],
];
const COLUMNS = COLUMN_GROUPS.flatMap(([, columns]) => columns);
const CHECKBOX_WIDTH = 30, DEFAULT_WIDTH = 92;
const COLUMNS_STORAGE = "findgits.columns";
const defaultColumns = () => new Set(COLUMNS.filter((c) => c.on).map((c) => c.key));
let shownColumns = loadColumns();

function loadColumns() {
  try {
    const saved = JSON.parse(localStorage.getItem(COLUMNS_STORAGE));
    if (Array.isArray(saved)) return new Set(COLUMNS.filter((c) => c.locked || saved.includes(c.key)).map((c) => c.key));
  } catch { /* unreadable, or storage blocked */ }
  return defaultColumns();
}

const visibleColumns = () => COLUMNS.filter((c) => shownColumns.has(c.key));

function setColumns(keys) {
  shownColumns = keys;
  try { localStorage.setItem(COLUMNS_STORAGE, JSON.stringify([...keys])); } catch { /* applies until reload */ }
  renderHead();
  render();
}

// Widths set by dragging: key -> px
const WIDTHS_STORAGE = "findgits.columnWidths";
const MIN_WIDTH = 28;
let customWidths = loadWidths();
let resizing = false;

function loadWidths() {
  try {
    const saved = JSON.parse(localStorage.getItem(WIDTHS_STORAGE)) ?? {};
    return new Map(COLUMNS.filter((c) => saved[c.key] >= MIN_WIDTH).map((c) => [c.key, Number(saved[c.key])]));
  } catch { return new Map(); }
}

function saveWidths() {
  try { localStorage.setItem(WIDTHS_STORAGE, JSON.stringify(Object.fromEntries(customWidths))); } catch { /* applies until reload */ }
}

const columnWidth = (c) => customWidths.get(c.key) ?? c.width ?? DEFAULT_WIDTH;

// One column takes the spare width, until it gets a width of its own.
function elasticColumn(columns) {
  const c = columns.find((x) => x.key === "description") ?? columns.find((x) => x.locked);
  return customWidths.has(c.key) ? null : c;
}

function applyWidths() {
  const columns = visibleColumns(), elastic = elasticColumn(columns);
  const col = (px) => { const node = el("col"); if (px) node.style.width = `${px}px`; return node; };
  $("#repos colgroup").replaceChildren(col(CHECKBOX_WIDTH), ...columns.map((c) => col(c === elastic ? 0 : columnWidth(c))));
  const total = `${columns.reduce((sum, c) => sum + columnWidth(c), CHECKBOX_WIDTH)}px`;
  $("#repos").style.minWidth = total;
  $("#repos").style.width = elastic ? "100%" : total;  // at 100% the browser would stretch every column
}

function startResize(e, column) {
  if (e.button !== 0) return;
  e.preventDefault();
  const handle = e.target, startX = e.clientX;
  const widthOf = (c) => $(`#repos th[data-sort="${c.key}"]`).offsetWidth;
  const startWidth = widthOf(column), elastic = elasticColumn(visibleColumns());
  const elasticWidth = elastic && widthOf(elastic);
  const move = (ev) => {
    if (!resizing && ev.clientX === startX) return;
    resizing = true;
    // pin the elastic column, or it would absorb the change and the edge would not follow the pointer
    if (elastic) customWidths.set(elastic.key, elasticWidth);
    customWidths.set(column.key, Math.max(MIN_WIDTH, Math.round(startWidth + ev.clientX - startX)));
    applyWidths();
  };
  const stop = () => {
    handle.removeEventListener("pointermove", move);
    handle.removeEventListener("pointerup", stop);
    handle.removeEventListener("pointercancel", stop);
    if (resizing) saveWidths();
    setTimeout(() => { resizing = false; });  // after the click that ends the drag, which must not sort
    addRows();
  };
  handle.setPointerCapture(e.pointerId);
  handle.addEventListener("pointermove", move);
  handle.addEventListener("pointerup", stop);
  handle.addEventListener("pointercancel", stop);
}

function resetWidth(column) {
  customWidths.delete(column.key);
  saveWidths();
  applyWidths();
}

function renderHead() {
  applyWidths();
  $("#repos thead tr").replaceChildren($("#pick-all").closest("th"), ...visibleColumns().map((c) => el("th", {
    "data-sort": c.key, class: [c.class, c.type === "num" && "num"].filter(Boolean).join(" "), title: c.label,
    onclick: () => {
      if (resizing) return;
      state.sort = { key: c.key, desc: state.sort.key === c.key ? !state.sort.desc : ["num", "date", "bool", "list"].includes(c.type) };
      render();
    },
  }, c.head ?? c.label, el("span", { class: "resizer", title: "Drag to resize, double-click to reset",
    onpointerdown: (e) => startResize(e, c), onclick: (e) => e.stopPropagation(), ondblclick: () => resetWidth(c) }))));
}

function openOptions() {
  $("#options-columns").replaceChildren(...COLUMN_GROUPS.map(([name, columns]) => el("fieldset", {}, el("legend", {}, name),
    columns.map((c) => el("label", { class: "check" },
      el("input", { type: "checkbox", value: c.key, checked: shownColumns.has(c.key), disabled: c.locked }), c.label)))));
  if (!$("#options-dialog").open) $("#options-dialog").showModal();
}

$("#options-btn").addEventListener("click", openOptions);
$("#options-columns").addEventListener("change", (e) => {
  const keys = new Set(shownColumns);
  e.target.checked ? keys.add(e.target.value) : keys.delete(e.target.value);
  setColumns(keys);
});
$("#options-reset").addEventListener("click", () => { customWidths.clear(); saveWidths(); setColumns(defaultColumns()); openOptions(); });
$("#options-all").addEventListener("click", () => { setColumns(new Set(COLUMNS.map((c) => c.key))); openOptions(); });
renderHead();

// ---------------------------------------------------------------- table

function nameCell(r) {
  return [
    link(r.url, r.full_name),
    r.archived ? el("span", { class: "flag" }, "archived") : null,
    r.fork ? el("span", { class: "flag", title: r.parent ? `forked from ${r.parent}` : "" }, "fork") : null,
    r.gh_status === "not_found" ? el("span", { class: "flag" }, "gone") : null,
    r.gh_status === "no_access" ? el("span", { class: "flag", title: "the GitHub token may not read this repo" }, "no access") : null,
  ];
}

function repoCell(r, c) {
  const v = r[c.key];
  const cls = [c.class, (c.type === "num" || c.type === "date") && "num", c.type === "date" && "muted"].filter(Boolean).join(" ");
  if (c.cell) return el("td", { class: cls, title: typeof v === "string" && c.key !== "sync_state" ? v : null }, c.cell(r));
  const text = v == null ? "" : c.type === "date" ? fmtDate(v) : c.type === "bool" ? (v ? "yes" : "") : v.toLocaleString();
  return el("td", { class: cls, title: c.type ? null : text }, text);
}

function repoRow(r, columns) {
  return el("tr", { class: "repo" + (state.selected === r.id ? " selected" : ""), "data-id": r.id, onclick: () => openDetail(r.id) },
    el("td", { class: "c-sel", onclick: (e) => e.stopPropagation() },
      el("input", { type: "checkbox", checked: state.picked.has(r.id), "aria-label": `Select ${r.full_name}`,
        disabled: !canPick(r), title: canPick(r) ? "" : "Not on GitHub, so it can't be in a star list",
        onclick: (e) => pick(e.target.closest("tr"), e.target.checked, e.shiftKey) })),
    columns.map((c) => repoCell(r, c)));
}

// Thousands of rows take seconds to build, so only build what is scrolled into reach.
const ROW_CHUNK = 100;
let pendingRows = [];

function showRows(rows) {
  const top = $(".table-wrap").scrollTop;
  pendingRows = rows;
  $("#repos tbody").replaceChildren();
  addRows(top);
  $(".table-wrap").scrollTop = top;  // stay in place when the same table is rendered again
}

function addRows(top = $(".table-wrap").scrollTop) {
  const wrap = $(".table-wrap");
  while (pendingRows.length && wrap.scrollHeight < top + 3 * wrap.clientHeight) {
    $("#repos tbody").append(...pendingRows.splice(0, ROW_CHUNK).map((build) => build()));
  }
}

$(".table-wrap").addEventListener("scroll", () => addRows(), { passive: true });
window.addEventListener("resize", () => addRows());

function render() {
  const repos = sortRepos(filtered());
  const by = $("#group").value, columns = visibleColumns();
  $("#owner-count").hidden = by !== "owner";
  $("#group-topics").hidden = by !== "topic";
  const rows = [];  // functions that build a row, see showRows
  if (!by) {
    for (const r of repos) rows.push(() => repoRow(r, columns));
  } else {
    const groups = new Map();
    for (const r of repos) for (const k of groupKeys(r, by)) (groups.get(k) || groups.set(k, []).get(k)).push(r);
    const bySize = by === "topic";  // thousands of topics, most with a single repo: biggest first
    const names = [...groups.keys()].sort((a, b) => (a.startsWith("(") - b.startsWith("("))
      || (bySize && groups.get(b).length - groups.get(a).length) || a.localeCompare(b));
    for (const name of names) {
      const items = groups.get(name), key = by + ":" + name, closed = state.collapsed.has(key);
      rows.push(() => el("tr", { class: "group", onclick: () => { closed ? state.collapsed.delete(key) : state.collapsed.add(key); render(); } },
        groupCheckCell(name, items),
        el("td", { colSpan: columns.length }, closed ? "▸ " : "▾ ", name, " ", el("span", { class: "n" }, `(${items.length})`))));
      if (!closed) for (const r of items) rows.push(() => repoRow(r, columns));
    }
  }
  showRows(rows);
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

const groupBoxes = new WeakMap();  // checkbox of a group row -> the repos it selects

function groupCheckCell(name, items) {
  const repos = items.filter(canPick);
  const box = el("input", { type: "checkbox", disabled: !repos.length, "aria-label": `Select all repos in ${name}`,
    title: repos.length ? "Select all in this group" : "Nothing here is on GitHub",
    onchange: () => {
      for (const r of repos) box.checked ? state.picked.add(r.id) : state.picked.delete(r.id);
      showPicked();
      renderBulk(filtered());
    } });
  groupBoxes.set(box, repos);
  showGroupPicked(box);
  return el("td", { class: "c-sel", onclick: (e) => e.stopPropagation() }, box);
}

function showGroupPicked(box) {
  const repos = groupBoxes.get(box), n = repos.filter((r) => state.picked.has(r.id)).length;
  box.checked = n > 0 && n === repos.length;
  box.indeterminate = n > 0 && n < repos.length;
}

// Updates the checkboxes in place. One repo can have several rows when grouped by list, topic or path.
function showPicked() {
  for (const tr of document.querySelectorAll("tr.repo")) tr.querySelector(".c-sel input").checked = state.picked.has(Number(tr.dataset.id));
  for (const box of document.querySelectorAll("tr.group .c-sel input")) showGroupPicked(box);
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
  showPicked();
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

  const checks = state.lists.map((l) => el("label", { class: "check" }, el("input", { type: "checkbox", value: l.id, checked: r.list_ids.includes(l.id) }), l.name));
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
      row("Language", r.language), row("Stars", r.stars?.toLocaleString()),
      row("Open issues", r.open_issues?.toLocaleString()), row("Size", r.size_kb != null ? fmtSize(r.size_kb * 1024) : null),
      row("License", r.license), row("Default branch", r.default_branch), row("Homepage", link(r.homepage)),
      row("Created", fmtDate(r.created_at)), row("Last push", fmtDate(r.pushed_at)), row("Starred", fmtDate(r.starred_at)),
      row("Flags", [r.archived && "archived", r.fork && "fork", r.private && "private"].filter(Boolean).join(", ")),
      row("Branches", r.branch_count?.toLocaleString()),
      row("Metadata", r.gh_status === "not_found" ? "not found on GitHub" : r.gh_status === "no_access" ? "the GitHub token has no access (e.g. an organization that blocks fine-grained tokens)" : r.fetched_at ? `fetched ${fmtDate(r.fetched_at)}` : "never fetched"),
    ),
    r.host === "github.com" ? forksSection(r) : null,
    el("h3", {}, `Lists (${r.list_ids.length})`),
    state.lists.length ? [el("div", { class: "list-checks" }, checks), saveBtn] : el("div", { class: "muted" }, "No lists yet."),
    el("h3", {}, `Local clones (${r.clone_list.length})`),
    r.clone_list.some((c) => !c.missing) ? el("div", { class: "actions" },
      el("button", { title: "Compare the clones with GitHub. Nothing is fetched into them.", onclick: (e) => checkClones(e.target, r.id) }, "Check now")) : null,
    r.clone_list.length ? r.clone_list.map((c) => el("div", { class: "clone" + (c.missing ? " missing" : "") },
      el("div", { class: "path" }, c.path),
      el("div", { class: "muted" }, [
        c.missing ? "MISSING" : null, c.branch && `branch ${c.branch}`, c.size_bytes != null && fmtSize(c.size_bytes),
        c.file_count != null && `${c.file_count.toLocaleString()} files`, c.last_modified && `modified ${fmtDate(c.last_modified)}`,
      ].filter(Boolean).join(" · ")),
      c.remote_url ? el("div", { class: "muted" }, c.remote_url) : null,
      cloneStatus(c),
    )) : el("div", { class: "muted" }, "Not cloned."),
    remoteBranches(r),
  ].flat().filter(Boolean));
  panel.hidden = false;
}

function cloneStatus(c) {
  if (!c.checked_at) return c.missing ? null : el("div", { class: "muted" }, "Not compared with the remote yet.");
  const age = c.age_diff == null ? null
    : c.age_diff === 0 ? "same commit date as the remote"
    : `last commit is ${fmtDuration(Math.abs(c.age_diff))} ${c.age_diff > 0 ? "older" : "newer"} than the remote's`;
  return [
    el("div", { class: "clone-sync" }, syncBadge(c), " ", c.remote_branch ? `vs ${c.remote_branch}` : null, age && ` · ${age}`),
    el("div", { class: "muted" }, [
      c.local_commit_at && `local commit ${fmtDate(c.local_commit_at)}`, c.remote_commit_at && `remote commit ${fmtDate(c.remote_commit_at)}`,
      c.last_fetch_at && `last fetch ${fmtDate(c.last_fetch_at)}`,
      `checked ${fmtDate(c.checked_at)} against ${c.compared_live ? "GitHub" : "the last fetch"}`,
    ].filter(Boolean).join(" · ")),
    c.branches?.incomplete ? el("div", { class: "warn" }, "Git objects are missing from this clone, so git itself cannot use it.") : null,
    c.branches?.local.length ? el("table", { class: "branches" }, el("tbody", {}, c.branches.local.map((b) => el("tr", {},
      el("td", { class: b.current ? "current" : "", title: b.current ? "checked out" : "" }, b.name),
      el("td", { class: "muted" }, b.remote && b.remote !== b.name ? `→ ${b.remote}` : ""),
      el("td", {}, syncBadge(b)),
      el("td", { class: "num muted", title: b.remote_date ? `remote: ${fmtDate(b.remote_date)}` : "" }, fmtDate(b.date)))))) : null,
  ];
}

function remoteBranches(r) {
  const live = r.branches != null, clones = r.clone_list.filter((c) => c.branches);
  const branches = live ? r.branches : clones[0]?.branches.remote;
  if (!branches?.length) return null;
  const total = live ? r.branch_count : r.remote_branches;
  const local = new Set(clones.flatMap((c) => c.branches.local.map((b) => b.remote)));
  return el("details", {},
    el("summary", {}, `Remote branches (${total})${live ? "" : " as of the last fetch"}`),
    el("table", { class: "branches" }, el("tbody", {}, branches.map((b) => el("tr", {},
      el("td", {}, b.name), el("td", { class: "muted" }, local.has(b.name) ? "local" : ""), el("td", { class: "num muted" }, fmtDate(b.date)))))),
    total > branches.length ? el("div", { class: "muted" }, `and ${total - branches.length} more`) : null);
}

function forksSection(r) {
  return [
    el("h3", {}, `Forks (${r.forks?.toLocaleString() ?? "?"})`),
    r.fork ? el("div", {}, "Forked from ", githubLink(r.parent) ?? "an unknown repo (deleted, private, or not synced yet)",
      r.parent ? el("span", { class: "muted" }, [r.parent_stars != null && ` · ★ ${r.parent_stars.toLocaleString()}`,
        r.parent_pushed_at && ` · pushed ${fmtDate(r.parent_pushed_at)}`].filter(Boolean).join("")) : null) : null,
    r.fork && r.parent_ahead != null ? el("div", {}, r.parent_ahead || r.parent_behind
      ? `${plural(r.parent_ahead, "commit")} ahead, ${r.parent_behind.toLocaleString()} behind` : "Up to date with it") : null,
    r.forks ? el("div", { class: "actions" }, el("button", { onclick: () => openForks(r) }, "Show forks…")) : null,
  ];
}

// ---------------------------------------------------------------- forks dialog

const AUTO_COMPARE = 24;  // forks compared without asking: each one costs a GitHub request
const COMPARE_CHUNK = 8;
const FORK_COLUMNS = [
  { key: "name", label: "Fork", cell: (f) => [link(`https://github.com/${f.name}`, f.name), f.upstream ? el("span", { class: "flag" }, "upstream") : null,
    f.archived ? el("span", { class: "flag" }, "archived") : null, f.description && !f.upstream ? el("div", { class: "muted" }, f.description) : null] },
  { key: "branch", label: "Branch" },
  { key: "ahead", label: "Ahead", num: true, title: "Commits the fork has and upstream lacks", cell: (f) => compareLink(f, "ahead") },
  { key: "behind", label: "Behind", num: true, title: "Commits upstream has and the fork lacks", cell: (f) => compareLink(f, "behind") },
  { key: "stars", label: "Stars", num: true },
  { key: "forks", label: "Forks", num: true },
  { key: "issues", label: "Open issues", num: true },
  { key: "size_kb", label: "Size", num: true, cell: (f) => (f.size_kb == null ? "" : fmtSize(f.size_kb * 1024)) },
  { key: "pushed_at", label: "Last push", num: true, cell: (f) => el("span", { title: f.pushed_at ?? "" }, fmtAgo(f.pushed_at)) },
];
const forksView = { repo: null, forks: [], sort: { key: "stars", desc: true }, run: 0 };  // run: changes when work in progress is outdated

const fmtAgo = (s) => (s ? `${fmtDuration(Math.max(0, (Date.now() - Date.parse(s)) / 1000))} ago` : "");

function compareLink(f, key) {
  if (f.upstream) return "";
  if (!f.compared) return "–";
  if (f[key] == null) return el("span", { title: "GitHub cannot compare this fork" }, "?");
  if (!f[key]) return "0";
  const base = encodeURIComponent(forksView.repo.default_branch), head = `${encodeURIComponent(f.name.split("/")[0])}:${encodeURIComponent(f.branch)}`;
  const range = key === "ahead" ? `${base}...${head}` : `${head}...${base}`;
  return link(`https://github.com/${forksView.repo.full_name}/compare/${range}`, f[key].toLocaleString());
}

function shownForks() {
  const q = $("#forks-q").value.trim().toLowerCase(), changed = $("#forks-changed").checked;
  const { key, desc } = forksView.sort, dir = desc ? -1 : 1;
  const value = (f) => (typeof f[key] === "string" ? f[key].toLowerCase() : f[key] ?? "");
  return forksView.forks
    .filter((f) => (!q || f.name.toLowerCase().includes(q) || (f.description || "").toLowerCase().includes(q)) && (!changed || f.pushed_at > f.created_at))
    .sort((a, b) => {
      const va = value(a), vb = value(b);
      if (va === vb) return a.name.localeCompare(b.name);
      if (va === "") return 1;  // unknown last in either direction
      if (vb === "") return -1;
      return (va < vb ? -1 : 1) * dir;
    });
}

function renderForks() {
  const r = forksView.repo, shown = shownForks();
  const upstream = { ...r, name: r.full_name, branch: r.default_branch, issues: r.open_issues, upstream: true };
  $("#forks-table thead tr").replaceChildren(...FORK_COLUMNS.map((c) => el("th", {
    class: [c.num && "num", forksView.sort.key === c.key && "sorted", forksView.sort.desc && "desc"].filter(Boolean).join(" "), title: c.title ?? "",
    onclick: () => { forksView.sort = { key: c.key, desc: forksView.sort.key === c.key ? !forksView.sort.desc : !!c.num }; renderForks(); },
  }, c.label)));
  $("#forks-table tbody").replaceChildren(...[upstream, ...shown].map((f) => el("tr", { class: f.upstream ? "upstream" : "" },
    FORK_COLUMNS.map((c) => el("td", { class: c.num ? "num" : "" }, c.cell ? c.cell(f) : f[c.key]?.toLocaleString() ?? "")))));
  $("#forks-count").textContent = `${shown.length.toLocaleString()} of ${plural(forksView.forks.length, "loaded fork")}`;
  $("#forks-compare").disabled = !shown.some((f) => !f.compared && f.branch);
}

function setForksStatus(text, isError = false) {
  $("#forks-status").textContent = text;
  $("#forks-status").classList.toggle("error", isError);
}

async function openForks(r) {
  Object.assign(forksView, { repo: r, forks: [], sort: { key: "stars", desc: true } });
  $("#forks-title").textContent = `Forks of ${r.full_name}`;
  $("#forks-info").textContent = "";
  $("#forks-q").value = "";
  $("#forks-changed").checked = false;
  renderForks();
  if (!$("#forks-dialog").open) $("#forks-dialog").showModal();
  await loadForks("GET");
}

// GET reads what the last sync stored, POST asks GitHub.
async function loadForks(method) {
  const run = ++forksView.run, r = forksView.repo;
  $("#forks-refresh").disabled = true;
  setForksStatus(method === "GET" ? "Loading…" : "Loading from GitHub…");
  try {
    const data = await api(method, `/api/repos/${r.id}/forks`);
    if (run !== forksView.run) return;
    if (!data.forks) {
      if (method === "GET") return await loadForks("POST");  // never loaded
      data.forks = [];
    }
    forksView.forks = data.forks;
    const all = data.forks.length >= r.forks;
    $("#forks-info").textContent = `${r.forks.toLocaleString()} forks on GitHub. ${all ? "All" : "The most starred and most recently pushed ones"} loaded ${fmtDate(data.fetched_at)}.`;
    setForksStatus("");
    renderForks();
    await compareForks(shownForks().slice(0, AUTO_COMPARE));
  } catch (e) {
    if (run === forksView.run) setForksStatus(e.message, true);
  } finally {
    if (run === forksView.run) $("#forks-refresh").disabled = false;
  }
}

async function compareForks(forks) {
  const run = ++forksView.run, todo = forks.filter((f) => !f.compared && f.branch);
  $("#forks-refresh").disabled = false;
  for (let i = 0; i < todo.length; i += COMPARE_CHUNK) {
    setForksStatus(`Comparing with upstream: ${i} of ${todo.length}…`);
    try {
      const found = await api("POST", `/api/repos/${forksView.repo.id}/forks/compare`, { names: todo.slice(i, i + COMPARE_CHUNK).map((f) => f.name) });
      if (run !== forksView.run) return;  // closed, refreshed or restarted
      for (const f of todo) if (found[f.name]) Object.assign(f, found[f.name]);
    } catch (e) {
      if (run === forksView.run) setForksStatus(`Cannot compare with upstream: ${e.message}`, true);
      return;
    }
    renderForks();
  }
  setForksStatus("");
}

$("#forks-q").addEventListener("input", renderForks);
$("#forks-q").addEventListener("keydown", (e) => { if (e.key === "Enter") e.preventDefault(); });  // would close the dialog
$("#forks-changed").addEventListener("change", renderForks);
$("#forks-refresh").addEventListener("click", () => loadForks("POST"));
$("#forks-compare").addEventListener("click", () => compareForks(shownForks()));
$("#forks-dialog").addEventListener("close", () => { forksView.run++; });

// All clones, or those of one repo.
async function checkClones(button, repoId = null) {
  button.disabled = true;
  try {
    const res = await guarded(repoId ? "Checking clones" : "Checking all clones (this can take a few minutes)",
      () => api("POST", "/api/clones/check", repoId ? { repo_id: repoId } : {}));
    await loadAll();
    if (state.selected != null) await openDetail(state.selected);
    const found = SYNC_ORDER.filter((s) => res[s]).map((s) => `${res[s].toLocaleString()} ${SYNC_STATES[s]}`).join(", ");
    const summary = `Checked ${plural(res.checked, "clone")}: ${found}`;
    if (res.error) setStatus(`${summary}. Compared with the last fetch, not GitHub: ${res.error}`, true);
    else setStatus(summary);
  } catch (e) { setStatus(e.message, true); }
  finally { button.disabled = false; }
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
for (const id of ["#q", "#f-topic", "#f-path", "#f-stars", "#f-stars-max", "#f-forks", "#f-forks-max", "#f-min", "#f-max"]) {
  $(id).addEventListener("input", () => { clearTimeout(searchTimer); searchTimer = setTimeout(render, 120); });
}
for (const id of ["#f-starred", "#f-cloned", "#f-lang", "#group", "#f-dupes", "#f-archived"]) $(id).addEventListener("change", render);
$("#group-topic").addEventListener("change", addGroupTopics);  // Enter, or leaving the box
// picking a suggestion is not typing: add it right away
$("#group-topic").addEventListener("input", (e) => {
  if (e.target.value && (!e.inputType || e.inputType === "insertReplacementText")) addGroupTopics();
});

$("#check-btn").addEventListener("click", (e) => checkClones(e.target));
$("#new-list-btn").addEventListener("click", () => openListDialog());

// In steps, because the first time takes long. Closing the page is fine: the next sync continues.
async function syncForks(synced) {
  let loaded = 0, failed = 0, res;
  do {
    setStatus(`${synced}. Loading forks${res ? `: ${loaded.toLocaleString()} repos done, ${res.remaining.toLocaleString()} to go` : ""}…`);
    try { res = await api("POST", "/api/forks/sync"); }
    catch (e) {
      setStatus(`${synced}. Loading forks stopped after ${plural(loaded, "repo")}, the next sync continues: ${e.message}`, true);
      throw e;
    }
    loaded += res.loaded;
    failed += res.failed;
  } while (res.remaining);
  if (failed) console.warn(`no forks loaded for ${failed} repos, see the server log`);
  return loaded;
}

$("#sync-btn").addEventListener("click", async () => {
  const btn = $("#sync-btn");
  btn.disabled = true;
  try {
    const res = await guarded("Syncing with GitHub (this can take a minute)", () => api("POST", "/api/sync"));
    await loadAll();
    const synced = `Synced: ${res.stars.starred} stars, ${res.lists.lists} lists`;
    const forks = await syncForks(synced);
    await loadAll();
    setStatus(`${synced}, forks of ${plural(forks, "repo")}`);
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
