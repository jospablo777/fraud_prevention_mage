// What a page depends on: its address, the data behind it and the choices of the visitor.
import { useEffect, useReducer, useRef } from "./dom.js";

// --- The address. It holds the page, the day and whatever is selected, so a link shows the
// same thing to somebody else and the back button works. ---

const watchers = new Set();
const tell = () => watchers.forEach((watcher) => watcher());
addEventListener("popstate", tell);

export const route = () => ({
  page: location.pathname.split("/")[1] ?? "",
  query: Object.fromEntries(new URLSearchParams(location.search)),
});

/** The address of a page. `change` is added to what is selected, and null or "" removes a value. */
export function address(page, change = {}) {
  const query = Object.entries({ ...route().query, ...change }).filter(([, value]) => value || value === 0);
  const search = new URLSearchParams(query).toString();
  return `/${page}${search && `?${search}`}`;
}

export function go(url, { replace = false } = {}) {
  if (url === location.pathname + location.search) return;
  const page = route().page;
  history[replace ? "replaceState" : "pushState"](null, "", url);
  if (route().page !== page) scrollTo(0, 0);
  tell();
  if (location.hash) requestAnimationFrame(toTarget); // once the page is drawn
}

/** Brings the part of the page into view that the address names after "#". */
export const toTarget = () => document.getElementById(location.hash.slice(1))?.scrollIntoView();

export function useRoute() {
  useWatched(watchers);
  return route();
}

function useWatched(set) {
  const [, again] = useReducer((number) => number + 1, 0);
  useEffect(() => {
    set.add(again);
    return () => set.delete(again);
  }, []);
}

// --- Data ---

/** Sends a request and returns the answer. An error says what the other side said. */
export async function ask(url, options) {
  return (await request(url, options)).content;
}

async function request(url, { method = "GET", body, type = "application/json", tag } = {}) {
  const headers = { ...(body !== undefined && { "Content-Type": type }), ...(tag && { "If-None-Match": tag }) };
  const response = await fetch(url, {
    method,
    headers,
    cache: "no-store",
    body: body === undefined || typeof body === "string" ? body : JSON.stringify(body),
  }).catch(() => {
    // Each browser has other words for it, such as "Failed to fetch" and "Load failed".
    throw new Error("The server of this page does not answer");
  });
  if (response.status === 304) return { same: true };
  const text = await response.text();
  const isJson = response.headers.get("Content-Type")?.includes("json");
  const content = isJson && text ? JSON.parse(text) : text;
  if (response.ok) return { content, tag: response.headers.get("ETag") };
  const detail = content?.detail ?? content;
  throw Object.assign(new Error(readable(detail) || `The server answered ${response.status}`), {
    status: response.status,
  });
}

const readable = (detail) =>
  Array.isArray(detail) ? detail.map((one) => `${one.loc?.at(-1)}: ${one.msg}`).join("\n") : detail;

const known = new Map();
const worried = new Set(); // who shows that a request failed

function entryOf(url) {
  if (!known.has(url)) known.set(url, { url, watchers: new Set(), data: undefined, error: null, request: null, loaded: 0 });
  return known.get(url);
}

/** The addresses on this page whose last request failed. */
const failing = () => [...known.values()].filter((entry) => entry.error && entry.watchers.size);

/**
 * Loads an address again, for everybody who shows it. Without news nothing is drawn again.
 * When an address answers again after a failure, the others that failed are asked as well.
 * Some of them would wait five minutes for their next turn.
 */
export function refresh(url) {
  const entry = entryOf(url);
  const show = () => entry.watchers.forEach((watcher) => watcher());
  entry.request ??= request(url, { tag: entry.tag })
    .then(
      ({ same, content, tag }) => {
        const failed = entry.error;
        if (!same) Object.assign(entry, { data: content, tag });
        Object.assign(entry, { error: null, loaded: Date.now() });
        if (!same || failed) show();
        if (failed) {
          worried.forEach((watcher) => watcher());
          failing().forEach((other) => refresh(other.url));
        }
      },
      (error) => {
        entry.error = error;
        show();
        worried.forEach((watcher) => watcher());
      },
    )
    .finally(() => {
      entry.request = null;
    });
  return entry.request;
}

/** The same after a change. A request that is on its way may not know the change yet. */
export async function reload(url) {
  await entryOf(url).request;
  return refresh(url);
}

/** What a page shows although its last request failed. A part without any data says so itself. */
export function useTrouble() {
  useWatched(worried);
  return failing().find((entry) => entry.data !== undefined);
}

/**
 * The data of an address, loaded again every so many seconds while the page is visible.
 * With another address the old data stays until the new data is there, marked as `old`, so
 * that nothing jumps. An address of null loads nothing.
 */
export function useData(url, { every = 0 } = {}) {
  const last = useRef(undefined);
  const [, again] = useReducer((number) => number + 1, 0);
  useEffect(() => {
    if (!url) return undefined;
    const entry = entryOf(url);
    entry.watchers.add(again);
    refresh(url);
    const timer = every && setInterval(() => document.hidden || refresh(url), every * 1000);
    return () => {
      entry.watchers.delete(again);
      clearInterval(timer);
      if (entry.error) worried.forEach((watcher) => watcher());
    };
  }, [url, every]);
  const entry = url ? entryOf(url) : { data: undefined, error: null };
  if (entry.data !== undefined) last.current = entry.data;
  return { data: entry.data ?? last.current, error: entry.error, old: Boolean(url) && entry.data === undefined };
}

// --- Choices that stay on this computer ---

const choices = new Map();

/** Like a state, but shared by all components and kept in the browser. */
export function useChoice(name, first) {
  if (!choices.has(name)) {
    let value = first;
    try {
      value = JSON.parse(localStorage.getItem(name)) ?? first;
    } catch {
      // The browser keeps nothing, or something that is no JSON.
    }
    choices.set(name, { value, watchers: new Set() });
  }
  const choice = choices.get(name);
  useWatched(choice.watchers);
  const choose = (value) => {
    choice.value = value;
    try {
      localStorage.setItem(name, JSON.stringify(value));
    } catch {
      // A private window may refuse. The choice holds until the page closes.
    }
    choice.watchers.forEach((watcher) => watcher());
  };
  return [choice.value, choose];
}
