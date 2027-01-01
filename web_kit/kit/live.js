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

/** The address of a page. `change` is added to what is selected, and null removes a value. */
export function address(page, change = {}) {
  const query = Object.entries({ ...route().query, ...change }).filter(([, value]) => value ?? false);
  const search = new URLSearchParams(query).toString();
  return `/${page}${search && `?${search}`}`;
}

export function go(url, { replace = false } = {}) {
  if (url === location.pathname + location.search) return;
  const page = route().page;
  history[replace ? "replaceState" : "pushState"](null, "", url);
  if (route().page !== page) scrollTo(0, 0);
  tell();
}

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

function entryOf(url) {
  if (!known.has(url)) known.set(url, { watchers: new Set(), data: undefined, error: null, request: null });
  return known.get(url);
}

/** Loads an address again, for everybody who shows it. Without news nothing is drawn again. */
export function refresh(url) {
  const entry = entryOf(url);
  const show = () => entry.watchers.forEach((watcher) => watcher());
  entry.request ??= request(url, { tag: entry.tag })
    .then(
      ({ same, content, tag }) => {
        const news = !same || entry.error;
        if (!same) Object.assign(entry, { data: content, tag });
        entry.error = null;
        if (news) show();
      },
      (error) => {
        entry.error = error;
        show();
      },
    )
    .finally(() => {
      entry.request = null;
    });
  return entry.request;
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
