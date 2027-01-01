// What all pages share: the words for the details, the levels of risk, and how they are drawn.
import { html, useEffect, useState } from "./kit/dom.js";
import { count, decimal, euros, short, signed } from "./kit/format.js";
import { address, ask, useChoice } from "./kit/live.js";
import { Icon, To } from "./kit/ui.js";

/** What the server wrote into the page, from the modules that the streams use as well. */
export const settings = JSON.parse(document.getElementById("settings").textContent);
export const { names: NAMES, themes: THEMES, choices: CHOICES, ladders: LADDERS } = settings;
export const FEATURES = Object.values(THEMES).flat();
export const THEME = Object.fromEntries(
  Object.entries(THEMES).flatMap(([theme, features]) => features.map((one) => [one, theme])),
);

// --- Levels. Their limits come from risk.py. ---

export const LEVELS = settings.levels.map(({ name, start }, place, all) => ({
  name,
  start,
  end: all[place + 1]?.start ?? 1,
  title: name[0].toUpperCase() + name.slice(1),
  tone: { low: "green", medium: "watch", high: "alarm" }[name],
}));
const BY_NAME = Object.fromEntries(LEVELS.map((level) => [level.name, level]));

/** The level of a probability as the pages write it. Those of 49.98% read 50.0%. */
export const levelOf = (probability) =>
  LEVELS.findLast((level) => Math.round(probability * 1000) / 1000 >= level.start);
export const toneOf = (name) => BY_NAME[name]?.tone ?? "gray";
export const titleOf = (name) => BY_NAME[name]?.title ?? "";

/** 98.0%, 0.35% or <0.01%, as on the dashboard. */
export function percent(probability) {
  if (probability === null || probability === undefined) return "–";
  if (probability < 0.0001) return "<0.01%";
  return `${(probability * 100).toFixed(probability < 0.01 ? 2 : 1)}%`;
}

/** As many decimals as the largest of some percentage points needs to have two digits. */
export function places(values) {
  const most = Math.max(...values.map(Math.abs), 0);
  if (most >= 1 || most === 0) return 1;
  return Math.min(4, 1 - Math.floor(Math.log10(most)));
}
export const points = (value, digits = 1) => signed(value, digits);

/** "7 of 10" for a share, with at most two digits, for a text that people remember. */
export const outOf = (share, total = 100) => `${Math.round(share * total)} of ${total}`;
export const range = ([low, high]) => `${decimal(low * 100, 0)} to ${decimal(high * 100, 0)}%`;
/**
 * The range in which a share lies with a confidence of 95%. Wilson (1927), Probable Inference,
 * https://doi.org/10.1080/01621459.1927.10502953
 */
export function likely(part, total) {
  if (!total) return [0, 1];
  const z = 1.959964;
  const found = part / total;
  const more = (z * z) / total;
  const middle = (found + more / 2) / (1 + more);
  const half = (z * Math.sqrt((found * (1 - found)) / total + more / (4 * total))) / (1 + more);
  return [Math.max(0, middle - half), Math.min(1, middle + half)];
}

const regions = new Intl.DisplayNames("en", { type: "region" });
export const country = (code) => regions.of(code) ?? code;

/** How rare a payment is, for a part of all payments that are less unusual than it. */
export function rarity(rank) {
  if (rank >= 0.9999) return "Fewer than 1 in 10,000 payments is as unusual";
  const number = 1 / (1 - rank);
  const size = 10 ** Math.max(0, Math.floor(Math.log10(number)) - 1);
  return `About 1 in ${count(Math.round(number / size) * size)} payments is as unusual`;
}

// --- The open cases ---

export const ORDERS = [
  { value: "level", name: "Risk level, then loss" },
  { value: "risk", name: "Highest risk" },
  { value: "loss", name: "Largest expected loss" },
  { value: "newest", name: "Newest" },
];
export const FILTERS = [
  { value: "all", name: "All" },
  { value: "high", name: "High" },
  { value: "medium", name: "Medium" },
  { value: "low", name: "Low" },
  { value: "unusual", name: "Unusual", title: "Rarer than 99.5% of all payments" },
  { value: "differs", name: "Models differ", title: "The second model gives another level" },
  { value: "waiting", name: "Waiting", title: "Somebody asked, passed it on or watches it" },
];
const known = (list, value) => (list.some((one) => one.value === value) ? value : list[0].value);

/** The order and the filter that the visitor chose, and the address of the cases in them. */
export function useQueue() {
  const [order, setOrder] = useChoice("order", "level");
  const [only, setOnly] = useChoice("filter", "all");
  const chosen = { order: known(ORDERS, order), only: known(FILTERS, only) };
  return { ...chosen, setOrder, setOnly, url: `/api/queue?${new URLSearchParams(chosen)}` };
}

// --- Values of the details, short enough for an axis. The server writes the long texts. ---

const money = (value) => (value < 100 && !Number.isInteger(value) ? euros(value) : `€${short(value)}`);
/** A length of time in two digits: 60, 6.8 or 0.25. */
const long = (value) => decimal(value < 1 ? value : Number(value.toFixed(value < 10 ? 1 : 0)));
const days = (value) => (value < 0.01 ? "new" : value < 1 ? `${decimal(value * 24, 0)} h` : `${long(value)} d`);
const minutes = (value) => (value < 60 ? `${long(value)} min` : value < 1440 ? `${long(value / 60)} h` : `${long(value / 1440)} d`);
const WRITE = {
  amount: money,
  spent_24h: money,
  times_usual_amount: (value) => `${decimal(value)}×`,
  minutes_since_last: minutes,
  travel_kmh: (value) => `${count(value)}`,
  shop_days: days, device_days: days, country_days: days, history_days: days,
  category_share: (value) => `${Math.round(value * 100)}%`,
  hour_share: (value) => `${Math.round(value * 100)}%`,
};
export const write = (feature, value) => (WRITE[feature] ?? String)(value);
export const isText = (feature) => feature in CHOICES;
export const said = (text) => text.replaceAll("_", " ");

/** The details in their themes, for a list to choose from. */
export const Options = ({ without = [] }) => Object.entries(THEMES).map(([theme, features]) => html`
  <optgroup key=${theme} label=${theme}>
    ${features.filter((one) => !without.includes(one)).map((one) => html`<option key=${one} value=${one}>${NAMES[one]}</option>`)}
  </optgroup>`);

/**
 * The answer to a question that goes to the server as a body. The last answer stays until
 * the new one is there, marked as `old`. A body of null asks nothing.
 */
export function useAnswer(url, body) {
  const [answer, setAnswer] = useState({});
  const key = body ? JSON.stringify(body) : null;
  useEffect(() => {
    if (!key) return undefined;
    let isLast = true;
    ask(url, { method: "POST", body: key }).then(
      (data) => isLast && setAnswer({ data, key }),
      (error) => isLast && setAnswer((last) => ({ ...last, error, key })),
    );
    return () => {
      isLast = false;
    };
  }, [url, key]);
  return { data: answer.data, error: answer.key === key ? answer.error : null, old: Boolean(key) && answer.key !== key };
}

/** The value that came last, once nothing has changed for a while. */
export function useSettled(value, wait = 250) {
  const [settled, setSettled] = useState(value);
  const key = JSON.stringify(value);
  useEffect(() => {
    const timer = setTimeout(() => setSettled(value), wait);
    return () => clearTimeout(timer);
  }, [key]);
  return settled;
}

/** Parts of a page that are open one at a time. The address keeps which one. */
export const Tabs = ({ page, items, value }) => html`
  <nav class="tabs" aria-label="Parts of this page">${items.map(({ value: one, name }) => html`
    <${To} key=${one} href=${address(page, { view: one })} aria-current=${one === value ? "page" : undefined}>${name}<//>`)}</nav>`;

/** A lamp with the color of a level. The word beside it says the same. */
export const Lamp = ({ level, title }) =>
  html`<i class=${`lamp ${toneOf(level)}`} title=${title ?? `${titleOf(level)} risk`} role="img" aria-label=${title ?? `${titleOf(level)} risk`} />`;

/** The level as a word with its lamp. */
export const Level = ({ level, children }) => html`
  <span class=${`level ${toneOf(level)}`}><i class=${`lamp ${toneOf(level)}`} aria-hidden="true" />${children ?? titleOf(level)}</span>`;

/** The mark of the isolation forest. Violet is used for nothing else. */
export const Unusual = ({ children, size = 12 }) => html`
  <span class="unusual-mark"><${Icon} name="rare" size=${size} title=${children ? undefined : "Unusual"} />${children}</span>`;
