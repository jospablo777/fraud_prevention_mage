// Numbers and times as people read them. Every time is UTC, as in the simulated bank.

const plain = new Intl.NumberFormat("en-GB", { maximumFractionDigits: 0 });
const compact = new Intl.NumberFormat("en-GB", { notation: "compact", maximumFractionDigits: 1 });

export const missing = (value) => value === null || value === undefined || Number.isNaN(value);

/** 1,284 */
export const count = (value) => (missing(value) ? "–" : plain.format(value));

/** 1,284 up to ten thousand, 12.9k above. For the ticks of an axis. */
export const short = (value) => (Math.abs(value) < 10_000 ? decimal(value) : compact.format(value));

/** As many digits as it takes to tell two values apart: 0.0004, 0.13, 2.4, 184. */
export function decimal(value, digits) {
  if (missing(value)) return "–";
  if (digits !== undefined) return value.toFixed(digits);
  const size = Math.abs(value);
  if (size === 0) return "0";
  if (size >= 100) return plain.format(value);
  if (size >= 10) return trim(value.toFixed(1));
  if (size >= 0.095) return trim(value.toFixed(2));
  return Number(value.toPrecision(1)).toString();
}

/** 41%, 3.2% or 0.04%. A share of exactly 0 or 1 has no decimals. */
export function share(value, digits) {
  if (missing(value)) return "–";
  const percent = value * 100;
  if (digits !== undefined) return `${percent.toFixed(digits)}%`;
  const size = Math.abs(percent);
  if (size === 0 || size >= 9.95) return `${percent.toFixed(0)}%`;
  if (size >= 0.95) return `${trim(percent.toFixed(1))}%`;
  return `${Number(percent.toPrecision(1))}%`;
}

/** The labels of an axis: 0%, 0.005%, 0.010%, 0.015%. All get the digits that tell the closest two apart. */
export function labels(values, format) {
  let found = values.map((value) => format(value));
  for (let digits = 1; new Set(found).size < found.length && digits < 7; digits += 1)
    found = values.map((value) => (value === 0 ? format(0) : format(value, digits)));
  return found;
}

/** +1.24 or −0.31, with a real minus sign. */
export function signed(value, digits = 2) {
  if (missing(value)) return "–";
  const text = Math.abs(value).toFixed(digits);
  if (Number(text) === 0) return text;
  return (value < 0 ? "−" : "+") + text;
}

export function euros(value) {
  if (missing(value)) return "–";
  return "€" + (Math.abs(value) < 100 ? value.toFixed(2) : plain.format(value));
}

const trim = (text) => (text.includes(".") ? text.replace(/\.?0+$/, "") : text);

const part = (options) => new Intl.DateTimeFormat("en-GB", { timeZone: "UTC", ...options });
const longDay = part({ weekday: "long", day: "numeric", month: "long" });
const middleDay = part({ weekday: "short", day: "numeric", month: "short" });
const shortDay = part({ day: "numeric", month: "short" });
const clock = part({ hour: "2-digit", minute: "2-digit" });

const date = (value) => (value instanceof Date ? value : new Date(value));

/** Wednesday 4 March */
export const dayLong = (value) => longDay.format(date(value)).replace(",", "");
/** Wed 4 Mar */
export const day = (value) => middleDay.format(date(value)).replace(",", "");
/** 4 Mar */
export const dayShort = (value) => shortDay.format(date(value));
/** 13:20 */
export const time = (value) => clock.format(date(value));
/** Wed 4 Mar, 13:20 */
export const moment = (value) => `${day(value)}, ${time(value)}`;

/** 1 day, 3 days */
export const many = (number, one, more = `${one}s`) =>
  `${count(number)} ${Math.abs(number) === 1 ? one : more}`;

/** 12 seconds ago, 3 minutes ago */
export function ago(value, now = Date.now()) {
  const seconds = Math.max(0, Math.round((now - date(value).getTime()) / 1000));
  if (seconds < 60) return `${many(seconds, "second")} ago`;
  if (seconds < 3600) return `${many(Math.round(seconds / 60), "minute")} ago`;
  if (seconds < 172_800) return `${many(Math.round(seconds / 3600), "hour")} ago`;
  return `${many(Math.round(seconds / 86_400), "day")} ago`;
}

/** The name of a value as a title: card_testing is Card testing. */
export const capital = (name) => name[0].toUpperCase() + name.slice(1).replaceAll("_", " ");

/** a, b and c */
export function listed(words) {
  if (words.length < 2) return words.join("");
  return `${words.slice(0, -1).join(", ")} and ${words.at(-1)}`;
}
