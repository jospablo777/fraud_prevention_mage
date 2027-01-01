// What the pages of the monitor share: the days, the chosen one, and how things are called.
import { html, useMemo } from "./kit/dom.js";
import { capital, count, day as dayName, dayLong, dayShort, decimal, euros, many, share } from "./kit/format.js";
import { address, go, useData, useRoute } from "./kit/live.js";
import { Area, Cursor, Dot, Limit, Line, Plot, Tip } from "./kit/plot.js";
import { around, band, linear } from "./kit/scales.js";
import { Button, Empty, Icon, Note, Prose, State, STATES, To, Waiting } from "./kit/ui.js";

export const MONITOR = "/api/monitor";
/** What the server wrote into the page: whether there is a simulated bank, and the port of the dashboard. */
export const settings = JSON.parse(document.getElementById("settings").textContent);

// The order in which a problem travels through the system.
export const QUESTIONS = [
  { area: "data", icon: "data", name: "Data", question: "Is the data whole?" },
  { area: "inputs", icon: "inputs", name: "Inputs", question: "Do payments look as before?" },
  { area: "score", icon: "gauge", name: "Score", question: "Does it score as before?" },
  { area: "fraud", icon: "shield", name: "Fraud found", question: "Does it still find the fraud?" },
];

const ORDER = ["alarm", "watch", "follows", "ok"];
export const worst = (states) => ORDER.find((state) => states.includes(state)) ?? "none";

export const CHECKS = {
  payments: { name: "Number of payments", write: count },
  unusual_amounts: { name: "Unusually large amounts", write: share },
  unknown_channels: { name: "Unknown channels", write: share },
  unknown_categories: { name: "Unknown shop categories", write: share },
  without_device: { name: "Online payments without a device", write: share },
  repeated_payments: { name: "Payments that came twice", write: count },
  silent_shops: { name: "Shops that stopped sending the device", write: count },
  shops_in_cents: { name: "Shops that send cents for euros", write: count },
};

const days = (value) => (value === 0 ? "New" : value < 1 ? "Under a day" : many(value, "day"));

// How the values of a feature are written. The others are plain numbers.
const WRITE = {
  amount: euros,
  spent_24h: euros,
  times_usual_amount: (value) => `${decimal(value)}×`,
  minutes_since_last: (value) =>
    value < 60 ? `${decimal(value)} min` : value < 1440 ? `${decimal(value / 60)} h` : many(value / 1440, "day"),
  travel_kmh: (value) => `${count(value)} km/h`,
  shop_days: days,
  device_days: days,
  country_days: days,
  history_days: days,
  category_share: (value) => share(value),
  hour_share: (value) => share(value),
  fraud_probability: (value) => share(value),
};
const WHOLE = new Set(["payments_1h", "payments_24h", "small_payments_1h", "same_amount_1h"]);
const NOTHING = {
  minutes_since_last: "First payment",
  travel_kmh: "Unknown",
  device_days: "No device",
};

/**
 * What later days are compared with: the test of the scorecard. On a bank whose table no longer
 * had those days it is another week.
 */
export const before = (facts) => (facts.of_test === false ? "reference" : "test");

/** The name of a feature, as the explanations of the scorecard call it. */
export const label = (facts, name) =>
  name === "fraud_probability" ? "Probability of fraud" : (facts.labels?.[name] ?? name);

/** What each bar of a chart stands for. */
export function barNames(facts, name) {
  if (facts.names[name]) return [...facts.names[name].map(capital), "Unknown name"];
  const edges = facts.edges[name];
  const write = WRITE[name] ?? decimal;
  const between = (low, high) => {
    if (WHOLE.has(name)) return high - low === 1 ? `${low}` : `${low} to ${high - 1}`;
    if (name.endsWith("_days")) return low < 1 ? "Under a day" : `${count(low)} to ${count(high)} days`;
    return `${write(low)} to ${write(high)}`;
  };
  const first = name.endsWith("_days") ? "New" : WHOLE.has(name) ? (edges[0] === 1 ? "0" : `${edges[0] - 1}`) : `Under ${write(edges[0])}`;
  const last = WHOLE.has(name) ? `${edges.at(-1)} or more` : `${write(edges.at(-1))} or more`;
  const names = [first, ...edges.slice(1).map((edge, place) => between(edges[place], edge)), last];
  return facts.with_missing.includes(name) ? [NOTHING[name], ...names] : names;
}

const at = (column, index) => (Array.isArray(column) ? column[index] : column);

/**
 * The state of the monitor for the chosen day, which is the last one if the address names
 * none. `ready` is false until there is a verdict.
 */
export function useMonitor() {
  const { data, error } = useData(MONITOR, { every: 5 });
  const { query } = useRoute();
  return useMemo(() => {
    if (!data?.ready || !data.days.length) return { data, error, ready: false };
    const found = data.days.indexOf(query.day);
    const index = found < 0 ? data.days.length - 1 : found;
    const columns = (monitor, subject) => data.measures[monitor]?.[subject];
    return {
      ready: true,
      data,
      error,
      index,
      facts: data.facts,
      days: data.days,
      day: data.days[index],
      isLatest: index === data.days.length - 1,
      states: data.states[index],
      findings: data.findings[index],
      isReference: (one) => one >= data.reference.first_day && one <= data.reference.last_day,
      subjects: (monitor) => Object.keys(data.measures[monitor] ?? {}),
      columns,
      /** One measurement of the chosen day, or of another one. */
      value(monitor, subject, other = index) {
        const found = columns(monitor, subject);
        if (!found) return {};
        return Object.fromEntries(["value", "usual", "low", "high"].map((name) => [name, at(found[name], other)]));
      },
      history: (monitor, subject, name = "value") =>
        data.days.map((_, place) => at(columns(monitor, subject)?.[name], place)),
    };
  }, [data, error, query.day]);
}

export const outside = ({ value, low, high }) =>
  (Number.isFinite(low) && value < low) || (Number.isFinite(high) && value > high);

/** A page of the monitor. Until there is a verdict it says what the monitor waits for. */
export function Monitored({ children }) {
  const monitor = useMonitor();
  if (monitor.ready) return children(monitor);
  if (!monitor.data) return html`<${Waiting} error=${monitor.error} url=${MONITOR} />`;
  return html`<${Starting} isReady=${monitor.data.ready} />`;
}

/** What the monitor waits for after a start, step by step. */
function Starting({ isReady }) {
  const { data: bank } = useData(settings.lab ? "/api/lab/status" : null, { every: 2 });
  const steps = [
    bank && {
      name: "The bank sends the weeks before today", done: bank.live,
      now: `at ${dayName(bank.simulated_time)}, up to ${dayName(bank.live_from)}`,
    },
    { name: "The days on which the scorecard was tested become the reference", done: isReady, now: "needs four weeks of history, the first hour of the next day, and 50 payments reported as fraud" },
    { name: "Each day since then gets its verdict", done: false, now: "within a minute" },
  ].filter(Boolean);
  const current = steps.findIndex((step) => !step.done);
  return html`
    <h1 class="unseen">Model watch</h1>
    <${Empty} icon="clock" title="The monitor has no verdict yet">
      <p>After a start it takes about four minutes. This page fills itself.</p>
      <ol class="progress">
        ${steps.map(({ name, done, now }, place) => html`
          <li key=${name} class=${place === current ? "is-now" : ""}>
            ${place === current ? html`<i class="spinner" />` : html`<${Icon} name=${done ? "check" : "minus"} size="15" />`}
            <span>${name}${place === current && html`<small>${now}</small>`}</span>
          </li>`)}
      </ol>
    <//>`;
}

/** The title of a page with the choice of the day. */
export function DayHead({ monitor, title, children }) {
  const { data, index, day, isLatest } = monitor;
  const { page } = useRoute();
  const to = (one) => address(page, { day: one === data.days.at(-1) ? null : one });
  return html`
    <header class="head">
      <div><h1>${title}</h1>${children && html`<p>${children}</p>`}</div>
      <div class="tools day-choice">
        <${Button} icon="left" kind="quiet" title="The day before" disabled=${index === 0}
                   action=${() => go(to(data.days[index - 1]))} />
        <select aria-label="Day" value=${day} onChange=${(event) => go(to(event.target.value))}>
          ${data.days.toReversed().map((one) => {
            const state = worst(Object.values(data.states[data.days.indexOf(one)]));
            return html`<option key=${one} value=${one}>${dayName(one)}${state === "ok" ? "" : ` (${STATES[state].name.toLowerCase()})`}</option>`;
          })}
        </select>
        <${Button} icon="right" kind="quiet" title="The next day" disabled=${isLatest}
                   action=${() => go(to(data.days[index + 1]))} />
        ${!isLatest && html`<${Button} kind="small" action=${() => go(to(data.days.at(-1)))}>Latest<//>`}
      </div>
    </header>`;
}

const SIGNS = { alarm: "!", watch: "•" };
const PARTS = { alarm: 1, watch: 0.7, follows: 0.45, ok: 0.3, none: 0.15 };

/** The state of a day by color and sign. On a phone there is no room for the sign, so the worse state is the higher bar. */
export function Cell({ state = "none", x, y = 0, width, height }) {
  const part = width < 11 ? PARTS[state] : 1;
  return html`
    <rect class=${`cell ${state}`} x=${x} y=${y + height * (1 - part)} width=${width} height=${height * part} rx=${Math.min(4, width / 3)} />
    ${SIGNS[state] && part === 1 && width >= 11 && html`
      <text class=${`cell-sign ${state}`} x=${x + width / 2} y=${y + height / 2} dy="0.36em" text-anchor="middle">${SIGNS[state]}</text>`}`;
}

/**
 * The days as columns and the questions as rows. Gray is usual. A click chooses the day.
 */
export function DayStrip({ monitor, areas = QUESTIONS.map((one) => one.area) }) {
  const { data, index, isReference } = monitor;
  const { page } = useRoute();
  const rows = QUESTIONS.filter((one) => areas.includes(one.area));
  const pitch = 24;
  const height = rows.length * pitch + 44;
  const left = areas.length > 1 ? 96 : 0;
  const pick = (place) => go(address(page, { day: place === data.days.length - 1 ? null : data.days[place] }), { replace: true });
  return html`
    <div class="day-strip">
      <${Plot} height=${height} left=${left} right=${2} top=${22} bottom=${22} label="State of each day"
        x=${(range) => band(data.days, range, 3)} y=${(range) => Object.assign(() => 0, { ticks: () => [] })}
        xTicks=${{ format: dayShort, space: 58 }}>
        ${(x, _, width) => {
          const tested = data.days.filter(isReference);
          const wide = Math.min(x.width, 40);
          const edge = (day) => x.middle(day) - wide / 2;
          return html`
            ${tested.length > 0 && html`
              <g class="tested">
                <line x1=${edge(tested[0])} x2=${edge(tested.at(-1)) + wide} y1="-7" y2="-7" />
                <text class="tick" x=${edge(tested[0])} y="-12">Days of the ${before(data.facts)}</text>
              </g>`}
            ${rows.map(({ area, name }, row) => html`
              <g key=${area} transform=${`translate(0 ${row * pitch})`}>
                ${left > 0 && html`<text class="row-name" x="-12" y=${pitch / 2 - 1} dy="0.32em" text-anchor="end">${name}</text>`}
                ${data.days.map((day, place) => {
                  const state = data.states[place][area] ?? "none";
                  return html`<${Cell} key=${day} state=${state} x=${edge(day)} width=${wide} height=${pitch - 4} />`;
                })}
              </g>`)}
            <rect class="chosen" x=${edge(data.days[index]) - 2.5} width=${wide + 5} y="-3" height=${rows.length * pitch + 2} rx="6" />
            <${Cursor} at=${data.days.map(x.middle)} width=${width} height=${rows.length * pitch} column=${wide + 4}
              label="Choose a day" pick=${pick} tip=${(place) => html`<${DayTip} data=${data} place=${place} />`} />`;
        }}
      <//>
    </div>`;
}

/** The state of every day in words, for the table of the figure with a `DayStrip`. The latest day comes first. */
export const stripTable = ({ data }) => () => ({
  head: ["Day", ...QUESTIONS.map((one) => one.name), "Finding"],
  rows: data.days.map((day, place) => [
    dayShort(day),
    ...QUESTIONS.map(({ area }) => STATES[data.states[place][area] ?? "none"].name),
    data.findings[place].map((one) => one.title).join(". "),
  ]).toReversed(),
});

function DayTip({ data, place }) {
  const findings = data.findings[place];
  return html`
    <strong>${dayLong(data.days[place])}</strong>
    ${findings.length === 0 && html`<p>${count(data.payments[place])} payments, everything as usual</p>`}
    ${findings.map((one) => html`<p key=${one.cause} class="row"><${State} state=${one.severity} size="14" /> ${one.title}</p>`)}`;
}

export const StripLegend = () => html`
  <ul class="legend">
    ${["ok", "watch", "alarm", "follows"].map((state) => html`
      <li key=${state}><i class=${`cell-key ${state}`} />${STATES[state].name}</li>`)}
  </ul>`;

/** Where the pages show a measurement that a finding names. */
export function evidenceLink(facts, [monitor, subject]) {
  const feature = label(facts, subject);
  return {
    data: () => ({ name: CHECKS[subject]?.name ?? subject, href: address("data", { check: subject }) }),
    inputs: () => ({ name: `Values of ${feature.toLowerCase()}`, href: address("inputs", { feature: subject }) }),
    points: () => ({ name: `Points for ${feature.toLowerCase()}`, href: address("score", { feature: subject }) }),
    fraud_points: () => ({ name: `Fraud: points for ${feature.toLowerCase()}`, href: address("fraud") }),
    score: () => ({ name: { alerts: "Alerts per 1,000 payments", review_cost: "Cost of a review", distribution: "Scores" }[subject], href: address("score") }),
    reports: () => ({ name: { total: "Cards with reported fraud", share: "Share with an alert" }[subject], href: address("fraud") }),
    missed: () => ({ name: "Missed payments", href: `${address("fraud")}#missed` }),
    estimate: () => ({ name: "Estimate from the scores", href: address("fraud") }),
  }[monitor]?.();
}

/** The findings of an area on the chosen day, or one line that all is well. */
export function Findings({ monitor, area, fine }) {
  const { findings, states } = monitor;
  const here = findings.filter((one) => one.area === area);
  if (here.length) return here.map((one) => html`<${FindingCard} key=${one.cause} one=${one} monitor=${monitor} />`);
  const [main] = findings;
  if (states[area] === "follows" && main) {
    return html`
      <div class="banner follows"><${State} state="follows" />
        <p>Some limits are passed here. The reason stands on another page:
          ${" "}<${To} href=${address(main.area)}>${main.title}<//></p></div>`;
  }
  return html`<div class="banner"><${State} state="ok" /><p>${fine}</p></div>`;
}

/** Since which day a finding is there, and how many days that is. */
export const since = (one, day) => {
  const days = Math.round((Date.parse(day) - Date.parse(one.since)) / 86_400_000) + 1;
  return days === 1 ? "New on this day" : `Since ${dayName(one.since)}, for ${many(days, "day")}`;
};

export function FindingCard({ one, monitor, big = false }) {
  const { facts, day } = monitor;
  const links = one.evidence.map((name) => evidenceLink(facts, name)).filter(Boolean);
  const [first] = one.evidence;
  return html`
    <article class=${`finding ${one.severity} ${big ? "big" : ""}`}>
      <div class="said">
      <div class="row wrap">
        <span class=${`pill ${one.severity}`}><${Icon} name=${STATES[one.severity].icon} size="13" />${STATES[one.severity].name}</span>
        <small class="soft">${since(one, day)}</small>
      </div>
      <h2>${one.title}</h2>
      <p><${Prose}>${one.text}<//></p>
      <p class="advice"><b>What to do.</b> <${Prose}>${one.advice}<//></p>
      <ul class="evidence">
        ${links.map(({ name, href }) => html`<li key=${name}><${To} class="chip" href=${href}>${name}<${Icon} name="right" size="11" /><//></li>`)}
      </ul>
      </div>
      ${big && first && html`<${History} monitor=${monitor} of=${first} tone=${one.severity} height=${190} title=${evidenceLink(facts, first)?.name} />`}
    </article>`;
}

// How a measurement is written on an axis and in a tooltip. Shares are the default.
const UNITS = {
  "data/payments": count, "data/repeated_payments": count, "data/silent_shops": count, "data/shops_in_cents": count,
  "reports/total": (value) => `${decimal(value)}×`,
  "score/review_cost": euros,
  "score/alerts": (value) => decimal(value * 1000),
};

const saysLimits = (low, high, write) => [low, high].filter(Number.isFinite).map(write).join(" to ");

/** The numbers of a `History`, for the table of its figure. The latest day comes first. */
export const historyTable = (monitor, [name, subject], { more = [], write = UNITS[`${name}/${subject}`] ?? share } = {}) => () => {
  const read = (column) => monitor.history(name, subject, column);
  const [values, usual, low, high] = ["value", "usual", "low", "high"].map(read);
  return {
    head: ["Day", "Measured", ...more.map((one) => capital(one.name)), "Usual", "Limits"],
    numbers: [1, 2, 3, ...more.map((_, place) => place + 4)],
    rows: monitor.data.days.map((day, place) => [
      dayShort(day), write(values[place]), ...more.map((one) => write(one.values[place])), write(usual[place]), saysLimits(low[place], high[place], write),
    ]).toReversed(),
  };
};

/** A measurement over all days, with its usual value, its limits and the chosen day. */
export function History({ monitor, of: [name, subject], tone = "blue", height = 180, title, more = [], floor = 0, ceiling, write = UNITS[`${name}/${subject}`] ?? share }) {
  const { data, index, history } = monitor;
  const { page } = useRoute();
  // A limit above 100% says nothing about a share.
  const inside = (value) => (write === share && Number.isFinite(value) ? Math.min(1, Math.max(0, value)) : value);
  const columns = Object.fromEntries(["value", "usual", "low", "high"].map((one) => [one, history(name, subject, one).map(inside)]));
  const domain = around([...columns.value, ...columns.usual, ...columns.low, ...columns.high, ...more.flatMap((one) => one.values)], { floor, ceiling, wanted: 3 });
  const pick = (place) => go(address(page, { day: place === data.days.length - 1 ? null : data.days[place] }), { replace: true });
  const limits = columns.low.some(Number.isFinite) || columns.high.some(Number.isFinite);
  return html`
    <div class="history">
      ${title && html`<h4>${title}</h4>`}
      <${Plot} height=${height} label=${title ?? subject} left=${46} right=${14}
        x=${(range) => band(data.days, range)} y=${(range) => linear(domain, range)}
        yTicks=${{ wanted: 3, format: write }} xTicks=${{ format: dayShort, space: 58 }}>
        ${(x, y, width, inner) => {
          const place = (values) => values.map((value, one) => (Number.isFinite(value) ? [x.middle(data.days[one]), y(value)] : null));
          return html`
            ${limits && html`<${Area} kind="usual" points=${data.days.map((day, one) => [x.middle(day), y(columns.low[one] ?? domain[0]), y(columns.high[one] ?? domain[1])])} />`}
            <${Line} tone="gray" kind="thin dashed" points=${place(columns.usual)} />
            ${more.map((one) => html`<${Line} key=${one.name} tone=${one.tone} kind=${one.kind ?? ""} points=${place(one.values)} />`)}
            <${Line} tone=${tone} points=${place(columns.value)} />
            <${Dot} tone=${tone} r="5" x=${x.middle(data.days[index])} y=${y(columns.value[index])} />
            <${Cursor} at=${data.days.map(x.middle)} width=${width} height=${inner} column=${x.step} pick=${pick} label="Choose a day"
              tip=${(one) => html`<${Tip} title=${dayLong(data.days[one])} rows=${[
                { tone, value: write(columns.value[one]), name: "measured" },
                ...more.map((other) => ({ tone: other.tone, value: write(other.values[one]), name: other.name })),
                Number.isFinite(columns.usual[one]) && { tone: "gray", value: write(columns.usual[one]), name: "usual" },
                limits && { value: saysLimits(columns.low[one], columns.high[one], write), name: Number.isFinite(columns.low[one]) && Number.isFinite(columns.high[one]) ? "limits" : "limit" },
              ]} />`} />`;
        }}
      <//>
    </div>`;
}

export { Note };
