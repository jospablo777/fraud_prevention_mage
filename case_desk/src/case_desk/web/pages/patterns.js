// What the reported fraud has in common, rules against it, and how the alerts ended.
import { html, useMemo, useState } from "../kit/dom.js";
import { count, dayShort, decimal, euros, many, share, short } from "../kit/format.js";
import { address, go, useData, useRoute } from "../kit/live.js";
import { Spark, Tip, withTip } from "../kit/plot.js";
import { Button, Choice, Fact, Head, Icon, Legend, Note, To, Waiting } from "../kit/ui.js";
import { country, isText, LADDERS, likely, NAMES, percent, range, said, settings, Tabs, THEMES, write } from "../desk.js";
import { SOURCES } from "../sources.js";
import { NotYet, Rules } from "../parts/rules.js";

const VIEWS = [
  { value: "kinds", name: "Kinds of fraud" },
  { value: "rules", name: "Rules" },
  { value: "results", name: "Results" },
  { value: "changes", name: "Changes and feedback" },
];

export function Patterns() {
  const { query } = useRoute();
  const view = query.view ?? "kinds";
  const [start, setStart] = useState(null);
  const design = (conditions) => {
    setStart(conditions);
    go(address("patterns", { view: "rules" }));
  };
  const View = { kinds: Kinds, rules: Rules, results: Results, changes: Changes }[view] ?? Kinds;
  return html`
    <${Head} title="Patterns">What the fraud of the last four weeks has in common, and what could stop it.<//>
    <${Week} />
    <${Tabs} page="patterns" items=${VIEWS} value=${view} />
    <${View} start=${start} onDesign=${design} />`;
}

const weekOf = (one) => `${dayShort(one.first_day)} to ${dayShort(one.last_day)}`;
const reports = (one) => one.found + one.missed;

/** The last week whose cases are all closed. */
function Week() {
  const { data } = useData("/api/facts/results", { every: 60 });
  const weeks = data?.content?.weeks.filter((one) => one.open === 0) ?? [];
  const [before, now] = [weeks.at(-2), weeks.at(-1)];
  if (!now) return null;
  const was = (text) => (before ? `${text} in the week before` : "");
  return html`
    <section class="card facts" aria-label=${`The week from ${weekOf(now)}`}>
      <${Fact} name=${`Reported fraud, ${weekOf(now)}`} value=${count(reports(now))} sub=${was(count(before && reports(before)))} />
      <${Fact} name="Found by an alert" value=${share(now.found / reports(now), 0)} sub=${was(before && share(before.found / reports(before), 0))} />
      <${Fact} name="Alerts that were right" value=${share(now.found / now.alerts, 0)} sub=${`${count(now.found)} of ${count(now.alerts)}`} />
      <${Fact} name="Fraud without an alert" value=${euros(Math.round(now.amount_missed))} sub=${`of ${euros(Math.round(now.amount_missed + now.amount_found))}`} />
    </section>`;
}

// --- Kinds of fraud ---

/** In which part of all payments a value lies, to compare details that have other units. */
function rank(feature, value, bars) {
  const { payments } = bars.details[feature];
  const extra = bars.with_missing.includes(feature) ? 1 : 0;
  const place = bars.edges[feature].filter((edge) => edge <= value).length + extra;
  const total = payments.reduce((sum, one) => sum + one, 0);
  return (payments.slice(0, place).reduce((sum, one) => sum + one, 0) + payments[place] / 2) / total;
}

/** The details in which a kind of fraud differs the most from other payments. */
function marks(group, bars) {
  return Object.keys(group.typical)
    .filter((feature) => group.typical[feature] !== null && !isText(feature))
    .map((feature) => ({ feature, here: group.typical[feature], usual: group.usual[feature], apart: rank(feature, group.typical[feature], bars) - rank(feature, group.usual[feature], bars) }))
    .filter((one) => Math.abs(one.apart) > 0.05)
    .toSorted((a, b) => Math.abs(b.apart) - Math.abs(a.apart));
}

function Kinds({ onDesign }) {
  const { query } = useRoute();
  const { data, error } = useData("/api/facts/patterns", { every: 60 });
  const { data: usual } = useData("/api/facts/usual");
  if (!data || !usual) return html`<${Waiting} error=${error} url="/api/facts/patterns" />`;
  if (!data.content || !usual.content) return html`<section class="card"><${NotYet} what="The kinds of fraud" /></section>`;
  const { groups, fraud } = data.content;
  const open = groups.find((one) => String(one.number) === query.pattern) ?? groups[0];
  return html`
    <div class="kinds-of-fraud">
      <section class="card flush" aria-label="Kinds of fraud">
        <header><h2>${groups.length} kinds of fraud</h2><p class="soft">${count(fraud)} reported payments, grouped by what they share.</p></header>
        <ul>${groups.map((one) => html`
          <li key=${one.number}><${To} href=${address("patterns", { pattern: one.number })} aria-current=${one === open ? "true" : undefined}>
            <span><b>${one.name}</b><small class="soft">${many(one.payments, "payment")}, €${short(Math.round(one.amount))}</small></span>
            ${one.is_growing && html`<span class="pill alarm"><${Icon} name="trend" size="13" />Growing</span>`}
            <${Spark} values=${one.thefts_per_day} tone="orange" width=${92} height=${26} /><//></li>`)}</ul>
      </section>
      <${Kind} key=${open.number} one=${open} bars=${usual.content} days=${data} onDesign=${onDesign} />
    </div>`;
}

function Kind({ one, bars, days, onDesign }) {
  const differs = useMemo(() => marks(one, bars), [one, bars]);
  const main = (shares) => Object.entries(shares).filter(([, part]) => part >= 0.005).toSorted((a, b) => b[1] - a[1]).slice(0, 3);
  const found = one.with_alert / one.payments;
  return html`
    <section class="card kind">
      <header class="row spread wrap"><div><h2>${one.name}</h2>
          <p class="soft">${many(one.payments, "reported payment")} on ${many(one.cards, "card")}, ${dayShort(days.first_day)} to ${dayShort(days.last_day)}</p></div>
        <${Button} icon="pattern" action=${() => onDesign(suggested(differs))}>Design a rule<//></header>
      <div class="facts">
        <${Fact} name="Stolen" value=${euros(Math.round(one.amount))} sub=${`${euros(one.amount / one.payments)} per payment`} />
        <${Fact} name="Had an alert" value=${share(found, 0)} sub=${`${count(one.with_alert)} of ${count(one.payments)}`} />
        <${Fact} name="Alerts that were right" value=${one.closed_alerts ? share(one.closed_fraud / one.closed_alerts, 0) : "–"}
          sub=${one.closed_alerts ? `${count(one.closed_fraud)} of ${count(one.closed_alerts)} closed ones` : "None has closed yet"} />
        <${Fact} name="Last week" value=${count(one.last_week)} sub=${`${decimal(one.week_before, 0)} in the week before`} />
      </div>
      <p class="soft">About ${count(Number(one.alike.toPrecision(2)))} payments of these weeks look alike. ${count(one.fraud_alike)} of them were reported as fraud, which is ${share(one.fraud_alike / Math.max(1, one.alike))}.</p>
      <h3>What sets them apart</h3>
      <div class="marks">
        <div class="soft"><small>Detail</small><small>All payments, from the lowest to the highest value</small><small class="number">Typical here</small><small class="number">Usual</small></div>
        ${differs.slice(0, 7).map(({ feature, here, usual }) => {
          const [now, was] = [rank(feature, here, bars), rank(feature, usual, bars)];
          return html`<div key=${feature} tabindex="0" ...${withTip(() => html`<${Tip} title=${NAMES[feature]} rows=${[{ tone: "orange", value: write(feature, here), name: "half of this kind has less" }, { tone: "gray", value: write(feature, usual), name: "half of all payments has less" }]} />`)}>
            <span>${NAMES[feature]}</span>
            <span class="apart"><i class="way" style=${{ left: `${100 * Math.min(now, was)}%`, width: `${100 * Math.abs(now - was)}%` }} /><i class="dot-of gray" style=${{ left: `${100 * was}%` }} /><i class="dot-of orange" style=${{ left: `${100 * now}%` }} /></span>
            <b class="number">${write(feature, here)}</b><span class="number soft">${write(feature, usual)}</span></div>`;
        })}
      </div>
      <${Legend} items=${[{ tone: "orange", name: "This kind of fraud", shape: "dot" }, { tone: "gray", name: "All payments", shape: "dot" }]} />
      <div class="columns" style=${{ "--least": "200px" }}>
        <div><h3>Channel</h3>${main(one.channels).map(([name, part]) => html`<p key=${name}>${said(name)} <b>${share(part, 0)}</b></p>`)}</div>
        <div><h3>Goods</h3>${main(one.categories).map(([name, part]) => html`<p key=${name}>${said(name)} <b>${share(part, 0)}</b></p>`)}</div>
        <div><h3>Examples</h3>${one.examples.map((id) => html`<p key=${id}><${To} href=${address("", { case: id, pattern: null, view: null })}><code>${id}</code><//></p>`)}</div>
      </div>
      <${Note} sources=${[SOURCES.kmeans, SOURCES.clustering, SOURCES.rand]}>
        The groups come from the details themselves, scaled by their spread and grouped with k-means. At six simulated banks, two halves of the fraud led to similar groups, with an adjusted Rand index of 0.75 to 0.90. Equal groups have 1, and groups by chance have 0.
        Groups by the reasons of the score were tried first and did not stay the same from one week to the next. "Look alike" counts all payments within the reach of a group, and for small payments at home that is a third of the bank.
      <//>
    </section>`;
}

/** A first rule from a kind of fraud: the two clearest details, halfway to what is usual. */
function suggested(differs) {
  const rule = differs.slice(0, 2).map(({ feature, here, usual }) => {
    const sign = here > usual ? ">=" : "<";
    const steps = LADDERS[feature].map((one) => one.value).filter((one) => one > Math.min(here, usual) && one <= Math.max(here, usual));
    const close = sign === ">=" ? steps.at(-Math.ceil(steps.length / 2)) : steps[Math.floor((steps.length - 1) / 2)];
    return { feature, sign, value: close ?? here };
  });
  return rule.length ? rule : null;
}

// --- Results ---

function Results() {
  const { data, error } = useData("/api/facts/results", { every: 60 });
  const [by, setBy] = useState("count");
  if (!data) return html`<${Waiting} error=${error} url="/api/facts/results" />`;
  if (!data.content) return html`<section class="card"><${NotYet} what="The results of the weeks" /></section>`;
  const { weeks, countries } = data.content;
  const [found, missed] = by === "count" ? ["found", "missed"] : ["amount_found", "amount_missed"];
  const say = (value) => (by === "count" ? count(value) : `€${short(value)}`);
  const most = Math.max(...weeks.map((one) => one[found] + one[missed]));
  const themes = Object.keys(THEMES);
  return html`
    <section class="card"><header class="row spread wrap"><div><h2>Fraud of each week</h2><p class="soft">Payments that were reported, with an alert before the report or without one.</p></div>
        <${Choice} label="Count" value=${by} onChange=${setBy} items=${[{ value: "count", name: "Payments" }, { value: "amount", name: "Euros" }]} /></header>
      <${Legend} items=${[{ tone: "orange", name: "Found by an alert" }, { tone: "orange", name: "Without an alert", shape: "faint" }]} />
      <div class="weeks">
        <div class="soft"><small>Week</small><small /><small class="number">Found</small><small class="number">Alerts</small><small class="number">Right</small><small class="number">Open</small></div>
        ${weeks.map((one) => html`<div key=${one.first_day}><span>${weekOf(one)}</span>
          <span class=${`stacked ${one.open ? "is-open" : ""}`}><i class="orange" style=${{ width: `${(100 * one[found]) / most}%` }}>${say(one[found])}</i><i class="orange faint" style=${{ width: `${(100 * one[missed]) / most}%` }}>${say(one[missed])}</i></span>
          <b class="number">${share(one[found] / (one[found] + one[missed]), 0)}</b><span class="number">${count(one.alerts)}</span>
          <span class="number">${one.open ? "–" : share(one.found / one.alerts, 0)}</span><span class="number soft">${one.open ? count(one.open) : "–"}</span></div>`)}
      </div>
      <p class="soft"><small>A striped week still has open alerts, so more of its fraud will be reported.</small></p>
      <${Note} sources=${[SOURCES.pozzolo]}>An alert closes after a week without a report. Cardholders report about six in ten frauds within a day, and about a quarter later than a week or never. So the newest weeks can still change.<//>
    </section>
    <div class="columns" style=${{ "--least": "400px" }}>
      <section class="card"><h2>What led to the alerts</h2><p class="soft">The theme that raised the score the most, as a part of the alerts of a week.</p>
        <div class="scroll" tabindex="0"><table class="heat"><thead><tr><th>Theme</th>${weeks.map((one) => html`<th class="number" key=${one.first_day}>${dayShort(one.first_day)}</th>`)}</tr></thead>
          <tbody>${themes.map((theme) => html`<tr key=${theme}><td>${theme}</td>${weeks.map((one) => {
            const part = (one.themes[theme] ?? 0) / Object.values(one.themes).reduce((sum, value) => sum + value, 0);
            return html`<td key=${one.first_day} class="number" style=${{ "--part": `${Math.round(100 * part)}%` }}>${share(part, 0)}</td>`;
          })}</tr>`)}</tbody></table></div></section>
      <${Countries} rows=${countries} />
    </div>`;
}

const ENOUGH = 30;

function Countries({ rows }) {
  const [all, setAll] = useState(false);
  const sorted = rows.toSorted((a, b) => reports(b) - reports(a));
  const shown = all ? sorted : sorted.slice(0, 10);
  return html`
    <section class="card"><h2>Found by country</h2><p class="soft">The part of the reported fraud that had an alert, where the payment was made.</p>
      <div class="ranges"><div class="soft"><small>Country</small><small class="ends"><span>0%</span><span>50%</span><span>100%</span></small><small class="number">Found</small></div>
        ${shown.map((one) => {
          const total = reports(one);
          const [low, high] = likely(one.found, total);
          const isFew = total < ENOUGH;
          return html`<div key=${one.country} class=${isFew ? "is-few" : ""} tabindex="0" ...${withTip(() => html`<${Tip} title=${country(one.country)} rows=${[{ tone: "orange", value: `${one.found} of ${total}`, name: "reported payments had an alert" }, { value: range([low, high]), name: "is likely" }, { value: count(one.payments), name: "payments" }]} note=${isFew ? "Too few to compare" : undefined} />`)}>
            <span>${country(one.country)}</span><span class="range-of"><i style=${{ left: `${100 * low}%`, width: `${100 * (high - low)}%` }} /><b style=${{ left: `${(100 * one.found) / total}%` }} /></span>
            <span class="number">${one.found} of ${total}</span></div>`;
        })}</div>
      ${sorted.length > 10 && html`<${Button} kind="small" action=${() => setAll(!all)}>${all ? "Show ten" : `Show all ${sorted.length} countries`}<//>`}
      <${Note} sources=${[SOURCES.wilson]}>The line is the range in which the share lies with a confidence of 95%. Gray rows have fewer than ${ENOUGH} frauds, which is too few to compare countries.<//>
    </section>`;
}

// --- Changes and feedback ---

function Changes() {
  const { data: model, error } = useData("/api/model");
  const { data: said } = useData("/api/feedback", { every: 30 });
  if (!model || !said) return html`<${Waiting} error=${error} url="/api/model" />`;
  return html`<div class="columns" style=${{ "--least": "400px" }}><${Inputs} verdict=${model.verdict} /><${Voices} data=${said} /></div>`;
}

const watchAt = `${location.protocol}//${location.hostname}:${settings.watch_port}`;

function Inputs({ verdict }) {
  const by = Object.fromEntries((verdict?.inputs ?? []).map((one) => [one.feature, one]));
  return html`
    <section class="card"><h2>Do payments still look as before?</h2>
      ${!verdict && html`<p class="soft">The monitoring has not judged a day yet.</p>`}
      ${verdict && html`<p class="soft">How far the details of ${dayShort(verdict.day)} lie from the days of the test, as a part of the distance that counts as a change.</p>
        <div class="shifts">${Object.entries(THEMES).map(([theme, features]) => {
          const parts = features.map((name) => ({ name, part: by[name] ? by[name].value / by[name].high : 0 }));
          const worst = parts.reduce((a, b) => (b.part > a.part ? b : a));
          const moved = worst.part >= 1;
          return html`<div key=${theme}><span>${theme}</span><span class="track plain"><i class=${moved ? "amber" : "blue"} style=${{ width: `${Math.min(100, 100 * worst.part)}%` }} /></span>
            <small class=${moved ? "" : "soft"}>${moved ? `${NAMES[worst.name]} moved` : share(worst.part, 0)}</small></div>`;
        })}</div>
        <p>${verdict.findings.length ? `${many(verdict.findings.length, "finding")} on this day.` : "Nothing needs attention."} <a href=${watchAt} target="_blank" rel="noreferrer">Open Model watch</a></p>`}
      <${Note} sources=${[SOURCES.ks]}>The distance is the largest difference between two distributions, from 0 to 1. A detail counts as changed from 0.04 on. Calm days stayed below 0.03.<//>
    </section>`;
}

const ANSWERS = { helpful: "Helpful", unclear: "Not clear", wrong: "A reason looks wrong" };

function Voices({ data }) {
  const { answers, doubted, decisions } = data;
  const total = answers.reduce((sum, one) => sum + one.cases, 0);
  const most = Math.max(1, ...answers.map((one) => one.cases), ...doubted.map((one) => one.cases));
  const Bars = ({ rows }) => html`<div class="shifts">${rows.map(([name, number]) => html`<div key=${name}><span>${name}</span><span class="track plain"><i class="blue" style=${{ width: `${(100 * number) / most}%` }} /></span><b class="number">${number}</b></div>`)}</div>`;
  return html`
    <section class="card"><h2>What analysts say</h2>
      ${total === 0 && html`<p class="soft">Nobody has answered yet. Each case ends with the question if its reasons were helpful.</p>`}
      ${total > 0 && html`<p class="soft">${many(total, "answer")} about the reasons of a score.</p><${Bars} rows=${answers.map((one) => [ANSWERS[one.answer], one.cases])} />`}
      ${doubted.length > 0 && html`<h3>Details they doubt</h3><${Bars} rows=${doubted.slice(0, 6).map((one) => [NAMES[one.feature], one.cases])} />`}
      ${decisions.cases > 0 && html`<h3>Decisions</h3><p>${many(decisions.cases, "case")} decided here, ${count(decisions.fraud)} as fraud.${decisions.seconds ? ` Half of them took less than ${decisions.seconds < 90 ? `${Math.round(decisions.seconds)} seconds` : `${decimal(decisions.seconds / 60, 0)} minutes`}.` : ""}
        In ${count(decisions.as_the_score)}, the decision went the way of the score (${percent(0.5)} or more is fraud).</p>`}
      <${Note} sources=${[SOURCES.amershi, SOURCES.green]}>If every decision goes the way of the score, either the score is always right or nobody looks any more. Practice shows which one.<//>
    </section>`;
}
