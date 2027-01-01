// The same model with the tools of the people who build and check it.
import { html, useMemo, useRef, useState } from "../kit/dom.js";
import { count, dayShort, decimal, share, signed } from "../kit/format.js";
import { address, go, useData, useRoute } from "../kit/live.js";
import { hideTip, Line, Plot, showTip, Tip, useWidth, withTip } from "../kit/plot.js";
import { linear, logarithmic } from "../kit/scales.js";
import { Button, Head, Legend, Note, Waiting } from "../kit/ui.js";
import { FEATURES, likely, NAMES, percent, range, said, settings, Tabs, write } from "../desk.js";
import { SOURCES } from "../sources.js";
import { NotYet } from "../parts/rules.js";

const VIEWS = [
  { value: "details", name: "What counts" },
  { value: "alerts", name: "Alert by alert" },
  { value: "quality", name: "How good it is" },
  { value: "labels", name: "Training data" },
  { value: "origin", name: "Where it comes from" },
];

export function Specialists() {
  const { query } = useRoute();
  const view = query.view ?? "details";
  const View = { details: Importance, alerts: Swarm, quality: Quality, labels: Labels, origin: Origin }[view] ?? Importance;
  return html`
    <${Head} title="For specialists">Seven lists of what matters, every alert as a dot, and what the training measured.<//>
    <${Tabs} page="specialists" items=${VIEWS} value=${view} />
    <${View} />`;
}

// --- What counts ---

const LISTS = [
  { name: "points", title: "Points", of: "Scorecard", says: "Mean size of the points, all payments" },
  { name: "on_alerts", title: "On alerts", of: "Scorecard", says: "Mean size of the points, alerts only" },
  { name: "lost", title: "Shuffled", of: "Scorecard", says: "Average precision lost if the values of a detail are shuffled" },
  { name: "shap", title: "SHAP", of: "Second model", says: "Mean size of the Shapley values" },
  { name: "change", title: "Change", of: "Second model", says: "PredictionValuesChange: how much the prediction moves if the detail changes" },
  { name: "loss", title: "Loss", of: "Second model", says: "LossFunctionChange: how much worse the loss gets without the detail" },
  { name: "sage", title: "SAGE", of: "Second model", says: "SageValues: the part of each detail in the quality of the model" },
];
const median = (values) => values.toSorted((a, b) => a - b)[Math.floor(values.length / 2)];

function Importance() {
  const { data, error } = useData("/api/facts/importance", { every: 300 });
  if (!data) return html`<${Waiting} error=${error} url="/api/facts/importance" />`;
  if (!data.content) return html`<section class="card"><${NotYet}>The lists come once a day of the bank is over.<//></section>`;
  const { details, pairs } = data.content;
  const rows = Object.entries(details).map(([feature, one]) => ({ feature, ...one, middle: median(Object.values(one.places)) }))
    .toSorted((a, b) => a.middle - b.middle || a.places.points - b.places.points);
  const agree = rows.filter((one) => one.agree);
  return html`
    <section class="card"><h2>Seven ways to rank the details</h2>
      <p class="soft">The place of each detail in seven lists, 1 is the most important. ${agree.length ? `All seven agree about ${agree.length} details.` : ""}</p>
      <div class="scroll" tabindex="0"><table class="places"><thead>
          <tr><th /><th colspan="3">Scorecard</th><th colspan="4">Second model</th><th /></tr>
          <tr><th>Detail</th>${LISTS.map((one) => html`<th key=${one.name} title=${one.says}>${one.title}</th>`)}<th /></tr></thead>
        <tbody>${rows.map((one) => html`<tr key=${one.feature}><td>${NAMES[one.feature]}</td>
          ${LISTS.map(({ name, title, says }) => html`<td key=${name}><span style=${{ "--part": `${Math.max(0, 100 - (one.places[name] - 1) * 9)}%` }} tabindex="0"
            ...${withTip(() => html`<${Tip} title=${`${NAMES[one.feature]}, ${title}`} rows=${[{ value: `${one.places[name]}`, name: "place of 17" }, { value: decimal(one.sizes[name]), name: "size" }]} note=${says} />`)}>${one.places[name]}</span></td>`)}
          <td>${one.agree ? html`<span class="pill">all agree</span>` : ""}</td></tr>`)}</tbody></table></div>
      <${Note} sources=${[SOURCES.fstr, SOURCES.breiman, SOURCES.sage, SOURCES.treeshap]}>
        Each list answers another question. Points and SHAP say what moves the scores, and the lists of the loss say what makes them right. A detail that is high in one list and low in another can move many scores without making them better.
        Details that carry the same news, such as the amount and its multiple of the usual one, share their places between them.
      <//>
    </section>
    <div class="columns" style=${{ "--least": "400px" }}>
      <${PairList} title="Pairs in the scorecard" rows=${pairs.scorecard} text="Mean size of what two details add together, in log-odds. The training chose these eight pairs." />
      <${PairList} title="Pairs in the second model" rows=${pairs.second_opinion.slice(0, 8)} text="Mean size of the interactions between two details. The model can use any pair." />
    </div>`;
}

function PairList({ title, rows, text }) {
  const most = Math.max(...rows.map((one) => one.size));
  return html`<section class="card"><h2>${title}</h2><p class="soft">${text}</p>
    <div class="shifts wide">${rows.map((one) => html`<div key=${one.features.join()}><span>${NAMES[one.features[0]]} × ${NAMES[one.features[1]].toLowerCase()}</span><span class="track plain"><i class="blue" style=${{ width: `${(100 * one.size) / most}%` }} /></span><b class="number">${decimal(one.size, 2)}</b></div>`)}</div>
    <${Note} sources=${[SOURCES.treeshap, SOURCES.ga2m]}>Pairs are rarely as strong as single details. In the second model, the channel and the time with the device belong together, because only online payments tell the device.<//></section>`;
}

// --- Every alert as a dot ---

const ROW = 30;
const TALL_ROW = 46; // with the name above the dots, for narrow windows
const STEPS = ["a", "b", "c", "d", "e"]; // five shades from a low value to a high one

/** Dots that would cover each other move up and down from the middle of their row. */
function swarm(values, x) {
  const columns = new Map();
  return values.map((value) => {
    const at = Math.round(x(value) / 4);
    const number = columns.get(at) ?? 0;
    columns.set(at, number + 1);
    const step = Math.ceil(number / 2) * (number % 2 ? 1 : -1);
    return [x(value), Math.max(-12, Math.min(12, step * 3))];
  });
}

/**
 * The dot that an arrow key leads to from `dot`. Left and right go along the points of a detail,
 * up and down stay with the alert and change the detail.
 */
function follow(dot, key, rows, points) {
  if (!dot) return { feature: rows[0].feature, index: 0 };
  const row = rows.findIndex(({ feature }) => feature === dot.feature);
  const { feature } = rows[Math.max(0, Math.min(rows.length - 1, row + ({ ArrowUp: -1, ArrowDown: 1 }[key] ?? 0)))];
  const sorted = points[feature].map((value, index) => ({ value, index })).sort((a, b) => a.value - b.value || a.index - b.index);
  const place = sorted.findIndex(({ index }) => index === dot.index) + ({ ArrowLeft: -1, ArrowRight: 1 }[key] ?? 0);
  return { feature, index: sorted[Math.max(0, Math.min(sorted.length - 1, place))].index };
}

function Swarm() {
  const { data, error } = useData("/api/facts/sample", { every: 300 });
  const [all, setAll] = useState(false);
  const [dot, setDot] = useState(null);
  const area = useRef(null);
  const [frame, wide] = useWidth();
  const isNarrow = wide < 620;
  const tall = isNarrow ? TALL_ROW : ROW;
  const order = useMemo(() => {
    const points = data?.content?.points;
    if (!points) return [];
    const size = (feature) => points[feature].reduce((sum, one) => sum + Math.abs(one), 0);
    return FEATURES.toSorted((a, b) => size(b) - size(a));
  }, [data]);
  if (!data) return html`<div ref=${frame}><${Waiting} error=${error} url="/api/facts/sample" /></div>`;
  if (!data.content) return html`<section class="card" ref=${frame}><${NotYet}>The dots come once a day of the bank is over.<//></section>`;
  const { points, places, payment_id: ids, is_fraud: isFraud } = data.content;
  const shown = all ? order : order.slice(0, 10);
  const values = shown.flatMap((feature) => points[feature]);
  const limits = [Math.max(-4, Math.min(...values)) - 0.2, Math.min(5, Math.max(...values)) + 0.2];
  const clip = (value) => Math.max(limits[0], Math.min(limits[1], value));
  return html`
    <section class="card" ref=${frame}><h2>${count(ids.length)} alerts, detail by detail</h2>
      <p class="soft">Each dot is an alert. To the right, the detail raises its score. Dark dots have a high value of the detail, light ones a low value. A click opens the case. So does Enter, after the arrow keys have found a dot.</p>
      <div class="shades"><span>low value</span>${STEPS.map((step) => html`<i key=${step} class=${`shade-${step}`} />`)}<span>high value</span><i class="shade-none" /><span>a name, or missing</span></div>
      <${Plot} height=${shown.length * tall + 46} left=${isNarrow ? 8 : 190} right=${10} top=${6} bottom=${40} label="What each detail adds to the scores of the alerts, in log-odds"
        x=${(pixels) => linear(limits, pixels)} y=${(pixels) => linear([0, 1], pixels)} xTicks=${{ format: (value) => (value === 0 ? "0" : signed(value, 0)), wanted: 8 }}>
        ${(x, _, width, height) => {
          const rows = shown.map((feature, row) => ({ feature, row, at: swarm(points[feature].map(clip), x) }));
          const shade = (place) => (typeof place === "number" ? STEPS[Math.min(4, Math.floor(place * 5))] : "none");
          const find = (event) => {
            const box = area.current.getBoundingClientRect();
            const [px, py] = [event.clientX - box.left, event.clientY - box.top];
            const row = rows[Math.max(0, Math.min(rows.length - 1, Math.floor(py / tall)))];
            const middle = (row.row + 1) * tall - ROW / 2;
            let best = 0;
            let far = Infinity;
            row.at.forEach(([cx, dy], index) => {
              const distance = (cx - px) ** 2 + (middle + dy - py) ** 2;
              if (distance < far) [best, far] = [index, distance];
            });
            return far < 400 ? { feature: row.feature, index: best } : null;
          };
          const show = (hit, across, down) => {
            setDot(hit);
            if (!hit) return hideTip();
            const place = places[hit.feature][hit.index];
            showTip(html`<${Tip} title=${NAMES[hit.feature]} rows=${[{ value: signed(points[hit.feature][hit.index], 2), name: "log-odds" }, { value: typeof place === "number" ? percent(place) : said(place ?? "missing"), name: typeof place === "number" ? "of all payments have less" : "is the value" }]} note=${isFraud[hit.index] ? "Reported as fraud" : "No report"} />`, across, down);
          };
          const where = ({ feature, index }) => {
            const row = rows.find((one) => one.feature === feature) ?? rows[0];
            return [row.at[index][0], (row.row + 1) * tall - ROW / 2 + row.at[index][1]];
          };
          const open = (hit) => {
            hideTip();
            if (hit) go(address("", { case: ids[hit.index], view: null }));
          };
          const press = (event) => {
            if (event.key === "Enter") open(dot);
            if (event.key === "Escape") show(null);
            if (!event.key.startsWith("Arrow")) return;
            event.preventDefault();
            const next = follow(dot, event.key, rows, points);
            const box = area.current.getBoundingClientRect();
            const [across, down] = where(next);
            show(next, box.left + across, box.top + down);
          };
          return html`
            <line class="axis" x1=${x(0)} x2=${x(0)} y2=${height} />
            ${rows.map(({ feature, row, at }) => html`<g key=${feature} transform=${`translate(0 ${(row + 1) * tall - ROW / 2})`}>
              <line class="grid" x2=${width} /><text class="tick label" x=${isNarrow ? 0 : -12} y=${isNarrow ? -20 : 0} dy="0.34em" text-anchor=${isNarrow ? "start" : "end"}>${NAMES[feature]}</text>
              ${[...STEPS, "none"].map((step) => html`<path key=${step} class=${`shade-${step}`} d=${at.map(([cx, dy], index) => (shade(places[feature][index]) === step ? `M${(cx - 2.6).toFixed(1)} ${dy}a2.6 2.6 0 1 0 5.2 0a2.6 2.6 0 1 0 -5.2 0` : "")).join("")} />`)}</g>`)}
            <text class="tick" x=${x(0)} y=${height + 34} text-anchor="middle">points in log-odds</text>
            ${dot && html`<circle class="picked" cx=${where(dot)[0]} cy=${where(dot)[1]} r="5" />`}
            <rect ref=${area} class="catch can-pick" width=${width} height=${height} tabindex="0" role="button"
              aria-label="The alerts as dots. The arrow keys go from dot to dot, and Enter opens the case." onKeyDown=${press} onBlur=${() => show(null)}
              onPointerMove=${(event) => show(find(event), event.clientX, event.clientY)} onPointerLeave=${() => show(null)} onClick=${(event) => open(find(event))} />`;
        }}
      <//>
      <div class="row"><${Button} kind="small" action=${() => setAll(!all)}>${all ? "Show the ten strongest" : "Show all 17 details"}<//></div>
      <${Note} sources=${[SOURCES.beeswarm]}>The chart is called a beeswarm. Here the dots are the points of the scorecard itself, so no method had to estimate them. Shades tell where a value lies among all payments, because amounts and ages have no common scale.<//>
    </section>`;
}

// --- How good it is ---

function Quality() {
  const { data: model, error } = useData("/api/model");
  const { data: record } = useData("/api/facts/track_record");
  const { data: importance } = useData("/api/facts/importance");
  if (!model) return html`<${Waiting} error=${error} url="/api/model" />`;
  const { tested_on: test, checks } = model;
  const second = checks.second_opinion.test;
  const versions = checks.versions.average_precision;
  const row = (name, one) => [name, decimal(one.average_precision, 3), one.average_precision_95.map((value) => decimal(value, 3)).join(" to "), share(one.recall, 0), share(one.precision, 0), count(one.alerts)];
  return html`
    <div class="columns" style=${{ "--least": "420px" }}>
      <${Reliability} record=${record?.content} />
      <section class="card"><h2>On two weeks that neither had seen</h2>
        <p class="soft">${count(test.payments)} payments, ${count(test.fraud)} of them fraud. The simulation knows every fraud, also those that nobody reports.</p>
        <div class="scroll" tabindex="0"><table><thead><tr><th /><th class="number">Average precision</th><th class="number">95% range</th><th class="number">Recall</th><th class="number">Precision</th><th class="number">Alerts</th></tr></thead><tbody>
          ${[row("Scorecard", test), row("Second model", second)].map((cells) => html`<tr key=${cells[0]}>${cells.map((cell, place) => html`<td key=${place} class=${place ? "number" : ""}>${place ? cell : html`<b>${cell}</b>`}</td>`)}</tr>`)}
          <tr><td>Each of the eight versions</td><td class="number">${decimal(Math.min(...versions), 3)} to ${decimal(Math.max(...versions), 3)}</td><td /><td /><td /><td /></tr></tbody></table></div>
        ${importance?.content && html`<p class="soft"><small>Measured against the reports that are known today, the average precision of the last weeks is ${decimal(importance.content.average_precision, 2)}. Late and missing reports cause most of the difference.</small></p>`}
        <p>The two models are equally good: their ranges overlap almost completely. The scorecard decides because people can read it. The second model is asked because it errs on other payments.</p>
        <${Note} sources=${[SOURCES.saito, SOURCES.marx]}>With 1.6 frauds per 1,000 payments, a curve over false alarms looks good for nearly any model. Average precision looks at the alerts only. The ranges come from samples of whole cards.<//>
      </section>
    </div>
    <${Agreement} checks=${checks} />
    <${Drift} verdict=${model.verdict} />`;
}

/** Scores against what came true, for ten equal parts of the closed alerts. */
function Reliability({ record }) {
  if (!record) return html`<section class="card"><h2>Scores against reports</h2><${NotYet}>The chart needs closed alerts.<//></section>`;
  const rows = record.reliability.map((one) => ({ ...one, share: one.fraud / one.alerts, limits: likely(one.fraud, one.alerts) }));
  const low = 0.002;
  return html`
    <section class="card"><h2>Scores against reports</h2>
      <p class="soft">${count(record.alerts)} closed alerts in ten equal parts. On the dashed line, a score is exactly the part that was reported.</p>
      <${Plot} height=${300} left=${50} right=${14} top=${10} bottom=${42} label="Mean score and reported fraud of ten parts of the alerts"
        x=${(pixels) => logarithmic([low, 1], pixels)} y=${(pixels) => logarithmic([low, 1], pixels)} xTicks=${{ values: [0.01, 0.1, 1], format: (value) => share(value, 0) }} yTicks=${{ values: [0.01, 0.1, 1], format: (value) => share(value, 0) }}>
        ${(x, y, width, height) => html`
          <${Line} tone="ink" kind="dashed thin" points=${[[x(low), y(low)], [x(1), y(1)]]} />
          ${rows.map((one) => html`<g key=${one.part} tabindex="0" ...${withTip(() => html`<${Tip} title=${`Mean score ${percent(one.probability)}`} rows=${[{ tone: "blue", value: `${one.fraud} of ${one.alerts}`, name: "reported as fraud" }, { value: range(one.limits), name: "is likely" }]} />`)}>
            <line class="whisker" x1=${x(one.probability)} x2=${x(one.probability)} y1=${y(Math.max(low, one.limits[0]))} y2=${y(one.limits[1])} />
            <circle class=${`dot blue ${one.share < low ? "hollow" : ""}`} cx=${x(one.probability)} cy=${y(Math.max(low, one.share))} r="5" /></g>`)}
          <text class="tick" x=${width} y=${height + 34} text-anchor="end">mean score, both axes in powers of ten</text>`}
      <//>
      <${Note} sources=${[SOURCES.niculescu, SOURCES.wilson]}>Dots below the line are expected: a quarter of the fraud is reported later than a week or never. Against the truth of the simulation, the scores lay on the line in the tests.<//>
    </section>`;
}

const ANSWER = ["low", "medium", "high"];

/** What came true if two models agree, and if they do not. */
function Agreement({ checks }) {
  const of = (level, answer) => checks.second_opinion.alerts.find((one) => one.level === level && one.answer === answer);
  const part = (one) => (one ? `${Math.round((100 * one.fraud) / one.alerts)} of 100` : "none");
  return html`
    <section class="card"><h2>When the two models disagree</h2><p class="soft">The part of the alerts of the test that were fraud, for each pair of levels.</p>
      <div class="scroll" tabindex="0"><table class="agree"><thead><tr><th>Scorecard</th>${ANSWER.map((name) => html`<th key=${name} class="number">Second model: ${name}</th>`)}</tr></thead>
        <tbody>${ANSWER.toReversed().map((level) => html`<tr key=${level}><td><b>${level[0].toUpperCase() + level.slice(1)}</b></td>${ANSWER.map((name, answer) => {
          const one = of(level, answer);
          return html`<td key=${name} class="number">${one ? html`<b>${share(one.fraud / one.alerts, 0)}</b> <small class="soft">${count(one.fraud)} of ${count(one.alerts)}</small>` : html`<small class="soft">none</small>`}</td>`;
        })}</tr>`)}</tbody></table></div>
      <p>A medium score was fraud in ${part(of("medium", 2))} alerts if the second model called it high, and in ${part(of("medium", 0))} if it called it low. So a case shows the second answer.</p>
      <${Note} sources=${[SOURCES.marx]}>Models that are equally good on all payments can give different answers about one of them. Analysts should know when that is so.<//>
    </section>`;
}

const watchAt = `${location.protocol}//${location.hostname}:${settings.watch_port}`;

function Drift({ verdict }) {
  if (!verdict) return null;
  const rows = verdict.inputs.toSorted((a, b) => b.value / b.high - a.value / a.high);
  return html`
    <section class="card"><h2>Drift of each detail</h2><p class="soft">${dayShort(verdict.day)} against the days of the test. The full bar is the limit of ${decimal(rows[0]?.high)}.</p>
      <div class="two-lists">${rows.map((one) => html`<div key=${one.feature} class="shift"><span>${NAMES[one.feature]}</span><span class="track plain"><i class=${one.value >= one.high ? "amber" : "blue"} style=${{ width: `${Math.min(100, (100 * one.value) / one.high)}%` }} /></span><small class="number">${decimal(one.value, 3)}</small></div>`)}</div>
      <p><a href=${watchAt} target="_blank" rel="noreferrer">Open Model watch</a> for the days before, missing values and the result of the day.</p>
      <${Note} sources=${[SOURCES.ks]}>For numbers, this is the Kolmogorov-Smirnov distance, and for names the largest difference of one of them.<//>
    </section>`;
}

// --- Training data ---

function Labels() {
  const { data: model, error } = useData("/api/model");
  if (!model) return html`<${Waiting} error=${error} url="/api/model" />`;
  const { influence } = model.checks;
  const { genuine, fraud } = influence.wrong_labels;
  const tries = influence.first;
  const Table = ({ title, one, text }) => html`
    <div><h3>${title}</h3><p class="soft"><small>${text}</small></p>
      <table><thead><tr><th>Looked at first</th>${tries.map((number) => html`<th class="number" key=${number}>${number}</th>`)}</tr></thead><tbody>
        <tr><td>Sorted by distance</td>${one.by_distance.map((number, place) => html`<td class="number" key=${place}><b>${number}</b></td>`)}</tr>
        <tr><td>Sorted by object importance</td>${one.by_object_importance.map((number, place) => html`<td class="number" key=${place}>${number}</td>`)}</tr></tbody></table></div>`;
  return html`
    <section class="card"><h2>Labels that are wrong</h2>
      <p class="soft">The training starts with reports that are incomplete. ${count(influence.payments)} payments were judged by both models, and the simulation knows which labels were wrong.</p>
      <div class="columns" style=${{ "--least": "360px" }}>
        <${Table} title=${`${count(genuine.all)} frauds that nobody reported`} one=${genuine} text="How many of them are among the first payments of a list." />
        <${Table} title=${`${count(fraud.all)} reports by mistake`} one=${fraud} text="Cardholders who did not recognize their own payment." />
      </div>
      <p>Sorting by the distance between label and prediction finds them as well as the object importance of CatBoost or better, and it takes no time. So the training reviews the payments with the largest distance.</p>
      <h3>Labels that the review changed</h3>
      <div class="scroll" tabindex="0"><table><thead><tr><th>Label before</th><th>After</th><th class="number">Score</th><th class="number">Amount</th><th>Channel</th><th>For</th><th>Device</th><th>Country</th><th class="number">Against the usual</th></tr></thead><tbody>
        ${influence.examples.slice(0, 8).map((one, place) => html`<tr key=${place}><td>${one.reported}</td><td><b>${one.after_review}</b>${one.after_review === one.truth ? "" : html` <small class="soft">wrong</small>`}</td><td class="number">${percent(one.probability)}</td>
          <td class="number">${write("amount", one.values.amount)}</td><td>${one.values.channel}</td><td>${said(one.values.category)}</td><td>${one.values.device_days === null ? "none" : write("device_days", one.values.device_days)}</td><td>${write("country_days", one.values.country_days)}</td><td class="number">${write("times_usual_amount", one.values.times_usual_amount)}</td></tr>`)}</tbody></table></div>
      <${Note} sources=${[SOURCES.sharchilev, SOURCES.northcutt]}>Object importance asks how much worse one prediction would be without a payment of the training. It needed 35 seconds for this list. Wrong labels are common in real data as well, and a model that learned from them repeats them.<//>
    </section>`;
}

// --- Where it comes from ---

const ORIGIN = [
  ["Score, reasons, points", "scorecard.py and risk.py", "With each payment, in the stream", "Exact"],
  ["What if, smallest changes, firmness", "whatif.py", "When somebody asks, in milliseconds", "Exact for the scorecard"],
  ["Unusual", "Isolation forest of scikit-learn", "Pipeline learn_usual, once a day of the bank", "99.5% of the payments have no label"],
  ["Second model", "CatBoost", "Trained with the scorecard, asked by explain_cases each minute", "Same payments, other mathematics"],
  ["Eight versions", "The parts of the scorecard", "Stored by the training", "Their spread is no range of error"],
  ["Similar cases", "Distance between the points", "Pipeline explain_cases, each minute", "Closed alerts of other cards"],
  ["Patterns and suggested rules", "k-means, and a search like CN2", "Pipeline find_patterns, once a day", "Reported fraud of 28 days"],
  ["Importance, effects, track record", "CatBoost, scikit-learn, own code", "Pipeline describe_model, once a day", "Closed alerts after the training"],
  ["Drift and verdict", "NannyML, Evidently, River", "Monitoring, each minute and each day", "See Model watch"],
];
const LEFT_OUT = [
  ["A range of error from virtual ensembles", "In a test with known probabilities, the range held the true one for only 13 of 100 alerts. A narrow range that is wrong would mislead more than none."],
  ["Shapley interactions per case", "They split the answer of the second model into 136 pairs for each case. The pairs that count in the score stand beside its reasons already."],
  ["Forced directions", "Ten directions that sound right, such as less risk for a longer known device, cost the second model 0.06 of its average precision of 0.81. Two of them were wrong and did nearly all of the harm."],
  ["Groups by the reasons", "Groups of fraud by their Shapley values changed from one sample to the next. Groups by the details stayed nearly the same."],
  ["A probability from similar cases", "The 20 nearest cases were a worse estimate than the score, with a Brier score of 0.099 against 0.080 at six simulated banks. They are examples to read."],
  ["Similar cases by the second model", "Distances between its Shapley values, or between the leaves of its trees, found cases that were no better a guide to the outcome."],
  ["Object importance in the daily work", "The plain distance between label and prediction found wrong labels as well, without the 35 seconds."],
];

function Origin() {
  return html`
    <section class="card"><h2>Where each view comes from</h2>
      <div class="scroll" tabindex="0"><table><thead><tr><th>View</th><th>Made by</th><th>When</th><th>Good to know</th></tr></thead><tbody>
        ${ORIGIN.map((cells) => html`<tr key=${cells[0]}>${cells.map((cell, place) => html`<td key=${place}>${place ? cell : html`<b>${cell}</b>`}</td>`)}</tr>`)}</tbody></table></div>
    </section>
    <section class="card"><h2>Measured and left out</h2><p class="soft">Ideas that a test or a closer look ruled out.</p>
      <dl class="words">${LEFT_OUT.map(([name, text]) => html`<div key=${name}><dt>${name}</dt><dd>${text}</dd></div>`)}</dl>
      <${Note} sources=${[SOURCES.jesus, SOURCES.amarasinghe, SOURCES.oliveira]}>In three controlled tests with fraud analysts, reasons beside a score made no significant difference to the decisions. So this app puts facts and checks beside the reasons, and the page Practice measures the effect on its own users.<//>
    </section>`;
}
