// How the scorecard works, for the people who use its answers.
import { html, useMemo, useState } from "../kit/dom.js";
import { count, dayShort, decimal, many, share, short } from "../kit/format.js";
import { useData } from "../kit/live.js";
import { Line, Plot, Tip, withTip } from "../kit/plot.js";
import { band, linear } from "../kit/scales.js";
import { Fact, Head, Icon, Legend, Note, State, Waiting } from "../kit/ui.js";
import { isText, Level, LEVELS, likely, NAMES, Options, range, settings, THEMES } from "../desk.js";
import { SOURCES } from "../sources.js";
import { NotYet } from "../parts/rules.js";
import { barNames } from "../parts/why.js";

export function Model() {
  const { data: model, error } = useData("/api/model");
  if (!model) return html`<${Waiting} error=${error} url="/api/model" />`;
  return html`
    <${Head} title="The model">What the scorecard looks at, how often it is right, and where it stops.<//>
    <${InShort} model=${model} />
    <div class="columns" style=${{ "--least": "400px" }}><${Themes} /><${Levels} /></div>
    <${Effects} />
    <${Thumbs} />
    <${Limits} model=${model} />
    <${Words} model=${model} />`;
}

const watchAt = `${location.protocol}//${location.hostname}:${settings.watch_port}`;

function InShort({ model }) {
  const { tested_on: test, verdict } = model;
  const states = verdict ? Object.values(verdict.states) : [];
  const state = states.includes("alarm") ? "alarm" : states.includes("watch") ? "watch" : "ok";
  return html`
    <section class="card">
      <div class="facts">
        <${Fact} name="Version" value=${model.version} sub=${`A sum of ${model.details} details and ${model.pairs.length} pairs of them`} />
        <${Fact} name="Fraud it finds" value=${share(test.recall, 0)} sub=${`of ${count(test.fraud)} frauds in its test`} />
        <${Fact} name="Alerts that are right" value=${share(test.precision, 0)} sub=${`of ${count(test.alerts)} alerts in its test`} />
        <${Fact} name="Tested on" value=${short(test.payments)} sub=${`payments of two weeks that it had not seen`} />
        <div class="fact"><span class="soft">Today</span>
          ${verdict ? html`<strong class="verdict"><${State} state=${state}>${{ ok: "As in its test", watch: "Payments changed", alarm: "Needs attention" }[state]}<//></strong><small><a href=${watchAt} target="_blank" rel="noreferrer">Verdict of ${dayShort(verdict.day)} in Model watch</a></small>` : html`<strong>–</strong><small>The monitoring has not judged a day yet</small>`}</div>
      </div>
      <p>The scorecard is a list of tables. Each table gives points for one detail of a payment or for two of them together, and the sum of the points becomes the probability of fraud. Nothing else enters the score, so the reasons on the page of a case are complete.</p>
      <${Note} sources=${[SOURCES.ebm, SOURCES.rudin, SOURCES.cards]}>
        The model is an explainable boosting machine, which was as good as gradient boosting in the tests of this project. The share of right alerts in the test counts all fraud. The pages count what was reported, so their shares are lower.
      <//>
    </section>`;
}

const quantile = (sorted, part) => sorted[Math.min(sorted.length - 1, Math.floor(part * sorted.length))];

/** The part of each theme in the points of an alert: the mean, and the middle half of the alerts. */
function Themes() {
  const { data, error } = useData("/api/facts/sample", { every: 300 });
  const rows = useMemo(() => {
    const points = data?.content?.points;
    if (!points) return [];
    const cases = data.content.payment_id.map((_, place) => {
      const sums = Object.entries(THEMES).map(([theme, features]) => [theme, Math.abs(features.reduce((sum, one) => sum + points[one][place], 0))]);
      const total = sums.reduce((sum, [, size]) => sum + size, 0) || 1;
      return Object.fromEntries(sums.map(([theme, size]) => [theme, size / total]));
    });
    return Object.keys(THEMES).map((theme) => {
      const parts = cases.map((one) => one[theme]).toSorted((a, b) => a - b);
      return { theme, mean: parts.reduce((sum, one) => sum + one, 0) / parts.length, low: quantile(parts, 0.25), high: quantile(parts, 0.75) };
    }).toSorted((a, b) => b.mean - a.mean);
  }, [data]);
  if (!data) return html`<${Waiting} error=${error} url="/api/facts/sample" />`;
  return html`
    <section class="card"><h2>What each theme weighs</h2>
      ${!rows.length && html`<${NotYet} what="The weights" />`}
      ${rows.length > 0 && html`<p class="soft">The part of the points of an alert. The line holds the middle half of ${count(data.content.payment_id.length)} alerts.</p>`}
      ${rows.length > 0 && html`<div class="ranges blue-ranges with-details"><div class="soft"><small>Theme</small><small class="ends"><span>0%</span><span>50%</span><span>100%</span></small><small class="number">Mean</small></div>
        ${rows.map((one) => html`<div key=${one.theme} tabindex="0" ...${withTip(() => html`<${Tip} title=${one.theme} rows=${[{ tone: "blue", value: share(one.mean, 0), name: "on average" }, { value: `${share(one.low, 0)} to ${share(one.high, 0)}`, name: "in the middle half" }]} />`)}>
          <span>${one.theme}<small>${THEMES[one.theme].map((name, place) => (place ? NAMES[name].toLowerCase() : NAMES[name])).join(", ")}</small></span><span class="range-of"><i style=${{ left: `${100 * one.low}%`, width: `${100 * (one.high - one.low)}%` }} /><b style=${{ left: `${100 * one.mean}%` }} /></span><b class="number">${share(one.mean, 0)}</b></div>`)}</div>`}
      <${Note} sources=${[SOURCES.jullum]}>Points that raise and points that lower both count with their size. The weight of a theme in one case can differ much from its mean.<//>
    </section>`;
}

/** How closed alerts of each level ended. */
function Levels() {
  const { data, error } = useData("/api/facts/track_record", { every: 300 });
  if (!data) return html`<${Waiting} error=${error} url="/api/facts/track_record" />`;
  const found = Object.fromEntries((data.content?.level ?? []).map((one) => [one.level, one]));
  return html`
    <section class="card"><h2>What the levels mean</h2>
      ${!data.content && html`<${NotYet} what="The numbers" />`}
      ${data.content && html`
        <p class="soft">How ${count(data.content.alerts)} closed alerts ended, ${dayShort(data.content.first_day)} to ${dayShort(data.content.last_day)}.</p>
        <div class="level-rows">${LEVELS.toReversed().map((level) => {
          const one = found[level.name];
          if (!one) return null;
          const limits = likely(one.fraud, one.alerts);
          return html`<div key=${level.name}><div class="row spread"><${Level} level=${level.name}>${level.title}: ${level.start ? `from ${share(level.start, 0)}` : `below ${share(level.end, 0)}`}<//>
              <span><b>${count(one.fraud)} of ${count(one.alerts)}</b> reported as fraud</span></div>
            <div class=${`range-of ${level.tone}`}><i style=${{ left: `${100 * limits[0]}%`, width: `${Math.max(0.6, 100 * (limits[1] - limits[0]))}%` }} /><b style=${{ left: `${(100 * one.fraud) / one.alerts}%` }} /><em style=${{ left: `${100 * one.probability}%` }} title="Mean score" /></div>
            <small class="soft">${share(one.fraud / one.alerts, 0)} reported, ${range(limits)} is likely. The mean score was ${share(one.probability, 0)}.</small></div>`;
        })}</div>
        <p class="soft"><small>The thin mark is the mean score. Reports lie below it, because a quarter of the fraud is reported later than a week or never. Low scores have alerts if the amount is large.</small></p>`}
      <${Note} sources=${[SOURCES.wilson, SOURCES.radar]}>The levels have fixed limits at 5% and 50%. An alert depends on the expected loss, so a payment of €2,000 with a score of 1% gets one and a payment of €10 with a score of 10% does not.<//>
    </section>`;
}

// --- What a value does ---

const times = (effect) => {
  const factor = Math.exp(effect);
  const size = Math.max(factor, 1 / factor);
  const text = decimal(size, size < 9.5 && Math.abs(size - Math.round(size)) > 0.04 ? 1 : 0);
  return factor >= 1 ? `${text}×` : `1/${text}`;
};
/** The same in a sentence: 176× the average, 0.91× the average, 1/20 of the average. */
const against = (effect) => `${effect >= 0 ? times(effect) : effect > -Math.LN2 ? `${decimal(Math.exp(effect))}×` : `${times(effect)} of`} the average`;
const FEW = 30;

/** Round factors for an axis of log-odds: a tenth, a half, twice, ten times. */
function factors(most) {
  const wanted = most > 4.5 ? [10, 100] : most > 2.4 ? [4, 20] : most > 1.2 ? [2, 5] : [1.5, 2.5];
  const all = wanted.map(Math.log).filter((one) => one <= most);
  return [...all.toReversed().map((one) => -one), 0, ...all];
}

function Effects() {
  const { data, error } = useData("/api/facts/effects", { every: 300 });
  const [feature, setFeature] = useState("device_days");
  if (!data) return html`<${Waiting} error=${error} url="/api/facts/effects" />`;
  if (!data.content) return html`<section class="card"><${NotYet} what="The effects" /></section>`;
  const one = data.content.details[feature];
  // Without a device or an earlier payment, the two models book the points under other details.
  const isMissing = (place) => place === 0 && data.content.with_missing.includes(feature);
  const names = barNames(feature, data.content).map((name, place) => ({ name, place })).filter(({ place }) => one.payments[place] > 0 && !isMissing(place));
  const own = (list) => names.map(({ place }) => list[place]);
  const [card, other, payments, fraud] = [one.scorecard, one.second_opinion, one.payments, one.fraud].map(own);
  const clip = (value) => Math.max(-6.3, Math.min(6.3, value));
  const most = Math.max(1, ...[...card, ...other].map((value) => Math.abs(clip(value))));
  const best = card.reduce((top, value, place) => (value > card[top] ? place : top), 0);
  const least = card.reduce((low, value, place) => (value < card[low] ? place : low), 0);
  const unit = feature === "travel_kmh" ? " km/h" : "";
  return html`
    <section class="card">
      <header class="row spread wrap"><div><h2>What a value does</h2><p class="soft">How many times as likely as on average fraud is with each value, if the other details stay as they are.</p></div>
        <select class="narrow" aria-label="Detail" value=${feature} onChange=${(event) => setFeature(event.target.value)}><${Options} /></select></header>
      <p class="lead">${NAMES[feature]}: <b>${names[best].name}${unit}</b> raises the risk the most, to ${against(card[best])}${card[least] < -0.05 ? html`, and <b>${names[least].name}${unit}</b> lowers it the most, to ${against(card[least])}` : ", and no value lowers it much"}.</p>
      <${Legend} items=${[{ tone: "blue", name: "Scorecard", shape: "line" }, { tone: "ink", name: "Second model", shape: "line" }, { tone: "gray", name: `Fewer than ${FEW} frauds, so uncertain`, shape: "wash" }]} />
      <${Plot} height=${260} left=${48} right=${8} top=${10} bottom=${46} label=${`Effect of ${NAMES[feature].toLowerCase()} on the score`}
        x=${(pixels) => band(names.map((item) => item.name), pixels, 4)} y=${(pixels) => linear([-most * 1.08, most * 1.08], pixels)}
        yTicks=${{ values: factors(most * 1.08), format: (value) => (value === 0 ? "average" : times(value)) }}>
        ${(x, y, width, height) => html`
          ${names.map(({ name }, place) => html`<g key=${name}>
            ${fraud[place] < FEW && html`<rect class="area gray" x=${x(name)} width=${x.width} height=${height} />`}
            <text class="tick" x=${x.middle(name)} y=${height + 16} text-anchor="middle">${x.step > 62 ? name.replace("from ", "≥ ").replace("below ", "< ") : place % 2 ? "" : name.split(" to ")[0].replace("from ", "").replace("below ", "< ")}</text>
            ${x.step > 62 && html`<text class="tick faint" x=${x.middle(name)} y=${height + 32} text-anchor="middle">${many(fraud[place], "fraud")}</text>`}</g>`)}
          <line class="axis" x2=${width} y1=${y(0)} y2=${y(0)} />
          ${!isText(feature) && html`<${Line} tone="ink" kind="thin" points=${names.map(({ name }, place) => [x.middle(name), y(clip(other[place]))])} /><${Line} points=${names.map(({ name }, place) => [x.middle(name), y(clip(card[place]))])} />`}
          ${names.map(({ name }, place) => html`<g key=${name} tabindex="0" ...${withTip(() => html`<${Tip} title=${`${NAMES[feature]}: ${name}`} rows=${[{ tone: "blue", value: against(card[place]), name: "in the scorecard" }, { tone: "ink", value: against(other[place]), name: "in the second model" }]} note=${`${count(payments[place])} payments, ${count(fraud[place])} of them reported as fraud`} />`)}>
            <rect class="slot" x=${x(name)} width=${x.width} height=${height} />
            <circle class="dot ink" cx=${x.middle(name)} cy=${y(clip(other[place]))} r="3.5" /><circle class="dot blue" cx=${x.middle(name)} cy=${y(clip(card[place]))} r="5" /></g>`)}`}
      <//>
      <${Note} sources=${[SOURCES.ale, SOURCES.molnar]}>
        These are accumulated local effects. They compare payments only with neighbors that really occur, because a plain average would mix in payments that cannot exist, such as a first payment after ten others.
        The factors are for the odds, which for small probabilities is nearly the probability itself. Both models learned from the same payments, so where their lines part, the data decides less.
        Payments without a value, such as a payment in a shop without a device, are not in the chart. The two models book their points under other details.
      <//>
    </section>`;
}

function Thumbs() {
  const { data } = useData("/api/facts/rules_of_thumb", { every: 300 });
  if (!data?.content) return null;
  const { rules, covered, left_out: leftOut } = data.content;
  if (!rules.length && !leftOut) return null;
  return html`
    <section class="card"><h2>Rules of thumb</h2>
      <p class="soft">Simple conditions that usually lead to a high score.${rules.length > 0 && ` Together they describe ${share(covered, 0)} of the high scores.`}</p>
      <ul class="thumbs">${rules.map((one) => html`<li key=${one.text}><${Icon} name="bookmark" size="16" /><span>${one.text}.</span>
        <small class="soft">${count(one.high)} of ${count(one.payments)} later payments had a high score, ${count(one.fraud)} were reported as fraud</small></li>`)}</ul>
      ${leftOut > 0 && html`<p class="soft"><small>${many(leftOut, rules.length ? "more rule" : "rule")} fitted the days before and no longer ${leftOut === 1 ? "holds" : "hold"}.</small></p>`}
      <${Note} sources=${[SOURCES.anchors]}>The last four weeks are cut in two. The rules were found in the first half, and the counts come from the second. Only rules that were right more often than wrong in the second half are shown.<//>
    </section>`;
}

function Limits({ model }) {
  const rows = [
    ["eye", "It sees 17 details of a payment.", "They describe the payment and the last 14 days of its card. Names, addresses and ages are not among them, and it does not know what a cardholder said on the phone."],
    ["graph", "It looks at one card at a time.", "Many cards on one device are found by the rule for bots and shown under the connections of a case."],
    ["history", "It knows the fraud of its training.", "A new kind of fraud can get a low score. Rare payments carry the label unusual, also with a low score, and Model watch shows when reports come without alerts."],
    ["clock", "It is unsure at the first payments of a card.", "Without a history there is nothing to compare with, so the habits of the card say nothing."],
    ["scales", "It raises alerts and blocks nothing.", `An alert costs a review of €${count(model.review_cost)}, and it is raised if the expected loss is higher.`],
    ["question", "Its reasons are no causes.", "They say what moved the score. A new device is a reason for a high score and no proof of theft."],
  ];
  return html`
    <section class="card"><h2>Scope and limits</h2>
      <ul class="limits">${rows.map(([icon, title, text]) => html`<li key=${title}><${Icon} name=${icon} size="17" /><div><b>${title}</b><p class="soft">${text}</p></div></li>`)}</ul>
      <${Note} sources=${[SOURCES.cards, SOURCES.sr]}>Model cards and the guidance of the bank supervisors both ask for what a model is for and where its use ends.<//>
    </section>`;
}

function Words({ model }) {
  const rows = [
    ["Score", "The probability that a payment is fraud, as the scorecard sees it."],
    ["Level", "Low below 5%, medium from 5%, high from 50%."],
    ["Points", "What a detail adds to the score or takes from it, in percentage points. All points together are the difference between this payment and an average one."],
    ["Theme", "A group of details that tell the same story, such as the pace of the payments."],
    ["Expected loss", `The score times the amount and the fee of €${count(model.fraud_fee)}. It sorts the cases of one level.`],
    ["Unusual", "Rarer than 995 of 1,000 payments, whatever the score says. Found by an isolation forest."],
    ["Second model", "Another kind of model from the same training, asked for a second opinion."],
    ["Version", "One of eight scorecards from different samples. Their mean is the score."],
    ["Closed case", "An alert that is a week old, or that somebody reported or decided before."],
    ["Likely range", "Where a share lies with a confidence of 95%, if more cases like these came."],
    ["Log-odds", "The scale on which the scorecard adds up. Only the pages for specialists show it."],
  ];
  return html`<section class="card"><h2>Words on these pages</h2><dl class="words in-columns">${rows.map(([name, text]) => html`<div key=${name}><dt>${name}</dt><dd>${text}</dd></div>`)}</dl></section>`;
}
