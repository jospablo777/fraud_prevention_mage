// Why the payment has this score: what each detail adds to the probability or takes from it.
import { html, useState } from "../kit/dom.js";
import { count, decimal, many } from "../kit/format.js";
import { useChoice } from "../kit/live.js";
import { Plot, Tip, withTip } from "../kit/plot.js";
import { band, linear } from "../kit/scales.js";
import { Button, Choice, Icon, Legend, Note, Pairs } from "../kit/ui.js";
import { NAMES, percent, places, points, said, THEMES, write } from "../desk.js";
import { SOURCES } from "../sources.js";

const FEWEST = 7;
const MOST = 10;
const LARGEST_REST = 0.25; // of the strongest bar. A larger rest would hide a part of the reasons.
const OF_EACH_SIDE = 2; // the strongest ones of both directions are always among them
const ENOUGH = 100; // payments. Fewer say too little about 10,000.

/** The details with a bar of their own, and those that share the last one. */
function split(details, all) {
  const ranked = details.toSorted((a, b) => Math.abs(b.points) - Math.abs(a.points));
  if (all) return [ranked, []];
  const must = [1, -1].flatMap((side) => ranked.filter((one) => one.points * side > 0).slice(0, OF_EACH_SIDE));
  const order = [...new Set([...must, ...ranked])];
  const rest = (shown) => Math.abs(order.slice(shown).reduce((sum, one) => sum + one.points, 0));
  let shown = FEWEST;
  while (shown < MOST && rest(shown) > LARGEST_REST * Math.abs(ranked[0].points)) shown += 1;
  const chosen = new Set(order.slice(0, shown));
  return [ranked.filter((one) => chosen.has(one)), ranked.filter((one) => !chosen.has(one))];
}

export function Why({ data, bars, onTry }) {
  const [view, setView] = useState("detail");
  const View = { detail: ByDetail, theme: ByTheme, steps: StepByStep }[view];
  return html`
    <section class="card why" id="why">
      <header class="row spread wrap">
        <h2>Why this score</h2>
        <${Choice} label="Show the reasons" value=${view} onChange=${setView}
          items=${[{ value: "detail", name: "By detail" }, { value: "theme", name: "By theme" }, { value: "steps", name: "Step by step" }]} />
      </header>
      <${View} data=${data} bars=${bars} onTry=${onTry} />
      <p class="soft foot-line"><${Icon} name="lightbulb" size="15" /> These points describe this score. To see what another value would do, <button type="button" class="link" onClick=${() => onTry()}>ask what if</button>.</p>
      <${Note} sources=${[SOURCES.shapley, SOURCES.lundberg, SOURCES.franconeri, SOURCES.jullum, SOURCES.kaur, SOURCES.akl]}>
        The scorecard adds points on the scale of log-odds. People think in percentages, so each detail gets its Shapley value of the probability:
        the mean of what it adds over all orders in which the details can come. The values are exact and sum to the difference between this payment and an average one.
        All bars start at one line, because the eye compares positions better than lengths. An opened detail counts the fraud among 10,000 payments with its value and among 10,000 of all, because a ratio of the two looks larger than it is.
      <//>
    </section>`;
}

/** The bars of several rows share one zero line. */
function frame(values) {
  const low = Math.min(0, ...values);
  const high = Math.max(0, ...values);
  const span = high - low || 1;
  const zero = (-100 * low) / span;
  return {
    zero,
    digits: places(values),
    bar: (value) => ({ left: `${zero + (100 * Math.min(value, 0)) / span}%`, width: `${(100 * Math.abs(value)) / span}%` }),
  };
}

const Track = ({ value, other, at }) => html`
  <span class="track" style=${{ "--zero": `${at.zero}%` }}>
    <i class=${value > 0 ? "raises" : "lowers"} style=${at.bar(value)} />
    ${other !== undefined && html`<i class="other" style=${at.bar(other)} />`}
  </span>`;

const Sides = ({ at }) => html`
  <div class="sides" style=${{ "--zero": `${at.zero}%` }}>
    ${at.zero > 12 && html`<span class="less"><span class="arrow">← </span>lowers</span>`}<span class="more">raises<span class="arrow"> →</span></span>
  </div>`;

export function ByDetail({ data, bars, onTry }) {
  const [all, setAll] = useState(false);
  const [open, setOpen] = useState(null);
  const [compare, setCompare] = useChoice("compare", false);
  const second = compare ? data.second?.points : null;
  const [own, rest] = split(data.details, all);
  const left = rest.reduce((sum, one) => sum + one.points, 0);
  const drawn = [...own.map((one) => one.points), left, ...(second ? own.map((one) => second[one.feature]) : [])];
  const at = frame(drawn);
  const up = data.details.reduce((sum, one) => sum + Math.max(0, one.points), 0);
  const down = data.details.reduce((sum, one) => sum + Math.min(0, one.points), 0);
  return html`
    <div class="reasons">
      <div class="reason head soft"><span>Detail</span><${Sides} at=${at} /><span class="number">Points</span><span /></div>
      ${own.map((one) => html`
        <div key=${one.feature} class=${open === one.feature ? "is-open" : ""}>
          <button type="button" class="reason" aria-expanded=${open === one.feature} onClick=${() => setOpen(open === one.feature ? null : one.feature)}>
            <span>${one.sentence}${one.rare && html`<small>${one.rare}</small>`}</span>
            <${Track} value=${one.points} other=${second?.[one.feature]} at=${at} />
            <b class="number">${points(one.points, at.digits)}</b>
            <${Icon} name="down" size="11" />
          </button>
          ${open === one.feature && html`<${About} one=${one} bars=${bars} second=${data.second?.points[one.feature]} onTry=${onTry} digits=${at.digits} />`}
        </div>`)}
      ${rest.length > 0 && html`
        <div class="reason rest"><span>${rest.length} other details</span><${Track} value=${left} at=${at} /><b class="number">${points(left, at.digits)}</b><span /></div>`}
    </div>
    <div class="sum">
      <span>${decimal(data.score.base, 3)}%<small> for an average payment</small></span>
      <span><i class="raises" />${points(up, at.digits)}<small> raised</small></span>
      <span><i class="lowers" />${points(down, at.digits)}<small> lowered</small></span>
      <span>= <b>${percent(data.score.probability)}</b></span>
    </div>
    <div class="row wrap">
      <${Button} kind="small" action=${() => setAll(!all)}>${all ? "Show the strongest" : "Show all 17 details"}<//>
      ${data.second && html`<${Button} kind="small" aria-pressed=${compare} icon="second" action=${() => setCompare(!compare)}>${compare ? "Hide the second model" : "Compare with the second model"}<//>`}
    </div>
    ${second && html`<${Legend} items=${[{ tone: "alarm", name: "Raises the score" }, { tone: "green", name: "Lowers it" }, { tone: "ink", name: `The same detail in the second model, which says ${percent(data.second.probability)}`, shape: "line" }]} />`}
    <${Together} pairs=${data.pairs} />`;
}

/** Two details can say more together than the sum of both. */
function Together({ pairs }) {
  const strong = pairs.filter((one) => Math.abs(one.points) >= 0.5).slice(0, 3);
  if (!strong.length) return null;
  return html`
    <p class="together"><b>Stronger together</b> ${strong.map((one, place) => html`
      <span key=${place}>${NAMES[one.features[0]]} and ${NAMES[one.features[1]].toLowerCase()} <b class="number">${points(one.points)}</b></span>`)}
      <small class="soft">These points are part of the bars above.</small></p>`;
}

function ByTheme({ data }) {
  const at = frame(data.themes.map((one) => one.points));
  return html`
    <div class="reasons">
      <div class="reason head soft"><span>Theme</span><${Sides} at=${at} /><span class="number">Points</span><span /></div>
      ${data.themes.map((one) => html`
        <div class="reason" key=${one.theme}>
          <span>${one.theme}<small>${THEMES[one.theme].map((name) => NAMES[name]).join(", ")}</small></span>
          <${Track} value=${one.points} at=${at} /><b class="number">${points(one.points, at.digits)}</b><span />
        </div>`)}
    </div>
    <p class="soft"><small>The points of a theme are the sum of its details.</small></p>`;
}

/** The themes one after the other, each from where the one before had led. */
function StepByStep({ data }) {
  const rows = [{ theme: "An average payment", from: 0, to: data.score.base, start: true }, ...data.themes];
  return html`
    <div class="reasons steps">
      <div class="reason head soft"><span>Step</span><span>Probability of fraud after it</span><span class="number">Score</span><span /></div>
      ${rows.map((one) => html`
        <div class="reason" key=${one.theme}>
          <span>${one.theme}</span>
          <span class="track levels"><i class=${one.start ? "start" : one.to >= one.from ? "raises" : "lowers"}
            style=${{ left: `${Math.min(one.from, one.to)}%`, width: `${Math.abs(one.to - one.from)}%` }} /></span>
          <b class="number">${percent(one.to / 100)}</b><span />
        </div>`)}
    </div>
    <p class="soft"><small>The strongest theme comes first. In another order the steps have other sizes, and the last one ends at the same score.</small></p>`;
}

/** What is known about one detail: how common its value is, and how common in fraud. */
function About({ one, bars, second, onTry, digits }) {
  return html`
    <div class="about-detail">
      <div>
        ${bars ? html`<${Distribution} feature=${one.feature} place=${one.bar} bars=${bars} />` : html`<p class="soft">The chart comes with the case analysis.</p>`}
      </div>
      <div class="stack tight">
        <dl>
          <dt>${NAMES[one.feature]}</dt><dd>${one.text}</dd>
          ${one.usual && html`<dt>Usual</dt><dd>${one.usual}</dd>`}
          ${second !== undefined && html`<dt>Second model</dt><dd>${points(second, digits)} points</dd>`}
        </dl>
        ${bars && html`<${Reported} fraud=${bars.details[one.feature].fraud[one.bar]} payments=${bars.details[one.feature].payments[one.bar]} bars=${bars} />`}
        ${onTry && html`<${Button} kind="small" icon="fork" action=${() => onTry(one.feature)}>Try other values<//>`}
      </div>
    </div>`;
}

/** Fraud among the payments with a value and among all of them, as counts of the same size. */
function Reported({ fraud, payments, bars }) {
  if (payments < ENOUGH) return html`<p>${payments ? `Only ${many(payments, "payment")} had such a value, and ${count(fraud)} of them ${fraud === 1 ? "was" : "were"} reported as fraud.` : "No payment of the last two weeks had such a value."}</p>`;
  const of = (some, all) => count((10_000 * some) / all);
  return html`<p>Of 10,000 payments with such a value, <b>${of(fraud, payments)}</b> were reported as fraud. Of 10,000 payments of all kinds, ${of(bars.fraud, bars.payments)} were.</p>`;
}

// --- How common each value is, in fraud and in other payments ---

const NOTHING = { minutes_since_last: "first", travel_kmh: "first", device_days: "none" };

/** The name of each bar, for a table and for a tip. */
export function barNames(feature, bars) {
  if (bars.names[feature]) return [...bars.names[feature].map(said), "another one"];
  const edges = bars.edges[feature];
  const names = [`below ${write(feature, edges[0])}`, ...edges.slice(1).map((edge, place) => `${write(feature, edges[place])} to ${write(feature, edge)}`), `from ${write(feature, edges.at(-1))}`];
  if (edges[0] < 0.01) names.splice(0, 2, "new", `up to ${write(feature, edges[1])}`);
  return bars.with_missing.includes(feature) ? [NOTHING[feature], ...names] : names;
}

/** The part of the fraud and the part of the other payments in each bar. */
export function parts(feature, bars) {
  const { fraud, payments } = bars.details[feature];
  const others = payments.map((number, place) => number - fraud[place]);
  const sum = (values) => values.reduce((total, one) => total + one, 0) || 1;
  return { fraud: fraud.map((one) => one / sum(fraud)), others: others.map((one) => one / sum(others)) };
}

const KEY = [{ tone: "orange", name: "Reported fraud" }, { tone: "gray", name: "Other payments" }];

export function Distribution({ feature, place, bars, height = 150, shade, legend = true }) {
  const { fraud, others } = parts(feature, bars);
  const names = barNames(feature, bars);
  const whole = (value) => `${(value * 100).toFixed(value < 0.1 ? 1 : 0)}%`;
  const row = (index) => [
    { tone: "orange", value: whole(fraud[index]), name: "of the reported fraud" },
    { tone: "gray", value: whole(others[index]), name: "of the other payments" },
  ];
  if (bars.names[feature]) {
    const rows = names.map((name, index) => ({ name, is: fraud[index], was: others[index], index })).filter((one) => one.is + one.was > 0.0005);
    return html`
      <${Legend} items=${KEY} />
      <${Pairs} tone="orange" write=${whole} now="of the reported fraud" then="of the other payments"
        rows=${rows.map((one) => ({ ...one, name: one.index === place ? `${one.name} ◂ this payment` : one.name }))} />`;
  }
  const most = Math.max(...fraud, ...others);
  const edges = bars.edges[feature];
  // The first bars can be for missing values and for what is new. They have a name below them,
  // and the others have their edges.
  const extra = names.length - edges.length - 1;
  const named = names.slice(0, extra + (edges[0] < 0.01 ? 1 : 0));
  // Labels need about 36 pixels each, and the last edge matters the most.
  const ticks = (width) => {
    const all = edges.slice(named.length - extra).map((edge, index) => ({ edge, at: names[index + 1 + named.length] }));
    const every = Math.ceil((36 * names.length) / width);
    return all.filter((_, index) => (all.length - 1 - index) % every === 0);
  };
  return html`
    ${legend && html`<${Legend} items=${KEY} />`}
    <${Plot} height=${height} left=${34} right=${4} top=${place === undefined ? 10 : 28} bottom=${22} label=${`${NAMES[feature]}: parts of fraud and of other payments`}
      x=${(range) => band(names, range, 6)} y=${(range) => linear([0, most], range)} yTicks=${{ format: (value) => `${Math.round(value * 100)}%`, wanted: 3 }}>
      ${(x, y, width, inner) => html`
        <line class="axis" x2=${width} y1=${inner} y2=${inner} />
        ${names.map((name, index) => {
          const half = (x.width - 2) / 2;
          return html`
            <g key=${name} ...${withTip(() => html`<${Tip} title=${name} rows=${row(index)} />`)} tabindex="0">
              <rect class=${`slot ${index === place ? "is-own" : ""} ${shade?.(index) ? "is-in" : ""}`} x=${x(name) - 2} width=${x.width + 4} y="-8" height=${inner + 8} rx="5" />
              <rect class="bar orange" x=${x(name)} width=${half} y=${y(fraud[index])} height=${inner - y(fraud[index])} rx="2" />
              <rect class="bar gray" x=${x(name) + half + 2} width=${half} y=${y(others[index])} height=${inner - y(others[index])} rx="2" />
            </g>`;
        })}
        ${place !== undefined && place !== null && html`<text class="tick own" x=${Math.min(width - 34, Math.max(34, x.middle(names[place])))} y="-14" text-anchor="middle">this payment</text>`}
        ${ticks(width).map(({ edge, at }) => html`<text class="tick" key=${edge} x=${x(at) - 3} y=${inner + 15} text-anchor="middle">${write(feature, edge)}</text>`)}
        ${named.map((name) => html`<text class="tick" key=${name} x=${x.middle(name) - 2} y=${inner + 15} text-anchor="middle">${name}</text>`)}`}
    <//>`;
}

/** The 17 details in their themes, next to what is usual. */
export function Facts({ data }) {
  const by = Object.fromEntries(data.details.map((one) => [one.feature, one]));
  return html`
    <section class="card facts-card" aria-label="Details of the payment">
      <h3>The payment in 17 details</h3>
      <table>
        <thead><tr><th>Detail</th><th class="number">Here</th><th class="number">Usual</th></tr></thead>
        ${Object.entries(THEMES).map(([theme, names]) => html`
          <tbody key=${theme}>
            <tr class="theme"><th colspan="3" scope="rowgroup">${theme}</th></tr>
            ${names.map((name) => html`
              <tr key=${name}><td>${NAMES[name]}</td>
                <td class="number"><b class=${by[name].rare ? "is-rare" : ""} title=${by[name].rare}>${by[name].text}</b></td>
                <td class="number soft">${by[name].usual ?? "–"}</td></tr>`)}
          </tbody>`)}
      </table>
      <p class="soft"><small>A dotted line marks a value that fewer than 1 in 20 payments has.</small></p>
    </section>`;
}
