// What the score of a payment says, and what else speaks for or against it.
import { html, useMemo } from "../kit/dom.js";
import { count, decimal, euros, many, share } from "../kit/format.js";
import { useData } from "../kit/live.js";
import { Plot, Tip, withTip } from "../kit/plot.js";
import { linear } from "../kit/scales.js";
import { Icon, Note } from "../kit/ui.js";
import { Lamp, LEVELS, levelOf, percent, range, rarity, titleOf, toneOf, Unusual } from "../desk.js";
import { SOURCES } from "../sources.js";

/** The three lamps, as on the dashboard. The place of the lamp tells the level as well. */
export const Light = ({ level, size = "" }) => html`
  <span class=${`light ${size} ${toneOf(level)}`} aria-hidden="true">
    ${LEVELS.toReversed().map((one) => html`<i key=${one.name} class=${one.name === level ? "on" : ""} />`)}
  </span>`;

/**
 * The scale of a probability with its three levels. `was` adds a second mark, for a change.
 */
export const Scale = ({ now, was, ticks = true }) => html`
  <div class=${`scale ${ticks ? "" : "bare"}`} aria-hidden="true">
    ${LEVELS.map((level) => html`<span key=${level.name} class=${level.tone} style=${{ flex: level.end - level.start }} />`)}
    ${was !== undefined && html`<b class="way" style=${{ left: `${100 * Math.min(was, now)}%`, width: `${100 * Math.abs(now - was)}%` }} />`}
    ${was !== undefined && html`<i class="before" style=${{ left: `${100 * was}%` }} />`}
    <i class="here" style=${{ left: `${100 * now}%` }} />
    ${ticks && [...LEVELS.map((level) => level.start), 1].map((at) => html`<em key=${at} style=${{ left: `${100 * at}%` }}>${Math.round(at * 100)}%</em>`)}
  </div>`;

/** A hundred payments with this score. Counts are understood better than percentages. */
export function Hundred({ probability, level }) {
  const fraud = Math.round(probability * 100);
  const text = fraud === 0 ? "fewer than 1 is fraud" : fraud === 100 ? "nearly all are fraud" : `about ${fraud} ${fraud === 1 ? "is" : "are"} fraud`;
  return html`
    <figure class="hundred">
      <div aria-hidden="true">${Array.from({ length: 100 }, (_, place) => html`<i key=${place} class=${place < fraud ? toneOf(level) : ""} />`)}</div>
      <figcaption>Of 100 payments with this score, <b>${text}</b>.</figcaption>
    </figure>`;
}

export function Score({ data }) {
  const { score, headline, payment, bots, detectors } = data;
  const isBelow = score.loss <= score.review_cost;
  return html`
    <section class="card score-card ${toneOf(score.level)}" id="score" aria-label="Score">
      <div class="verdict-line">
        <${Light} level=${score.level} />
        <div class="big">${percent(score.probability)}</div>
        <div>
          <h2>${titleOf(score.level)} probability of fraud</h2>
          <p>${headline}</p>
        </div>
      </div>
      <${Scale} now=${score.probability} />
      <div class="meaning">
        <${Hundred} probability=${score.probability} level=${score.level} />
        <div class="money">
          <span class="soft">Expected loss</span>
          <strong>${euros(score.loss)}</strong>
          <small class="soft">${percent(score.probability)} of ${euros(payment.amount)} and the ${euros(score.fraud_fee)} that each fraud costs.
            ${isBelow ? ` Below the ${euros(score.review_cost)} of a review, ${detectors.length ? "so the alert has another reason" : "so there is no alert"}.` : ` An alert needs more than ${euros(score.review_cost)}, the cost of a review.`}</small>
        </div>
        <${Week} score=${score} />
      </div>
      ${bots && html`
        <p class="bots"><${Icon} name="bot" /><span>The rule for bots flagged it${detectors.length > 1 ? " too" : ""}: its device paid with <b>${many(bots.cards, "card")}</b> within an hour.</span></p>`}
      <${Note} sources=${[SOURCES.hoffrage, SOURCES.radar, SOURCES.wcag]}>
        The score is a probability. Of the payments with a score of 20%, about 20% are fraud, which the tests of the scorecard checked.
        The three levels have the colors, the order and the limits of the dashboard. The dots show counts because they are easier to understand: in a study, 16 of 24 physicians found the right answer from counts, and 1 of 24 from probabilities.
      <//>
    </section>`;
}

/** Where this score lies among those of the last week. The heights are on a log scale. */
function Week({ score }) {
  const { data } = useData("/api/scores", { every: 60 });
  const odds = (probability) => Math.log(probability / (1 - probability));
  const facts = useMemo(() => {
    if (!data) return null;
    const { first, last, payments } = data;
    const at = Math.min(last, Math.max(first, odds(Math.min(1 - 1e-9, Math.max(1e-9, score.probability)))));
    const bar = Math.min(payments.length - 1, Math.floor(((at - first) / (last - first)) * payments.length));
    const total = payments.reduce((sum, one) => sum + one, 0);
    const below = payments.slice(0, bar).reduce((sum, one) => sum + one, 0) + payments[bar] / 2;
    return { first, last, payments, at, below: total ? below / total : 0, total };
  }, [data, score.probability]);
  if (!facts?.total) return null;
  const { first, last, payments, at, below, total } = facts;
  const step = (last - first) / payments.length;
  const most = Math.log1p(Math.max(...payments));
  const position = below >= 0.9995 ? "more than 99.9%" : `about ${share(below, below > 0.9 ? 1 : 0)}`;
  return html`
    <div class="week">
      <span class="soft">Higher than ${position} of the scores of the last week</span>
      <${Plot} height=${74} left=${0} right=${0} top=${8} bottom=${18} label=${`The scores of ${count(total)} payments of the last week`}
        x=${(range) => linear([first, last], range)} y=${(range) => linear([0, most], range)}>
        ${(x, y, width, height) => html`
          ${payments.map((number, place) => {
            const from = first + place * step;
            const level = levelOf(1 / (1 + Math.exp(-(from + step / 2))));
            return html`<rect key=${place} class=${`bar ${level.tone}`} x=${x(from) + 0.5} width=${Math.max(1, x(from + step) - x(from) - 1)}
              y=${y(Math.log1p(number))} height=${height - y(Math.log1p(number))} rx="1"
              ...${withTip(() => html`<${Tip} title=${`Scores around ${percent(1 / (1 + Math.exp(-(from + step / 2))))}`} rows=${[{ value: count(number), name: "payments of the last week" }]} />`)} />`;
          })}
          <line class="axis" x2=${width} y1=${height} y2=${height} />
          <g class="here-mark" transform=${`translate(${x(at)} 0)`}><line y1="-2" y2=${height} /><circle cy="-4" r="4" /></g>
          ${[[0.0001, "0.01%"], [0.01, "1%"], [0.5, "50%"], [0.99, "99%"]].map(([value, name]) => html`
            <text class="tick" key=${name} x=${x(odds(value))} y=${height + 14} text-anchor="middle">${name}</text>`)}`}
      <//>
    </div>`;
}

// --- Five other views of the same payment ---

/** How closed alerts like this one ended, with the range that fits so many cases. */
export function Ended({ record, like = "such alerts" }) {
  if (!record) return html`<small class="soft">No closed case to compare yet</small>`;
  const few = record.alerts < 30;
  return html`<small class="soft" title=${`Between ${range(record.range)}, with a confidence of 95%`}>
    ${count(record.fraud)} of ${count(record.alerts)} ${like} were reported as fraud${few ? ", which is a small number" : ""}</small>`;
}

function Check({ icon, name, children, tone = "", basis, to }) {
  return html`
    <li class=${`check ${tone}`}>
      <span class="soft"><${Icon} name=${icon} size="15" />${name}</span>
      <div>${children}</div>
      ${basis}
      ${to && html`<a class="cover" href=${to} aria-label=${`${name}: read more`} />`}
    </li>`;
}

export function Checks({ data }) {
  const { score, unusual, second, versions, similar, pattern, record } = data;
  const compared = Boolean(data.compared_until);
  const agree = versions.filter((one) => levelOf(one).name === score.level).length;
  const wait = html`<small class="soft">Comes with the case analysis, which needs up to a minute after an alert.</small>`;
  return html`
    <section aria-label="Other views of this payment">
      <ul class="checks">
        <${Check} icon="rare" name="Unusual" tone=${unusual?.label ? "violet" : ""} to="#unusual"
          basis=${unusual && html`<small class="soft">${unusual.label ? rarity(unusual.rank) : "995 of 1,000 payments have no flag"}</small>`}>
          ${unusual ? (unusual.label ? html`<${Unusual}>Flagged<//>` : "Not flagged") : "No label"}
          ${!unusual && html`<small class="soft">The forest has not learned from these days.</small>`}
        <//>
        <${Check} icon="second" name="Second model" to="#why"
          basis=${second ? html`<${Ended} record=${record.second_opinion} like="alerts with these two levels" />` : wait}>
          ${second && (second.level === score.level
            ? html`Agrees: ${second.level}, ${percent(second.probability)}`
            : html`<span class="differs">Sees it differently: <${Lamp} level=${second.level} /> ${second.level}, ${percent(second.probability)}</span>`)}
        <//>
        <${Check} icon="versions" name="Eight versions" to="#specialists"
          basis=${html`<${Ended} record=${record.versions} like="alerts with such a vote" />`}>
          ${agree} of 8 say ${score.level}
          <span class="votes" aria-hidden="true">${versions.toSorted((a, b) => a - b).map((one, place) => html`<i key=${place} class=${levelOf(one).tone} title=${percent(one)} />`)}</span>
        <//>
        <${Check} icon="past" name="Similar cases" to="#past"
          basis=${similar ? html`<small class="soft">Closed alerts of other cards, the closest by reasons</small>` : wait}>
          ${similar && `${similar.fraud} of ${similar.count} were fraud`}
        <//>
        <${Check} icon="pattern" name="Pattern" to=${pattern ? "#past" : undefined}
          basis=${pattern ? html`<${Ended} record=${pattern.record} like="alerts of this kind" />` : second && html`<small class="soft">${compared ? "No group of reported fraud is close" : "The groups need a week and 50 reports of fraud."}</small>`}>
          ${pattern ? html`${pattern.name}${pattern.is_growing && html` <span class="pill alarm">Growing</span>`}` : second && (compared ? "None fits" : "Not compared yet")}
        <//>
      </ul>
      <${Note} sources=${[SOURCES.forest, SOURCES.catboost, SOURCES.marx, SOURCES.wilson]}>
        None of these views changes the score. The isolation forest asks how rare a payment is, and nine of ten unusual payments are genuine.
        The second model has other mathematics and the same training. The eight versions were fitted on different samples, and their mean is the scorecard.
        The counts come from closed alerts of the weeks after the training. Some fraud is reported later than a week or never, so these shares lie below the score.
      <//>
    </section>`;
}

/** Why the forest finds a payment rare, in its own section because it is no reason for fraud. */
export function UnusualReasons({ unusual }) {
  if (!unusual) return null;
  return html`
    <section class=${`card unusual-card ${unusual.label ? "is-flagged" : ""}`} id="unusual">
      <h3>${unusual.label ? html`<${Unusual} size="14">${unusual.text}<//>` : unusual.text}</h3>
      ${unusual.reasons.length > 0 && html`<ul>${unusual.reasons.map((one) => html`<li key=${one.feature}>${one.text}</li>`)}</ul>`}
      ${unusual.combined && html`<p class="soft">No single detail is rare. The combination of them is.</p>`}
      ${unusual.label && html`<p class="soft">Rare is not fraudulent: about nine of ten payments with this label are genuine. It does not change the score.</p>`}
    </section>`;
}
