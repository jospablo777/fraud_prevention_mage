// Does it still find the fraud? What the cardholders report, against what the scores promise.
import { html, useEffect } from "../kit/dom.js";
import { count, dayLong, dayShort, decimal, euros, many, moment, share, signed } from "../kit/format.js";
import { address, toTarget, useData } from "../kit/live.js";
import { Bar, Cursor, Dot, Line, Plot, Tip, withTip } from "../kit/plot.js";
import { around, band, linear } from "../kit/scales.js";
import { Card, Fact, Figure, Icon, To } from "../kit/ui.js";
import { before, DayHead, DayStrip, Findings, History, historyTable, label, Monitored, outside, settings } from "../monitor.js";
import { SOURCES } from "../sources.js";

const LATE = 7; // days after which most reports are in

export const Fraud = () => html`<${Monitored}>${(monitor) => html`<${Page} monitor=${monitor} />`}<//>`;

function Page({ monitor }) {
  const { value, history, day } = monitor;
  const { data: details, old } = useData(`/api/days/${day}`);
  const found = value("reports", "share");
  const total = value("reports", "total");
  const estimate = value("estimate", "recall");
  const share_ = details?.reports?.share;
  const total_ = details?.reports?.total;
  const promised = [{ name: "promised by the scores", tone: "blue", values: history("estimate", "recall") }];
  return html`
    <${DayHead} monitor=${monitor} title="Does it still find the fraud?">
      Only the cardholders know, and they report late. So their reports are compared with what is usually known this soon.
    <//>
    <${DayStrip} monitor=${monitor} areas=${["fraud"]} />
    <${Findings} monitor=${monitor} area="fraud" fine="The scorecard finds its usual share of the fraud, and there is as much of it as usual." />
    <${Card}>
      <div class="facts flat">
        <${Fact} name="Of the reported fraud had an alert" value=${share(found.value)} sub=${share_ ? `${share_.alerted} of ${share_.cards} cards in ${share_.days === 1 ? "the last day" : `the last ${share_.days} days`}` : ""} />
        <${Fact} name="Is what the scores promise" value=${share(estimate.value)} sub="the estimate of NannyML, without any report" />
        <${Fact} name="Cards with reported fraud" value=${total_ ? count(total_.cards) : "–"} sub=${total_ ? `${count(total_.usual)} are usual after ${many(total_.days, "day")}` : ""} />
      </div>
    <//>
    <div class="two even">
      <${Figure} title="Reports against promises"
        sub="While both lines agree, a score means what it meant. A gap means that fraud looks different now."
        legend=${[{ tone: "orange", name: "Share of the reported fraud with an alert", shape: "line" }, { tone: "blue", name: "Share that the scores promise", shape: "line" }, { tone: "gray", name: "Within the limits", shape: "wash" }]}
        note="NannyML adds up the probabilities of all payments and so estimates how much fraud the alerts catch, long before a report. Its makers name the condition: a score must still mean the same share of fraud. After a concept drift it does not, and the estimate stays high while the reports fall. The gap shows the drift."
        sources=${[SOURCES.cbpe, SOURCES.bialek, SOURCES.gama]}
        table=${historyTable(monitor, ["reports", "share"], { more: promised })}>
        <${History} monitor=${monitor} of=${["reports", "share"]} tone="orange" height=${230} ceiling=${1} more=${promised} />
      <//>
      <${ByPaymentDay} monitor=${monitor} />
    </div>
    <div class="two even">
      <${GivenAway} monitor=${monitor} />
      <div class="stack">
        <${Figure} title="Cards with reported fraud, as a multiple of the usual number"
          legend=${[{ tone: outside(total) ? "alarm" : "blue", name: "Measured", shape: "line" }, { tone: "gray", name: "Within the limits", shape: "wash" }]}
          note="Fraud is rare, so its number varies by the square root of itself. The verdict takes the window of 1, 2, 3, 5 or 7 days that is furthest from the usual number, and asks for 3.5 standard deviations. In 84 calm days of four simulated banks the furthest was 2.7."
          table=${historyTable(monitor, ["reports", "total"])}>
          <${History} monitor=${monitor} of=${["reports", "total"]} height=${170} tone=${outside(total) ? "alarm" : "blue"} />
        <//>
        <${Missed} payments=${details?.missed?.examples?.payments} number=${value("missed", "examples").value} old=${old} facts=${monitor.facts} />
      </div>
    </div>`;
}

/** The fraud of each day that is known by now, found and missed. */
function ByPaymentDay({ monitor }) {
  const { data, days, facts, history, day } = monitor;
  const alerted = history("found", "alerted");
  const missed = history("found", "missed");
  const usual = history("found", "alerted", "usual").map((one, place) => one + history("found", "missed", "usual")[place]);
  const top = around([...alerted.map((one, place) => one + missed[place]), ...usual], { floor: 0 });
  const last = Date.parse(days.at(-1));
  const isOpen = (one) => (last - Date.parse(one)) / 86_400_000 < LATE;
  return html`
    <${Figure} title="Fraud by the day of the payment"
      sub="Cards per day. Pale days still wait for reports, so their number grows."
      legend=${[{ tone: "blue", name: "Had an alert" }, { tone: "orange", name: "Missed" }, { tone: "gray", name: "Usual so soon after the payment", shape: "dashed" }]}
      note=${`A cardholder needs days to notice a theft. At the simulated bank four in ten thefts are unknown on the day after, and a quarter after a week. The dashed line is what the days before the ${before(facts)} had at the same age. A card counts once a day, because its owner reports all payments of a theft together.`}
      sources=${[SOURCES.dalpozzolo]}
      table=${() => ({ head: ["Day", "Had an alert", "Missed", "Usual"], numbers: [1, 2, 3], rows: days.map((one, place) => [dayShort(one), count(alerted[place]), count(missed[place]), decimal(usual[place])]).toReversed() })}>
      <${Plot} height=${254} label="Cards with reported fraud by the day of the payment" left=${36}
        x=${(range) => band(days, range, 3)} y=${(range) => linear(top, range)}
        yTicks=${{ format: count }} xTicks=${{ format: dayShort, space: 58 }}>
        ${(x, y, width, height) => html`
          ${days.map((one, place) => {
            const wide = Math.min(20, x.width);
            const left = x.middle(one) - wide / 2;
            const split = y(alerted[place]);
            const kind = isOpen(one) ? "faint" : "";
            return html`
              <g key=${one}>
                <${Bar} grows=${missed[place] ? "none" : "up"} tone="blue" kind=${kind} x=${left} width=${wide} y=${split} height=${height - split} />
                <${Bar} tone="orange" kind=${kind} x=${left} width=${wide} y=${y(alerted[place] + missed[place])} height=${Math.max(0, split - y(alerted[place] + missed[place]) - 2)} />
              </g>`;
          })}
          <${Line} tone="ink" kind="thin dashed" points=${days.map((one, place) => [x.middle(one), y(usual[place])])} />
          <${Cursor} at=${days.map(x.middle)} width=${width} height=${height} column=${x.step} label="Fraud by day"
            tip=${(place) => html`<${Tip} title=${dayLong(days[place])} rows=${[
              { tone: "blue", value: count(alerted[place]), name: "cards had an alert" },
              { tone: "orange", value: count(missed[place]), name: "were missed" },
              { tone: "gray", value: decimal(usual[place]), name: "in total are usual by now" },
            ]} note=${isOpen(days[place]) ? "More reports will come." : null} />`} />`}
      <//>
      ${data.days.at(-1) !== day && html`<p class="soft"><small>This chart always shows what is known today.</small></p>`}
    <//>`;
}

/** The points that stolen cards got per feature, now and on the days of the test. */
function GivenAway({ monitor }) {
  const { facts, subjects, value } = monitor;
  const rows = subjects("fraud_points")
    .map((name) => ({ name, ...value("fraud_points", name) }))
    .filter((row) => Number.isFinite(row.value))
    .toSorted((a, b) => a.value - a.usual - (b.value - b.usual));
  if (!rows.length) return null;
  const domain = around(rows.flatMap((row) => [row.value, row.usual, row.low, row.high]), { wanted: 5 });
  return html`
    <${Figure} title="What gives a stolen card away"
      sub="Mean points of the reported thefts of the last week. A feature that lost points no longer betrays the thieves."
      legend=${[{ tone: "orange", name: "Lost points", shape: "dot" }, { tone: "blue", name: "Last week", shape: "dot" }, { tone: "gray", name: `Days of the ${before(facts)}, with the range of chance`, shape: "dot" }]}
      note="Each theft counts once, however many payments it had. The range is 3.5 standard errors wide on each side. A feature left of its range says how the fraud changed, and so which new feature or rule would help."
      table=${() => ({ head: ["Feature", "Test days", "Last week", "Change"], numbers: [1, 2, 3], rows: rows.map((row) => [label(facts, row.name), signed(row.usual), signed(row.value), signed(row.value - row.usual)]) })}>
      <${Plot} height=${rows.length * 25 + 26} left=${186} right=${14} top=${2} label="Points of stolen cards by feature"
        x=${(range) => linear(domain, range)} y=${([bottom, top]) => band(rows.map((row) => row.name), [top, bottom], 6)}
        xTicks=${{ format: (value) => (value ? signed(value, 1) : "0"), space: 44 }}>
        ${(x, y, width, height) => html`
          <line class="axis" x1=${x(0)} x2=${x(0)} y2=${height} />
          ${rows.map((row) => {
            const middle = y.middle(row.name);
            const lost = row.value < row.low;
            return html`
              <g key=${row.name} tabindex="0" ...${withTip(() => html`<${Tip} title=${label(facts, row.name)} rows=${[
                { tone: lost ? "orange" : "blue", value: signed(row.value), name: "points in the last week" },
                { tone: "gray", value: signed(row.usual), name: `on the days of the ${before(facts)}` },
                { value: `${signed(row.low)} to ${signed(row.high)}`, name: "is chance" },
              ]} />`)}>
                <rect class="catch" x="-186" width=${width + 186} y=${y(row.name) - 3} height=${y.step} />
                <text class=${`tick ${lost ? "strong" : ""}`} x="-14" y=${middle} dy="0.32em" text-anchor="end">${label(facts, row.name)}</text>
                <rect class="area usual" x=${x(row.low)} width=${x(row.high) - x(row.low)} y=${middle - 5} height="10" rx="5" />
                <line class=${`line thin ${lost ? "orange" : "blue"}`} x1=${x(row.usual)} x2=${x(row.value)} y1=${middle} y2=${middle} opacity="0.5" />
                <${Dot} tone="gray" r="4.5" x=${x(row.usual)} y=${middle} />
                <${Dot} tone=${lost ? "orange" : "blue"} r="5" x=${x(row.value)} y=${middle} />
              </g>`;
          })}`}
      <//>
    <//>`;
}

/** Payments that a cardholder reported and the scorecard let pass, with what misled it. */
function Missed({ payments = [], number, old, facts }) {
  useEffect(toTarget, []); // the findings link to this part
  return html`
    <section class=${`card figure ${old ? "old" : ""}`} id="missed">
      <header><div>
        <h3>Missed payments</h3>
        <p class="soft">${number ? `${many(number, "payment")} of the last week. The largest of each card, up to eight.` : "None in the last week."}</p>
      </div></header>
      <div class="missed">
        ${payments.map((one) => {
          const up = one.reasons.filter((reason) => reason.points > 0).toSorted((a, b) => b.points - a.points).slice(0, 3);
          const down = one.reasons.filter((reason) => reason.points < 0).toSorted((a, b) => a.points - b.points).slice(0, 3);
          return html`
            <details key=${one.payment_id}>
              <summary>
                <b class="number">${euros(one.amount)}</b>
                <span>${down[0]?.text ?? one.card_id}</span>
                <small class="soft">score ${share(one.probability)}</small>
                <${Icon} name="right" size="12" />
              </summary>
              <p class="soft"><small>${moment(one.event_time)}, ${one.card_id}, payment <span class="mono">${one.payment_id}</span></small></p>
              ${settings.lab && html`<p><small><${To} href=${address("cardholder", { card: Number(one.card_id.split("-")[1]) })}>See four weeks of this card at the simulated bank<//></small></p>`}
              <div class="why">
                <div><b>Lowered the score</b><ul>${down.map((reason) => html`<li key=${reason.feature}><span class="number">${signed(reason.points)}</span><span>${reason.text}</span></li>`)}</ul></div>
                <div><b>Raised it</b><ul>${up.map((reason) => html`<li key=${reason.feature}><span class="number">${signed(reason.points)}</span><span>${reason.text}</span></li>`)}</ul></div>
              </div>
            </details>`;
        })}
      </div>
    </section>`;
}
