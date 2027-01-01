// Does it score as before? Alerts, the distribution of the scores, and what moved them.
import { html } from "../kit/dom.js";
import { count, decimal, euros, share, signed } from "../kit/format.js";
import { address, useData, useRoute } from "../kit/live.js";
import { Bar, Dot, Plot, Tip, withTip } from "../kit/plot.js";
import { band, linear, logarithmic } from "../kit/scales.js";
import { Card, Fact, Figure, To } from "../kit/ui.js";
import { barNames, DayHead, DayStrip, Findings, History, historyTable, label, Monitored, outside } from "../monitor.js";
import { SOURCES } from "../sources.js";

const perThousand = (value) => decimal(value * 1000);

export const Score = () => html`<${Monitored}>${(monitor) => html`<${Page} monitor=${monitor} />`}<//>`;

function Page({ monitor }) {
  const { value, data, index, day } = monitor;
  const { data: details, old } = useData(`/api/days/${day}`);
  const payments = data.payments[index];
  const alerts = value("score", "alerts");
  const estimate = value("estimate", "precision");
  const cost = value("score", "review_cost");
  return html`
    <${DayHead} monitor=${monitor} title="Does it score as before?">
      How many alerts the scorecard raises, how its scores are spread, and which features moved them.
    <//>
    <${DayStrip} monitor=${monitor} areas=${["score"]} />
    <${Findings} monitor=${monitor} area="score" fine="The number of alerts is within its limits." />
    <${Card}>
      <div class="facts flat">
        <${Fact} name="Alerts on this day" value=${count(alerts.value * payments)} sub=${`${count(alerts.usual * payments)} are usual for as many payments`} />
        <${Fact} name="Alerts that are fraud, by the scores" value=${share(estimate.value)} sub=${`${share(estimate.usual)} is usual`} />
        <${Fact} name="Cost of a review" value=${euros(cost.value)} sub=${cost.value === cost.usual ? "as on the days of the test" : `${euros(cost.usual)} on the days of the test`} />
      </div>
    <//>
    <div class="two even">
      <${Figure} title="Alerts per 1,000 payments"
        legend=${[{ tone: outside(alerts) ? "alarm" : "blue", name: "Measured", shape: "line" }, { tone: "gray", name: "Usual", shape: "dashed" }, { tone: "gray", name: "Within the limits", shape: "wash" }]}
        note="The scorecard raises an alert if the expected loss of a payment is above the cost of its review. The limits are 0.4 and 2 times the usual number, wide enough for weekends and strict enough for the day on which a team can no longer read all alerts."
        sources=${[SOURCES.dalpozzolo]}
        table=${historyTable(monitor, ["score", "alerts"], { write: perThousand })}>
        <${History} monitor=${monitor} of=${["score", "alerts"]} height=${220} write=${perThousand} tone=${outside(alerts) ? "alarm" : "blue"} />
      <//>
      <${Spread} monitor=${monitor} now=${details?.shares?.fraud_probability?.now} old=${old} />
    </div>
    <${Movers} monitor=${monitor} />`;
}

/** Payments per score, then and now. The axis is logarithmic: high scores are rare. */
function Spread({ monitor, now, old }) {
  const { facts } = monitor;
  const usual = facts.shares.fraud_probability.usual;
  const names = barNames(facts, "fraud_probability");
  const rows = names.map((name, place) => ({ name, was: usual[place], is: now?.[place] })).toReversed();
  const least = 0.00001;
  return html`
    <${Figure} title="Payments by their probability of fraud" kind=${old ? "old" : ""}
      sub="A dot to the right of its gray one means more payments with this score than usual."
      legend=${[{ tone: "blue", name: "On this day", shape: "dot" }, { tone: "gray", name: "On the days of the test", shape: "dot" }]}
      note="A shift of the scores is often the first sign of any change, because every feature takes part in them. An experiment with many kinds of shift came to the same result for the outputs of a classifier."
      sources=${[{ name: "Rabanser et al., Failing Loudly", url: "https://arxiv.org/abs/1810.11953" }]}
      table=${() => ({ head: ["Probability", "Test days", "This day"], numbers: [1, 2], rows: rows.map((row) => [row.name, share(row.was), share(row.is)]) })}>
      <${Plot} height=${220} left=${104} right=${18} top=${6} label="Payments by score"
        x=${(range) => logarithmic([least, 1], range)} y=${([bottom, top]) => band(rows.map((row) => row.name), [top, bottom], 4)}
        xTicks=${{ format: (value) => share(value), space: 48 }}>
        ${(x, y, width) => rows.map((row) => {
          const middle = y.middle(row.name);
          return html`
            <g key=${row.name} tabindex="0" ...${withTip(() => html`<${Tip} title=${`Probability ${row.name.toLowerCase()}`} rows=${[
              { tone: "blue", value: share(row.is), name: "of the payments on this day" },
              { tone: "gray", value: share(row.was), name: "on the days of the test" },
              row.was > 0 && { value: `${decimal(row.is / row.was)}×`, name: "as many as usual" },
            ]} />`)}>
              <rect class="catch" x="-100" width=${width + 100} y=${y(row.name)} height=${y.width} />
              <line class="grid" x2=${width} y1=${middle} y2=${middle} />
              <text class="tick" x="-10" y=${middle} dy="0.32em" text-anchor="end">${row.name}</text>
              ${row.is > 0 && row.was > 0 && html`<line class="line blue thin" x1=${x(row.was)} x2=${x(row.is)} y1=${middle} y2=${middle} opacity="0.5" />`}
              <${Dot} tone="gray" r="5" x=${x(Math.max(least, row.was))} y=${middle} />
              ${row.is !== undefined && html`<${Dot} tone="blue" r="5" x=${x(Math.max(least, row.is))} y=${middle} />`}
            </g>`;
        })}
      <//>
    <//>`;
}

/** The change of the mean points of each feature. Together they are the change of the score. */
function Movers({ monitor }) {
  const { facts, subjects, value } = monitor;
  const { query } = useRoute();
  const rows = subjects("points")
    .map((name) => ({ name, now: value("points", name).value, was: value("points", name).usual }))
    .map((row) => ({ ...row, change: row.now - row.was }))
    .toSorted((a, b) => Math.abs(b.change) - Math.abs(a.change));
  const most = Math.max(0.3, ...rows.map((row) => Math.abs(row.change)));
  const total = rows.reduce((sum, row) => sum + row.change, 0);
  const shown = rows.filter((row) => Math.abs(row.change) >= 0.005 || row.name === query.feature);
  return html`
    <${Figure} title="What moved the scores"
      sub=${`An average payment has ${signed(total)} points compared with the days of the test. These features gave or took them.`}
      legend=${[{ tone: "orange", name: "More points, a higher risk" }, { tone: "green", name: "Fewer points" }]}
      note="The scorecard adds up points, so the change of a score has exact parts and no estimate is needed. One point more multiplies the odds of fraud by 2.7."
      table=${() => ({ head: ["Feature", "Test days", "This day", "Change"], numbers: [1, 2, 3], rows: rows.map((row) => [label(facts, row.name), signed(row.was), signed(row.now), signed(row.change)]) })}>
      ${shown.length === 0
        ? html`<p class="soft">No feature gives other points than usual.</p>`
        : html`
          <${Plot} height=${shown.length * 28 + 26} left=${190} right=${16} top=${2} label="Change of the points by feature"
            x=${(range) => linear([-most, most], range)} y=${([bottom, top]) => band(shown.map((row) => row.name), [top, bottom], 10)}
            xTicks=${{ format: (value) => signed(value, 1), space: 60 }}>
            ${(x, y, width, height) => html`
              <line class="axis" x1=${x(0)} x2=${x(0)} y2=${height} />
              ${shown.map(({ name, now, was, change }) => {
                const up = change > 0;
                const size = Math.abs(x(change) - x(0));
                return html`
                  <g key=${name} tabindex="0" ...${withTip(() => html`<${Tip} title=${label(facts, name)} rows=${[
                    { tone: up ? "orange" : "green", value: signed(change), name: "points more or fewer than usual" },
                    { value: signed(now), name: "on this day" }, { value: signed(was), name: "on the days of the test" },
                  ]} />`)}>
                    <rect class="catch" x="-190" width=${width + 190} y=${y(name) - 5} height=${y.step} />
                    <text class="tick" x="-14" y=${y.middle(name)} dy="0.32em" text-anchor="end">${label(facts, name)}</text>
                    <${Bar} tone=${up ? "orange" : "green"} grows=${up ? "right" : "left"} x=${up ? x(0) : x(change)} width=${size} y=${y(name)} height=${Math.min(16, y.width)} />
                    <text class="tick strong" x=${x(change) + (up ? 6 : -6)} y=${y.middle(name)} dy="0.32em" text-anchor=${up ? "start" : "end"}>${signed(change)}</text>
                  </g>`;
              })}`}
          <//>`}
      <p class="soft"><small>The page <${To} href=${address("inputs")}>Inputs<//> shows which values the payments moved to.</small></p>
    <//>`;
}
