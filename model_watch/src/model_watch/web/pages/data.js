// Is the data whole? Eight checks, each with its history, and the shops behind a failure.
import { html } from "../kit/dom.js";
import { euros, many, share } from "../kit/format.js";
import { address, useData, useRoute } from "../kit/live.js";
import { Spark } from "../kit/plot.js";
import { Card, Figure, State, To } from "../kit/ui.js";
import { before, CHECKS, DayHead, DayStrip, Findings, History, historyTable, Monitored, outside } from "../monitor.js";
import { SOURCES } from "../sources.js";

const HOW = {
  payments: () => "Passes with at least 70% of the usual number of payments in a day.",
  unusual_amounts: (facts) => `Counts amounts above ${euros(facts.largest_amount)}. On the days of the ${before(facts)} one payment in a thousand was larger.`,
  unknown_channels: () => "Looks for names in the field channel that the scorecard was not trained with. One is too many.",
  unknown_categories: () => "Looks for names in the field category that the scorecard was not trained with. One is too many.",
  without_device: (facts) => `A few devices are always missing (${share(facts.without_device)}), because some browsers hide them. Half as many again are too many.`,
  repeated_payments: () => "Counts payments whose payment_id came before on the same day.",
  silent_shops: (facts) => `Counts shops that sent the device on the days of the ${before(facts)} and now leave it out of four in five online payments.`,
  shops_in_cents: () => "Counts shops whose typical amount is more than 30 times the usual one. A factor of 100 means cents in place of euros.",
};
// The check that names the shops behind another one.
const SHOPS_OF = {
  silent_shops: "silent_shops",
  without_device: "silent_shops",
  shops_in_cents: "shops_in_cents",
  unusual_amounts: "shops_in_cents",
};
const BY_EVIDENTLY = new Set(["payments", "unusual_amounts", "unknown_channels", "unknown_categories", "without_device"]);

export const Data = () => html`<${Monitored}>${(monitor) => html`<${Page} monitor=${monitor} />`}<//>`;

function Page({ monitor }) {
  const { value, history, index, facts, day } = monitor;
  const { query } = useRoute();
  const { data: details } = useData(`/api/days/${day}`);
  const names = Object.keys(CHECKS);
  const failed = names.filter((name) => outside(value("data", name)));
  const chosen = CHECKS[query.check] ? query.check : (failed[0] ?? "payments");
  const about = SHOPS_OF[chosen];
  const shops = details?.data?.[about]?.shops ?? [];
  return html`
    <${DayHead} monitor=${monitor} title="Is the data whole?">
      A scorecard cannot tell a broken message from a strange payment. These checks can, and they come first.
    <//>
    <${DayStrip} monitor=${monitor} areas=${["data"]} />
    <${Findings} monitor=${monitor} area="data" fine=${`All ${names.length} checks passed on this day.`} />
    <div class="two">
      <${Figure} title="Checks" sub="Red is outside its limit. A click shows the history."
        note="Evidently tests the first five checks on the payments of the day. The others compare each shop with its own past in SQL, because a fault of one gateway disappears in the average of all shops."
        sources=${[SOURCES.evidently, SOURCES.gate]}
        table=${() => ({ head: ["Check", "Measured", "Usual"], numbers: [1, 2], rows: names.map((name) => [CHECKS[name].name, CHECKS[name].write(value("data", name).value), CHECKS[name].write(value("data", name).usual)]) })}>
        <div class="ranking">
          ${names.map((name) => {
            const one = value("data", name);
            const bad = outside(one);
            return html`
              <${To} key=${name} href=${address("data", { check: name })} replace aria-current=${name === chosen}
                     style=${{ gridTemplateColumns: "18px minmax(0, 1fr) 70px 64px" }}>
                <${State} state=${bad ? "alarm" : "ok"} />
                <span>${CHECKS[name].name}</span>
                <${Spark} values=${history("data", name)} picked=${index} width="70" tone=${bad ? "alarm" : "blue"} />
                <b class="number">${CHECKS[name].write(one.value)}</b>
              <//>`;
          })}
        </div>
      <//>
      <div class="sticky stack">
        <${Figure} title=${CHECKS[chosen].name} sub=${HOW[chosen](facts)}
          legend=${[{ tone: outside(value("data", chosen)) ? "alarm" : "blue", name: "Measured", shape: "line" }, { tone: "gray", name: "Usual", shape: "dashed" }, { tone: "gray", name: "Within the limits", shape: "wash" }]}
          table=${historyTable(monitor, ["data", chosen], { write: CHECKS[chosen].write })}>
          <${History} monitor=${monitor} of=${["data", chosen]} height=${230} tone=${outside(value("data", chosen)) ? "alarm" : "blue"} write=${CHECKS[chosen].write} />
          ${BY_EVIDENTLY.has(chosen) && html`<p class="soft"><small>Tested by Evidently.</small></p>`}
        <//>
        ${shops.length > 0 && html`
          <${Card}>
            <h3>${CHECKS[about].name}: ${value("data", about).value > shops.length ? `the ${shops.length} busiest` : many(shops.length, "shop")}</h3>
            <p class="soft">Ask the payment gateway which release or contract they have in common.</p>
            <p class="mono shops">${shops.join("  ")}</p>
          <//>`}
      </div>
    </div>`;
}
