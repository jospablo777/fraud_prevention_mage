// The numbers behind a case, for whoever builds or checks the model.
import { html } from "../kit/dom.js";
import { count, decimal, signed } from "../kit/format.js";
import { Icon, Note } from "../kit/ui.js";
import { NAMES, percent, places, points, said } from "../desk.js";
import { SOURCES } from "../sources.js";
import { Scale } from "./score.js";

export function Inside({ data, onOpen }) {
  const { score, second, versions, similar, pairs, payment } = data;
  const base = Math.log(score.base / 100 / (1 - score.base / 100));
  const sum = data.details.reduce((total, one) => total + one.log_odds, base);
  const digits = places(data.details.map((one) => one.points));
  return html`
    <details class="card inside" id="specialists" onToggle=${(event) => event.currentTarget.open && onOpen("numbers")}>
      <summary><h2>For specialists</h2><span class="soft">The numbers behind this case</span><${Icon} name="down" size="14" /></summary>
      <div class="columns" style=${{ "--least": "300px" }}>
        <div>
          <h3>What the scorecard adds up</h3>
          <div class="scroll" tabindex="0"><table><thead><tr><th>Detail</th><th class="number">Log-odds</th><th class="number">Points</th><th class="number">Second model</th></tr></thead><tbody>
            <tr><td>Base</td><td class="number">${signed(base, 3)}</td><td class="number">${decimal(score.base, 3)}%</td><td /></tr>
            ${data.details.map((one) => html`<tr key=${one.feature}><td>${NAMES[one.feature]}</td><td class="number">${signed(one.log_odds, 3)}</td><td class="number">${points(one.points, digits)}</td><td class="number soft">${second ? points(second.points[one.feature], digits) : "–"}</td></tr>`)}
            <tr><td><b>Sum</b></td><td class="number"><b>${signed(sum, 3)}</b></td><td class="number"><b>${percent(score.probability)}</b></td><td class="number soft">${second ? percent(second.probability) : "–"}</td></tr>
          </tbody></table></div>
        </div>
        <div class="stack">
          <div><h3>Eight versions of the scorecard</h3>
            <ul class="version-list">${versions.map((one, place) => html`<li key=${place}><small class="soft">${place + 1}</small><${Scale} now=${one} ticks=${false} /><b class="number">${percent(one)}</b></li>`)}</ul>
            <p class="soft"><small>Each was fitted on another sample of the same days. Their spread shows how much the sample matters. It is no range of error: the second model lies outside of it in 7 of 10 cases.</small></p></div>
          <div><h3>Pairs</h3>
            <table><thead><tr><th>Two details together</th><th class="number">Log-odds</th><th class="number">Points</th></tr></thead><tbody>
              ${pairs.map((one) => html`<tr key=${one.features.join()}><td>${NAMES[one.features[0]]} × ${NAMES[one.features[1]].toLowerCase()}</td><td class="number">${signed(one.log_odds, 3)}</td><td class="number">${points(one.points, 2)}</td></tr>`)}</tbody></table></div>
          <dl class="small-facts">
            ${similar && html`<dt>Mean score of the ${similar.count} similar cases</dt><dd>${percent(similar.probability)}</dd>`}
            <dt>Version of the scorecard</dt><dd>${score.version}${!score.is_current && " (an older one)"}</dd>
            <dt>Payment, device</dt><dd><code>${payment.payment_id}</code> <code>${payment.device_id ?? "none"}</code></dd>
            <dt>Cost of a review, fee of a fraud</dt><dd>€${count(score.review_cost)}, €${count(score.fraud_fee)}</dd>
          </dl>
        </div>
      </div>
      <${Note} sources=${[SOURCES.ebm, SOURCES.shapley, SOURCES.marx]}>
        The log-odds are the numbers that the scorecard adds. The points of a detail depend on where the others are, because the same log-odds move a probability of 50% more than one of 1%.
        For a payment for ${said(payment.category)}, the tables of the model decide each number, and no other value is hidden behind them.
      <//>
    </details>`;
}
