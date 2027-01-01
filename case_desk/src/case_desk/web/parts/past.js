// Closed cases that resemble this one, and the kind of fraud it belongs to.
import { html } from "../kit/dom.js";
import { count, dayShort, euros, many } from "../kit/format.js";
import { address } from "../kit/live.js";
import { Icon, Note, To } from "../kit/ui.js";
import { Lamp, NAMES, percent, range, said } from "../desk.js";
import { SOURCES } from "../sources.js";

const TOLD = {
  cardholder: "the cardholder reported it",
  analyst: "an analyst decided",
  silence: "nobody reported it within a week",
};

export function Past({ data }) {
  const { similar, pattern, thumb, record } = data;
  return html`
    <section class="card" id="past">
      <header><h2>Past cases like this</h2>
        ${similar && html`<p class="soft">The ${similar.count} closed alerts of other cards whose reasons come closest to these.</p>`}</header>
      ${similar
        ? html`
          <figure class="squares">
            <div aria-hidden="true">${Array.from({ length: similar.count }, (_, place) => html`<i key=${place} class=${place < similar.fraud ? "orange" : "gray"} />`)}</div>
            <figcaption><b>${similar.fraud} of ${similar.count} were fraud.</b> With so few cases, the share can lie anywhere from ${range(similar.range)}.</figcaption>
          </figure>
          <ol class="twins">${similar.closest.map((one) => html`<${Twin} key=${one.payment_id} one=${one} />`)}</ol>
          ${similar.exception && html`
            <h3>The closest one that ended ${similar.exception.is_fraud ? "as fraud" : "without fraud"}</h3>
            <ol class="twins"><${Twin} one=${similar.exception} /></ol>`}`
        : html`<p class="soft">The comparison comes with the case analysis, which needs up to a minute after an alert. Payments without an alert have none.</p>`}
      ${(thumb || pattern) && html`
        <div class="belongs">
          ${pattern && html`
            <p><${Icon} name="pattern" size="16" /><span>Resembles the pattern <${To} href=${address("patterns", { pattern: pattern.number })}><b>${pattern.name}</b><//>, which has ${many(pattern.payments, "reported payment")} on ${many(pattern.cards, "card")} in four weeks${pattern.is_growing ? ", and it grows" : ""}.
              ${record.pattern && html` Of ${count(record.pattern.alerts)} closed alerts of this kind, ${count(record.pattern.fraud)} were fraud.`}</span></p>`}
          ${thumb && html`
            <p><${Icon} name="bookmark" size="16" /><span>Rule of thumb: <b>${thumb.text}.</b> On later days, ${count(thumb.high)} of ${count(thumb.payments)} such payments had a high score.</span></p>`}
        </div>`}
      <${Note} sources=${[SOURCES.aamodt, SOURCES.neighbours, SOURCES.anchors, SOURCES.wilson]}>
        Two cases are close if each detail adds about the same points to both. In a test on closed cases, the score itself was the better estimate of fraud than its neighbours,
        so read these cases as examples. They show what analysts found behind such reasons before. The case with the other ending shows what to look for.
      <//>
    </section>`;
}

function Twin({ one }) {
  return html`
    <li class="twin">
      <span class=${`pill ${one.is_fraud ? "orange-pill" : ""}`} title=${TOLD[one.told_by]}>${one.is_fraud ? "Fraud" : "No fraud"}</span>
      <div>
        <${To} href=${address("", { case: one.payment_id })}><b>${euros(one.amount)}</b> for ${said(one.category)}<//><span class="soft">, ${one.country}, ${dayShort(one.event_time)} <${Lamp} level=${one.level} /> ${percent(one.probability)}</span>
        <small class="soft">${one.reason}. ${TOLD[one.told_by][0].toUpperCase() + TOLD[one.told_by].slice(1)}.</small>
      </div>
      <ul class="differs">${one.differs.slice(0, 3).map((part) => html`
        <li key=${part.feature} title=${`${part.here} here, ${part.there} there`}><span>${NAMES[part.feature]}</span> <b>${part.there}</b></li>`)}
        ${!one.differs.length && html`<li>No notable difference</li>`}</ul>
    </li>`;
}
