// Designs a rule and tests it on the payments of the last weeks.
import { html, useState } from "../kit/dom.js";
import { ago, count, day, dayShort, decimal, euros, many, share } from "../kit/format.js";
import { address, ask, reload, useChoice, useData } from "../kit/live.js";
import { Plot, Tip, withTip } from "../kit/plot.js";
import { around, band, linear } from "../kit/scales.js";
import { Button, Empty, Field, Icon, Legend, Note, say, To, Waiting } from "../kit/ui.js";
import { CHOICES, isText, LADDERS, Lamp, likely, NAMES, Options, percent, range, said, useAnswer, useSettled } from "../desk.js";
import { SOURCES } from "../sources.js";
import { Distribution } from "./why.js";

const MOST = 4;
const EXAMPLE = [{ feature: "times_usual_amount", sign: ">=", value: 4 }]; // while there are no suggestions
const worthOf = (amount, fraud, payments, cost) => amount + fraud * cost.fraud_fee - payments * cost.review_cost;
// The search used the first two weeks. `holds` asks the same of the two weeks after them.
const GROUPS = [
  { name: "review", title: "Pay for their reviews", says: "The fraud they find is worth more than the reviews cost.",
    counts: (one) => [one.fraud, one.payments], holds: (one, cost) => worthOf(one.amount, one.fraud, one.payments, cost) > 0 },
  { name: "sure", title: "Few false alarms", says: "More than half of what they flag is fraud.",
    counts: (one) => [one.fraud, one.payments], holds: (one) => one.fraud > one.payments / 2 },
  { name: "missed", title: "Find what has no alert", says: "Fraud that the scorecard and the rule for bots let pass.",
    counts: (one) => [one.new_fraud, one.new_payments], holds: (one, cost) => worthOf(one.new_amount, one.new_fraud, one.new_payments, cost) > 0 },
];

export function Rules({ start }) {
  const { data: facts, error } = useData("/api/facts/rules");
  const { data: usual } = useData("/api/facts/usual");
  const [conditions, setConditions] = useState(start ?? null);
  if (!facts) return html`<${Waiting} error=${error} url="/api/facts/rules" />`;
  const groups = facts.content && GROUPS.map((group) => ({
    ...group,
    rules: facts.content.questions[group.name].rules
      .map((one) => ({ ...one, holds: group.holds(one.tested, facts.content) }))
      .toSorted((a, b) => b.holds - a.holds),
  }));
  const rule = conditions ?? groups?.[0].rules[0]?.conditions ?? EXAMPLE;
  return html`
    <div class="designer">
      <section class="card starts">
        <h2>Start from a rule</h2>
        <p class="soft">${groups ? "Found in two weeks of payments. The numbers are from the two weeks after them." : `Suggestions ${COME}`}</p>
        ${groups?.map(({ name, title, says, counts, rules }) => html`
          <div key=${name}><h3>${title}</h3><p class="soft"><small>${says}</small></p>
            ${rules.length
              ? html`<ul>${rules.map((one) => html`
                  <li key=${one.text}><button type="button" aria-pressed=${JSON.stringify(one.conditions) === JSON.stringify(rule)} onClick=${() => setConditions(one.conditions)}>
                    <span>${one.text}</span><small class="soft">${ofThem(counts(one.tested))} were fraud${!one.holds && `, before that ${ofThem(counts(one.found))}`}</small>
                    ${!one.holds && html`<span class="pill">Stopped working</span>`}</button></li>`)}</ul>`
              : html`<p><small>No rule on these details pays for its reviews. Each of them would flag thousands of genuine payments.</small></p>`}</div>`)}
      </section>
      <div class="stack">
        <${Editor} rule=${rule} bars=${usual?.content} onChange=${setConditions} />
        <${Tested} rule=${rule} />
        <${Proposed} onOpen=${setConditions} />
      </div>
    </div>`;
}

const ofThem = ([fraud, payments]) => `${count(fraud)} of ${count(payments)}`;

function Editor({ rule, bars, onChange }) {
  const change = (place, set) => onChange(rule.map((one, index) => (index === place ? { ...one, ...set } : one)));
  const add = (feature) => onChange([...rule, isText(feature)
    ? { feature, sign: "=", value: CHOICES[feature][0] }
    : { feature, sign: ">=", value: LADDERS[feature][Math.floor(LADDERS[feature].length / 2)].value }]);
  return html`
    <section class="card">
      <h2>Conditions</h2>
      <p class="soft">A rule flags a payment if all of them hold.</p>
      ${bars && html`<${Legend} items=${[{ tone: "orange", name: "Reported fraud" }, { tone: "gray", name: "Other payments" }, { tone: "blue", name: "Inside the condition", shape: "wash" }]} />`}
      <div class="conditions">${rule.map((one, place) => html`
        <${Condition} key=${one.feature + one.sign} one=${one} bars=${bars} onChange=${(set) => change(place, set)}
          onDrop=${rule.length > 1 ? () => onChange(rule.filter((_, index) => index !== place)) : null} />`)}</div>
      ${rule.length < MOST && html`
        <select aria-label="Add a condition" value="" onChange=${(event) => event.target.value && add(event.target.value)}>
          <option value="">Add a condition …</option><${Options} without=${rule.map((one) => one.feature)} /></select>`}
      <${Note} sources=${[SOURCES.milo]}>
        The charts show where a detail separates reported fraud from other payments, and the shaded part is what the condition lets through.
        In a study with eight fraud experts, a system that suggested changes cut the time to refine a rule from 4 or 5 minutes to 50 seconds, and the rules made fewer errors.
      <//>
    </section>`;
}

function Condition({ one, bars, onChange, onDrop }) {
  const { feature, sign, value } = one;
  const ladder = LADDERS[feature];
  const names = bars?.names[feature];
  const place = isText(feature) ? 0 : ladder.reduce((best, step, index) => (Math.abs(step.value - value) < Math.abs(ladder[best].value - value) ? index : best), 0);
  const extra = bars?.with_missing.includes(feature) ? 1 : 0;
  // A bar is inside if its middle fulfils the condition.
  const isIn = (index) => {
    if (names) return names[index] === value;
    if (index < extra) return false;
    const edges = bars.edges[feature];
    const at = index - extra;
    const low = at === 0 ? 0 : edges[at - 1];
    return sign === ">=" ? low >= value - 1e-9 : low < value - 1e-9;
  };
  return html`
    <div class="condition">
      <div class="row spread"><b>${NAMES[feature]}</b>
        ${onDrop && html`<button type="button" class="button quiet small only-icon" title="Remove" aria-label=${`Remove ${NAMES[feature].toLowerCase()}`} onClick=${onDrop}><${Icon} name="close" size="12" /></button>`}</div>
      ${isText(feature)
        ? html`<select value=${value} aria-label=${NAMES[feature]} onChange=${(event) => onChange({ value: event.target.value })}>${CHOICES[feature].map((name) => html`<option key=${name} value=${name}>${said(name)}</option>`)}</select>`
        : html`
          <div class="row wrap"><select class="sign" value=${sign} aria-label="Above or below" onChange=${(event) => onChange({ sign: event.target.value })}>
              <option value=">=">at least</option><option value="<">less than</option></select>
            <b class="number">${value > 0 && value < 0.01 ? "new" : ladder[place].text}</b></div>
          <input type="range" min="0" max=${ladder.length - 1} step="1" value=${place} aria-label=${`${NAMES[feature]}, limit`} aria-valuetext=${ladder[place].text}
            style=${{ "--part": `${(100 * place) / (ladder.length - 1)}%` }} onInput=${(event) => onChange({ value: ladder[Number(event.target.value)].value })} />`}
      ${bars && !names && html`<${Distribution} feature=${feature} bars=${bars} height=${118} shade=${isIn} legend=${false} />`}
    </div>`;
}

const WHAT = [
  { tone: "orange", name: "Reported fraud" },
  { tone: "gray", name: "Other payments" },
  { tone: "gray", name: "Still open", shape: "faint" },
];

function Tested({ rule }) {
  const settled = useSettled(rule);
  const { data, error, old } = useAnswer("/api/rules/test", { conditions: settled });
  if (error) return html`<section class="card"><p class="problem"><${Icon} name="alarm" />${error.message}</p></section>`;
  if (!data) return html`<${Waiting} />`;
  const closed = data.days.filter((one) => one.is_closed);
  const sum = (name) => closed.reduce((total, one) => total + one[name], 0);
  const [payments, fraud, amount] = [sum("payments"), sum("fraud"), sum("amount")];
  const [fresh, freshFraud, freshAmount] = [sum("new_payments"), sum("new_fraud"), sum("new_amount")];
  const worth = (money, found, reviews) => worthOf(money, found, reviews, data);
  const days = new Set(closed.map((one) => one.day)).size || 1;
  return html`
    <section class=${`card tested ${old || settled !== rule ? "old" : ""}`} aria-live="polite">
      <h2>${data.text}</h2>
      ${payments === 0
        ? html`<p>No payment of the last weeks fulfils this rule.</p>`
        : html`
          <div class="facts">
            <${Measure} name="Flags" value=${count(payments)} sub=${`${decimal(payments / days)} payments a day, of ${days} closed days`} />
            <${Measure} name="Right" value=${share(fraud / payments, fraud / payments < 0.1 ? 1 : 0)} sub=${`${count(fraud)} were reported as fraud, ${range(likely(fraud, payments))} is likely`} />
            <${Measure} name="Of all reported fraud" value=${share(fraud / Math.max(1, data.of_fraud.payments), 0)} sub=${`${count(fraud)} of ${count(data.of_fraud.payments)} payments`} />
            <${Measure} name="Worth of the reviews" value=${money(worth(amount, fraud, payments))} tone=${worth(amount, fraud, payments) > 0 ? "good" : "bad"} sub=${`€${count(data.review_cost)} per review, fraud and its €${count(data.fraud_fee)} fee saved`} />
          </div>
          <p class="fresh"><${Icon} name="bell" size="16" /><span>${fresh === 0
            ? "All of these payments already had an alert."
            : html`<b>${count(fresh)}</b> of them had no alert, and <b>${count(freshFraud)}</b> of those ${freshFraud === 1 ? "was" : "were"} fraud. Their reviews would ${worth(freshAmount, freshFraud, fresh) > 0 ? html`earn <b>${money(worth(freshAmount, freshFraud, fresh))}</b>` : html`cost <b>${money(-worth(freshAmount, freshFraud, fresh))}</b> more than they save`}.`}</span></p>
          <${Legend} items=${WHAT} />
          <${Days} days=${data.days} />
          <${Examples} rows=${data.examples} />`}
      <${Propose} rule=${rule} isReady=${!old && settled === rule} />
      <${Note} sources=${[SOURCES.duckdb]}>
        Each change asks the table with the scored payments of the last 30 days. A payment counts once it is a week old. A quarter of the fraud is reported later or never, so the rule is a little better than these numbers.
      <//>
    </section>`;
}

const money = (value) => (value < 0 ? "−" : "") + euros(Math.abs(Math.round(value)));
const Measure = ({ name, value, sub, tone = "" }) => html`<div class=${`fact ${tone}`}><span class="soft">${name}</span><strong>${value}</strong><small>${sub}</small></div>`;

/** What the rule flags per day. The last days can still get reports. */
function Days({ days }) {
  const names = [...new Set(days.map((one) => one.day))];
  const of = (name) => days.filter((one) => one.day === name).reduce((all, one) => ({
    fraud: all.fraud + one.fraud, other: all.other + (one.is_closed ? one.payments - one.fraud : 0), open: all.open + (one.is_closed ? 0 : one.payments - one.fraud),
  }), { fraud: 0, other: 0, open: 0 });
  const rows = names.map((name) => ({ name, ...of(name) }));
  return html`
    <${Plot} height=${150} left=${36} right=${4} top=${8} bottom=${22} label="Payments that the rule flags per day"
      x=${(pixels) => band(names, pixels, 3)} y=${(pixels) => linear(around(rows.map((one) => one.fraud + one.other + one.open), { floor: 0, wanted: 3 }), pixels)}
      yTicks=${{ format: count, wanted: 3 }} xTicks=${{ format: dayShort, space: 54 }}>
      ${(x, y, width, height) => rows.map((one) => {
        const stack = [["orange", one.fraud, ""], ["gray", one.other, ""], ["gray", one.open, "faint"]];
        let base = 0;
        return html`<g key=${one.name} tabindex="0" ...${withTip(() => html`<${Tip} title=${day(one.name)} rows=${[
            { tone: "orange", value: count(one.fraud), name: "reported as fraud" }, one.other && { tone: "gray", value: count(one.other), name: "others" }, one.open && { tone: "gray", value: count(one.open), name: "still open" }]} />`)}>
          <rect class="slot" x=${x(one.name)} width=${x.width} height=${height} />
          ${stack.map(([tone, value, kind], place) => {
            if (!value) return null;
            const top = y(base + value);
            const bar = html`<rect key=${place} class=${`bar ${tone} ${kind}`} x=${x(one.name)} width=${x.width} y=${top + 0.5} height=${Math.max(0, y(base) - top - 1)} rx="1.5" />`;
            base += value;
            return bar;
          })}</g>`;
      })}
    <//>`;
}

function Examples({ rows }) {
  if (!rows.length) return null;
  const list = (isFraud) => rows.filter((one) => one.is_fraud === isFraud);
  const Part = ({ title, rows: some }) => html`
    <div><h3>${title}</h3>${some.length
      ? html`<ul class="links-of">${some.map((one) => html`<li key=${one.payment_id}><${To} href=${address("", { case: one.payment_id, view: null })}><${Lamp} level=${one.probability >= 0.5 ? "high" : one.probability >= 0.05 ? "medium" : "low"} /><b>${euros(one.amount)}</b><span>${percent(one.probability)}</span><small class="soft">${said(one.category)}, ${one.country}</small><//></li>`)}</ul>`
      : html`<p class="soft">None</p>`}</div>`;
  return html`<div class="columns" style=${{ "--least": "220px" }}><${Part} title="The largest it catches" rows=${list(true)} /><${Part} title="The largest false alarms" rows=${list(false)} /></div>`;
}

function Propose({ rule, isReady }) {
  const [analyst, setAnalyst] = useChoice("analyst", "");
  const [note, setNote] = useState("");
  const [open, setOpen] = useState(false);
  const send = async () => {
    if (!analyst.trim()) return say("Write your name first", "watch");
    await ask("/api/rules", { method: "POST", body: { conditions: rule, note, analyst: analyst.trim() } });
    await reload("/api/rules");
    say("The proposal is in the list below");
    setOpen(false);
    setNote("");
  };
  if (!open) return html`<div class="row"><${Button} icon="send" kind="main" disabled=${!isReady} action=${() => setOpen(true)}>Propose this rule<//><small class="soft">A proposal changes nothing. Somebody has to add the rule to the stream.</small></div>`;
  return html`
    <form class="stack propose" onSubmit=${(event) => event.preventDefault()}>
      <${Field} name="Why"><textarea rows="2" maxlength="1000" value=${note} onInput=${(event) => setNote(event.target.value)} /><//>
      <div class="row wrap"><input type="text" placeholder="Your name" aria-label="Your name" maxlength="60" value=${analyst} onInput=${(event) => setAnalyst(event.target.value)} />
        <${Button} kind="main" action=${send}>Propose<//><${Button} kind="quiet" action=${() => setOpen(false)}>Cancel<//></div>
    </form>`;
}

function Proposed({ onOpen }) {
  const { data } = useData("/api/rules");
  if (!data?.length) return null;
  const withdraw = async (id) => {
    await ask(`/api/rules/${id}`, { method: "DELETE" });
    await reload("/api/rules");
    say("Withdrawn");
  };
  return html`
    <section class="card"><h2>Proposed rules</h2>
      <ul class="proposed">${data.map((one) => {
        const closed = one.tested.days.filter((row) => row.is_closed);
        const [flagged, fraud] = ["payments", "fraud"].map((name) => closed.reduce((sum, row) => sum + row[name], 0));
        return html`
          <li key=${one.rule_id}><div><b>${one.tested.text}</b>${one.note && html`<q>${one.note}</q>`}
              <small class="soft">${one.analyst}, ${ago(one.proposed_at)}. ${count(fraud)} of ${many(flagged, "payment")} were fraud at that time.</small></div>
            <div class="row"><${Button} kind="small" action=${() => onOpen(one.conditions)}>Open<//><${Button} kind="small quiet" action=${() => withdraw(one.rule_id)}>Withdraw<//></div></li>`;
      })}</ul></section>`;
}

/** What the page shows before the first facts are there. */
export const NotYet = ({ what }) => html`<${Empty} icon="clock" title="Not there yet">${what} ${COME}<//>`;
const COME = "come with the first results of the case analysis. It needs a full week of payments, and 50 reports of fraud.";
