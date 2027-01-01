// Decides closed cases again, to learn and to see if the score and its reasons help.
import { html, useEffect, useRef, useState } from "../kit/dom.js";
import { count, decimal, euros, many, moment } from "../kit/format.js";
import { ask, reload, useChoice, useData } from "../kit/live.js";
import { Button, Empty, Field, Head, Icon, Note, say, Waiting } from "../kit/ui.js";
import { likely, percent, said, THEMES, titleOf } from "../desk.js";
import { SOURCES } from "../sources.js";
import { useSeconds } from "../parts/decision.js";
import { Hundred, Light, Scale } from "../parts/score.js";
import { ByDetail } from "../parts/why.js";

const KINDS = {
  facts: { name: "Facts only", says: "the facts of the payment" },
  score: { name: "With the score", says: "the facts and the score" },
  reasons: { name: "With the reasons", says: "the facts, the score and its reasons" },
};
const STEPS = [
  ["eye", "Read a case", "It had an alert in the last weeks and is closed. You see what an analyst saw at the time of the payment."],
  ["scales", "Decide", "Genuine or fraud. Chance decides if you see only the facts, also the score, or also its reasons."],
  ["target", "Compare", "You learn at once how the case ended. The page keeps count of how often you are right with each of the three."],
];
const ENOUGH = 50; // cases of each kind. The likely range of a share is then about 20 points wide.

export function Practice() {
  const [analyst, setAnalyst] = useChoice("analyst", "");
  const [name, setName] = useState(analyst);
  return html`
    <${Head} title="Practice">Decide cases that are closed already, and see at once how they ended.<//>
    ${analyst
      ? html`<${Round} key=${analyst} analyst=${analyst} />`
      : html`
        <section class="card start">
          <ol>${STEPS.map(([icon, title, text]) => html`<li key=${title}><${Icon} name=${icon} size="22" /><h2>${title}</h2><p class="soft">${text}</p></li>`)}</ol>
          <form onSubmit=${(event) => { event.preventDefault(); if (name.trim()) setAnalyst(name.trim()); }}>
            <${Field} name="Your name" help="Your answers are kept under this name. Nobody is ranked."><input type="text" maxlength="60" value=${name} onInput=${(event) => setName(event.target.value)} /><//>
            <${Button} kind="main" action=${() => name.trim() && setAnalyst(name.trim())}>Start<//>
          </form>
          <${Note} sources=${[SOURCES.pozzolo]}>In the daily work, nobody tells an analyst soon whether a decision was right: reports come days or weeks later, and most payments are never checked. Closed cases give the answer at once.<//>
        </section>`}`;
}

function Round({ analyst }) {
  const results = `/api/practice?analyst=${encodeURIComponent(analyst)}`;
  const [one, setOne] = useState(null);
  const [told, setTold] = useState(null);
  const [error, setError] = useState(null);
  const seconds = useSeconds(one?.payment.payment_id);
  // Two quick presses of a key are one answer.
  const isBusy = useRef(false);
  const alone = async (work) => {
    if (isBusy.current) return;
    isBusy.current = true;
    try {
      await work();
    } finally {
      isBusy.current = false;
    }
  };
  const next = () => alone(async () => {
    setTold(null);
    setOne(null);
    setError(null);
    await ask(`/api/practice/case?analyst=${encodeURIComponent(analyst)}`).then(setOne, setError);
  });
  useEffect(() => { next(); }, [analyst]);
  const press = useRef(null);
  press.current = (key) => {
    if (told && key === "n") next();
    else if (one && !told && "gf".includes(key)) decide(key === "g" ? "genuine" : "fraud").catch((problem) => say(problem.message, "alarm"));
  };
  useEffect(() => {
    const listen = (event) => {
      if (event.metaKey || event.ctrlKey || event.altKey || event.repeat || event.target.closest?.("input, select, textarea, dialog")) return;
      press.current(event.key.toLowerCase());
    };
    addEventListener("keydown", listen);
    return () => removeEventListener("keydown", listen);
  }, []);
  const decide = (decision) => alone(async () => {
    const body = { payment_id: one.payment.payment_id, analyst, shown: one.shown, decision, seconds: seconds() };
    setTold(await ask("/api/practice", { method: "POST", body }));
    reload(results);
  });
  return html`
    <div class="practice">
      ${error ? html`<section class="card">${error.status === 404
          ? html`<${Empty} icon="done" title="No case left">${error.message}<//>`
          : html`<${Empty} icon="alarm" title="No case came"><p>${error.message}</p><${Button} action=${next}>Try again<//><//>`}</section>`
        : !one ? html`<${Waiting} />`
          : html`<${Question} key=${one.payment.payment_id} one=${one} told=${told} onDecide=${decide} onNext=${next} />`}
      <${Results} url=${results} analyst=${analyst} />
    </div>`;
}

function Question({ one, told, onDecide, onNext }) {
  const { payment, shown, score, details } = one;
  const by = Object.fromEntries(details.map((detail) => [detail.feature, detail]));
  return html`
    <section class="card ask" aria-live="polite">
      <p class="soft">This case shows ${KINDS[shown].says}.</p>
      <h2>${euros(payment.amount)} <span>for ${said(payment.category)}, ${payment.channel} in ${payment.city}, ${payment.country}, ${moment(payment.event_time)}</span></h2>
      ${score && html`
        <div class="score-line"><${Light} level=${score.level} size="small" /><strong>${percent(score.probability)}</strong>
          <span>${titleOf(score.level)} probability of fraud${one.headline ? html`<br /><span class="soft">${one.headline}</span>` : ""}</span></div>
        <${Scale} now=${score.probability} /><${Hundred} probability=${score.probability} level=${score.level} />`}
      ${shown === "reasons" && html`<${ByDetail} data=${{ ...one, pairs: [], second: null }} />`}
      <div class="reading">${Object.entries(THEMES).map(([theme, features]) => html`
        <div key=${theme}><h3>${theme}</h3><ul>${features.map((name) => html`
          <li key=${name}>${by[name].sentence}${by[name].rare && html`<small>${by[name].rare}</small>`}</li>`)}</ul></div>`)}</div>
      <div class="answer-row">
        ${told
          ? html`<${Told} told=${told} amount=${payment.amount} /><${Button} kind="main" icon="right" action=${onNext}>Next case <kbd>N</kbd><//>`
          : html`<b>Your decision</b><${Button} action=${() => onDecide("genuine")}>Genuine <kbd>G</kbd><//><${Button} action=${() => onDecide("fraud")}>Fraud <kbd>F</kbd><//>`}
      </div>
    </section>`;
}

function Told({ told, amount }) {
  const isRight = told.was_fraud === (told.decision === "fraud");
  const ending = told.was_fraud
    ? `It was fraud.${amount < 5 ? "" : told.decision === "fraud" ? ` You found ${euros(amount)}.` : ` ${euros(amount)} would be lost.`}`
    : `Nobody reported it within a week. ${told.decision === "fraud" ? "A cardholder would have been stopped for nothing." : "The cardholder can go on."}`;
  return html`<div class="told"><strong><${Icon} name=${isRight ? "check" : "close"} size="17" /> ${isRight ? "Right" : "Not this time"}</strong><span>${ending}</span></div>`;
}

function Results({ url, analyst }) {
  const { data } = useData(url);
  const [, setAnalyst] = useChoice("analyst", "");
  const rows = Object.entries(KINDS).map(([shown, kind]) => ({ ...kind, shown, ...(data?.find((one) => one.shown === shown) ?? { cases: 0 }) }));
  const total = rows.reduce((sum, one) => sum + one.cases, 0);
  const fewest = Math.min(...rows.map((one) => one.cases));
  return html`
    <section class="card"><h2>How it goes</h2>
      <p class="soft">${analyst}, ${many(total, "case")} so far. <button type="button" class="link" onClick=${() => setAnalyst("")}>Another name</button></p>
      <div class="ranges blue-ranges"><div class="soft"><small>Shown</small><small class="ends"><span>0%</span><span>100%</span></small><small class="number">Right</small></div>
        ${rows.map((one) => {
          const [low, high] = likely(one.is_right ?? 0, one.cases);
          return html`<div key=${one.shown} class=${one.cases < ENOUGH ? "is-few" : ""}><span>${one.name}</span>
            <span class="range-of">${one.cases > 0 && html`<i style=${{ left: `${100 * low}%`, width: `${100 * (high - low)}%` }} /><b style=${{ left: `${(100 * one.is_right) / one.cases}%` }} />`}</span>
            <span class="number">${one.cases ? `${one.is_right} of ${one.cases}` : "–"}</span></div>`;
        })}</div>
      ${total > 0 && html`
        <div class="scroll" tabindex="0"><table class="scores-of"><thead><tr><th>Shown</th><th class="number">Missed fraud</th><th class="number">False alarms</th><th class="number">Time</th></tr></thead><tbody>
          ${rows.filter((one) => one.cases).map((one) => html`<tr key=${one.shown}><td>${one.name}</td><td class="number">${one.missed}${one.amount_missed ? html` <small class="soft">${euros(one.amount_missed)}</small>` : ""}</td><td class="number">${one.blocked}</td><td class="number">${decimal(one.seconds, 0)} s</td></tr>`)}</tbody></table></div>`}
      <p class="soft"><small>${!total ? "Your answers appear here." : fewest < ENOUGH ? `The lines show where your share lies with a confidence of 95%. With ${ENOUGH} cases of each kind they are still about 20 points long, so only large differences say something.` : "The lines show where your share lies with a confidence of 95%. Ranges that overlap a lot show no difference."}</small></p>
      <${Note} sources=${[SOURCES.jesus, SOURCES.amarasinghe, SOURCES.oliveira, SOURCES.green]}>
        In three controlled tests with fraud analysts, reasons beside a score made no significant difference to the decisions. So this page measures it with yours. All closed alerts have the same chance to come, because the real share of fraud matters in such a test. The time is the median, and it runs only while the page is visible.
      <//>
    </section>`;
}

