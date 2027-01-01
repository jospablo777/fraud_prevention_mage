// The head of a case: what was paid, and what an analyst decides about it.
import { html, useEffect, useReducer, useRef, useState } from "../kit/dom.js";
import { ago, euros, moment } from "../kit/format.js";
import { ask, reload, useChoice } from "../kit/live.js";
import { Button, copy, Dialog, Field, Icon, say } from "../kit/ui.js";
import { percent, said, useQueue } from "../desk.js";

const LATER = [
  { value: "asked", icon: "ask", name: "Ask the cardholder", done: "Waits for the cardholder" },
  { value: "passed on", icon: "send", name: "Pass it on", done: "Passed on" },
  { value: "watched", icon: "eye", name: "Watch the card", done: "The card is watched" },
];
// The last decision counts, so an analyst who learns more can take the other one.
const OTHER = { fraud: "genuine", genuine: "fraud" };
const PLACES = [["score", "Score"], ["why", "Why"], ["change", "What would change it"], ["whatif", "What if"], ["past", "Past cases"], ["around", "Card and connections"], ["feedback", "Feedback"]];

const LONGEST = 86_400; // seconds that the server accepts. A case left open overnight has more.

/** How long a case was open and visible, in seconds. A hidden tab does not count. */
export function useSeconds(key) {
  const watch = useRef({ total: 0, since: Date.now() });
  useEffect(() => {
    const clock = { total: 0, since: document.hidden ? null : Date.now() };
    watch.current = clock;
    const change = () => {
      if (document.hidden && clock.since) clock.total += Date.now() - clock.since;
      clock.since = document.hidden ? null : Date.now();
    };
    document.addEventListener("visibilitychange", change);
    return () => document.removeEventListener("visibilitychange", change);
  }, [key]);
  return () => Math.min(LONGEST, Math.round((watch.current.total + (watch.current.since ? Date.now() - watch.current.since : 0)) / 1000));
}

/** Keeps a step of an analyst and shows the case with it. */
export async function keep(payment_id, analyst, content) {
  await ask("/api/steps", { method: "POST", body: { payment_id, analyst, content } });
  await reload(`/api/cases/${payment_id}`);
}

export function CaseHead({ data, opened, seconds }) {
  const { payment, outcome, is_open: isOpen, steps } = data;
  const [analyst, setAnalyst] = useChoice("analyst", "");
  const queue = useQueue();
  const [asked, setAsked] = useState(null);
  const [note, setNote] = useState("");
  const state = steps.findLast((one) => one.kind === "state");
  const waits = state && state.content.state !== "open" ? LATER.find((one) => one.value === state.content.state) : null;
  const send = async () => {
    if (!analyst.trim()) return say("Write your name first", "watch");
    const content = LATER.some((one) => one.value === asked)
      ? { kind: "state", state: asked, note }
      : { kind: "decision", decision: asked, note, seconds: seconds(), opened: [...opened.current] };
    await keep(payment.payment_id, analyst.trim(), content);
    reload(queue.url);
    reload("/api/decided");
    say(content.kind === "decision" ? `Marked as ${asked}` : LATER.find((one) => one.value === asked).done);
    setAsked(null);
    setNote("");
  };
  const title = { fraud: "This was fraud", genuine: "This is genuine" }[asked] ?? LATER.find((one) => one.value === asked)?.name ?? "";
  return html`
    <header class="case-head">
      <div class="what">
        <h1>${euros(payment.amount)} <span>for ${said(payment.category)}</span></h1>
        <p class="soft">${moment(payment.event_time)} UTC, ${{ online: "online from", contactless: "contactless in", chip: "with the chip in", swipe: "swiped in" }[payment.channel] ?? "in"} ${payment.city}, ${payment.country}
          <span class="ids"><button type="button" title="Copy the number of the payment" onClick=${() => copy(payment.payment_id)}>${payment.payment_id}<${Icon} name="copy" size="12" /></button>
          <span>${payment.card_id}</span><span>${payment.merchant_id}</span></span></p>
      </div>
      <div class="decide">
        ${outcome.reported_at || outcome.decision ? html`<${Ending} outcome=${outcome} />` : null}
        ${outcome.decision && !outcome.reported_at && html`<${Button} kind="quiet" action=${() => setAsked(OTHER[outcome.decision])}>Change to ${OTHER[outcome.decision]}<//>`}
        ${!outcome.decision && !outcome.reported_at && html`
          ${waits && html`<span class="pill blue" title=${`${state.analyst}, ${ago(state.made_at)}`}><${Icon} name=${waits.icon} size="13" />${waits.done}</span>`}
          <${Button} action=${() => setAsked("genuine")}>Genuine<//>
          <${Button} action=${() => setAsked("fraud")}>Fraud<//>
          <${Later} onPick=${setAsked} />`}
      </div>
      <nav class="jumps" aria-label="Parts of this case">${PLACES.map(([id, name]) => html`<a key=${id} href=${`#${id}`}>${name}</a>`)}</nav>
      <${Dialog} title=${title} open=${Boolean(asked)} onClose=${() => setAsked(null)}>
        <form class="stack" onSubmit=${(event) => event.preventDefault()}>
          <${Field} name="Your name"><input type="text" value=${analyst} maxlength="60" onInput=${(event) => setAnalyst(event.target.value)} /><//>
          <${Field} name="Note" help=${asked === "fraud" || asked === "genuine" ? "What decided it. The next analyst and the training can use it." : "What you asked, or whom."}>
            <textarea rows="3" maxlength="1000" value=${note} onInput=${(event) => setNote(event.target.value)} /><//>
          <div class="row"><${Button} kind="main" action=${send}>${{ fraud: "Mark as fraud", genuine: "Mark as genuine" }[asked] ?? "Keep it open and save"}<//></div>
          <small class="soft">Saved with the score of this moment, ${percent(data.score.probability)}, and with the parts of the page that you opened.</small>
        </form>
      <//>
    </header>`;
}

function Ending({ outcome }) {
  const parts = [];
  if (outcome.decision) parts.push(`${outcome.decision === "fraud" ? "Fraud" : "Genuine"}, says ${outcome.analyst}`);
  if (outcome.reported_at) parts.push(`reported as fraud on ${moment(outcome.reported_at)}`);
  const text = parts.join(", ");
  return html`<span class=${`pill ${outcome.reported_at || outcome.decision === "fraud" ? "orange-pill" : ""}`}>${text[0].toUpperCase() + text.slice(1)}</span>`;
}

function Later({ onPick }) {
  const ref = useRef(null);
  const pick = (value) => {
    ref.current.open = false;
    onPick(value);
  };
  return html`
    <details class="later" ref=${ref} onKeyDown=${(event) => event.key === "Escape" && (ref.current.open = false)}>
      <summary class="button" aria-label="Decide later">Later <${Icon} name="down" size="11" /></summary>
      <div>${LATER.map((one) => html`<button type="button" key=${one.value} onClick=${() => pick(one.value)}><${Icon} name=${one.icon} size="16" />${one.name}</button>`)}</div>
    </details>`;
}

/** What an analyst can check, each with a place for the answer. */
export function CheckFirst({ data, onTick }) {
  const [, again] = useReducer((number) => number + 1, 0);
  // Drawn again, a box shows what is stored. So a tick that got lost disappears.
  const tick = (feature, isDone) => onTick(feature, isDone).catch((error) => {
    say(error.message, "alarm");
    again();
  });
  const done = {};
  for (const step of data.steps) if (step.kind === "check") done[step.content.feature] = step.content.done ? step : null;
  if (!data.checks.length) return null;
  return html`
    <section class="card first" aria-label="Check first">
      <h3>Check first</h3>
      <ul>${data.checks.map(({ feature, text }) => html`
        <li key=${feature}><label>
          <input type="checkbox" checked=${Boolean(done[feature])} onChange=${(event) => tick(feature, event.target.checked)} />
          <span>${text}${done[feature] && html`<small class="soft">${done[feature].analyst}, ${ago(done[feature].made_at)}</small>`}</span></label></li>`)}
      </ul>
    </section>`;
}
