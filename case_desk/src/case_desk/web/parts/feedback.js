// What analysts say about the reasons, and everything that happened with a case.
import { html, useState } from "../kit/dom.js";
import { ago, listed, moment } from "../kit/format.js";
import { useChoice } from "../kit/live.js";
import { Button, Icon, Note, say } from "../kit/ui.js";
import { NAMES, percent } from "../desk.js";
import { SOURCES } from "../sources.js";
import { keep } from "./decision.js";

const ANSWERS = [
  { value: "helpful", icon: "check", name: "Helpful" },
  { value: "unclear", icon: "question", name: "Not clear" },
  { value: "wrong", icon: "close", name: "A reason looks wrong" },
];

export function Feedback({ data }) {
  const [analyst, setAnalyst] = useChoice("analyst", "");
  const [answer, setAnswer] = useState(null);
  const [features, setFeatures] = useState([]);
  const [note, setNote] = useState("");
  const strongest = data.details.toSorted((a, b) => Math.abs(b.points) - Math.abs(a.points)).slice(0, 8);
  const send = async () => {
    if (!analyst.trim()) return say("Write your name first", "watch");
    await keep(data.payment.payment_id, analyst.trim(), { kind: "feedback", answer, features: answer === "wrong" ? features : [], note });
    say("Thank you. The page Patterns counts these answers.");
    setAnswer(null);
    setFeatures([]);
    setNote("");
  };
  return html`
    <section class="card" id="feedback">
      <header><h2>Were these reasons helpful?</h2></header>
      <div class="row wrap" role="radiogroup" aria-label="Were these reasons helpful?">${ANSWERS.map((one) => html`
        <button type="button" role="radio" key=${one.value} class="button answer" aria-checked=${answer === one.value} onClick=${() => setAnswer(one.value)}><${Icon} name=${one.icon} size="16" />${one.name}</button>`)}</div>
      ${answer && html`
        <form class="stack" onSubmit=${(event) => event.preventDefault()}>
          ${answer === "wrong" && html`<div><p class="soft">Which ones?</p><div class="chips">${strongest.map(({ feature }) => html`
            <button type="button" class="chip" key=${feature} aria-pressed=${features.includes(feature)}
              onClick=${() => setFeatures(features.includes(feature) ? features.filter((one) => one !== feature) : [...features, feature])}>${NAMES[feature]}</button>`)}</div></div>`}
          <textarea rows="2" maxlength="1000" aria-label="Note" placeholder=${answer === "wrong" ? "What do you know that the model does not?" : "A note, if you like"} value=${note} onInput=${(event) => setNote(event.target.value)} />
          <div class="row wrap"><input type="text" aria-label="Your name" placeholder="Your name" maxlength="60" value=${analyst} onInput=${(event) => setAnalyst(event.target.value)} />
            <${Button} kind="main" action=${send}>Send<//></div>
        </form>`}
      <${Record} steps=${data.steps} />
      <${Note} sources=${[SOURCES.amershi]}>
        The answers stay with the case. They are counted per detail on the page Patterns, where a detail that many analysts doubt is a reason to look at the data behind it.
      <//>
    </section>`;
}

const ICON = { check: "check", scenario: "bookmark", feedback: "chat", state: "send", decision: "done" };
function told({ kind, content }) {
  if (kind === "check") return `${content.done ? "checked" : "opened again"}: ${NAMES[content.feature].toLowerCase()}`;
  if (kind === "scenario") return `saved "${content.name}", ${percent(content.probability)}`;
  if (kind === "feedback") return { helpful: "found the reasons helpful", unclear: "found the reasons unclear", wrong: `doubts ${content.features?.length ? listed(content.features.map((one) => NAMES[one].toLowerCase())) : "a reason"}` }[content.answer];
  if (kind === "state") return { asked: "asks the cardholder", "passed on": "passed the case on", watched: "watches the card", open: "put the case back" }[content.state];
  return `decided: ${content.decision}${content.seconds ? `, after ${content.seconds < 90 ? `${content.seconds} seconds` : `${Math.round(content.seconds / 60)} minutes`}` : ""}`;
}

/** The history of a case, the newest step first. */
function Record({ steps }) {
  if (!steps.length) return null;
  return html`
    <div class="history"><h3>What happened with this case</h3>
      <ol>${steps.toReversed().map((one) => html`
        <li key=${one.step_id}><${Icon} name=${ICON[one.kind]} size="15" /><span><b>${one.analyst}</b> ${told(one)}${one.content.note && html`<q>${one.content.note}</q>`}</span>
          <time class="soft" title=${moment(one.made_at)}>${ago(one.made_at)}</time></li>`)}</ol></div>`;
}
