// Lessons for the monitoring lab: something happens to the bank, and the monitor has the answer.
import { html, useState } from "../kit/dom.js";
import { day as dayName, many } from "../kit/format.js";
import { address, useChoice, useData } from "../kit/live.js";
import { Button, Card, Figure, Icon, say, To } from "../kit/ui.js";
import { act, Bankside, bankDay, DAY, kindOf, LAB, saysShape, strengthText } from "../lab.js";
import { MONITOR, QUESTIONS, worst } from "../monitor.js";
import { KindChoice } from "./changes.js";

export const Lessons = () => html`
  <${Bankside} title="Lessons" intro="Something happens to the bank for some days, and a question comes with it. The pages of the monitor have the answer.">
    ${(status, kinds) => html`<${Page} status=${status} kinds=${kinds} />`}
  <//>`;

function Page({ status, kinds }) {
  const { data: lessons } = useData(`${LAB}/scenarios`);
  const now = lessons?.find((one) => one.title === status.scenario);
  return html`
    ${now && html`<${Current} lesson=${now} status=${status} />`}
    <${Mystery} status=${status} kinds=${kinds} />
    <section class="stack">
      <div><h2>All lessons</h2><p class="soft">Each is a file in the folder <code>scenarios</code>. A lesson begins with the next day and sends its days at once. The verdicts follow within one to two minutes. It ends the changes in force.</p></div>
      <div class="columns" style="--least: 300px">
        ${lessons?.map((lesson, place) => html`<${Lesson} key=${lesson.name} lesson=${lesson} number=${place + 1} isNow=${lesson === now} />`)}
      </div>
    </section>`;
}

const Lesson = ({ lesson, number, isNow }) => html`
  <${Card} kind=${`lesson ${isNow ? "is-open" : ""}`} as="article">
    <div class="row"><span class="count">${number}</span><h3>${lesson.title}</h3></div>
    ${lesson.error
      ? html`<p class="banner alarm lines">${lesson.error}</p>`
      : html`<p class="soft">${lesson.story}</p><p>${lesson.task}</p>`}
    <div class="row spread">
      <small class="soft">${lesson.error ? "" : lesson.days ? `${many(lesson.days, "day")} at the bank` : "Live, from the next day on"}</small>
      <${Button} kind="small" icon="play" disabled=${Boolean(lesson.error)} action=${() => begin(lesson)}>${isNow ? "Once more" : "Start"}<//>
    </div>
  <//>`;

async function begin(lesson) {
  await act(`scenarios/${lesson.name}/start`);
  say(`“${lesson.title}” begins with the next day`);
  scrollTo({ top: 0, behavior: "smooth" });
}

function Current({ lesson, status }) {
  return html`
    <article class="finding calm big">
      <div class="row wrap"><span class="pill blue"><${Icon} name="book" size="13" />Your lesson</span>
        ${!status.live && html`<small class="soft">Its days are being sent. The monitor follows, day by day.</small>`}</div>
      <h2>${lesson.title}</h2>
      <p>${lesson.story}</p>
      ${lesson.task && html`<p class="advice"><b>Your task.</b> ${lesson.task}</p>`}
      <ul class="evidence">
        ${[{ area: "", icon: "overview", name: "Overview" }, ...QUESTIONS].map(({ area, icon, name }) => html`
          <li key=${area}><${To} class="chip" href=${address(area, { day: null })}><${Icon} name=${icon} size="13" />${name}<//></li>`)}
      </ul>
      ${lesson.answer && html`<details class="answer-text" key=${lesson.name}><summary>Show the answer</summary><p>${lesson.answer}</p></details>`}
    </article>`;
}

/** A change that nobody names. The visitor finds it with the monitor and says what it is. */
function Mystery({ status, kinds }) {
  const { data: monitor } = useData(MONITOR, { every: 5 });
  const [guess, setGuess] = useState(null);
  const [solved, setSolved] = useChoice("solved", null);
  const [score, setScore] = useChoice("score", { right: 0, all: 0 });
  const number = status.changes.findLastIndex((one) => !one.kind);
  const last = solved && status.changes[solved.number];
  const answer = last?.kind === solved?.kind ? last : null;
  const check = async () => {
    const one = await act(`changes/${number}/reveal`);
    setSolved({ number, kind: one.kind, guess });
    setScore({ right: score.right + (one.kind === guess), all: score.all + 1 });
    setGuess(null);
  };
  return html`
    <${Figure} title="A mystery" kind="mystery"
      sub="One of the twelve changes begins within five days, and no page of the bank names it. Find it with the monitor."
      actions=${score.all > 0 && html`<span class="pill">${score.right} of ${score.all} found</span>`}>
      ${number < 0 && answer && html`<${Solved} solved=${solved} change=${answer} kinds=${kinds} monitor=${monitor} />`}
      ${number < 0
        ? html`<div class="row"><${Button} kind="main" icon="shuffle" action=${() => act("changes/mystery").then(() => { setSolved(null); say("Something changes within five days. Skip a week and look at the monitor."); })}>${answer ? "Another one" : "Start a mystery"}<//></div>`
        : html`
          <ol class="howto">
            <li>Skip a week with the clock above. The monitor needs a minute or two for it.</li>
            <li>Read the <${To} href=${address("", { day: null })}>overview<//> of the monitor and follow what it links to.</li>
            <li>Say what it is. Your answer reveals the change.</li>
          </ol>
          <${KindChoice} kinds=${kinds} value=${guess} onChange=${setGuess} />
          <div class="row"><${Button} kind="main" icon="check" disabled=${!guess} action=${check}>${guess ? `It is “${kindOf(kinds, guess).title}”` : "Choose what it is"}<//></div>`}
    <//>`;
}

function Solved({ solved, change, kinds, monitor }) {
  const kind = kindOf(kinds, change.kind);
  const right = solved.guess === change.kind;
  const first = bankDay(change.starts_at);
  const found = monitor?.days?.find((day, place) => day >= first && ["alarm", "watch"].includes(worst(Object.values(monitor.states[place]))));
  const late = found && Math.round((Date.parse(found) - Date.parse(first)) / DAY);
  return html`
    <div class=${`note verdict ${right ? "right" : "wrong"}`}>
      <${Icon} name=${right ? "check" : "close"} />
      <div>
        <p><b>${right ? `Yes, it is “${kind.title}”.` : `It is “${kind.title}”, and not “${kindOf(kinds, solved.guess).title}”.`}</b> ${kind.story}. ${kinds.families[kind.family]}.</p>
        <p>It began on ${dayName(first)} at ${strengthText(change.strength)} of its full effect, ${saysShape(change.shape, change.days)}.
          ${found ? ` The monitor ${late ? `needed ${many(late, "more day")} to see it` : "saw it on the same day"}.` : " The monitor has not seen it yet."}</p>
      </div>
    </div>`;
}
