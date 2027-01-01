// What was changed at the bank, next to what the monitor made of it, and all ways to change more.
import { html, useState } from "../kit/dom.js";
import { capital, day as dayName, dayShort, many, moment } from "../kit/format.js";
import { address, ask, go, useData } from "../kit/live.js";
import { Area, Plot, Tip, withTip } from "../kit/plot.js";
import { linear } from "../kit/scales.js";
import { Button, Choice, Code, copy, Dialog, download, Field, Figure, Icon, Note, say, Slider, STATES } from "../kit/ui.js";
import { act, Bankside, bankDay, DAY, FAMILY_ICONS, kindOf, LAB, levelOn, saysShape, strengthText, today } from "../lab.js";
import { MONITOR, StripLegend, worst } from "../monitor.js";
import { SOURCES } from "../sources.js";
import { Truth } from "../truth.js";
import { Plan } from "./bank.js";

export const Changes = () => html`
  <${Bankside} title="Changes" intro="What was changed at the bank, next to what the monitor made of it. The monitor itself never reads this page.">
    ${(status, kinds) => html`
      <${Timeline} status=${status} kinds=${kinds} />
      ${status.changes.some((one) => !one.kind)
        ? html`<p class="banner"><${Icon} name="hidden" />A hidden change is waiting to be found. What became of the thefts stays closed until somebody reveals it.</p>`
        : html`<${Truth} status=${status} kinds=${kinds} />`}
      <div class="two even">
        <${Begin} status=${status} kinds=${kinds} />
        <div class="stack">
          <${AsFile} />
          <${Incident} status=${status} />
        </div>
      </div>`}
  <//>`;

// --- The truth and the verdict on one time axis ---

const SHOWN_DAYS = 60;

function Timeline({ status, kinds }) {
  const { data: monitor } = useData(MONITOR, { every: 5 });
  const now = Date.parse(status.simulated_time);
  const all = status.changes.map((change, number) => ({ ...change, number }));
  // A planned change that was ended before its first day never happened.
  const changes = all.filter((one) => !one.kind || !one.ends_at || one.ends_at > one.starts_at);
  const starts = changes.filter((one) => one.starts_at).map((one) => Date.parse(one.starts_at));
  const end = Math.max(today(status, 5).getTime(), ...starts.map((start) => start + 5 * DAY));
  const start = Math.max(end - SHOWN_DAYS * DAY, Math.min(today(status, -9).getTime(), ...starts.map((one) => one - 5 * DAY)));
  const days = Array.from({ length: Math.round((end - start) / DAY) }, (_, place) => start + place * DAY);
  const isActive = (one) => !one.ends_at && !(one.shape === "temporary" && now >= Date.parse(one.starts_at) + one.days * DAY);
  const domain = [start, end];
  const verdicts = verdictsOf(monitor);
  const numbers = () => ({
    head: ["Day", "Changed at the bank", "The monitor said", "Finding"],
    rows: days.map((day) => {
      const verdict = verdicts[bankDay(day)];
      return [
        dayName(day),
        changes.filter((one) => one.kind && levelOn(one, day)).map((one) => `${kindOf(kinds, one.kind).title} ${strengthText(levelOn(one, day))}`).join(", "),
        verdict ? STATES[verdict.state].name : "No verdict yet",
        verdict?.findings.map((one) => one.title).join(". "),
      ];
    }).toReversed(),
  });
  const reveal = async (number) => {
    const one = await act(`changes/${number}/reveal`);
    say(`It is “${kindOf(kinds, one.kind).title}”`);
  };
  return html`
    <${Figure} title="What happened, and what the monitor said" kind="timeline" table=${numbers}
      sub=${changes.length ? "The height of a bar is the strength of a change on that day." : "Nothing was changed so far. The bank is calm."}
      actions=${changes.some(isActive) && html`<${Button} kind="small" action=${() => act("calm").then(() => say("The next day is a calm one"))}>End all changes<//>`}
      note="The distance between the first day of a change and the first red or amber day is the delay of the monitor. A day gets its verdict when it is over, so the best possible delay is the day itself."
      sources=${[SOURCES.lu, SOURCES.gama]}>
      <div class="rows">
        ${changes.map((change) => {
          const kind = kindOf(kinds, change.kind);
          const begins = Date.parse(change.starts_at);
          return html`
            <div key=${change.number} class="line-row">
              <div class="line-name">
                <${Icon} name=${change.kind ? FAMILY_ICONS[kind.family] : "hidden"} />
                <span><b>${kind.title}</b><small class="soft">${change.kind
                  ? `${strengthText(change.strength)}, ${begins > now ? `from ${dayName(begins)}` : `since ${dayName(begins)}`}${change.ends_at ? ` to ${dayName(Date.parse(change.ends_at) - DAY)}` : ""}`
                  : "The monitor may know more"}</small></span>
              </div>
              <${Plot} height=${40} left=${0} right=${0} top=${2} bottom=${0} label=${kind.title} x=${(range) => linear(domain, range)} y=${(range) => linear([0, 1], range)}>
                ${(x, y, width, height) => html`
                  ${change.kind
                    ? html`<g ...${withTip(() => html`<${Tip} title=${kind.title} note=${`${kind.story}. ${capital(saysShape(change.shape, change.days))}.`} rows=${[{ value: strengthText(change.strength), name: "of its full effect" }]} />`)}>
                        <${Area} tone="blue" kind="full" points=${days.flatMap((one) => {
                          const level = levelOn(change, one);
                          return level ? [[x(one), y(0), y(level)], [x(one + DAY), y(0), y(level)]] : [null];
                        })} /></g>`
                    : html`<rect class="unknown" x="0" y="6" width=${width} height=${height - 8} rx="6" /><text class="tick" x=${width / 2} y=${height / 2 + 6} text-anchor="middle">Somewhere here, or about to begin</text>`}
                  <${Now} x=${x(now)} height=${height} />`}
              <//>
              <div class="line-tools">
                ${change.kind
                  ? isActive(change) && html`<${Button} kind="small" action=${() => act(`changes/${change.number}/end`)}>${begins > now ? "Cancel" : "End"}<//>`
                  : html`<${Button} kind="small" action=${() => reveal(change.number)}>Reveal<//>`}
              </div>
            </div>`;
        })}
        <div class="line-row verdicts">
          <div class="line-name"><${Icon} name="eye" /><span><b>The monitor said</b><small class="soft">A click opens the day</small></span></div>
          <${Verdicts} verdicts=${verdicts} domain=${domain} days=${days} now=${now} />
          <div class="line-tools" />
        </div>
      </div>
      <${StripLegend} />
    <//>`;
}

const Now = ({ x, height, name }) => html`
  <g class="event ink" transform=${`translate(${x} 0)`}><line y1="-2" y2=${height} />${name && html`<text y=${height + 16} text-anchor="middle">${name}</text>`}</g>`;

/** The worst state and the findings of each day that the monitor has judged. */
const verdictsOf = (monitor) => Object.fromEntries((monitor?.days ?? []).map((day, place) => [
  day, { state: worst(Object.values(monitor.states[place])), findings: monitor.findings[place] },
]));

function Verdicts({ verdicts, domain, days, now }) {
  return html`
    <${Plot} height=${56} left=${0} right=${0} top=${2} bottom=${24} label="The verdict of each day" x=${(range) => linear(domain, range)} y=${(range) => linear([0, 1], range)}
      xTicks=${{ values: days.map((day) => day + DAY / 2), format: dayShort, space: 62 }}>
      ${(x, _, width, height) => html`
        ${days.map((day) => {
          const name = bankDay(day);
          const verdict = verdicts[name];
          const [left, wide] = [x(day) + 1, x(day + DAY) - x(day) - 2];
          return html`
            <g key=${day} class=${verdict ? "can-pick" : ""} tabindex=${verdict ? 0 : undefined} role=${verdict ? "link" : undefined}
               onClick=${() => verdict && go(address("", { day: name }))} onKeyDown=${(event) => verdict && event.key === "Enter" && go(address("", { day: name }))}
               ...${withTip(() => html`<${Tip} title=${dayName(day)} note=${verdict ? verdict.findings.map((one) => one.title).join(". ") || "Everything as usual" : "No verdict yet"} />`)}>
              <rect class=${`cell ${verdict?.state ?? "none"}`} x=${left} y="4" width=${wide} height=${height - 6} rx="4" />
              ${["alarm", "watch"].includes(verdict?.state) && wide > 11 && html`<text class=${`cell-sign ${verdict.state}`} x=${left + wide / 2} y=${height / 2 + 1} dy="0.36em" text-anchor="middle">${verdict.state === "alarm" ? "!" : "•"}</text>`}
            </g>`;
        })}
        <${Now} x=${x(now)} height=${height} />`}
    <//>`;
}

// --- Three ways to change the bank ---

/** The kinds of changes by family, of which one is chosen. */
export function KindChoice({ kinds, value, onChange }) {
  return html`
    <div class="kinds" role="radiogroup" aria-label="Kind of change">
      ${Object.keys(kinds.families).map((family) => html`
        <div key=${family}>
          <small class="soft row"><${Icon} name=${FAMILY_ICONS[family]} size="13" />${capital(family)}</small>
          ${kinds.kinds.filter((one) => one.family === family).map(({ name, title }) => html`
            <button key=${name} type="button" role="radio" aria-checked=${name === value} onClick=${() => onChange(name)}>${title}</button>`)}
        </div>`)}
    </div>`;
}

function Begin({ status, kinds }) {
  const [name, setName] = useState("price_rise");
  const [strength, setStrength] = useState(1);
  const [plan, setPlan] = useState({ shape: "sudden", days: 14, in_days: 1 });
  const [hidden, setHidden] = useState(false);
  const kind = kindOf(kinds, name);
  const start = async () => {
    await act("changes", { kind: name, strength, hidden, ...plan });
    say(`${hidden ? "The hidden change" : `“${kind.title}”`} begins on ${dayName(today(status, plan.in_days))}`);
  };
  return html`
    <${Figure} title="Change something" sub="Twelve things that happen to banks, in the five families that a model can suffer from.">
      <${KindChoice} kinds=${kinds} value=${name} onChange=${setName} />
      <div class="note"><${Icon} name=${FAMILY_ICONS[kind.family]} /><p><b>${kind.title}.</b> ${kind.story}. This is ${kind.family}: ${kinds.families[kind.family][0].toLowerCase()}${kinds.families[kind.family].slice(1)}.</p></div>
      <${Slider} name="Strength" min=${0.05} value=${strength} says=${`${strengthText(strength)} of its full effect`} onInput=${setStrength} />
      <${Plan} plan=${plan} setPlan=${setPlan} status=${status} />
      <label class="switch flat"><input type="checkbox" role="switch" checked=${hidden} onChange=${(event) => setHidden(event.target.checked)} /><i /><span>Hide it from this page, for somebody who shall find it</span></label>
      <div class="row wrap">
        <${Button} icon="bank" action=${() => go(address("bank", { step: stepOf(name) }))}>Look at a day with it<//>
        <${Button} kind="main push" icon="play" action=${start}>Let it happen<//>
      </div>
      <${Note} sources=${[SOURCES.lu, SOURCES.gama]}>The four ways in which a change can come are those of the literature: at once, slowly, for a while, or again and again.<//>
    <//>`;
}

const STEP_OF = {
  cardholders: ["new_customers", "travel_season"],
  purchases: ["online_shopping", "price_rise", "game_credits"],
  attacks: ["careful_fraudsters", "remote_access", "fraud_wave"],
  messages: ["missing_devices", "amounts_in_cents"],
  reports: ["slow_reports", "lost_reports"],
};
const stepOf = (name) => Object.keys(STEP_OF).find((step) => STEP_OF[step].includes(name));

const SCENARIO = `${LAB}/scenario`;

/** The same as a file, for a class, a test or another day. */
function AsFile() {
  const [text, setText] = useState(null);
  const [loading, setLoading] = useState(false);
  return html`
    <${Figure} title="As a file" sub=${html`A scenario file says what this page says: the settings of the bank, its changes and incidents, day by day. The folder <code>scenarios</code> has nine to start from.`}>
      <div class="row wrap">
        <${Button} icon="code" action=${async () => setText(await ask(SCENARIO))}>Show this bank as a file<//>
        <${Button} icon="upload" action=${() => setLoading(true)}>Load a file<//>
      </div>
      <${Code}>make scenario FILE=scenarios/02-prices-rise.yaml<//>
      <p class="soft"><small>This command loads a file from a terminal. An editor completes its names with the schema in <code>contracts/scenario.schema.json</code>.</small></p>
      <${Dialog} title="This bank as a file" open=${text !== null} onClose=${() => setText(null)} wide>
        <p class="soft">A bank that starts with this file makes the same payments. Hidden changes are left out.</p>
        <${Code}>${text}<//>
        <div class="row"><span class="push" /><${Button} icon="copy" action=${() => copy(text)}>Copy<//><${Button} icon="download" kind="main" action=${() => download("my-scenario.yaml", text, "application/yaml")}>Save<//></div>
      <//>
      <${LoadFile} open=${loading} onClose=${() => setLoading(false)} />
    <//>`;
}

const EXAMPLE = `title: Prices rise slowly
skip_days: 14
changes:
  - kind: price_rise
    strength: 0.8
    shape: gradual
    days: 10
    first_day: 2
`;

function LoadFile({ open, onClose }) {
  const [text, setText] = useState(EXAMPLE);
  const [mistakes, setMistakes] = useState("");
  const read = async (event) => {
    const [file] = event.target.files;
    if (file) setText(await file.text());
    setMistakes("");
  };
  const load = async () => {
    setMistakes("");
    try {
      const { title, changes, incidents } = await act("scenario", text, "POST", "application/yaml");
      say(`Loaded “${title}”: ${many(changes, "change")}, ${many(incidents, "incident")}`);
      onClose();
    } catch (error) {
      setMistakes(error.message);
    }
  };
  return html`
    <${Dialog} title="Load a file" open=${open} onClose=${onClose} wide>
      <p class="soft">Day 1 of the file is the next day of the bank. The changes in force end, and those of the file take their place.</p>
      <${Field} name="A file of this computer"><input type="file" accept=".yaml,.yml" onChange=${read} /><//>
      <${Field} name="Or write it here"><textarea class="mono" rows="13" spellcheck="false" value=${text} onInput=${(event) => setText(event.target.value)} /><//>
      ${mistakes && html`<div class="banner alarm" role="alert"><${Icon} name="alarm" /><p class="lines">${mistakes}</p></div>`}
      <div class="row"><${Button} kind="main push" icon="play" action=${load}>Load it<//></div>
    <//>`;
}

const INCIDENTS = [
  { value: "testing_campaign", name: "Card testing", story: "Bots try stolen card numbers with tiny payments." },
  { value: "number_leak", name: "Number leak", story: "Card numbers stolen from a shop are used, all at once." },
  { value: "remote_access", name: "Remote access", story: "Thieves control the cardholders' own phones." },
  { value: "malformed", name: "Broken messages", story: "A producer sends payments that break the contract." },
];

/** A burst that begins at once and is over within hours. */
function Incident({ status }) {
  const [kind, setKind] = useState("testing_campaign");
  const [attacks, setAttacks] = useState(60);
  const [minutes, setMinutes] = useState(60);
  const start = async () => {
    const { started_at: started } = await act("incidents", { kind, attacks, minutes });
    say(`Began at ${moment(started)} of simulated time`);
  };
  const past = status.incidents.toReversed().slice(0, 4);
  return html`
    <${Figure} title="An incident, at once" sub="A change stays for days. An incident is over within hours, and the dashboard shows it live.">
      <${Choice} label="Incident" items=${INCIDENTS} value=${kind} onChange=${setKind} />
      <p class="soft">${INCIDENTS.find((one) => one.value === kind).story}</p>
      <div class="columns" style="--least: 180px">
        <${Slider} name=${kind === "malformed" ? "Messages" : "Attacks"} min=${10} max=${500} step=${10} value=${attacks} onInput=${setAttacks} />
        <${Slider} name="Length" min=${10} max=${720} step=${10} value=${minutes} says=${many(minutes, "minute")} onInput=${setMinutes} />
      </div>
      <div class="row"><${Button} kind="push" icon="play" action=${start}>Start it now<//></div>
      ${past.length > 0 && html`
        <ul class="soft">${past.map((one) => html`<li key=${one.started_at}><small>${moment(one.started_at)}: ${INCIDENTS.find(({ value }) => value === one.kind)?.name ?? one.kind}, ${one.attacks} in ${many(one.minutes, "minute")}</small></li>`)}</ul>`}
    <//>`;
}
