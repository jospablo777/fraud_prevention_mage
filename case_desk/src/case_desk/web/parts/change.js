// What would bring the payment to another level, and five ways to ask "what if".
import { html, useEffect, useMemo, useRef, useState } from "../kit/dom.js";
import { ago, decimal, euros, listed, many, share } from "../kit/format.js";
import { useChoice } from "../kit/live.js";
import { Cursor, Dot, Plot, Tip, withTip } from "../kit/plot.js";
import { around, linear } from "../kit/scales.js";
import { Button, Choice, Empty, Field, Icon, Note, say, Slider, Waiting } from "../kit/ui.js";
import {
  CHOICES, FEATURES, isText, LADDERS, Lamp, Level, LEVELS, levelOf, NAMES, Options, percent, points,
  said, titleOf, toneOf, useAnswer, write,
} from "../desk.js";
import { SOURCES } from "../sources.js";
import { keep } from "./decision.js";
import { Scale } from "./score.js";

const SEEN = {
  often: "Payments like this are common.",
  sometimes: "Payments like this occur now and then. Fewer than 1 in 10 is as unusual.",
  rarely: "Payments like this are rare. Fewer than 1 in 100 is as unusual.",
};
const IN_SHORT = { often: "common payment", sometimes: "occurs now and then", rarely: "rare payment" };

/** One set of changes that leads to another level. */
function Suggestion({ one, was, onTry }) {
  return html`
    <li class="option">
      <ul class="moves">${one.changes.map((change) => html`
        <li key=${change.feature}><span>${NAMES[change.feature]}</span>
          <s>${change.was}</s><${Icon} name="arrow" size="12" title="becomes" /><b>${change.now}</b></li>`)}</ul>
      <div class="lands">
        <${Scale} now=${one.probability} was=${was} ticks=${false} />
        <${Level} level=${one.level}>${titleOf(one.level)}, ${percent(one.probability)}<//>
      </div>
      <${Button} kind="small" icon="fork" action=${() => onTry(one.changes)}>Try it<//>
      <small class="soft">${one.versions} of 8 versions agree${one.seen ? `, ${IN_SHORT[one.seen]}` : ""}</small>
    </li>`;
}

/** An alert keeps the score of its time. The answers below come from the scorecard in use. */
const Newer = ({ score }) => !score.is_current && html`
  <p class="newer"><${Icon} name="clock" size="16" /><span>Another scorecard gave this payment its ${percent(score.probability)}. The one in use says <b>${percent(score.now.probability)}</b>, and the changes start from there.</span></p>`;

export function WhatWouldChange({ data, onTry }) {
  const { score, changes, next_level: target } = data;
  const isUp = LEVELS.findIndex((one) => one.name === target) > LEVELS.findIndex((one) => one.name === score.now.level);
  return html`
    <section class="card" id="change">
      <header><h2>What would change it</h2>
        <p class="soft">${isUp ? "The smallest changes that would raise" : "The smallest changes that would lower"} this payment to ${target}.</p></header>
      <${Newer} score=${score} />
      ${changes.options.length
        ? html`<ol class="options">${changes.options.map((one, place) => html`
            <${Suggestion} key=${place} one=${one} was=${score.now.probability} onTry=${onTry} />`)}</ol>`
        : html`<p>No believable change of one or two details leads there. That makes the level firm.</p>`}
      <${Note} sources=${[SOURCES.wachter, SOURCES.dice, SOURCES.gamcoach, SOURCES.marx]}>
        Each answer changes as little as possible and differs from the others. Details that depend on a changed one move along: a smaller amount is also a smaller multiple of the usual one.
        At least six of the eight versions of the scorecard must agree, and the isolation forest must not find the payment stranger than before.
        The answers describe the model. They do not say that fraud becomes less likely if somebody waits a week.
      <//>
    </section>`;
}

// --- What if ---

const TOOLS = [
  { value: "one", icon: "trend", name: "One detail", says: "The score for every value of a detail" },
  { value: "several", icon: "fork", name: "Several details", says: "Build another payment and compare" },
  { value: "smallest", icon: "target", name: "Smallest changes", says: "Choose the level, and what must stay" },
  { value: "firm", icon: "lock", name: "How firm", says: "Which details can change the level alone" },
  { value: "two", icon: "scales", name: "Two at once", says: "A map of the score for two details" },
];

/**
 * `asked` is what another part of the page wants to see: {tool, feature, changes}. It is a new
 * object each time.
 */
export function WhatIf({ data, asked, onOpen }) {
  const [tool, setTool] = useState(null);
  const [feature, setFeature] = useState(data.details.reduce((a, b) => (b.points > a.points ? b : a)).feature);
  const [changes, setChanges] = useState({});
  const open = (name) => {
    setTool(name);
    onOpen(`whatif: ${name}`);
  };
  useEffect(() => {
    if (!asked) return;
    if (asked.feature) setFeature(asked.feature);
    if (asked.changes) setChanges(asked.changes);
    open(asked.tool);
  }, [asked]);
  const { data: curves, error } = useAnswer("/api/whatif/curves", tool === "one" || tool === "firm" ? { values: data.values } : null);
  const edit = (set) => {
    setChanges((now) => ({ ...now, ...set }));
    open("several");
  };
  const props = { data, curves, error, feature, changes, onFeature: setFeature, onEdit: edit, onChanges: setChanges, onTool: open };
  const Tool = { one: OneDetail, several: Several, smallest: Smallest, firm: Firm, two: TwoDetails }[tool];
  return html`
    <section class="card whatif" id="whatif">
      <header><h2>What if</h2><p class="soft">Ask the scorecard about a payment that differs from this one. Nothing here changes the case.</p></header>
      <div class="tools-row" role="tablist" aria-label="Ways to ask">
        ${TOOLS.map(({ value, icon, name, says }) => html`
          <button type="button" role="tab" key=${value} aria-selected=${value === tool} onClick=${() => open(value)}>
            <${Icon} name=${icon} /><b>${name}</b>${!tool && html`<small>${says}</small>`}</button>`)}
      </div>
      ${Tool && html`<div class="tool" role="tabpanel"><${Tool} ...${props} /></div>`}
    </section>`;
}

// 1. One detail

/** Details with a long tail get more room for their small values. */
function bent(domain, range, bend) {
  const inner = linear(domain.map((value) => Math.log1p(value / bend)), range);
  return Object.assign((value) => inner(Math.log1p(value / bend)), { domain, range, invert: (pixel) => Math.expm1(inner.invert(pixel)) * bend });
}
const BEND = {
  amount: 20, spent_24h: 20, times_usual_amount: 0.5, minutes_since_last: 30, travel_kmh: 50,
  shop_days: 1, device_days: 1, country_days: 1, history_days: 1, category_share: 0.05, hour_share: 0.05,
  payments_24h: 4,
};
const across = (feature, domain, range) => (BEND[feature] ? bent(domain, range, BEND[feature]) : linear(domain, range));

/** The steps of a ladder that fit side by side. */
function spaced(values, scale, space) {
  const chosen = [];
  for (const value of values) if (!chosen.length || scale(value) - scale(chosen.at(-1)) >= space) chosen.push(value);
  return chosen;
}

function OneDetail({ data, curves, error, feature, onFeature, onEdit }) {
  if (!curves) return html`<${Waiting} error=${error} />`;
  const curve = curves.details[feature];
  return html`
    <div class="row wrap pick">
      <label class="row">Detail <select value=${feature} onChange=${(event) => onFeature(event.target.value)}><${Options} /></select></label>
      <span class="soft">Here: <b>${curve.text}</b></span>
    </div>
    ${isText(feature)
      ? html`<${Kinds} feature=${feature} curve=${curve} own=${data.values[feature]} level=${curves.level} onEdit=${onEdit} />`
      : html`<${Curve} key=${feature} feature=${feature} curve=${curve} own=${data.values[feature]} probability=${curves.probability} onEdit=${onEdit} />`}
    <${Turns} curve=${curve} level=${curves.level} feature=${feature} />
    <${Note} sources=${[SOURCES.ema]}>
      The line is the score of this payment with another value of one detail. Details that depend on it move along, and the others stay.
      Values in the hatched part occur in fewer than 1 of 1,000 payments, so the scorecard learned little about them. A click takes a value over to "Several details".
    <//>`;
}

function Turns({ curve, level, feature }) {
  const name = NAMES[feature];
  if (!curve.turns.length) return html`<p>No value of this detail changes the level alone. The score stays ${level}.</p>`;
  if (isText(feature)) return html`<p>With ${listed(curve.turns.map((one) => `${one.text} (${one.level})`))} the level would be another one.</p>`;
  return html`<p>${curve.turns.map((one, place) => html`<span key=${place}>${one.where} the score would be ${one.level}. ${one.rare ? "Such values are rare. " : ""}</span>`)}
    ${curve.turns.length === 1 && curve.turns[0].rare ? `Within the usual values of "${name.toLowerCase()}" it stays ${level}.` : ""}</p>`;
}

const top = (most) => (most > 0.5 ? 1 : most > 0.2 ? 0.5 : most > 0.05 ? 0.2 : most > 0.01 ? 0.06 : 0.02);

function Curve({ feature, curve, own, probability, onEdit }) {
  const { starts, probability: found, range, common, turns } = curve;
  const high = top(Math.max(...found, probability));
  const lowest = Math.max(range[0], starts[0]);
  const ladder = LADDERS[feature].map((one) => one.value).filter((one) => one >= lowest && one <= range[1]);
  const at = (value) => found[Math.max(0, starts.findLastIndex((start) => start <= value))];
  const clamp = (value) => Math.min(range[1], Math.max(range[0], value));
  return html`
    <${Plot} height=${250} left=${44} right=${62} top=${14} bottom=${26} label=${`The score for each value of ${NAMES[feature].toLowerCase()}`}
      x=${(pixels) => across(feature, range, pixels)} y=${(pixels) => linear([0, high], pixels)}
      yTicks=${{ format: (value, digits) => share(value, digits), wanted: 4 }}>
      ${(x, y, width, height) => {
        let path = `M${x(clamp(lowest))} ${y(at(lowest))}`;
        starts.forEach((start, place) => {
          if (start > lowest && start < range[1]) path += `H${x(start).toFixed(1)}V${y(found[place]).toFixed(1)}`;
        });
        path += `H${x(range[1])}`;
        const steps = ladder.filter((value) => x(value) <= width + 1);
        return html`
          <defs><pattern id="hatch" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><line y2="6" class="hatch" /></pattern></defs>
          ${LEVELS.filter((level) => level.start < high).map((level) => html`
            <g key=${level.name}>
              <rect class=${`zone ${level.tone}`} width=${width} y=${y(Math.min(level.end, high))} height=${y(level.start) - y(Math.min(level.end, high))} />
              <text class="zone-name" x=${width + 8} y=${Math.max(10, Math.min(height - 2, (y(level.start) + y(Math.min(level.end, high))) / 2 + 4))}>${level.title}</text>
            </g>`)}
          ${common[0] > range[0] && html`<rect fill="url(#hatch)" width=${x(clamp(common[0]))} height=${height} />`}
          ${common[1] < range[1] && html`<rect fill="url(#hatch)" x=${x(clamp(common[1]))} width=${width - x(clamp(common[1]))} height=${height} />`}
          <line class="axis" x2=${width} y1=${height} y2=${height} />
          ${spaced(steps, x, 46).map((value) => html`<text class="tick" key=${value} x=${x(value)} y=${height + 17} text-anchor="middle">${write(feature, value)}</text>`)}
          ${turns.flatMap((one) => [!one.to_low && one.from, !one.to_high && one.until]).filter(Boolean).map((at) => html`<line class="turn" key=${at} x1=${x(at)} x2=${x(at)} y2=${height} />`)}
          <path class="line ink" d=${path} />
          ${own !== null && html`<${Dot} x=${x(clamp(own))} y=${y(probability)} r="6" tone=${toneOf(levelOf(probability).name)} />`}
          <${Cursor} at=${steps.map(x)} width=${width} height=${height} label=${`Scores for the values of ${NAMES[feature].toLowerCase()}`}
            marks=${(place) => html`<${Dot} x=${x(steps[place])} y=${y(at(steps[place]))} tone=${levelOf(at(steps[place])).tone} />`}
            tip=${(place) => html`<${Tip} title=${LADDERS[feature].find((one) => one.value === steps[place]).text}
              rows=${[{ tone: levelOf(at(steps[place])).tone, value: percent(at(steps[place])), name: `${levelOf(at(steps[place])).name} risk` }]} note="Click to take this value over" />`}
            pick=${(place) => onEdit({ [feature]: steps[place] })} />`;
      }}
    <//>
    ${curve.missing !== null && own !== null && html`<p class="soft"><small>Without a value (${feature === "device_days" ? "no device" : "the first payment of a card"}): ${percent(curve.missing)}</small></p>`}`;
}

/** The score for each channel or category. */
function Kinds({ feature, curve, own, onEdit }) {
  const rows = curve.starts.map((name, place) => ({ name, probability: curve.probability[place] })).toSorted((a, b) => b.probability - a.probability);
  return html`
    <ul class="kinds">${rows.map((one) => html`
      <li key=${one.name}><button type="button" aria-current=${one.name === own ? "true" : undefined} onClick=${() => onEdit({ [feature]: one.name })}>
        <span>${said(one.name)}${one.name === own && html` <small class="soft">this payment</small>`}</span>
        <${Scale} now=${one.probability} ticks=${false} /><b class="number">${percent(one.probability)}</b></button></li>`)}</ul>`;
}

// 2. Several details

function Several({ data, changes, onChanges }) {
  const { score, values } = data;
  const names = Object.keys(changes);
  const { data: answer, error, old } = useAnswer("/api/whatif", names.length ? { values, changes } : null);
  const set = (feature, value) => onChanges({ ...changes, [feature]: value });
  const drop = (feature) => onChanges(Object.fromEntries(Object.entries(changes).filter(([name]) => name !== feature)));
  return html`
    <div class="several">
      <div class="stack">
        ${!names.length && html`<p class="soft">Choose a detail and give it another value. You can change as many as you like.</p>`}
        ${names.map((name) => html`<${Editor} key=${name} feature=${name} value=${changes[name]} was=${data.details.find((one) => one.feature === name).text}
          onChange=${(value) => set(name, value)} onDrop=${() => drop(name)} />`)}
        <div class="row wrap">
          <select aria-label="Change another detail" value="" onChange=${(event) => event.target.value && set(event.target.value, closest(event.target.value, values[event.target.value]))}>
            <option value="">Change ${names.length ? "another" : "a"} detail …</option><${Options} without=${names} /></select>
          ${names.length > 0 && html`<${Button} kind="small quiet" icon="undo" action=${() => onChanges({})}>Start again<//>`}
        </div>
      </div>
      <div class=${`result ${old ? "old" : ""}`} aria-live="polite">
        ${error && html`<p class="problem"><${Icon} name="alarm" />${error.message}</p>`}
        ${!names.length && html`<${Empty} icon="fork" title="The same payment so far">Its score is ${percent(score.now.probability)}.<//>`}
        ${names.length > 0 && answer && html`<${Result} data=${data} answer=${answer} onDrop=${drop} />`}
      </div>
    </div>
    <${Scenarios} data=${data} changes=${changes} answer=${names.length && !old ? answer : null} onLoad=${onChanges} />
    <${Note} sources=${[SOURCES.face, SOURCES.shapley]}>
      The effect of a change is its mean over all orders of the changes, so the effects sum to the difference between the two scores.
      Some rules hold for every payment that the bank can have, and a combination that breaks one of them gets no score.
    <//>`;
}

/** The step of a ladder closest to a value, so that an editor starts where the payment is. */
function closest(feature, value) {
  if (isText(feature)) return value;
  const steps = LADDERS[feature].map((one) => one.value);
  if (value === null) return steps.at(-1);
  return steps.reduce((best, one) => (Math.abs(one - value) < Math.abs(best - value) ? one : best));
}

function Editor({ feature, value, was, onChange, onDrop }) {
  const ladder = LADDERS[feature];
  const place = isText(feature) ? 0 : Math.max(0, ladder.findIndex((one) => one.value === closest(feature, value)));
  return html`
    <div class="editor">
      ${isText(feature)
        ? html`<${Field} name=${NAMES[feature]}><select value=${value} onChange=${(event) => onChange(event.target.value)}>
            ${CHOICES[feature].map((one) => html`<option key=${one} value=${one}>${said(one)}</option>`)}</select><//>`
        : html`<${Slider} name=${NAMES[feature]} min=${0} max=${ladder.length - 1} step=${1} value=${place}
            says=${ladder[place].value === value ? ladder[place].text : write(feature, value)} onInput=${(step) => onChange(ladder[step].value)} />`}
      <small class="soft">was ${was}</small>
      <button type="button" class="button quiet small only-icon" title=${`Leave ${NAMES[feature].toLowerCase()} as it was`} aria-label=${`Leave ${NAMES[feature].toLowerCase()} as it was`} onClick=${onDrop}><${Icon} name="close" size="12" /></button>
    </div>`;
}

function Result({ data, answer, onDrop }) {
  const was = answer.was;
  if (answer.problem) {
    const { text, frees } = answer.problem;
    return html`
      <div class="problem"><${Icon} name="alarm" /><div><b>No payment can be like this.</b><p>${text}</p>
        ${frees && html`<${Button} kind="small" action=${() => onDrop(frees)}>Fix it: free "${NAMES[frees].toLowerCase()}"<//>`}</div></div>`;
  }
  const most = Math.max(...answer.effects.map((one) => Math.abs(one.points)), 1e-9);
  const difference = (answer.probability - was) * 100;
  const isAlert = answer.loss > data.score.review_cost;
  return html`
    <div class="stack">
      <div class="row wrap now"><${Level} level=${answer.level}><b>${percent(answer.probability)}</b> ${titleOf(answer.level)}<//>
        <span class="soft">was ${percent(was)}, ${points(difference, Math.abs(difference) < 1 ? 2 : 1)} points</span></div>
      <${Scale} now=${answer.probability} was=${was} />
      <dl class="effects">${answer.effects.map((one) => html`
        <div key=${one.feature}><dt>${NAMES[one.feature]} <small>${one.was} → ${one.now}</small></dt>
          <dd><span class="both-ways"><i class=${one.points > 0 ? "raises" : "lowers"} style=${{ [one.points > 0 ? "left" : "right"]: "50%", width: `${(50 * Math.abs(one.points)) / most}%` }} /></span>
            <b class="number">${points(one.points, most < 1 ? 2 : 1)}</b></dd></div>`)}</dl>
      <ul class="remarks">
        ${answer.moved.length > 0 && html`<li><${Icon} name="follows" size="15" />Moves along: ${listed(answer.moved.map((one) => `${NAMES[one.feature].toLowerCase()} (${one.was} → ${one.now})`))}</li>`}
        ${answer.seen && html`<li><${Icon} name=${answer.seen === "rarely" ? "rare" : "check"} size="15" />${SEEN[answer.seen]}</li>`}
        <li><${Icon} name="versions" size="15" />${answer.versions} of 8 versions give it this level.</li>
        <li><${Icon} name="bell" size="15" />Expected loss ${euros(answer.loss)}: ${isAlert ? "there would be an alert" : "there would be no alert"}.</li>
      </ul>
    </div>`;
}

/** Made-up payments that somebody saved with this case. */
function Scenarios({ data, changes, answer, onLoad }) {
  const [name, setName] = useState("");
  const [analyst] = useChoice("analyst", "");
  const saved = data.steps.filter((one) => one.kind === "scenario");
  const save = async () => {
    if (!name.trim()) return say("Give it a name first", "watch");
    await keep(data.payment.payment_id, analyst.trim() || "Somebody", { kind: "scenario", name: name.trim(), changes });
    say("Saved with the case");
    setName("");
  };
  if (!answer?.probability && !saved.length) return null;
  return html`
    <div class="saved">
      ${answer?.probability > 0 && html`
        <div class="row wrap"><input type="text" placeholder="Name this payment to compare it" aria-label="Name" maxlength="60" value=${name} onInput=${(event) => setName(event.target.value)} />
          <${Button} kind="small" icon="bookmark" action=${save}>Save<//></div>`}
      ${saved.length > 0 && html`
        <div class="scroll" tabindex="0"><table><thead><tr><th>Saved</th><th>Changes</th><th class="number">Score</th><th>Level</th><th>By</th><th /></tr></thead>
          <tbody>
            <tr><td>This payment</td><td class="soft">none</td><td class="number">${percent(data.score.now.probability)}</td><td><${Level} level=${data.score.now.level} /></td><td /><td /></tr>
            ${saved.map((one) => html`
              <tr key=${one.step_id}><td><b>${one.content.name}</b></td>
                <td>${Object.entries(one.content.changes).map(([feature, value]) => `${NAMES[feature]}: ${isText(feature) ? said(value) : write(feature, value)}`).join(", ")}</td>
                <td class="number">${percent(one.content.probability)}</td><td>${one.content.level ? html`<${Level} level=${one.content.level} />` : "impossible"}</td>
                <td class="soft">${one.analyst}, ${ago(one.made_at)}</td>
                <td><${Button} kind="small quiet" action=${() => onLoad(one.content.changes)}>Open<//></td></tr>`)}
          </tbody></table></div>`}
    </div>`;
}

// 3. The smallest changes

function Smallest({ data, onEdit, onTool, onChanges }) {
  const others = LEVELS.filter((one) => one.name !== data.score.now.level);
  const [target, setTarget] = useState(data.next_level);
  const [most, setMost] = useState(2);
  const [realistic, setRealistic] = useState(true);
  const [locked, setLocked] = useState([]);
  const { data: answer, error, old } = useAnswer("/api/whatif/changes", { values: data.values, target, most, locked, only_realistic: realistic });
  const lock = (name) => setLocked(locked.includes(name) ? locked.filter((one) => one !== name) : [...locked, name]);
  const twin = data.similar?.exception;
  const most_sets = answer?.parts[0]?.sets ?? 1;
  return html`
    <div class="ask-row">
      <${Field} name="Level" group><${Choice} label="Level" value=${target} onChange=${setTarget} items=${others.map((one) => ({ value: one.name, name: one.title }))} /><//>
      <${Field} name="Up to" group><${Choice} label="How many changes" value=${most} onChange=${setMost} items=${[1, 2, 3].map((one) => ({ value: one, name: many(one, "change") }))} /><//>
      <label class="switch"><input type="checkbox" role="switch" checked=${realistic} onChange=${(event) => setRealistic(event.target.checked)} /><i /><span>Only believable payments</span></label>
    </div>
    <details class="locks"><summary>Details that must stay${locked.length ? `: ${listed(locked.map((one) => NAMES[one].toLowerCase()))}` : ""}</summary>
      <div class="chips">${FEATURES.map((name) => html`
        <button type="button" key=${name} class="chip" aria-pressed=${locked.includes(name)} onClick=${() => lock(name)}><${Icon} name=${locked.includes(name) ? "lock" : "unlock"} size="13" />${NAMES[name]}</button>`)}</div></details>
    ${error && html`<p class="problem"><${Icon} name="alarm" />${error.message}</p>`}
    ${!answer && !error && html`<${Waiting} />`}
    ${answer && html`
      <div class=${`stack ${old ? "old" : ""}`}>
        ${answer.options.length
          ? html`<ol class="options">${answer.options.map((one, place) => html`<${Suggestion} key=${place} one=${one} was=${data.score.now.probability}
              onTry=${(changes) => { onChanges(Object.fromEntries(changes.map(({ feature, value }) => [feature, value]))); onTool("several"); }} />`)}</ol>`
          : html`<p>Nothing leads to ${target} with ${most === 1 ? "one change" : `up to ${most} changes`}${locked.length ? " and these details as they are" : ""}.${realistic ? " Other payments might, if you also allow rare ones." : ""}</p>`}
        ${answer.parts.length > 0 && html`
          <div class="depends"><h3>What the level depends on</h3>
            <p class="soft"><small>${many(answer.sets, "set")} of changes ${answer.sets === 1 ? "leads" : "lead"} to ${target}. The bars count in how many of them a detail takes part.</small></p>
            <ul>${answer.parts.slice(0, 6).map((one) => html`
              <li key=${one.feature}><span>${NAMES[one.feature]}</span><span class="track plain"><i class="blue" style=${{ width: `${(100 * one.sets) / most_sets}%` }} /></span><b class="number">${one.sets}</b></li>`)}</ul></div>`}
        ${twin && html`<p class="soft">A real case for comparison: <b>${euros(twin.amount)}</b> on ${said(twin.category)} ended ${twin.is_fraud ? "as fraud" : "without a report"}. ${twin.differs.length ? `It differs in ${listed(twin.differs.slice(0, 3).map((one) => `${NAMES[one.feature].toLowerCase()} (${one.there})`))}.` : ""} <a href="#past">See past cases</a></p>`}
      </div>`}
    <${Note} sources=${[SOURCES.wachter, SOURCES.gamcoach, SOURCES.kenny]}>
      The search tries all sets of up to three details on a ladder of round values, thousands of payments in a few milliseconds.
      Changes only go in the direction that should lower the risk, or raise it if you ask for a higher level, because the scorecard learned a few dents from little data.
    <//>`;
}

// 4. How firm the level is

function Firm({ data, curves, error, onFeature, onTool }) {
  if (!curves) return html`<${Waiting} error=${error} />`;
  const all = data.details.map((one) => ({ ...one, curve: curves.details[one.feature] }));
  const alone = all.filter((one) => one.curve.alone);
  const firm = all.filter((one) => !one.curve.alone && Math.abs(one.points) >= 1).toSorted((a, b) => Math.abs(b.points) - Math.abs(a.points));
  const level = data.score.now.level;
  const open = (feature) => {
    onFeature(feature);
    onTool("one");
  };
  return html`
    <p class="lead"><b>${alone.length} of 17 details</b> can change the level alone. ${alone.length === 0 ? `The score stays ${level} whatever single detail changes.` : alone.length <= 3 ? "The level is firm." : alone.length >= 9 ? "The level can turn easily." : ""}</p>
    ${firm.length > 0 && html`
      <ul class="even-if">${firm.slice(0, 3).map(({ feature, curve }) => html`
        <li key=${feature}><${Icon} name="lock" size="14" /><span>Even if <b>${NAMES[feature].toLowerCase()}</b> were ${isText(feature) ? "another one" : `anything from ${write(feature, curve.common[0])} to ${write(feature, curve.common[1])}${feature === "travel_kmh" ? " km/h" : ""}`}, the score would stay ${level}.</span></li>`)}</ul>`}
    <div class="strips">
      ${[...alone, ...all.filter((one) => !one.curve.alone)].map((one) => html`<${Strip} key=${one.feature} one=${one} onOpen=${() => open(one.feature)} />`)}
    </div>
    <${Note} sources=${[SOURCES.kenny, SOURCES.miller]}>
      Each strip shows the usual values of a detail from the lowest to the highest, colored by the level that the payment would have. The mark is this payment.
      "Even if" answers tell what does not matter, which makes a firm decision easier to defend.
    <//>`;
}

function Strip({ one, onOpen }) {
  const { feature, curve, value, text } = one;
  if (isText(feature)) {
    const order = curve.starts.map((name, place) => ({ name, probability: curve.probability[place] })).toSorted((a, b) => a.probability - b.probability);
    return html`<button type="button" class="strip" onClick=${onOpen}><span>${NAMES[feature]}</span>
      <span class="band-of names">${order.map(({ name, probability }) => html`<i key=${name} class=${`${levelOf(probability).tone} ${name === value ? "is-own" : ""}`} title=${`${said(name)}: ${percent(probability)}`} />`)}</span><b>${text}</b></button>`;
  }
  const [low, high] = curve.common;
  const place = (at) => 100 * across(feature, [low, high], [0, 1])(Math.min(high, Math.max(low, at)));
  const pieces = [];
  curve.starts.forEach((start, index) => {
    const end = Math.min(high, curve.starts[index + 1] ?? high);
    const from = index === 0 ? low : Math.max(low, start);
    if (end <= from) return;
    const tone = levelOf(curve.probability[index]).tone;
    const isSliver = place(end) - place(from) < 0.4;
    if (pieces.length && (isSliver || pieces.at(-1).tone === tone)) pieces.at(-1).to = end;
    else pieces.push({ tone, from, to: end });
  });
  return html`
    <button type="button" class="strip" onClick=${onOpen} title=${`From ${write(feature, low)} to ${write(feature, high)}`}><span>${NAMES[feature]}</span>
      <span class="band-of">${pieces.map((one) => html`<i key=${one.from} class=${one.tone} style=${{ left: `${place(one.from)}%`, width: `${Math.max(0.5, place(one.to) - place(one.from))}%` }} />`)}
        ${value !== null && html`<em style=${{ left: `${place(value)}%` }} />`}</span><b>${text}</b></button>`;
}

// 5. Two details at once

function TwoDetails({ data, onChanges, onTool }) {
  const strongest = useMemo(() => data.details.toSorted((a, b) => b.points - a.points).map((one) => one.feature), [data]);
  const [over, setOver] = useState(strongest[0]);
  const [up, setUp] = useState(strongest[1]);
  const { data: map, error, old } = useAnswer("/api/whatif/map", { values: data.values, across: over, up });
  const swap = (set, other, setOther, now) => (event) => {
    if (event.target.value === other) setOther(now);
    set(event.target.value);
  };
  const open = (column, row) => {
    onChanges({ [over]: map.across[column].value, [up]: map.up[row].value });
    onTool("several");
  };
  return html`
    <div class="row wrap pick">
      <label class="row">Across <select value=${over} onChange=${swap(setOver, up, setUp, over)}><${Options} /></select></label>
      <label class="row">Up <select value=${up} onChange=${swap(setUp, over, setOver, up)}><${Options} /></select></label>
    </div>
    ${error && html`<p class="problem"><${Icon} name="alarm" />${error.message}</p>`}
    ${!map && !error && html`<${Waiting} />`}
    ${map && html`<div class=${old ? "old" : ""}><${Map2} map=${map} over=${over} up=${up} onOpen=${open} /></div>`}
    <${Note} sources=${[SOURCES.ema]}>
      Every cell is this payment with two other values. Empty cells break a rule that holds for all payments, such as more payments in an hour than in a day.
      Cells with a violet mark are rarer than 99 of 100 payments. A click opens the payment in "Several details".
    <//>`;
}

function Map2({ map, over, up, onOpen }) {
  const { shares, own } = map;
  const text = LEVELS.filter((one) => shares[one.name] > 0).map((one) => `${share(shares[one.name], 0)} ${one.name}`);
  const cells = map.probability.flatMap((row, y) => row.map((one, x) => (one === null ? null : map.rare[y][x]))).filter((one) => one !== null);
  const allRare = cells.every(Boolean);
  return html`
    <p>Of ${cells.length} possible pairs of values, ${listed(text)}. ${allRare ? "All of them are rarer than 99 of 100 payments, because other details of this payment are rare too." : ""}</p>
    <div class="scroll" tabindex="0">
      <table class="map"><tbody>
        ${map.up.map((row, y) => ({ row, y })).toReversed().map(({ row, y }) => html`
          <tr key=${y}><th scope="row">${row.text}</th>
            ${map.across.map((column, x) => {
              const probability = map.probability[y][x];
              if (probability === null) return html`<td key=${x} class="impossible" title="No payment can have both values" />`;
              const level = levelOf(probability);
              const isOwn = own[0] === x && own[1] === y;
              return html`<td key=${x}><button type="button" class=${`${level.tone} ${isOwn ? "is-own" : ""} ${map.rare[y][x] && !allRare ? "is-rare" : ""}`}
                aria-label=${`${column.text}, ${row.text}: ${percent(probability)}, ${level.name}`} onClick=${() => onOpen(x, y)}
                ...${withTip(() => html`<${Tip} title=${`${percent(probability)}, ${level.name}`} rows=${[{ value: column.text, name: NAMES[over].toLowerCase() }, { value: row.text, name: NAMES[up].toLowerCase() }]}
                  note=${isOwn ? "Closest to this payment" : map.rare[y][x] ? "A rare combination" : undefined} />`)}><span>${probability < 0.005 ? "<1" : Math.round(probability * 100)}</span></button></td>`;
            })}</tr>`)}
        <tr><td />${map.across.map((column, x) => html`<th key=${x} scope="col">${isText(over) ? column.text : write(over, column.value)}</th>`)}</tr>
      </tbody></table>
    </div>
    <p class="soft"><small>${NAMES[up]} upwards, ${NAMES[over].toLowerCase()} across. The numbers are percent, and the outlined cell is the closest to this payment.</small></p>`;
}
