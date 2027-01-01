// What the pages of the simulated bank share: its clock, its changes and how to steer it.
import { html, useEffect, useState } from "./kit/dom.js";
import { capital, day as dayName, dayLong, many, share, time } from "./kit/format.js";
import { address, ask, refresh, useData } from "./kit/live.js";
import { Button, Choice, Icon, say, State, To, Waiting } from "./kit/ui.js";
import { MONITOR, worst } from "./monitor.js";

export const LAB = "/api/lab";
const STATUS = `${LAB}/status`;
const HOUR = 3_600_000;
export const DAY = 24 * HOUR;

// A day of the bank lasts from 04:00 to 04:00 UTC, because the fewest payments are made then.
const dayOf = (value) => Math.floor((new Date(value).getTime() - 4 * HOUR) / DAY);
const dayStart = (number) => new Date(number * DAY + 4 * HOUR);
/** The calendar day of the bank to which a time belongs: 2026-03-02 */
export const bankDay = (value) => new Date(dayOf(value) * DAY).toISOString().slice(0, 10);
/** When today began at the bank, or the day some days later. */
export const today = (status, later = 0) => dayStart(dayOf(status.simulated_time) + later);

export const useKinds = () => useData(`${LAB}/changes/kinds`).data;

/** Sends a wish to the bank and shows its new state at once. */
export async function act(path, body, method = "POST", type) {
  const answer = await ask(`${LAB}/${path}`, { method, body, type });
  await refresh(STATUS);
  return answer;
}

/** A page of the simulated bank with its clock on top. */
export function Bankside({ title, children, intro }) {
  const { data: status, error } = useData(STATUS, { every: 2 });
  const kinds = useKinds();
  return html`
    <header class="head"><div><h1>${title}</h1><p>${intro}</p></div></header>
    ${status && kinds ? html`<${Clock} status=${status} />${children(status, kinds)}` : html`<${Waiting} error=${error} url=${STATUS} />`}`;
}

const SPEEDS = [
  { value: 1, name: "Real time" },
  { value: 60, name: "A day in 24 min" },
  { value: 300, name: "5 min" },
  { value: 1440, name: "1 min" },
];
const SKIPS = [[1, "Tomorrow"], [3, "3 days"], [7, "A week"]];

const skipped = (days) => act("skip", { days }).then(() => say(`Sends ${days === 1 ? "the rest of today" : many(days, "day")} at once. The monitor follows within a minute or two.`));

function Clock({ status }) {
  const phase = !status.running
    ? { name: "Paused", kind: "" }
    : status.waiting
      ? { name: "Waits for the scoring", kind: "watch" }
      : status.live
        ? { name: "Live", kind: "blue" }
        : { name: "Sends whole days at once", kind: "blue" };
  const speeds = SPEEDS.some((one) => one.value === status.speed) ? SPEEDS : [...SPEEDS, { value: status.speed, name: `${status.speed}×` }];
  const setSpeed = (speed) => act("speed", { speed }, "PUT").catch((error) => say(error.message, "alarm"));
  return html`
    <section class="card clock" aria-label="The clock of the simulated bank">
      <div class="row">
        <${Button} kind="main round" icon=${status.running ? "pause" : "play"} title=${status.running ? "Pause" : "Go on"}
                   action=${() => act(status.running ? "stop" : "start")} />
        <div class="now">
          <strong>${dayLong(status.simulated_time)}, ${time(status.simulated_time)}</strong>
          <span class=${`pill ${phase.kind}`}>${phase.name}</span>
        </div>
      </div>
      <div class="control"><small>Speed</small><${Choice} label="Speed" items=${speeds} value=${status.speed} onChange=${setSpeed} /></div>
      <div class="control"><small>Skip to</small>
        <div class="row">
          ${SKIPS.map(([days, name]) => html`<${Button} key=${days} kind="small" action=${() => skipped(days)}>${name}<//>`)}
        </div>
      </div>
      <${Judged} status=${status} />
      ${status.last_error && html`<p class="wide"><${State} state="alarm">${status.last_error}<//></p>`}
    </section>`;
}

/** How far the monitor is, because it needs a minute for a day that was skipped. */
function Judged({ status }) {
  const { data } = useData(MONITOR, { every: 5 });
  const days = data?.days ?? [];
  const last = days.at(-1);
  const behind = last ? dayOf(status.simulated_time) - Math.floor(Date.parse(last) / DAY) - 1 : 0;
  return html`
    <div class="control">
      <small>The monitor</small>
      ${last
        ? html`<${To} class="judged" href=${address("", { day: null })}>
            <${State} state=${worst(Object.values(data.states.at(-1)))} />
            <span>${behind > 0 ? `${many(behind, "day")} behind` : `Judged ${dayName(last)}`}</span><${Icon} name="right" size="12" /><//>`
        : html`<span class="judged soft">No verdict yet</span>`}
    </div>`;
}

// --- Changes ---

export const FAMILY_ICONS = {
  "data drift": "inputs", "concept drift": "thief", "label shift": "trend", "broken data": "wrench", "label trouble": "clock",
};
const HIDDEN = { title: "A hidden change", story: "Find out what it is", family: "" };

export const kindOf = (kinds, name) => kinds.kinds.find((one) => one.name === name) ?? HIDDEN;

export const Family = ({ kinds, name }) => html`
  <span class="pill" title=${`${kinds.families[name]}.`}><${Icon} name=${FAMILY_ICONS[name] ?? "question"} size="13" />${capital(name)}</span>`;

export const SHAPES = [
  { value: "sudden", name: "At once", says: () => "in full from the first day on" },
  { value: "gradual", name: "Slowly", says: (days) => `a little more each day, in full after ${many(days, "day")}` },
  { value: "temporary", name: "For a while", says: (days) => `for ${many(days, "day")}` },
  { value: "recurring", name: "Comes and goes", says: (days) => `${many(days, "day")} with it, then ${many(days, "day")} without` },
];
export const saysShape = (shape, days) => SHAPES.find((one) => one.value === shape).says(days);

/** How much of a change is in force on the day that begins at a time, as the simulation has it. */
export function levelOn(change, start) {
  const passed = Math.round((start - Date.parse(change.starts_at)) / DAY);
  if (passed < 0 || (change.ends_at && start >= Date.parse(change.ends_at))) return 0;
  const { shape, days, strength } = change;
  if (shape === "gradual") return strength * Math.min(1, (passed + 1) / days);
  if (shape === "temporary") return passed < days ? strength : 0;
  if (shape === "recurring") return Math.floor(passed / days) % 2 === 0 ? strength : 0;
  return strength;
}

/** The changes in force today by kind, without the hidden ones. */
export function inForce(status) {
  const start = today(status).getTime();
  const levels = {};
  for (const change of status.changes.filter((one) => one.kind)) {
    const level = levelOn(change, start);
    if (level > 0) levels[change.kind] = Math.max(level, levels[change.kind] ?? 0);
  }
  return levels;
}

/** The shape of a change over a month. */
export function ShapePicture({ shape, days, width = 72, height = 22 }) {
  const change = { shape, days, strength: 1, starts_at: new Date(3 * DAY).toISOString(), ends_at: null };
  const step = width / 31;
  const top = (place) => height - 2 - levelOn(change, place * DAY) * (height - 3);
  const edge = Array.from({ length: 31 }, (_, place) => `V${top(place).toFixed(1)}H${((place + 1) * step).toFixed(1)}`).join("");
  return html`<svg width=${width} height=${height} aria-hidden="true" class="shape"><path d=${`M0 ${height}${edge}V${height}Z`} /></svg>`;
}

/** A value that follows another one after a short rest, so that a slider asks once and not 60 times. */
export function useRested(value, wait = 120) {
  const [rested, setRested] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setRested(value), wait);
    return () => clearTimeout(timer);
  }, [JSON.stringify(value)]);
  return rested;
}

export const strengthText = (value) => (value > 0 ? share(value, 0) : "Off");
