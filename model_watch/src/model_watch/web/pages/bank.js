// How a day of the bank comes about, in five steps. A slider changes a copy of today, and a
// button takes the change to the bank.
import { html, useEffect, useRef, useState } from "../kit/dom.js";
import { capital, count, day as dayName, decimal, euros, many, share, short } from "../kit/format.js";
import { address, ask, useChoice, useData, useRoute } from "../kit/live.js";
import { Area, Bar, Cursor, Line, Plot, Tip, withTip } from "../kit/plot.js";
import { around, band, linear, logarithmic } from "../kit/scales.js";
import { Button, Card, Choice, Code, copy, Dialog, download, Field, Figure, Icon, Note, Pairs, say, Slider, To } from "../kit/ui.js";
import {
  act, Bankside, Family, inForce, kindOf, LAB, saysShape, SHAPES, ShapePicture, strengthText, today, useRested,
} from "../lab.js";
import { SOURCES } from "../sources.js";

const sum = (values) => values.reduce((total, value) => total + value, 0);

const STEPS = [
  {
    id: "cardholders", icon: "person", name: "Cardholders",
    story: "Each has a home, a budget, usual hours, shops they return to, and devices. Some of them travel.",
    kinds: ["new_customers", "travel_season"], settings: ["cards"],
    fact: (day) => count(day.cards), unit: "cards in use", tells: (day) => `${share(day.abroad)} are abroad`,
  },
  {
    id: "purchases", icon: "cart", name: "Purchases",
    story: "They buy at their own hours, in their own kinds of shops, and spend what they usually spend there.",
    kinds: ["online_shopping", "price_rise", "game_credits"], settings: ["payments_per_day"],
    fact: (day) => count(day.payments - day.fraud), unit: "genuine payments", tells: (day) => `${euros(day.amount / day.payments)} on average`,
  },
  {
    id: "attacks", icon: "thief", name: "Attacks",
    story: "Thieves follow one of six schemes. Some of them copy what the cardholder does.",
    kinds: ["careful_fraudsters", "remote_access", "fraud_wave"], settings: ["fraud_share", "imitation"],
    fact: (day) => count(sum(day.schemes)), unit: "attacks a day", tells: (day) => `${share(day.known_device, 0)} on a known device`,
  },
  {
    id: "messages", icon: "envelope", name: "Messages",
    story: "Each payment becomes a message in Kafka. What the message says can be wrong.",
    kinds: ["missing_devices", "amounts_in_cents"], settings: [],
    fact: (day) => count(day.payments), unit: "messages", tells: (day) => `${share(day.without_device)} online without a device`,
  },
  {
    id: "reports", icon: "bell", name: "Reports",
    story: "Days later a cardholder notices the theft and reports it. That is all the bank ever learns.",
    kinds: ["slow_reports", "lost_reports"], settings: [],
    fact: (day) => share(day.reported[7]), unit: "of the fraud is known", tells: () => "a week after the payment",
  },
];

const SETTINGS = {
  cards: { name: "Cards", min: 2000, max: 60000, step: 1000, write: count },
  payments_per_day: { name: "Payments per card and day", min: 0.5, max: 5, step: 0.1, write: (value) => decimal(value) },
  imitation: { name: "How often a thief copies a habit", min: 0, max: 1, step: 0.05, write: (value) => share(value, 0) },
  fraud_share: { name: "Share of fraud among the payments", min: 0, max: 0.02, step: 0.0005, write: (value) => share(value, 2) },
};

export const Bank = () => html`
  <${Bankside} title="How a day is made" intro="The bank and its customers are simulated, step by step. Move a slider to see what a change does to a day, then let it happen at the bank.">
    ${(status, kinds) => html`<${Studio} status=${status} kinds=${kinds} />`}
  <//>`;

function Studio({ status, kinds }) {
  const { query } = useRoute();
  const { data: world } = useData(`${LAB}/world`);
  const [draft, setDraft] = useChoice("draft", {});
  const [other, setOther] = useChoice("other-bank", {});
  const step = STEPS.find((one) => one.id === query.step) ?? STEPS[0];
  const here = inForce(status);
  const wanted = Object.fromEntries(Object.entries({ ...here, ...draft }).filter(([, value]) => value > 0));
  const { data, waiting, error } = usePreview(useRested(wanted), useRested(other), status.day);
  if (!world) return null;
  const isCalm = !Object.keys(wanted).length && !Object.keys(other).length;
  const isDraft = Object.keys(draft).length + Object.keys(other).length > 0;
  const names = { now: isDraft ? "With your changes" : "Today at the bank", then: "On a calm day" };
  const move = (name, value) => setDraft(value === (here[name] ?? 0) ? omit(draft, name) : { ...draft, [name]: value });
  const hidden = status.changes.filter((one) => !one.kind).length;
  return html`
    ${hidden > 0 && html`
      <div class="banner"><${Icon} name="hidden" /><p>${hidden === 1 ? "A hidden change is" : `${hidden} hidden changes are`} at work or about to start. This page does not show ${hidden === 1 ? "it" : "them"}, or it would give the answer away.</p></div>`}
    <ol class="path five">
      ${STEPS.map((one) => {
        const changed = one.kinds.some((kind) => wanted[kind]) || one.settings.some((name) => name in other);
        const [now, then] = data ? [one.fact(data.changed), one.fact(data.calm)] : ["–", "–"];
        return html`
          <li key=${one.id}>
            <${To} href=${address("bank", { step: one.id })} replace aria-current=${one === step ? "step" : undefined}
                   class=${`card step ${one === step ? "is-open" : ""}`}>
              <span class="row spread"><span class="row soft"><${Icon} name=${one.icon} />${one.name}</span>${changed && html`<i class="touched" title="Differs from a calm day" />`}</span>
              <span><strong>${now}</strong><small>${one.unit}${now === then ? "" : `, ${then} when calm`}</small></span>
              <small class="answer">${data ? one.tells(data.changed) : "–"}</small>
            <//>
          </li>`;
      })}
    </ol>
    <div class="two studio">
      <${Card} kind="figure sticky">
        <header><div><h3>${step.name}</h3><p class="soft">${step.story}</p></div></header>
        <div>
          ${step.kinds.map((name) => {
            const kind = kindOf(kinds, name);
            const level = draft[name] ?? here[name] ?? 0;
            return html`
              <div key=${name} class="knob">
                <${Slider} name=${kind.title} value=${level} says=${strengthText(level)} help=${`${kind.story}.`} onInput=${(value) => move(name, value)} />
                <span class="row wrap"><${Family} kinds=${kinds} name=${kind.family} />${here[name] && html`<span class="pill blue">At the bank: ${strengthText(here[name])}</span>`}</span>
              </div>`;
          })}
        </div>
        ${step.settings.length > 0 && html`
          <details class="settings">
            <summary>Settings of the bank</summary>
            <p class="soft"><small>They hold from the first payment on, so the running bank keeps its own. A new start can have others.</small></p>
            ${step.settings.map((name) => {
              const knob = SETTINGS[name];
              const own = world.settings[name];
              return html`
                <${Slider} key=${name} ...${knob} value=${other[name] ?? own} says=${knob.write(other[name] ?? own)}
                  onInput=${(value) => setOther(value === own ? omit(other, name) : { ...other, [name]: value })} />`;
            })}
          </details>`}
        <${Note} sources=${[SOURCES.lu, SOURCES.gama]}>
          The family says what a model suffers. With data drift the payments change, and two payments that look the same
          are fraud as often as before. With concept drift they are fraud more or less often. Label shift means more fraud of
          the known kinds. In the last two families the bank is as before, and its data is not.
        <//>
      <//>
      <div class=${`stack ${waiting ? "old" : ""}`}>
        ${error && html`<div class="banner alarm"><p>${error.message}</p></div>`}
        ${data && html`<${PICTURES[step.id]} now=${data.changed} then=${isCalm ? null : data.calm} data=${data} world=${world} names=${names} />`}
      </div>
    </div>
    ${isDraft && html`<${Take} ...${{ draft, setDraft, other, setOther, here, kinds, status, world }} />`}`;
}

const omit = (values, name) => Object.fromEntries(Object.entries(values).filter(([one]) => one !== name));

/** A day of the calm bank and the same day with changes. An older answer is dropped when a newer question is out. */
function usePreview(changes, bank, day) {
  const [state, setState] = useState({ waiting: true });
  const latest = useRef(0);
  const question = JSON.stringify({ changes, bank, day });
  useEffect(() => {
    const number = ++latest.current;
    setState((before) => ({ ...before, waiting: true }));
    ask(`${LAB}/preview`, { method: "POST", body: { changes, bank, day } }).then(
      (data) => number === latest.current && setState({ data, waiting: false }),
      (error) => number === latest.current && setState((before) => ({ ...before, error, waiting: false })),
    );
  }, [question]);
  return state;
}

// --- The pictures of each step. `then` is a calm day in gray, or null if today is one. ---

const legend = (then, names, shape = "bar", tone = "blue") =>
  then && [{ tone, name: names.now, shape }, { tone: "gray", name: names.then, shape }];

/** Rows for `Pairs` from [name, value of a day, hint]. */
const compare = (now, then, rows) => rows.map(([name, read, hint]) => ({ name, is: read(now), was: then ? read(then) : undefined, hint }));

/** The table of a figure: rows of [name, today, on a calm day]. */
const numbers = (what, names, then, rows, write = count) => () => ({
  head: [what, names.now, ...(then ? [names.then] : [])],
  numbers: [1, 2],
  rows: rows.map(([name, is, was]) => [name, write(is), ...(then ? [write(was)] : [])]),
});

/** Two bars per row, with the same rows as a table. */
const Compared = ({ title, sub, what, rows, then, names, write = count, tone = "blue", width }) => html`
  <${Figure} title=${title} sub=${sub} legend=${legend(then, names, "bar", tone)}
    table=${numbers(what, names, then, rows.map((row) => [row.name, row.is, row.was]), write)}>
    <${Pairs} write=${write} tone=${tone} now=${names.now.toLowerCase()} then="on a calm day" width=${width} rows=${rows} />
  <//>`;

const PICTURES = {
  cardholders: ({ now, then, world, names }) => html`
    <${Figure} title="Where they pay" sub=${then ? "Payments by city. A ring shows a calm day." : "Payments of today by city"} legend=${then && [{ tone: "blue", name: names.now, shape: "dot" }, { tone: "gray", name: names.then, shape: "ring" }]}
      table=${numbers("City", names, then, world.cities.map((city, place) => [city.name, now.cities[place], then?.cities[place]]).toSorted((a, b) => b[1] - a[1]))}>
      <${WorldMap} world=${world} now=${now.cities} then=${then?.cities} names=${names} />
    <//>
    <${Compared} title="Who they are" what="Cards" then=${then} names=${names} width=${190} rows=${compare(now, then, [
      ["Cards in use", (day) => day.cards],
      ["From another bank", (day) => day.joined, "Their owners have habits, and this bank does not know them."],
      ["Cardholders abroad", (day) => day.abroad * day.cards],
    ])} />`,

  purchases: ({ now, then, data, world, names }) => html`
    <div class="columns" style="--least: 300px">
      <${ByHour} title="In shops, by the hour" now=${now.in_person} then=${then?.in_person} hours=${data.hours} names=${names} />
      <${ByHour} title="Online, by the hour" now=${now.online} then=${then?.online} hours=${data.hours} names=${names} />
    </div>
    <${Amounts} now=${now.amounts} then=${then?.amounts} edges=${data.amount_edges} names=${names} />
    <${Compared} title="What they buy" sub="Payments by kind of shop" what="Kind of shop" then=${then} names=${names}
      rows=${compare(now, then, world.categories.map((name, place) => [capital(name), (day) => day.categories[place]]))
        .toSorted((a, b) => (b.was ?? b.is) - (a.was ?? a.is))} />`,

  attacks: ({ now, then, world, names }) => html`
    <${Compared} title="Attacks a day, by scheme" sub="On average over four weeks. One attack can make several payments." what="Scheme"
      then=${then} names=${names} tone="orange" width=${150} write=${(value) => decimal(value, 1)}
      rows=${compare(now, then, world.schemes.map(({ name, story }, place) => [capital(name), (day) => day.schemes[place], `${story}.`]))} />
    <${Compared} title="What thieves copy" sub="An attack that resembles the cardholder is hard to find." what="Share of the attacks"
      then=${then} names=${names} tone="orange" width=${220} write=${(value) => share(value, 0)} rows=${compare(now, then, [
        ["Pay where the cardholder is", (day) => day.near_cardholder],
        ["Use the cardholder's device", (day) => day.known_device],
      ])} />`,

  messages: ({ now, then, data, names }) => html`
    <${Message} example=${data.example} />
    <${Compared} title="What is wrong in the messages" what="Fault" then=${then} names=${names} tone="orange" width=${220}
      write=${(value) => share(value)} rows=${compare(now, then, [
        ["Online payments without a device", (day) => day.without_device, "A few are always missing, because some browsers hide them."],
        ["Payments with a wrong amount", (day) => day.wrong_amounts / day.payments],
      ])} />`,

  reports: ({ now, then, names }) => html`<${Reported} now=${now.reported} then=${then?.reported} names=${names} />`,
};

const EUROPE = { west: -12, east: 32, south: 34, north: 58 };

/** The cities of Europe on a map. The coasts are Natural Earth's. */
function WorldMap({ world, now, then, names }) {
  const { data: land } = useData("/europe.json");
  const [width, height] = [640, 470];
  const x = linear([EUROPE.west, EUROPE.east], [0, width]);
  // The projection of Mercator keeps the shape of the coasts.
  const north = (latitude) => Math.log(Math.tan(Math.PI / 4 + (latitude * Math.PI) / 360));
  const up = linear([north(EUROPE.south), north(EUROPE.north)], [height, 0]);
  const y = (latitude) => up(north(latitude));
  const most = Math.max(...now, ...(then ?? []));
  const size = (value) => Math.max(1.5, 26 * Math.sqrt(value / most));
  const isNear = ({ latitude, longitude }) =>
    longitude > EUROPE.west && longitude < EUROPE.east && latitude > EUROPE.south && latitude < EUROPE.north;
  const cities = world.cities.map((city, place) => ({ ...city, now: now[place], then: then?.[place] }));
  const near = cities.filter(isNear).toSorted((a, b) => b.now - a.now);
  const far = cities.filter((city) => !isNear(city));
  const coast = land?.flatMap((part) => part.map((ring) => `M${ring.map(([a, b]) => `${x(a).toFixed(1)} ${y(b).toFixed(1)}`).join("L")}Z`)).join("");
  // A name is written where it covers no other one. The busiest cities come first.
  const written = [];
  for (const city of near) {
    const box = { x: x(city.longitude), y: y(city.latitude) - size(city.now) - 5, half: city.name.length * 3.4 + 4 };
    if (city.now > most * 0.2 && written.every((one) => Math.abs(one.x - box.x) > one.half + box.half || Math.abs(one.y - box.y) > 14)) written.push({ ...box, name: city.name });
  }
  const abroad = (cities) => count(sum(cities));
  return html`
    <svg viewBox=${`0 0 ${width} ${height}`} class="map" role="group" aria-label="Payments by city">
      <path class="land" d=${coast} />
      ${near.map((city) => html`
        <g key=${city.name} tabindex="0" transform=${`translate(${x(city.longitude)} ${y(city.latitude)})`}
           ...${withTip(() => html`<${Tip} title=${`${city.name}, ${city.country}`} rows=${[
             { tone: "blue", value: count(city.now), name: then ? names.now.toLowerCase() : "payments today" },
             then && { tone: "gray", value: count(city.then), name: "on a calm day" },
           ]} />`)}>
          <circle class="catch" r="14" />
          <circle class="town" r=${size(city.now)} />
          ${then && html`<circle class="town-before" r=${size(city.then)} />`}
        </g>`)}
      ${written.map((one) => html`<text key=${one.name} class="tick" x=${one.x} y=${one.y} text-anchor="middle">${one.name}</text>`)}
    </svg>
    <p class="soft"><small>Outside of this map: ${abroad(far.map((city) => city.now))} payments in ${many(far.filter((city) => city.now).length, "city", "cities")} overseas${then ? `, ${abroad(far.map((city) => city.then))} on a calm day` : ""}.</small></p>`;
}

const clock = (hour) => `${String(hour).padStart(2, "0")}:00`;

function ByHour({ title, now, then, hours, names }) {
  const places = now.map((_, place) => place);
  const top = around([...now, ...(then ?? [])], { floor: 0, wanted: 3 });
  const change = then ? sum(now) / sum(then) - 1 : 0;
  const difference = Math.abs(change) < 0.005 ? "" : `, ${share(Math.abs(change))} ${change > 0 ? "more" : "fewer"} than on a calm day`;
  return html`
    <${Figure} title=${title} sub=${`${count(sum(now))} payments${difference}`} legend=${legend(then, names, "line")}
      table=${numbers("Hour", names, then, places.map((place) => [clock(hours[place]), now[place], then?.[place]]))}>
      <${Plot} height=${170} left=${42} label=${title} x=${(range) => band(places, range)} y=${(range) => linear(top, range)}
        yTicks=${{ wanted: 3, format: short }} xTicks=${{ values: places.filter((place) => hours[place] % 6 === 0), format: (place) => clock(hours[place]), space: 40 }}>
        ${(x, y, width, height) => html`
          <${Area} tone="blue" points=${places.map((place) => [x.middle(place), y(0), y(now[place])])} />
          ${then && html`<${Line} tone="gray" points=${places.map((place) => [x.middle(place), y(then[place])])} />`}
          <${Line} points=${places.map((place) => [x.middle(place), y(now[place])])} />
          <${Cursor} at=${places.map(x.middle)} width=${width} height=${height} label=${title}
            tip=${(place) => html`<${Tip} title=${`${clock(hours[place])} to ${clock((hours[place] + 1) % 24)}`} rows=${[
              { tone: "blue", value: count(now[place]), name: then ? names.now.toLowerCase() : "payments" },
              then && { tone: "gray", value: count(then[place]), name: "on a calm day" },
            ]} />`} />`}
      <//>
    <//>`;
}

function Amounts({ now, then, edges, names }) {
  const places = now.map((_, place) => place);
  const top = around([...now, ...(then ?? [])], { floor: 0, wanted: 3 });
  return html`
    <${Figure} title="What they spend" sub="Payments by amount. Each bar covers amounts up to 26% larger than the one before."
      legend=${then && [{ tone: "blue", name: names.now }, { tone: "ink", name: names.then, shape: "line" }]}
      table=${numbers("Amount", names, then, places.map((place) => [`${euros(edges[place])} to ${euros(edges[place + 1])}`, now[place], then?.[place]]))}>
      <${Plot} height=${190} left=${42} label="Payments by amount"
        x=${(range) => logarithmic([edges[0], edges.at(-1)], range)} y=${(range) => linear(top, range)}
        yTicks=${{ wanted: 3, format: short }} xTicks=${{ values: [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000], format: (value) => `€${count(value)}`, space: 46 }}>
        ${(x, y, width, height) => {
          const middle = (place) => (x(edges[place]) + x(edges[place + 1])) / 2;
          return html`
            ${places.map((place) => html`<${Bar} key=${place} x=${x(edges[place]) + 0.75} width=${x(edges[place + 1]) - x(edges[place]) - 1.5} y=${y(now[place])} height=${height - y(now[place])} />`)}
            ${then && html`<${Line} tone="ink" kind="thin" points=${places.flatMap((place) => [[x(edges[place]), y(then[place])], [x(edges[place + 1]), y(then[place])]])} />`}
            <${Cursor} at=${places.map(middle)} width=${width} height=${height} column=${middle(1) - middle(0)} label="Payments by amount"
              tip=${(place) => html`<${Tip} title=${`${euros(edges[place])} to ${euros(edges[place + 1])}`} rows=${[
                { tone: "blue", value: count(now[place]), name: then ? names.now.toLowerCase() : "payments" },
                then && { tone: "gray", value: count(then[place]), name: "on a calm day" },
              ]} />`} />`;
        }}
      <//>
    <//>`;
}

/** One payment as Kafka holds it. If the message is wrong, what happened stands next to it. */
function Message({ example }) {
  const fields = Object.keys(example.made);
  const text = (value) => (typeof value === "string" ? `"${value}"` : String(value));
  if (fields.every((field) => example.made[field] === example.sent[field])) {
    return html`
      <${Figure} title="A message of today" sub="The scorecard sees these fields and nothing else. No field says whether the payment is fraud.">
        <div class="message"><pre tabindex="0">${fields.map((field) => html`<span key=${field}>${`${field}: ${text(example.sent[field])}`}</span>`)}</pre></div>
      <//>`;
  }
  const column = (name, payment) => html`
    <div>
      <b>${name}</b>
      <pre tabindex="0">${fields.map((field) => html`<span key=${field} class=${example.made[field] === example.sent[field] ? "" : "wrong"}>${`${field}: ${text(payment[field])}`}</span>`)}</pre>
    </div>`;
  return html`
    <${Figure} title="A broken message" sub="The payment is genuine. The scorecard sees only what the shop sent.">
      <div class="columns message" style="--least: 260px">${column("What happened", example.made)}${column("What the shop sent", example.sent)}</div>
    <//>`;
}

function Reported({ now, then, names }) {
  const days = now.map((_, place) => place);
  return html`
    <${Figure} title="When the bank hears of a fraud" legend=${legend(then, names, "line", "orange")}
      sub=${`After a week it knows of ${share(now[7])} of the fraudulent payments${then && then[7] !== now[7] ? `, on calm days of ${share(then[7])}` : ""}. Some are never reported.`}
      note="Every model of fraud lives with this delay. The scorecard learns from reports that are weeks old, and nobody can count today what it missed today."
      sources=${[SOURCES.dalpozzolo]}
      table=${numbers("Days after the payment", names, then, days.map((one) => [one, now[one], then?.[one]]), share)}>
      <${Plot} height=${280} left=${46} right=${28} label="Share of the fraud that is known, by days after the payment" x=${(range) => linear([0, days.length - 1], range)} y=${(range) => linear([0, 1], range)}
        yTicks=${{ format: (value) => share(value, 0) }} xTicks=${{ values: [0, 7, 14, 21, 28], format: (value) => (value ? `${value} days` : "Same day"), space: 60 }}>
        ${(x, y, width, height) => html`
          <${Area} tone="orange" points=${days.map((one) => [x(one), y(0), y(now[one])])} />
          ${then && html`<${Line} tone="gray" points=${days.map((one) => [x(one), y(then[one])])} />`}
          <${Line} tone="orange" points=${days.map((one) => [x(one), y(now[one])])} />
          <${Cursor} at=${days.map(x)} width=${width} height=${height} label="Known fraud by days"
            tip=${(place) => html`<${Tip} title=${place ? `${many(place, "day")} after the payment` : "On the day of the payment"} rows=${[
              { tone: "orange", value: share(now[place]), name: then ? names.now.toLowerCase() : "of the fraud is known" },
              then && { tone: "gray", value: share(then[place]), name: "on a calm day" },
            ]} />`} />`}
      <//>
    <//>`;
}

// --- From the copy to the bank ---

/** What was changed in the copy, and the button that takes it to the bank. */
function Take({ draft, setDraft, other, setOther, here, kinds, status, world }) {
  const [asked, setAsked] = useState(false);
  const isOther = Object.keys(other).length > 0;
  const chip = (name, text, drop) => html`
    <span key=${name} class="chip">${text}<button type="button" aria-label=${`Undo: ${text}`} onClick=${drop}><${Icon} name="close" size="10" /></button></span>`;
  return html`
    <div class="take" role="region" aria-label="Your changes">
      <div class="row wrap">
        ${Object.entries(draft).map(([name, value]) => chip(name, `${kindOf(kinds, name).title}: ${strengthText(value).toLowerCase()}`, () => setDraft(omit(draft, name))))}
        ${Object.keys(other).map((name) => chip(name, `${SETTINGS[name].name}: ${SETTINGS[name].write(other[name])}`, () => setOther(omit(other, name))))}
      </div>
      <div class="row push">
        <${Button} kind="quiet" action=${() => { setDraft({}); setOther({}); }}>Undo all<//>
        <${Button} kind="main" icon=${isOther ? "file" : "play"} action=${() => setAsked(true)}>${isOther ? "Start a bank like this" : "Let it happen"}<//>
      </div>
      ${isOther
        ? html`<${NewBank} open=${asked} onClose=${() => setAsked(false)} draft=${draft} other=${other} world=${world} />`
        : html`<${LetHappen} open=${asked} onClose=${() => setAsked(false)} ...${{ draft, setDraft, here, kinds, status }} />`}
    </div>`;
}

function LetHappen({ open, onClose, draft, setDraft, here, kinds, status }) {
  const [plan, setPlan] = useState({ shape: "sudden", days: 14, in_days: 1 });
  const started = Object.entries(draft).filter(([, value]) => value > 0);
  const ended = Object.keys(draft).filter((name) => draft[name] < (here[name] ?? 0));
  const first = today(status, plan.in_days);
  const start = async () => {
    // Two changes of a kind count as the stronger one, so a weaker one replaces what is in force.
    for (const [number, change] of status.changes.entries()) {
      if (ended.includes(change.kind) && !change.ends_at) await act(`changes/${number}/end`);
    }
    for (const [kind, strength] of started) await act("changes", { kind, strength, ...plan });
    say(started.length ? `It begins on ${dayName(first)}. Skip some days to see what the monitor makes of it.` : "The next day is without it.");
    setDraft({});
    onClose();
  };
  return html`
    <${Dialog} title="Let it happen at the bank" open=${open} onClose=${onClose}>
      <ul class="stack tight">
        ${Object.entries(draft).map(([name, value]) => html`
          <li key=${name}><b>${kindOf(kinds, name).title}</b> <span class="soft">${here[name] ? `from ${strengthText(here[name])} to ${strengthText(value).toLowerCase()}` : `at ${strengthText(value)} of its full effect`}</span></li>`)}
      </ul>
      ${started.length > 0 && html`<${Plan} plan=${plan} setPlan=${setPlan} status=${status} />`}
      ${ended.length > 0 && html`<p class="soft">What is in force of ${ended.map((name) => `“${kindOf(kinds, name).title}”`).join(" and ")} ends with this day.</p>`}
      <div class="row"><${Button} kind="main push" icon="play" action=${start}>${started.length ? "Let it happen" : "End it"}<//></div>
    <//>`;
}

/** When a change begins and how it comes. */
export function Plan({ plan, setPlan, status }) {
  const { shape, days, in_days: wait } = plan;
  const set = (values) => setPlan({ ...plan, ...values });
  return html`
    <${Field} name="First day" group>
      <${Choice} label="First day" value=${wait} onChange=${(in_days) => set({ in_days })} items=${[{ value: 1, name: "Tomorrow" }, { value: 3, name: "In 3 days" }, { value: 7, name: "In a week" }]} />
    <//>
    <${Field} name="How it comes" group>
      <div class="shapes" role="radiogroup" aria-label="How it comes">
        ${SHAPES.map(({ value, name }) => html`
          <button key=${value} type="button" role="radio" aria-checked=${value === shape} onClick=${() => set({ shape: value })}>
            <${ShapePicture} shape=${value} days=${value === "recurring" ? 7 : 14} />${name}</button>`)}
      </div>
    <//>
    ${shape !== "sudden" && html`<${Slider} name="Days" min=${2} max=${30} step=${1} value=${days} says=${many(days, "day")} onInput=${(value) => set({ days: value })} />`}
    <p class="soft">From ${dayName(today(status, wait))} at 04:00 on, ${saysShape(shape, days)}. Payments that were already sent stay as they are.</p>`;
}

/** Other settings need another start, because Kafka and the tables hold the payments of this bank. */
function NewBank({ open, onClose, draft, other, world }) {
  const bank = Object.entries({ ...world.settings, ...other }).filter(([, value]) => value !== null);
  const changes = Object.entries(draft).filter(([, value]) => value > 0);
  const text = [
    "# yaml-language-server: $schema=../contracts/scenario.schema.json",
    "title: My bank",
    "bank:",
    ...bank.map(([name, value]) => `  ${name}: ${value}`),
    ...(changes.length ? ["changes:", ...changes.flatMap(([kind, strength]) => [`  - kind: ${kind}`, `    strength: ${strength}`])] : []),
    "",
  ].join("\n");
  const commands = "make clean\nmake up SCENARIO=my-bank";
  return html`
    <${Dialog} title="Start a bank like this" open=${open} onClose=${onClose}>
      <p>The running bank keeps its cards and habits, because Kafka and the tables hold its payments. Save this file in the folder <code>scenarios</code>, then start again with it.</p>
      <${Code}>${text}<//>
      <${Code}>${commands}<//>
      <p class="soft"><small>The first command removes the payments of the running bank.</small></p>
      <div class="row"><span class="push" /><${Button} icon="copy" action=${() => copy(commands)}>Copy the commands<//><${Button} icon="download" kind="main" action=${() => download("my-bank.yaml", text)}>Save my-bank.yaml<//></div>
    <//>`;
}
