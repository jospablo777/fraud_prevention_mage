// The cases that wait for a decision, in the order that the analyst chose.
import { html, useEffect, useMemo, useRef, useState } from "../kit/dom.js";
import { count, day, dayShort, euros, many, time } from "../kit/format.js";
import { address, go, route, useChoice, useData } from "../kit/live.js";
import { Choice, Empty, Icon, Note, To, Waiting } from "../kit/ui.js";
import { FILTERS, Lamp, levelOf, ORDERS, percent, rarity, titleOf, Unusual, useQueue } from "../desk.js";
import { SOURCES } from "../sources.js";

export function Queue({ chosen, list }) {
  const [text, setText] = useState("");
  const [sought, setSought] = useState("");
  const field = useRef(null);
  useEffect(() => {
    const timer = setTimeout(() => setSought(text.trim()), 250);
    return () => clearTimeout(timer);
  }, [text]);
  useEffect(() => {
    const press = (event) => {
      if (event.key === "/" && !event.target.closest("input, textarea, select")) {
        event.preventDefault();
        field.current.focus();
      }
    };
    addEventListener("keydown", press);
    return () => removeEventListener("keydown", press);
  }, []);
  return html`
    <section class="queue" aria-label="Cases">
      <header>
        <label class="search"><${Icon} name="search" size="16" />
          <input ref=${field} type="search" placeholder="Payment, card or shop" aria-label="Find a payment, a card or a shop"
                 value=${text} onInput=${(event) => setText(event.target.value)} /></label>
        ${!sought && html`
          <${Choice} label="Which cases" value=${list} onChange=${(value) => go(address("", { list: value === "open" ? null : value }))}
            items=${[{ value: "open", name: "Open" }, { value: "unusual", name: "No alert", title: "The most unusual payments without an alert" }, { value: "decided", name: "Decided" }]} />`}
      </header>
      ${sought ? html`<${Found} text=${sought} chosen=${chosen} />` : html`<${LISTS[list] ?? Open} chosen=${chosen} />`}
    </section>`;
}

function Open({ chosen }) {
  const { order, only, url, setOrder, setOnly } = useQueue();
  const { data, error } = useData(url, { every: 5 });
  const [capacity, setCapacity] = useChoice("capacity", 60);
  const rows = data?.cases ?? [];
  useKeys(rows);
  if (!data) return html`<${Waiting} error=${error} url=${url} />`;
  const left = data.groups.reduce((sum, one) => sum + one.cases, 0) - rows.length;
  const line = Math.min(capacity, rows.length);
  // A level has a heading if the order has levels. The other orders have one for all cases.
  const begins = (place) => place === 0 || (order === "level" && rows[place].level !== rows[place - 1].level);
  const headingOf = (one) => data.groups.find((group) => group.level === null || group.level === one.level);
  return html`
    <div class="filters" role="radiogroup" aria-label="Show">
      ${FILTERS.map(({ value, name, title }) => html`
        <button type="button" role="radio" key=${value} title=${title} aria-checked=${value === only} onClick=${() => setOnly(value)}>
          ${name}<small>${count(data.counts[value])}</small></button>`)}
    </div>
    <div class="sorted">
      <label>Sort by <select class="narrow" value=${order} onChange=${(event) => setOrder(event.target.value)}>
        ${ORDERS.map(({ value, name }) => html`<option key=${value} value=${value}>${name}</option>`)}</select></label>
      <${Note} sources=${[SOURCES.linkedin, SOURCES.meta]}>${WHY[order]}<//>
    </div>
    ${!rows.length && (data.now
      ? html`<${Empty} icon="done" title="Nothing here">${data.counts.all ? "No open case fits this filter." : "Every case is decided."}<//>`
      : html`<${Empty} icon="clock" title="No cases yet">They come with the first alerts, about a minute after a new start.<//>`)}
    <ol class="cases">
      ${rows.map((one, place) => html`
        ${begins(place) && html`<${Heading} key=${`above-${one.level}`} ...${headingOf(one)} />`}
        <${Row} key=${one.payment_id} one=${one} chosen=${chosen} now=${data.now} loss>
          ${one.themes.join(", ") || "Flagged by the rule for bots"}
        <//>
        ${place + 1 === line && only === "all" && html`
          <${Capacity} key="capacity" value=${capacity} isEnough=${capacity > rows.length} onChange=${setCapacity} />`}`)}
    </ol>
    ${left > 0 && html`<p class="soft more">${many(left, "more case")}. A filter or the search shows them.</p>`}`;
}

const WHY = {
  level: "Red cases come first, then amber, then green. Inside a color, the largest expected loss comes first.",
  risk: "The highest probability of fraud comes first. This finds the most frauds, and many of them are small.",
  loss: "The largest expected loss comes first: the risk times what a fraud would cost. This saves the most money, and some small frauds wait until the end.",
  newest: "The newest payment comes first. In this order a case waits for no reason but its age.",
};

/** Where the day of an analyst ends. What is typed counts once the field is left. */
function Capacity({ value, isEnough, onChange }) {
  const [text, setText] = useState(value);
  const keep = () => {
    const wanted = Math.min(MOST_A_DAY, Math.max(1, Math.round(Number(text)) || 60));
    setText(wanted);
    onChange(wanted);
  };
  return html`
    <li class="capacity"><label>${isEnough ? "Your reviews of a day reach beyond this list:" : "Your reviews of a day end here:"}
      <input type="number" min="1" max=${MOST_A_DAY} value=${text} aria-label="Reviews a day" onInput=${(event) => setText(event.target.value)} onChange=${keep} /></label></li>`;
}
const MOST_A_DAY = 1000;

/** What the numbers of the rows below add up to. */
const Heading = ({ level, cases, loss }) => html`
  <li class="heading">${level ? html`<${Lamp} level=${level} /><b>${titleOf(level)} risk</b>` : html`<b>Open</b>`}
    <span>${many(cases, "case")}</span><span class="number">${euros(loss)} expected loss</span></li>`;

/** J and K go through the list, as in many mail programs. Two quick presses are two steps. */
function useKeys(rows) {
  useEffect(() => {
    const press = (event) => {
      if (event.target.closest("input, textarea, select, dialog") || event.metaKey || event.ctrlKey || event.altKey) return;
      const step = { j: 1, k: -1 }[event.key];
      if (!step || !rows.length) return;
      const place = rows.findIndex((one) => one.payment_id === route().query.case);
      const next = rows[Math.min(rows.length - 1, Math.max(0, place + step))];
      go(address("", { case: next.payment_id, tool: null }));
      document.querySelector(`[data-case="${next.payment_id}"]`)?.scrollIntoView({ block: "nearest" });
    };
    addEventListener("keydown", press);
    return () => removeEventListener("keydown", press);
  }, [rows]);
}

/** A case. With `loss`, the right side has the expected loss that puts it at its place. */
function Row({ one, chosen, now, loss = false, children }) {
  const today = now?.slice(0, 10) === one.event_time?.slice(0, 10);
  const when = html`<time>${today ? time(one.event_time) : dayShort(one.event_time)}</time>`;
  return html`
    <li>
      <${To} href=${address("", { case: one.payment_id, tool: null })} class="case" data-case=${one.payment_id}
             aria-current=${one.payment_id === chosen ? "true" : undefined}>
        <${Lamp} level=${one.level} />
        <b>${euros(one.amount)}</b>
        <span class="number">${percent(one.probability)}</span>
        ${loss ? html`<span class="loss" title="Expected loss">${euros(one.expected_loss)}</span>` : when}
        <small>${children}</small>
        <span class="flags">
          ${one.state && one.state !== "open" && html`<${Icon} name=${{ asked: "ask", "passed on": "send", watched: "eye" }[one.state]} size="14" title=${`${one.state} by ${one.state_of}`} />`}
          ${one.detectors?.includes("card_testing") && html`<${Icon} name="bot" size="14" title="Also flagged by the rule for bots" />`}
          ${one.second && one.second !== one.level && html`<${Icon} name="second" size="14" title=${`The second model says ${one.second}`} />`}
          ${one.unusual && html`<${Unusual} />`}
          ${loss && when}
        </span>
      <//>
    </li>`;
}

function Found({ text, chosen }) {
  const { data, error } = useData(`/api/search?q=${encodeURIComponent(text)}`);
  if (error) return html`<${Empty} icon="search" title="Nothing found">${error.message}<//>`;
  if (!data) return html`<${Waiting} />`;
  if (!data.length) {
    return html`<${Empty} icon="search" title="Nothing found">
      Write a whole number, such as card-00012, shop-2536 or the 16 characters of a payment.<//>`;
  }
  return html`
    <p class="soft more">${data.length === 1 ? "One payment" : `The newest ${data.length} payments`}</p>
    <ol class="cases">${data.map((one) => html`
      <${Row} key=${one.payment_id} one=${one} chosen=${chosen}>${OUTCOMES[one.outcome] ?? "no alert"}<//>`)}</ol>`;
}

export const OUTCOMES = {
  reported: "reported as fraud",
  fraud: "an analyst found fraud",
  genuine: "genuine, said an analyst",
  alert: "had an alert, no report",
};

function Decided({ chosen }) {
  const { data, error } = useData("/api/decided", { every: 15 });
  if (!data) return html`<${Waiting} error=${error} url="/api/decided" />`;
  if (!data.length) return html`<${Empty} icon="clock" title="No decision yet">Cases that somebody decided stand here.<//>`;
  return html`
    <ol class="cases">${data.map((one) => html`
      <${Row} key=${one.payment_id} one=${one} chosen=${chosen}>
        ${one.decision} by ${one.analyst}${one.reported_at && one.decision === "genuine" ? ", reported since" : ""}
      <//>`)}</ol>`;
}

/** What only the isolation forest noticed. Most of them are harmless, and some are new. */
function WithoutAlert({ chosen }) {
  const { data, error } = useData("/api/facts/unusual_payments", { every: 60 });
  if (!data) return html`<${Waiting} error=${error} url="/api/facts/unusual_payments" />`;
  if (!data.content) return html`<${Empty} icon="clock" title="Not there yet">The case analysis looks for unusual payments once a day of the bank is over.<//>`;
  const { shown, unusual, payments, day: on } = data.content;
  const rows = shown.map((one) => ({
    ...one,
    amount: one.values.amount,
    unusual: true,
    level: levelOf(one.probability).name,
  }));
  return html`
    <p class="soft more">The ten most unusual of ${count(payments)} payments without an alert on ${day(on)}. ${count(unusual)} had the label.</p>
    <ol class="cases">${rows.map((one) => html`
      <${Row} key=${one.payment_id} one=${one} chosen=${chosen}>${rarity(one.rank)}<//>`)}</ol>`;
}

const LISTS = { open: Open, decided: Decided, unusual: WithoutAlert };
