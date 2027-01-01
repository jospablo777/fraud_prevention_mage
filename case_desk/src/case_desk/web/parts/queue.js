// The cases that wait for a decision, the largest expected loss first.
import { html, useEffect, useMemo, useRef, useState } from "../kit/dom.js";
import { count, day, dayShort, euros, many, time } from "../kit/format.js";
import { address, go, useChoice, useData } from "../kit/live.js";
import { Choice, Empty, Icon, To, Waiting } from "../kit/ui.js";
import { Lamp, levelOf, percent, rarity, Unusual } from "../desk.js";

const SHOWN = 150;
const FILTERS = [
  { value: "all", name: "All" },
  { value: "high", name: "High" },
  { value: "medium", name: "Medium" },
  { value: "unusual", name: "Unusual", title: "Rarer than 99.5% of all payments" },
  { value: "differs", name: "Models differ", title: "The second model gives another level" },
  { value: "waiting", name: "Waiting", title: "Somebody asked, passed it on or watches it" },
];
const PASSES = {
  all: () => true,
  high: (one) => one.level === "high",
  medium: (one) => one.level === "medium",
  unusual: (one) => one.unusual,
  differs: (one) => one.second && one.second !== one.level,
  waiting: (one) => one.state && one.state !== "open",
};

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
  const { data, error } = useData("/api/queue", { every: 5 });
  const [filter, setFilter] = useChoice("filter", "all");
  const [capacity, setCapacity] = useChoice("capacity", 60);
  const rows = useMemo(() => data?.cases.filter(PASSES[filter]) ?? [], [data, filter]);
  useKeys(rows, chosen);
  if (!data) return html`<${Waiting} error=${error} url="/api/queue" />`;
  const shown = rows.slice(0, SHOWN);
  const at = filter === "all" ? capacity : 0;
  return html`
    <div class="filters" role="radiogroup" aria-label="Show">
      ${FILTERS.map(({ value, name, title }) => html`
        <button type="button" role="radio" key=${value} title=${title} aria-checked=${value === filter} onClick=${() => setFilter(value)}>
          ${name}<small>${count(value === "all" ? data.open : data.cases.filter(PASSES[value]).length)}</small></button>`)}
    </div>
    ${!rows.length && html`<${Empty} icon="done" title="Nothing here">${data.open ? "No open case fits this filter." : "Every case is decided."}<//>`}
    <ol class="cases">
      ${shown.map((one, place) => html`
        <${Row} key=${one.payment_id} one=${one} chosen=${chosen} now=${data.now}>
          ${one.themes.join(", ") || "Flagged by the rule for bots"}
        <//>
        ${place + 1 === at && html`
          <li class="capacity" key="capacity"><label>Your reviews of a day end here:
            <input type="number" min="5" max=${SHOWN} step="5" value=${capacity} aria-label="Reviews a day"
                   onChange=${(event) => setCapacity(Math.max(1, Number(event.target.value) || 60))} /></label></li>`}`)}
    </ol>
    ${rows.length > SHOWN && html`<p class="soft more">${many(rows.length - SHOWN, "more case")} with a lower expected loss.</p>`}`;
}

/** J and K go through the list, as in many mail programs. */
function useKeys(rows, chosen) {
  useEffect(() => {
    const press = (event) => {
      if (event.target.closest("input, textarea, select, dialog") || event.metaKey || event.ctrlKey || event.altKey) return;
      const step = { j: 1, k: -1 }[event.key];
      if (!step || !rows.length) return;
      const place = rows.findIndex((one) => one.payment_id === chosen);
      const next = rows[Math.min(rows.length - 1, Math.max(0, place + step))];
      go(address("", { case: next.payment_id, tool: null }));
      document.querySelector(`[data-case="${next.payment_id}"]`)?.scrollIntoView({ block: "nearest" });
    };
    addEventListener("keydown", press);
    return () => removeEventListener("keydown", press);
  }, [rows, chosen]);
}

function Row({ one, chosen, now, children }) {
  const today = now?.slice(0, 10) === one.event_time?.slice(0, 10);
  return html`
    <li>
      <${To} href=${address("", { case: one.payment_id, tool: null })} class="case" data-case=${one.payment_id}
             aria-current=${one.payment_id === chosen ? "true" : undefined}>
        <${Lamp} level=${one.level} />
        <b>${euros(one.amount)}</b>
        <span class="number">${percent(one.probability)}</span>
        <time>${today ? time(one.event_time) : dayShort(one.event_time)}</time>
        <small>${children}</small>
        <span class="flags">
          ${one.state && one.state !== "open" && html`<${Icon} name=${{ asked: "ask", "passed on": "send", watched: "eye" }[one.state]} size="14" title=${`${one.state} by ${one.state_of}`} />`}
          ${one.detectors?.includes("card_testing") && html`<${Icon} name="bot" size="14" title="Also flagged by the rule for bots" />`}
          ${one.second && one.second !== one.level && html`<${Icon} name="second" size="14" title=${`The second model says ${one.second}`} />`}
          ${one.unusual && html`<${Unusual} />`}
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
