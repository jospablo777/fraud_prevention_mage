// The parts from which both apps are built.
import { html, useEffect, useRef, useState } from "./dom.js";
import { ICONS } from "./icons.js";
import { ago } from "./format.js";
import { address, ask, go, refresh, useChoice, useRoute, useTrouble } from "./live.js";
import { Tip, TipLayer, withTip } from "./plot.js";

export const Icon = ({ name, size = 18, title }) => html`
  <svg class="icon" width=${size} height=${size} viewBox="0 0 256 256" fill="currentColor"
       role=${title ? "img" : undefined} aria-hidden=${title ? undefined : "true"} aria-label=${title}>
    <path d=${ICONS[name]} />
  </svg>`;

/** A link inside the app. With a modifier key the browser opens a tab as usual. */
export function To({ href, children, replace, ...rest }) {
  const follow = (event) => {
    if (event.defaultPrevented || event.button || event.metaKey || event.ctrlKey || event.shiftKey) return;
    event.preventDefault();
    go(href, { replace });
  };
  return html`<a href=${href} onClick=${follow} ...${rest}>${children}</a>`;
}

/**
 * A button. If `action` returns a promise, the button waits for it and cannot be pressed
 * twice. An error appears at the edge of the window.
 */
export function Button({ icon, children, action, kind = "", busy = false, title, ...rest }) {
  const [waiting, setWaiting] = useState(false);
  const press = async (event) => {
    const result = action?.(event);
    if (!(result instanceof Promise)) return;
    setWaiting(true);
    try {
      await result;
    } catch (error) {
      say(error.message, "alarm");
    } finally {
      setWaiting(false);
    }
  };
  return html`
    <button type="button" class=${`button ${kind} ${children ? "" : "only-icon"}`} title=${title}
            aria-label=${children ? undefined : title} aria-busy=${waiting || busy} onClick=${press}
            ...${rest} disabled=${waiting || rest.disabled}>
      ${waiting || busy ? html`<i class="spinner" />` : icon && html`<${Icon} name=${icon} />`}
      ${children && html`<span>${children}</span>`}
    </button>`;
}

export const STATES = {
  ok: { icon: "check", name: "As usual" },
  watch: { icon: "eye", name: "Changed" },
  follows: { icon: "follows", name: "Follows from another finding" },
  alarm: { icon: "alarm", name: "Needs attention" },
  none: { icon: "minus", name: "No verdict" },
};

/** The state of something: color, icon and words together. */
export const State = ({ state = "none", children, size = 16 }) => html`
  <span class=${`state ${state}`}>
    <${Icon} name=${STATES[state].icon} size=${size} title=${STATES[state].name} />
    ${children && html`<span>${children}</span>`}
  </span>`;

export const Card = ({ children, kind = "", as: Tag = "section", ...rest }) =>
  html`<${Tag} class=${`card ${kind}`} ...${rest}>${children}</${Tag}>`;

/**
 * A chart with its title, legend and note. `table` has the same values as rows, for whoever
 * reads better in a table or cannot see the chart.
 */
export function Figure({ title, sub, legend, note, sources, table, actions, children, kind = "" }) {
  const [asTable, setAsTable] = useState(false);
  return html`
    <section class=${`card figure ${kind}`}>
      <header>
        <div>
          <h3>${title}</h3>
          ${sub && html`<p class="soft">${sub}</p>`}
        </div>
        <div class="tools">
          ${actions}
          ${table && html`
            <button type="button" class="button quiet only-icon" aria-pressed=${asTable}
                    title=${asTable ? "Show the chart" : "Show the numbers"}
                    aria-label=${asTable ? "Show the chart" : "Show the numbers"}
                    onClick=${() => setAsTable(!asTable)}><${Icon} name=${asTable ? "trend" : "table"} /></button>`}
        </div>
      </header>
      ${legend && !asTable && html`<${Legend} items=${legend} />`}
      ${asTable ? html`<${Table} ...${table()} />` : children}
      ${note && html`<${Note} sources=${sources}>${note}<//>`}
    </section>`;
}

export const Legend = ({ items }) => html`
  <ul class="legend">
    ${items.filter(Boolean).map(({ tone, name, shape = "bar" }) => html`
      <li key=${name}><i class=${`swatch ${shape} ${tone}`} />${name}</li>`)}
  </ul>`;

export const Table = ({ head, rows, numbers = [] }) => html`
  <div class="scroll" tabindex="0">
    <table>
      <thead><tr>${head.map((name, column) => html`<th class=${numbers.includes(column) ? "number" : ""}>${name}</th>`)}</tr></thead>
      <tbody>
        ${rows.map((row) => html`
          <tr>${row.map((cell, column) => html`<td class=${numbers.includes(column) ? "number" : ""}>${cell}</td>`)}</tr>`)}
      </tbody>
    </table>
  </div>`;

/** How something is measured, and who says so. Shown while "Explain" is on. */
export function Note({ children, sources = [] }) {
  const [explain] = useChoice("explain", false);
  if (!explain) return null;
  return html`
    <aside class="note">
      <${Icon} name="lightbulb" />
      <div>
        ${children}
        ${sources.length > 0 && html`
          <p class="sources">Source${sources.length > 1 ? "s" : ""}: ${sources.map(({ name, url }, place) => html`
            ${place ? "; " : ""}<a href=${url} target="_blank" rel="noreferrer">${name}</a>`)}</p>`}
      </div>
    </aside>`;
}

/** A number with its name, and what it was before. */
export const Fact = ({ name, value, sub, state, children }) => html`
  <div class="fact">
    <span class="soft">${name}</span>
    <strong>${value}${state && state !== "ok" && html` <${State} state=${state} />`}</strong>
    ${sub && html`<small>${sub}</small>`}
    ${children}
  </div>`;

/** Several choices of which one holds. */
export const Choice = ({ items, value, onChange, label }) => html`
  <div class="choice" role="radiogroup" aria-label=${label}>
    ${items.map(({ value: one, name, icon, title }) => html`
      <button type="button" role="radio" key=${one} aria-checked=${one === value} title=${title}
              onClick=${() => onChange(one)}>${icon && html`<${Icon} name=${icon} size="16" />`}${name}</button>`)}
  </div>`;

/** A slider with its name and its value in words. */
export function Slider({ name, value, min = 0, max = 1, step = 0.05, says, onInput, onChange, help, disabled }) {
  const part = ((value - min) / (max - min)) * 100;
  // A label names the first control inside it, and an <output> would count as one.
  return html`
    <label class=${`slider ${value > min ? "is-set" : ""}`}>
      <span class="row"><b>${name}</b><span class="says">${says ?? value}</span></span>
      <input type="range" min=${min} max=${max} step=${step} value=${value} disabled=${disabled}
             aria-label=${name} aria-valuetext=${says}
             style=${{ "--part": `${part}%` }}
             onInput=${(event) => onInput?.(Number(event.target.value))}
             onChange=${(event) => onChange?.(Number(event.target.value))} />
      ${help && html`<small class="soft">${help}</small>`}
    </label>`;
}

/**
 * Two bars per row, for then and now. `rows` has {name, was, is, note, hint}, and `write`
 * turns a value into text. Without `was` there is one bar. `last` names a column at the right
 * with the notes.
 */
export function Pairs({ rows, write, now = "now", then = "before", tone = "blue", last, width = 124 }) {
  const most = Math.max(...rows.flatMap(({ was, is }) => [was ?? 0, is ?? 0]), 1e-9);
  const style = { gridTemplateColumns: `minmax(0, ${width}px) minmax(0, 1fr) 52px${last ? " 48px" : ""}` };
  return html`
    <div class="pairs">
      ${last && html`<div class="soft" style=${style}><small></small><small></small><small></small><small class="number">${last}</small></div>`}
      ${rows.map(({ name, was, is, note, hint }) => html`
        <div key=${name} style=${style} tabindex="0" ...${withTip(() => html`<${Tip} title=${name} note=${hint} rows=${[
          { tone, value: write(is), name: now },
          was !== undefined && { tone: "gray", value: write(was), name: then },
          note && { value: note, name: last?.toLowerCase() },
        ]} />`)}>
          <span>${name}</span>
          <span class="pair"><i class=${tone} style=${{ width: `${((is ?? 0) / most) * 100}%` }} />${was !== undefined && html`<i class="gray" style=${{ width: `${((was ?? 0) / most) * 100}%` }} />`}</span>
          <b class="number">${write(is)}</b>
          ${last && html`<small class="number soft">${note}</small>`}
        </div>`)}
    </div>`;
}

/** A text from a pipeline. Names in backticks, such as a topic, are set as code. */
export const Prose = ({ children }) =>
  children.split("`").map((part, place) => (place % 2 ? html`<code>${part}</code>` : part));

/** Lines of a file or a terminal. They can be wider than the screen, so the arrow keys move them. */
export const Code = ({ children }) => html`<pre class="code" tabindex="0">${children}</pre>`;

/** A control with its name. `group` is for several buttons, where a click on the name does nothing. */
export const Field = ({ name, children, help, group }) => {
  const Tag = group ? "div" : "label";
  return html`<${Tag} class="field"><span>${name}</span>${children}${help && html`<small class="soft">${help}</small>`}</${Tag}>`;
};

export const Empty = ({ icon = "clock", title, children }) => html`
  <div class="empty"><${Icon} name=${icon} size="32" /><strong>${title}</strong><div class="soft">${children}</div></div>`;

/** What a page shows until its first data is there, or why there is none. */
export const Waiting = ({ error, url }) =>
  error
    ? html`
      <${Empty} icon="alarm" title="This page has no data">
        <p>${error.message}</p>
        <${Button} action=${() => refresh(url)}>Try again<//>
      <//>`
    : html`<div class="waiting" role="status" aria-label="Loading"><i /><i /><i /></div>`;

/** A window above the page. Escape and a click beside it close it. */
export function Dialog({ title, open, onClose, children, wide }) {
  const ref = useRef(null);
  useEffect(() => {
    if (open && !ref.current.open) ref.current.showModal();
    if (!open && ref.current.open) ref.current.close();
  }, [open]);
  return html`
    <dialog ref=${ref} class=${wide ? "wide" : ""} aria-label=${title} onClose=${onClose}
            onClick=${(event) => event.target === ref.current && onClose()}>
      ${open && html`
        <header><h2>${title}</h2><${Button} icon="close" kind="quiet" title="Close" action=${onClose} /></header>
        <div class="body">${children}</div>`}
    </dialog>`;
}

// --- Messages at the edge of the window ---

let addMessage = () => {};
/** Tells the visitor something for a few seconds. */
export const say = (text, state = "ok") => addMessage({ text, state, id: Math.random() });

function Messages() {
  const [messages, setMessages] = useState([]);
  addMessage = (message) => {
    setMessages((all) => [...all.slice(-2), message]);
    setTimeout(() => drop(message.id), message.state === "alarm" ? 9000 : 4500);
  };
  const drop = (id) => setMessages((all) => all.filter((one) => one.id !== id));
  return html`
    <div class="messages" role="status">
      ${messages.map(({ text, state, id }) => html`
        <div key=${id} class=${`message ${state}`}><${Icon} name=${STATES[state].icon} /><span>${text}</span>
          <button type="button" aria-label="Close" onClick=${() => drop(id)}><${Icon} name="close" size="12" /></button></div>`)}
    </div>`;
}

/** Why nothing newer comes, above the data that a page still has. */
function Trouble() {
  const trouble = useTrouble();
  return trouble && html`
    <div class="trouble" role="alert"><${Icon} name="alarm" />
      <p><b>${trouble.error.message}.</b> What you see is from ${ago(trouble.loaded)}.</p>
      <${Button} kind="small" action=${() => refresh(trouble.url)}>Try again<//></div>`;
}

// --- The frame around the pages ---

/**
 * `groups` lists the pages: [{name, items: [{page, name, icon, state}]}]. `kept` names what
 * stays in the address when somebody goes to another page. `compact` leaves more of the
 * window to the page.
 */
export function Shell({ title, logo, groups, kept = [], links = [], compact, children }) {
  const { page, query } = useRoute();
  const [open, setOpen] = useState(false);
  const forget = Object.fromEntries(Object.keys(query).filter((name) => !kept.includes(name)).map((name) => [name, null]));
  useEffect(() => setOpen(false), [page]);
  return html`
    <div class=${`shell ${compact ? "compact" : ""}`}>
      <a class="jump" href="#content">Skip to the content</a>
      <nav class=${`side ${open ? "is-open" : ""}`} aria-label="Pages">
        <div class="brand">
          <span class="logo"><${Icon} name=${logo} size="20" /></span><b>${title}</b>
          <button type="button" class="button quiet only-icon menu" aria-expanded=${open} aria-label="Menu"
                  onClick=${() => setOpen(!open)}><${Icon} name=${open ? "close" : "list"} /></button>
        </div>
        <div class="pages">
          ${groups.map((group) => html`
            <div class="group" key=${group.name}>
              <h2>${group.name}</h2>
              ${group.items.map((item) => html`
                <${To} key=${item.page} href=${address(item.page, forget)}
                       aria-current=${item.page === page ? "page" : undefined}>
                  <${Icon} name=${item.icon} /><span>${item.name}</span>
                  ${item.state && item.state !== "ok" && html`<${State} state=${item.state} size="14" />`}
                <//>`)}
            </div>`)}
          <div class="foot">
            ${links.map(({ name, href }) => html`
              <a key=${name} href=${href} target="_blank" rel="noreferrer"><${Icon} name="link" size="16" /><span>${name}</span></a>`)}
            <${Preferences} compact=${compact} />
          </div>
        </div>
      </nav>
      <main id="content" tabindex="-1"><${Trouble} />${children}</main>
      <${TipLayer} /><${Messages} />
    </div>`;
}

function Preferences({ compact }) {
  const [theme, setTheme] = useChoice("theme", "auto");
  const [explain, setExplain] = useChoice("explain", false);
  useEffect(() => {
    document.documentElement.dataset.theme = theme;
  }, [theme]);
  return html`
    <label class="switch" title="Shows under each chart how it is measured, and the sources">
      <input type="checkbox" role="switch" checked=${explain} onChange=${(event) => setExplain(event.target.checked)} />
      ${compact && html`<${Icon} name="lightbulb" />`}<i /><span>${compact ? "Explain" : "Explain the charts"}</span>
    </label>
    <${Choice} label="Colors" value=${theme} onChange=${setTheme}
      items=${[{ value: "light", icon: "sun", title: "Light" }, { value: "auto", name: "Auto", title: "As the system" }, { value: "dark", icon: "moon", title: "Dark" }]} />`;
}

export const Head = ({ title, children, tools }) => html`
  <header class="head"><div><h1>${title}</h1>${children && html`<p>${children}</p>`}</div>${tools && html`<div class="tools">${tools}</div>`}</header>`;

/** Copies a text and says so. */
export async function copy(text) {
  await navigator.clipboard.writeText(text);
  say("Copied");
}

export function download(name, text, type = "text/plain") {
  const url = URL.createObjectURL(new Blob([text], { type }));
  Object.assign(document.createElement("a"), { href: url, download: name }).click();
  URL.revokeObjectURL(url);
}

export { ask };
