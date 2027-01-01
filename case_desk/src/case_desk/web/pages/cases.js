// The cases that wait, and the one that is open.
import { html, useEffect, useRef, useState } from "../kit/dom.js";
import { address, go, useChoice, useData, useRoute } from "../kit/live.js";
import { Empty, Icon, To, Waiting } from "../kit/ui.js";
import { useQueue } from "../desk.js";
import { Around } from "../parts/around.js";
import { WhatIf, WhatWouldChange } from "../parts/change.js";
import { CaseHead, CheckFirst, keep, useSeconds } from "../parts/decision.js";
import { Feedback } from "../parts/feedback.js";
import { Inside } from "../parts/inside.js";
import { Past } from "../parts/past.js";
import { Queue } from "../parts/queue.js";
import { Checks, Score, UnusualReasons } from "../parts/score.js";
import { Facts, Why } from "../parts/why.js";

const WIDE = matchMedia("(min-width: 901px)");

export function Cases() {
  const { query } = useRoute();
  const list = query.list ?? "open";
  const { url } = useQueue();
  const { data: queue } = useData(list === "open" ? url : null);
  const first = queue?.cases[0]?.payment_id;
  // A wide window has room for both, so the first case opens by itself.
  useEffect(() => {
    if (!query.case && first && WIDE.matches) go(address("", { case: first }), { replace: true });
  }, [query.case, first]);
  return html`
    <div class=${`desk ${query.case ? "has-case" : ""}`}>
      ${!query.case && html`<h1 class="unseen">Cases</h1>`}
      <${Queue} chosen=${query.case} list=${list} />
      <div class="opened">
        ${query.case ? html`<${Case} key=${query.case} id=${query.case} />` : html`<${Empty} icon="case" title="Choose a case">The cases with the highest risk come first. "Sort by" has other orders.<//>`}
      </div>
    </div>`;
}

function Case({ id }) {
  const url = `/api/cases/${encodeURIComponent(id)}`;
  const { data, error } = useData(url, { every: 15 });
  const { data: usual } = useData("/api/facts/usual");
  const [asked, setAsked] = useState(null);
  const [analyst] = useChoice("analyst", "");
  const opened = useRef(new Set());
  const seconds = useSeconds(id);
  useEffect(() => scrollTo(0, 0), [id]);
  if (!data) return html`<${Waiting} error=${error} url=${url} />`;
  const note = (part) => opened.current.add(part);
  const ask = (wish) => {
    setAsked(wish);
    requestAnimationFrame(() => document.getElementById("whatif").scrollIntoView({ behavior: "smooth" }));
  };
  const tick = (feature, done) => keep(id, analyst.trim() || "Somebody", { kind: "check", feature, done });
  return html`
    <article class="case-page">
      <${To} href=${address("", { case: null })} class="back"><${Icon} name="left" size="14" /> All cases<//>
      <${CaseHead} data=${data} opened=${opened} seconds=${seconds} />
      <div class="sheet">
        <${Score} data=${data} />
        <${Checks} data=${data} />
        <div class="two">
          <div class="stack">
            <${Why} data=${data} bars=${usual?.content} onTry=${(feature) => ask({ tool: "one", feature })} />
            <${UnusualReasons} unusual=${data.unusual} />
            <${WhatWouldChange} data=${data} onTry=${(changes) => ask({ tool: "several", changes: Object.fromEntries(changes.map((one) => [one.feature, one.value])) })} />
          </div>
          <aside class="stack" aria-label="Facts"><${CheckFirst} data=${data} onTick=${tick} /><${Facts} data=${data} /></aside>
        </div>
        <${WhatIf} data=${data} asked=${asked} onOpen=${note} />
        <${Past} data=${data} />
        <${Around} payment=${data.payment} />
        <${Inside} data=${data} onOpen=${note} />
        <${Feedback} data=${data} />
      </div>
    </article>`;
}
