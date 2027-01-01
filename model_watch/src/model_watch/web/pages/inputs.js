// Do payments look as before? All features by how far they moved, and one of them in detail.
import { html } from "../kit/dom.js";
import { share, signed } from "../kit/format.js";
import { address, ask, useData, useRoute } from "../kit/live.js";
import { withTip, Tip } from "../kit/plot.js";
import { Button, Card, Figure, Icon, Pairs, say, To } from "../kit/ui.js";
import { barNames, before, DayHead, DayStrip, Findings, History, historyTable, label, Monitored, outside } from "../monitor.js";
import { SOURCES } from "../sources.js";

export const Inputs = () => html`<${Monitored}>${(monitor) => html`<${Page} monitor=${monitor} />`}<//>`;

function Page({ monitor }) {
  const { subjects, value, facts, day } = monitor;
  const { query } = useRoute();
  const { data: details, old } = useData(`/api/days/${day}`);
  const far = (name) => value("inputs", name).value / value("inputs", name).high;
  const names = subjects("inputs").toSorted((a, b) => far(b) - far(a));
  const chosen = names.includes(query.feature) ? query.feature : names[0];
  const moved = names.filter((name) => outside(value("inputs", name)));
  const most = Math.max(0.12, ...names.map((name) => value("inputs", name).value));
  const effect = (name) => value("points", name).value - value("points", name).usual;
  const strongest = Math.max(0.2, ...names.map((name) => Math.abs(effect(name))));
  return html`
    <${DayHead} monitor=${monitor} title="Do payments look as before?">
      How far each of the ${names.length} features moved since the ${before(facts)}, and what that does to the score.
    <//>
    <${DayStrip} monitor=${monitor} areas=${["inputs"]} />
    <${Findings} monitor=${monitor} area="inputs" fine="No feature moved further than its limit." />
    <div class="two even">
      <${Figure} title="Features by how far they moved" sub=${`${moved.length} of ${names.length} passed their limit`}
        legend=${[{ tone: "blue", name: "Share of the payments that moved" }, { tone: "gray", name: "Limit", shape: "tickmark" }]}
        note=${`The shift is the Kolmogorov-Smirnov statistic for numbers and the L-infinity distance for names. Both can be read as the smallest share of payments that must have moved to other values. The limit is the mean of the days of the ${before(facts)} plus three standard deviations, and at least 4%: in simulated calm weeks no feature moved further than 3%. A feature that moved without an effect on the score does no harm yet.`}
        sources=${[SOURCES.univariate, SOURCES.lu]}
        table=${() => ({ head: ["Feature", "Moved", "Limit", "Effect in points"], numbers: [1, 2, 3], rows: names.map((name) => [label(facts, name), share(value("inputs", name).value), share(value("inputs", name).high), signed(effect(name))]) })}>
        <div class="ranking features">
          <div class="item soft"><small>Feature</small><small>Moved</small><small></small><small>Effect on the score</small></div>
          ${names.map((name) => {
            const one = value("inputs", name);
            const push = effect(name);
            return html`
              <${To} key=${name} href=${address("inputs", { feature: name })} replace aria-current=${name === chosen}
                ...${withTip(() => html`<${Tip} title=${label(facts, name)} rows=${[
                  { tone: "blue", value: share(one.value), name: "of the payments moved" },
                  { value: share(one.usual), name: "is usual from day to day" },
                  { value: share(one.high), name: "is the limit" },
                  { tone: push > 0 ? "orange" : "green", value: signed(push), name: "points per payment, on average" },
                ]} />`)}>
                <span>${label(facts, name)}</span>
                <span class=${`bars ${outside(one) ? "watch" : "blue"}`}><i style=${{ width: `${(one.value / most) * 100}%` }} /><b style=${{ left: `${(one.high / most) * 100}%` }} /></span>
                <b class="number">${share(one.value)}</b>
                <${Effect} value=${push} most=${strongest} />
              <//>`;
          })}
        </div>
      <//>
      <div class=${`sticky stack ${old ? "old" : ""}`}>
        <${Distribution} monitor=${monitor} name=${chosen} now=${details?.shares?.[chosen]?.now} />
        <${Figure} title="How far it moved, day by day"
          legend=${[{ tone: "blue", name: "Moved", shape: "line" }, { tone: "gray", name: "Usual", shape: "dashed" }, { tone: "gray", name: "Up to the limit", shape: "wash" }]}
          table=${historyTable(monitor, ["inputs", chosen])}>
          <${History} monitor=${monitor} of=${["inputs", chosen]} height=${170} tone=${outside(value("inputs", chosen)) ? "watch" : "blue"} />
        <//>
      </div>
    </div>
    <${FullReport} day=${day} facts=${facts} />`;
}

/** A change of the mean points, to the right if it raises the score. */
export function Effect({ value, most }) {
  const width = `${(Math.min(1, Math.abs(value) / most) * 50).toFixed(1)}%`;
  return html`
    <span class="effect">
      <span class="pushes"><i class=${value > 0 ? "up" : "down"} style=${{ width }} /></span>
      <small class="number">${Math.abs(value) < 0.005 ? "0" : signed(value)}</small>
    </span>`;
}

/** The values of a feature on the days of the test and now, with the points they give. */
export function Distribution({ monitor, name, now }) {
  const { facts, value } = monitor;
  const usual = facts.shares[name].usual;
  const points = facts.shares[name].points;
  const names = barNames(facts, name);
  const rows = names
    .map((bar, place) => ({ bar, was: usual[place] ?? 0, is: now?.[place] ?? 0, points: points?.[place] }))
    .filter(({ was, is }) => was > 0.0002 || is > 0.0002);
  const largest = rows.toSorted((a, b) => Math.abs(b.is - b.was) - Math.abs(a.is - a.was))[0];
  const moved = outside(value("inputs", name));
  return html`
    <${Figure} title=${`Values of ${label(facts, name).toLowerCase()}`}
      sub=${now && moved ? `Largest change: “${largest.bar}” went from ${share(largest.was)} to ${share(largest.is)} of the payments.` : "Share of the payments with each value."}
      legend=${[{ tone: "blue", name: "On this day" }, { tone: "gray", name: `On the days of the ${before(facts)}` }]}
      note="The points at the right are what the scorecard gives to a payment with this value, on average. If the payments move to a value with other points, the scores move with them."
      table=${() => ({ head: ["Value", `Days of the ${before(facts)}`, "This day", "Points"], numbers: [1, 2, 3], rows: rows.map((row) => [row.bar, share(row.was), share(row.is), points ? signed(row.points) : ""]) })}>
      <${Pairs} write=${share} now="of the payments on this day" then=${`on the days of the ${before(facts)}`} last=${points && "Points"}
        rows=${rows.map((row) => ({ name: row.bar, was: row.was, is: row.is, note: points && signed(row.points, 1) }))} />
    <//>`;
}

/** Evidently compares a day with the test in every detail. The pipeline runs on request. */
function FullReport({ day, facts }) {
  const url = `/api/reports/${day}`;
  const open = async () => {
    const tab = window.open("", "_blank");
    try {
      const known = await fetch(url, { method: "HEAD" }).then((answer) => answer.ok);
      if (!known) await ask(url, { method: "POST" });
      if (!tab) throw new Error("The report is there, but the browser allowed no new tab for it");
      tab.location = url;
    } catch (error) {
      tab?.close();
      say(error.message, "alarm");
    }
  };
  return html`
    <${Card} kind="row wrap">
      <${Icon} name="file" size="22" />
      <div><h3>The full report of Evidently</h3><p class="soft">Every column of this day against the ${before(facts)}, with statistics and correlations. The first time it takes a few seconds.</p></div>
      <${Button} icon="link" kind="push" action=${open}>Open the report<//>
    <//>`;
}
