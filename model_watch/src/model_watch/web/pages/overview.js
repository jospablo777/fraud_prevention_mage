// The first page: one sentence on how things stand, then where to look. "Overview first, zoom and
// filter, then details-on-demand": Shneiderman (1996), The Eyes Have It: A Task by Data Type
// Taxonomy for Information Visualizations, https://doi.org/10.1109/VL.1996.545307
import { html } from "../kit/dom.js";
import { ago, count, day as dayName, dayShort, decimal, euros, many, moment, share, short } from "../kit/format.js";
import { address, useData } from "../kit/live.js";
import { Area, Cursor, Line, Moment, Plot, Spark, Tip } from "../kit/plot.js";
import { around, linear } from "../kit/scales.js";
import { Card, Fact, Figure, Icon, Legend, Note, Prose, State, To } from "../kit/ui.js";
import {
  before, CHECKS, DayHead, DayStrip, FindingCard, Monitored, outside, QUESTIONS, StripLegend, label, stripTable,
} from "../monitor.js";
import { SOURCES } from "../sources.js";

export const Overview = () => html`<${Monitored}>${(monitor) => html`<${Page} monitor=${monitor} />`}<//>`;

function Page({ monitor }) {
  const { data, facts, findings, isReference, day } = monitor;
  const { first_day: first, last_day: last } = data.reference;
  const [main, ...others] = findings;
  return html`
    <${DayHead} monitor=${monitor} title="Overview">
      Scorecard ${data.model}, compared with the ${facts.of_test === false ? `days from ${dayShort(first)} to ${dayShort(last)}` : `${many(facts.days, "day")} on which it was tested`}.
    <//>
    <${Watcher} />
    ${main
      ? html`<${FindingCard} one=${main} monitor=${monitor} big />`
      : html`<${Calm} monitor=${monitor} isOneOfThem=${isReference(day)} />`}
    ${others.length > 0 && html`
      <div class="columns" style="--least: 380px">
        ${others.map((one) => html`<${FindingCard} key=${one.cause} one=${one} monitor=${monitor} />`)}
      </div>`}
    <${Path} monitor=${monitor} />
    <${Figure} title=${data.has_older ? `The last ${data.days.length} days` : "Every day so far"} sub="A click on a day shows it on all pages." table=${stripTable(monitor)}
      note="A day is judged when it is over, and only with what was known at its end. Red asks somebody to act:
        broken data, or fraud that goes unseen. Amber tells that something moved without harm so far. An arrow marks
        limits that were passed because of another finding, which spares a second alarm for the same cause."
      sources=${[SOURCES.sre, SOURCES.gray]}>
      <${StripLegend} />
      <${DayStrip} monitor=${monitor} />
    <//>
    <${Hours} monitor=${monitor} />
    <${Notices} monitor=${monitor} />`;
}

function Calm({ monitor, isOneOfThem }) {
  const { value, data, facts, index } = monitor;
  const then = facts.of_test === false ? "of the reference" : "on which the scorecard was tested";
  const alerts = value("score", "alerts");
  const found = value("reports", "share");
  return html`
    <article class="finding calm big">
      <div class="row"><span class="pill"><${Icon} name="check" size="12" />As usual</span></div>
      <h2>${isOneOfThem ? "One of the days" : "Everything looks as on the days"} ${then}</h2>
      <p>The data is whole, the payments resemble those of the ${before(facts)}, and the scorecard finds its usual share of the fraud.</p>
      <div class="facts">
        <${Fact} name="Payments" value=${count(data.payments[index])} />
        <${Fact} name="Alerts" value=${count(alerts.value * data.payments[index])} sub=${`${count(alerts.usual * data.payments[index])} are usual`} />
        <${Fact} name="Reported fraud with an alert" value=${share(found.value)} sub=${`${share(found.usual)} is usual`} />
      </div>
    </article>`;
}

/** The four questions, in the order in which a problem travels. */
function Path({ monitor }) {
  const { states, value, data, index, subjects, history, facts } = monitor;
  const payments = data.payments[index];
  const failed = subjects("data").filter((one) => outside(value("data", one)));
  const moved = subjects("inputs").filter((one) => outside(value("inputs", one)));
  const furthest = subjects("inputs").toSorted((a, b) => value("inputs", b).value - value("inputs", a).value)[0];
  const alerts = value("score", "alerts");
  const found = value("reports", "share");
  const answers = {
    data: {
      text: failed.length ? CHECKS[failed[0]].name : `All ${subjects("data").length} checks passed`,
      fact: count(payments), unit: "payments",
      line: data.payments, usual: value("data", "payments"),
    },
    inputs: {
      text: moved.length ? `Most of all: ${label(facts, furthest).toLowerCase()}` : "No feature passed its limit",
      fact: `${moved.length} of ${subjects("inputs").length}`, unit: "features moved",
      line: history("inputs", furthest), usual: { limit: value("inputs", furthest).high },
    },
    score: {
      text: `${count(alerts.usual * payments)} are usual`,
      fact: count(alerts.value * payments), unit: "alerts",
      line: history("score", "alerts"), usual: alerts,
    },
    fraud: {
      text: `${share(found.usual)} is usual`,
      fact: share(found.value), unit: "of the reported fraud",
      line: history("reports", "share"), usual: found,
    },
  };
  return html`
    <ol class="path">
      ${QUESTIONS.map(({ area, icon, question }) => {
        const { text, fact, unit, line, usual } = answers[area];
        const state = states[area];
        return html`
          <li key=${area}>
            <${To} href=${address(area)} class=${`card step ${state}`}>
              <span class="row spread"><span class="row soft"><${Icon} name=${icon} />${question}</span><${State} state=${state} /></span>
              <span class="row spread end">
                <span><strong>${fact}</strong><small>${unit}</small></span>
                <${Spark} values=${line} low=${usual.low} high=${usual.high} limit=${usual.limit} picked=${index}
                  tone=${state === "alarm" ? "alarm" : state === "watch" ? "watch" : "blue"} width="92" height="34" />
              </span>
              <small class="answer">${text}</small>
            <//>
          </li>`;
      })}
    </ol>`;
}

const SIGNALS = [
  { name: "payments", title: "Payments per hour", write: short, floor: 0 },
  { name: "online", title: "Share of online payments", write: share },
  { name: "without_device", title: "Online payments without a device", write: share, floor: 0 },
  { name: "amount", title: "Typical amount", write: euros, tick: (value) => `€${decimal(value)}` },
  { name: "score", title: "Typical probability of fraud", write: share },
  { name: "alerts", title: "Alerts per hour", write: decimal, floor: 0, tone: "orange" },
];

/** What the hourly watch sees, before the day is over. */
function Hours({ monitor }) {
  const { data } = useData("/api/hours?days=10", { every: 10 });
  if (!data?.hours.length) return null;
  const last = data.hours.at(-1);
  const isShown = (one) => one.started_at >= data.hours[0];
  return html`
    <section class="stack tight">
      <div class="row spread wrap">
        <div><h2>Hour by hour</h2><p class="soft">The last ten days, up to ${moment(last)}. A fault shows here within hours, before its day is judged.</p></div>
        <${Legend} items=${[{ tone: "blue", name: "Now", shape: "line" }, { tone: "gray", name: "Usual at this hour", shape: "wash" }, data.shifts.some(isShown) && { tone: "alarm", name: "Change of level", shape: "tickmark event" }]} />
      </div>
      <div class="columns" style="--least: 320px">
        ${SIGNALS.map((signal) => html`<${HourChart} key=${signal.name} ...${signal} data=${data} shifts=${data.shifts.filter((one) => one.signal === signal.name)} isShown=${isShown} />`)}
      </div>
      <${Note} sources=${[SOURCES.adwin, SOURCES.river, SOURCES.ruptures, SOURCES.page]}>
        Each hour is compared with the same hour on the days of the ${before(monitor.facts)}. The band holds two standard deviations
        around the mean. The detector ADWIN from River decides whether the level changed, and ruptures finds the
        hour at which it began. Page's test tells when the signal is back.
      <//>
    </section>`;
}

function HourChart({ name, title, write, tick = write, floor, tone = "blue", data, shifts, isShown }) {
  const signal = data.signals[name];
  if (!signal) return null;
  const { hours } = data;
  const times = hours.map(Date.parse);
  const domain = around([...signal.value, ...signal.low, ...signal.high], { floor, wanted: 3 });
  const midnights = times.filter((time) => time % 86_400_000 === 0);
  const last = shifts.at(-1); // it may be older than the chart
  return html`
    <${Figure} title=${title}
      sub=${last && (isShown(last) || !last.is_back) ? html`<span class="row"><${State} state=${last.is_back ? "ok" : "watch"} size="14" />${last.is_back ? "Back to usual" : `${write(last.value)} in place of ${write(last.usual)}`} since ${moment(last.started_at)}</span>` : "At its usual level"}
      table=${() => ({ head: ["Hour", "Value", "Usual"], numbers: [1, 2], rows: hours.map((hour, place) => [moment(hour), write(signal.value[place]), write(signal.usual[place])]).toReversed() })}>
      <${Plot} height=${132} left=${42} right=${20} label=${title}
        x=${(range) => linear([times[0], times.at(-1)], range)} y=${(range) => linear(domain, range)}
        yTicks=${{ wanted: 3, format: tick }} xTicks=${{ values: midnights, format: dayShort, space: 52 }}>
        ${(x, y, width, height) => html`
          <${Area} kind="usual" points=${times.map((time, place) => [x(time), y(Math.max(domain[0], signal.low[place])), y(signal.high[place])])} />
          <${Line} tone=${tone} kind="thin" points=${times.map((time, place) => (signal.value[place] === null ? null : [x(time), y(signal.value[place])]))} />
          ${shifts.filter(isShown).map((one) => html`<${Moment} key=${one.found_at} tone=${one.is_back ? "gray" : "alarm"} x=${x(Date.parse(one.started_at))} height=${height} />`)}
          <${Cursor} at=${times.map(x)} width=${width} height=${height} label=${title}
            tip=${(place) => html`<${Tip} title=${moment(hours[place])} rows=${[{ tone, value: write(signal.value[place]), name: "now" }, { tone: "gray", value: write(signal.usual[place]), name: "usual at this hour" }]} />`} />`}
      <//>
    <//>`;
}

/** What people were told, the newest first. */
function Notices({ monitor }) {
  const { notices } = monitor.data;
  return html`
    <${Card} kind="figure">
      <header><div><h3>What people were told</h3><p class="soft">One message for each new problem. With <code>ALERT_WEBHOOK_URL</code> set, it also goes to a chat.</p></div></header>
      ${notices.length === 0 && html`<p class="soft">Nothing so far.</p>`}
      <ul class="notices">
        ${notices.slice(0, 8).map((one) => html`
          <li key=${one.cause + one.since}>
            <${Icon} name="bell" />
            <div><b>${one.title}</b><p class="soft"><${Prose}>${one.text}<//></p></div>
            <small class="soft">${one.cause.startsWith("shift") ? moment(one.since) : dayName(one.since)}${one.delivered_at && html`<br />sent`}</small>
          </li>`)}
      </ul>
    <//>`;
}

const LATE = 5 * 60_000; // ms. The pipelines look for work every minute.

/** The monitor watches itself, because a silent monitor looks like a healthy model. */
function Watcher() {
  const { data } = useData("/api/service", { every: 15 });
  if (!data) return null;
  const runs = Object.entries(data.pipelines ?? {});
  const failed = runs.find(([, run]) => run?.status === "failed");
  const late = runs.find(([, run]) => !run || Date.parse(data.now) - Date.parse(run.started_at) > LATE);
  if (data.reachable && !failed && !late) return null;
  return html`
    <div class="banner alarm" role="alert">
      <${State} state="alarm" />
      <p><b>The monitoring itself has a problem.</b> ${!data.reachable
        ? "Its service does not answer, so no new day gets a verdict."
        : failed
          ? `The pipeline ${failed[0]} failed ${ago(failed[1].started_at)}: ${failed[1].error}`
          : `The pipeline ${late[0]} should run every minute. ${late[1] ? `Its last run was ${ago(late[1].started_at)}.` : "It has not run yet."}`}</p>
    </div>`;
}
