// What became of every theft. Only the page Changes shows it, because no bank can know it.
import { html } from "./kit/dom.js";
import { capital, count, dayLong, dayShort, euros, listed, many, share } from "./kit/format.js";
import { useData } from "./kit/live.js";
import { Bar, Cursor, Line, Moment, Plot, Tip, withTip } from "./kit/plot.js";
import { band, linear } from "./kit/scales.js";
import { Card, Figure, Waiting } from "./kit/ui.js";
import { bankDay, kindOf, LAB } from "./lab.js";
import { MONITOR } from "./monitor.js";
import { SOURCES } from "./sources.js";

const TRUTH = "/api/truth";
const WEEK = 7;
const sum = (values) => values.reduce((total, value) => total + value, 0);

export function Truth({ status, kinds }) {
  const { data: truth, error } = useData(TRUTH, { every: 15 });
  const { data: monitor } = useData(MONITOR, { every: 5 });
  const { data: world } = useData(`${LAB}/world`);
  if (truth?.days.length === 0) return null; // The monitor has no verdict yet.
  return html`
    <section class="stack">
      <div><h2>What no bank knows</h2><p class="soft">The simulator knows every theft, also those that nobody reports. So here you can check what the monitor could only infer.</p></div>
      ${truth && monitor?.ready && world
        ? html`
          <div class="two even">
            <${OverTime} truth=${truth} monitor=${monitor} status=${status} kinds=${kinds} />
            <${ByScheme} truth=${truth} world=${world} />
          </div>`
        : html`<${Card}><${Waiting} error=${error} url=${TRUTH} /><//>`}
    </section>`;
}

/** The share of all thefts with an alert, next to the two ways in which a bank can guess it. */
function OverTime({ truth, monitor, status, kinds }) {
  const { days } = truth;
  const place = days.map((day) => monitor.days.indexOf(day));
  const measured = (name, subject) => place.map((one) => monitor.measures[name]?.[subject]?.value[one]);
  const all = days.map((_, one) => sum(Object.values(truth.schemes).map((scheme) => scheme.thefts[one])));
  const found = days.map((_, one) => sum(Object.values(truth.schemes).map((scheme) => scheme.found[one])));
  const lines = [
    { tone: "truth", name: "Of all thefts, in truth", values: found.map((value, one) => (all[one] ? value / all[one] : null)) },
    { tone: "orange", name: "Of the reported ones", values: measured("reports", "share") },
    { tone: "blue", name: "Promised by the scores", values: measured("estimate", "recall") },
  ];
  const began = (day) => status.changes.filter((one) => one.kind && bankDay(one.starts_at) === day).map((one) => `“${kindOf(kinds, one.kind).title}”`);
  const starts = days.map(began);
  return html`
    <${Figure} title="Thefts with an alert of the scorecard"
      sub="Orange and blue are all that a bank has to go by. The third line is what happened."
      legend=${[...lines.map(({ tone, name }) => ({ tone, name, shape: "line" })), starts.some((one) => one.length) && { tone: "", name: "A change begins", shape: "tickmark" }]}
      note="A theft is a card on a day. The orange line covers the last one to seven days of reports, and one theft in six is never reported. The blue one assumes that a score still means the same share of fraud. After a concept drift it does not, and the blue line stays high while the truth falls."
      sources=${[SOURCES.cbpe, SOURCES.gama]}
      table=${() => ({
        head: ["Day", "Thefts", ...lines.map((one) => one.name)], numbers: [1, 2, 3, 4],
        rows: days.map((day, one) => [dayShort(day), count(all[one]), ...lines.map(({ values }) => share(values[one]))]).toReversed(),
      })}>
      <${Plot} height=${254} left=${42} label="Share of the thefts with an alert, by day"
        x=${(range) => band(days, range, 3)} y=${(range) => linear([0, 1], range)}
        yTicks=${{ format: (value) => share(value, 0) }} xTicks=${{ format: dayShort, space: 58 }}>
        ${(x, y, width, height) => html`
          ${days.map((day, one) => starts[one].length > 0 && html`<${Moment} key=${day} tone="ink" x=${x.middle(day) - x.step / 2} height=${height} />`)}
          ${lines.toReversed().map(({ tone, values }) => html`
            <${Line} key=${tone} tone=${tone} points=${values.map((value, one) => (Number.isFinite(value) ? [x.middle(days[one]), y(value)] : null))} />`)}
          <${Cursor} at=${days.map(x.middle)} width=${width} height=${height} column=${x.step} label="Thefts with an alert by day"
            tip=${(one) => html`<${Tip} title=${dayLong(days[one])}
              rows=${lines.map(({ tone, name, values }) => ({ tone, value: share(values[one]), name: name.toLowerCase() }))}
              note=${[many(all[one], "theft"), starts[one].length > 0 && `${listed(starts[one])} began`].filter(Boolean).join(". ")} />`} />`}
      <//>
    <//>`;
}

/** What became of the thefts of the last week, by the scheme that the thieves followed. */
function ByScheme({ truth, world }) {
  const week = (values) => sum(values.slice(-WEEK));
  const rows = world.schemes
    .filter(({ name }) => truth.schemes[name] && week(truth.schemes[name].thefts))
    .map(({ name, story }) => {
      const { thefts, found, by_rule: byRule, reported, missed_euros: missedEuros } = truth.schemes[name];
      const row = { name, story, thefts: week(thefts), found: week(found), byRule: week(byRule), reported: week(reported), euros: week(missedEuros) };
      return { ...row, missed: row.thefts - row.found - row.byRule };
    });
  const most = Math.max(...rows.map((row) => row.thefts));
  const kinds = [
    { of: "found", tone: "blue", name: "Found by the scorecard" },
    { of: "byRule", tone: "green", name: "Only by the rule for bots" },
    { of: "missed", tone: "orange", name: "Missed" },
  ];
  const caught = (row) => share((row.found + row.byRule) / row.thefts, 0);
  return html`
    <${Figure} title="Which thieves get through"
      sub=${`Thefts of the last ${many(Math.min(WEEK, truth.days.length), "day")} with a verdict, by scheme`}
      legend=${kinds}
      note="A bank sees no schemes. It has to group the missed payments itself, for example by the points on the page Fraud found. The rule for bots looks at devices: four cards on one device within an hour."
      table=${() => ({
        head: ["Scheme", "Thefts", ...kinds.map((one) => one.name), "Reported", "Missed amount"], numbers: [1, 2, 3, 4, 5, 6],
        rows: rows.map((row) => [capital(row.name), count(row.thefts), ...kinds.map((one) => count(row[one.of])), count(row.reported), euros(row.euros)]),
      })}>
      <${Plot} height=${rows.length * 38 + 26} left=${122} right=${78} top=${2} label="Thefts by scheme and outcome"
        x=${(range) => linear([0, most], range)} y=${([bottom, top]) => band(rows.map((row) => row.name), [top, bottom], 16)}
        xTicks=${{ format: count, space: 48 }}>
        ${(x, y, width) => rows.map((row) => {
          const top = y(row.name);
          let from = 0;
          const parts = kinds.filter((one) => row[one.of] > 0).map((one, number, shown) => {
            const [left, right] = [x(from) + (number ? 1 : 0), x(from + row[one.of]) - (number < shown.length - 1 ? 1 : 0)];
            from += row[one.of];
            return html`<${Bar} key=${one.of} tone=${one.tone} grows=${number === shown.length - 1 ? "right" : "none"} x=${left} width=${right - left} y=${top} height=${y.width} />`;
          });
          return html`
            <g key=${row.name} tabindex="0" ...${withTip(() => html`<${Tip} title=${capital(row.name)} note=${`${row.story}.`} rows=${[
              ...kinds.map((one) => ({ tone: one.tone, value: count(row[one.of]), name: one.name.toLowerCase() })),
              { value: count(row.reported), name: "were reported so far" },
              { value: euros(row.euros), name: "were lost without an alert" },
            ]} />`)}>
              <rect class="catch" x="-122" width=${width + 200} y=${top - 8} height=${y.width + 16} />
              <text class="tick" x="-12" y=${top + y.width / 2} dy="0.32em" text-anchor="end">${capital(row.name)}</text>
              ${parts}
              <text class="tick" x=${x(row.thefts) + 8} y=${top + y.width / 2} dy="0.32em">${caught(row)} found</text>
            </g>`;
        })}
      <//>
    <//>`;
}
