// What the card did before and after, and which other payments share something with this one.
import { html, useMemo, useState } from "../kit/dom.js";
import { count, euros, many, moment, short, time, dayShort } from "../kit/format.js";
import { address, go, useData } from "../kit/live.js";
import { Plot, Tip, withTip } from "../kit/plot.js";
import { linear, logarithmic } from "../kit/scales.js";
import { Choice, Icon, Legend, Note, Table, To, Waiting } from "../kit/ui.js";
import { Lamp, percent, said, toneOf } from "../desk.js";
import { SOURCES } from "../sources.js";
import { OUTCOMES } from "./queue.js";

const HOUR = 3_600_000;
const SPANS = [
  { value: 24, name: "24 hours" },
  { value: 24 * 7, name: "7 days" },
  { value: 24 * 30, name: "30 days" },
];

export function Around({ payment }) {
  const url = `/api/cases/${encodeURIComponent(payment.payment_id)}/around`;
  const { data, error, old } = useData(url);
  if (!data || old) return html`<section class="card" id="around"><h2>Card and connections</h2><${Waiting} error=${error} url=${url} /></section>`;
  return html`
    <div class="stack" id="around">
      <${History} payment=${payment} rows=${data.card} />
      <${Connected} payment=${payment} data=${data} />
    </div>`;
}

function History({ payment, rows }) {
  const own = new Date(payment.event_time).getTime();
  const near = (hours) => rows.filter((one) => Math.abs(new Date(one.event_time) - own) <= hours * HOUR);
  const [span, setSpan] = useState(() => SPANS.find((one) => near(one.value).length >= 8)?.value ?? SPANS.at(-1).value);
  const [asTable, setAsTable] = useState(false);
  const shown = useMemo(() => near(span).toSorted((a, b) => new Date(a.event_time) - new Date(b.event_time)), [rows, span]);
  const reported = shown.filter((one) => one.outcome === "reported" || one.outcome === "fraud").length;
  const places = new Set(shown.map((one) => one.country));
  return html`
    <section class="card">
      <header class="row spread wrap"><div><h2>What the card did</h2>
          <p class="soft">${many(shown.length, "payment")} in ${places.size === 1 ? "one country" : `${places.size} countries`} within ${SPANS.find((one) => one.value === span).name}${reported ? `, ${reported} of them known as fraud` : ""}.</p></div>
        <div class="row"><${Choice} label="Time around the payment" value=${span} onChange=${setSpan} items=${SPANS} />
          <button type="button" class="button quiet only-icon" aria-pressed=${asTable} title=${asTable ? "Show the chart" : "Show the numbers"} aria-label=${asTable ? "Show the chart" : "Show the numbers"}
                  onClick=${() => setAsTable(!asTable)}><${Icon} name=${asTable ? "trend" : "table"} /></button></div></header>
      ${asTable
        ? html`<${Table} head=${["Time", "Amount", "For", "Channel", "Place", "Score", "Known"]} numbers=${[1, 5]}
            rows=${shown.toReversed().map((one) => [moment(one.event_time), euros(one.amount), said(one.category), one.channel, `${one.city}, ${one.country}`, percent(one.probability), OUTCOMES[one.outcome] ?? ""])} />`
        : html`<${Timeline} own=${own} payment=${payment} rows=${shown} span=${span} />`}
    </section>`;
}

// The width of a letter of the small text, in pixels, with a little room to spare.
const LETTER = 6.6;

const KEY = [
  { tone: "green", name: "Low", shape: "dot" }, { tone: "watch", name: "Medium", shape: "dot" }, { tone: "alarm", name: "High score", shape: "dot" },
  { tone: "ink", name: "Known as fraud", shape: "ring" }, { tone: "ink", name: "Online", shape: "square" },
];

function Timeline({ own, payment, rows, span }) {
  const times = rows.map((one) => new Date(one.event_time).getTime());
  const from = own - span * HOUR;
  const until = Math.max(own, ...times) + span * HOUR * 0.02;
  const amounts = rows.map((one) => Math.max(0.5, one.amount));
  const low = Math.min(1, ...amounts);
  const high = Math.max(100, ...amounts) * 1.4;
  const stays = [];
  rows.forEach((one, place) => {
    if (stays.at(-1)?.country === one.country) stays.at(-1).to = times[place];
    else stays.push({ country: one.country, city: one.city, from: times[place], to: times[place] });
  });
  const ticks = (width) => {
    const step = span <= 24 ? 4 * HOUR : span <= 168 ? 24 * HOUR : 120 * HOUR;
    const all = [];
    for (let at = Math.ceil(from / step) * step; at <= until; at += step) all.push(at);
    return width < 420 ? all.filter((_, place) => place % 2 === 0) : all;
  };
  // The label stands on the side where it covers the fewest other payments.
  const ownLabel = (x, y, width) => {
    const [cx, cy] = [x(own), y(Math.max(0.5, payment.amount))];
    const length = "this payment".length * LETTER;
    const covered = (from, to) => rows.filter((one, place) => one.payment_id !== payment.payment_id
      && x(times[place]) > from - 6 && x(times[place]) < to + 6 && Math.abs(y(amounts[place]) - cy) < 13).length;
    const left = cx - 14 - length < 0 ? Infinity : covered(cx - 14 - length, cx - 14);
    const right = cx + 14 + length > width ? Infinity : covered(cx + 14, cx + 14 + length);
    return html`<text class="tick own" x=${right < left ? cx + 14 : cx - 14} y=${cy + 4} text-anchor=${right < left ? "start" : "end"}>this payment</text>`;
  };
  return html`
    <${Legend} items=${KEY} />
    <${Plot} height=${240} left=${48} right=${16} top=${36} bottom=${24} label=${`${many(rows.length, "payment")} of ${payment.card_id}, amount over time`}
      x=${(range) => linear([from, until], range)} y=${(range) => logarithmic([low, high], range)} yTicks=${{ format: (value) => `€${short(value)}` }}>
      ${(x, y, width, height) => html`
        <line class="axis" x2=${width} y1=${height} y2=${height} />
        ${ticks(width).map((at) => html`<text class="tick" key=${at} x=${x(at)} y=${height + 17} text-anchor="middle">${span <= 24 ? time(at) : dayShort(at)}</text>`)}
        ${stays.map((stay, place) => {
          const isLast = place === stays.length - 1;
          const end = isLast ? width : x(stays[place + 1].from) - 6;
          const start = Math.max(0, x(stay.from) - 4);
          const name = `${stay.city}, ${stay.country}`;
          const isNarrow = end - start < name.length * LETTER;
          const toTheLeft = isLast && isNarrow;
          return html`<g key=${place} class="stay"><line x1=${start} x2=${Math.max(start + 2, end)} y1="-14" y2="-14" />
            ${(toTheLeft || end - start > 24) && html`<text class="tick" x=${toTheLeft ? width : start} y="-20" text-anchor=${toTheLeft ? "end" : "start"}>${isNarrow && !isLast ? stay.country : name}</text>`}</g>`;
        })}
        <line class="now-line" x1=${x(own)} x2=${x(own)} y1="-6" y2=${height} />
        ${rows.map((one, place) => {
          const isOwn = one.payment_id === payment.payment_id;
          const isFraud = one.outcome === "reported" || one.outcome === "fraud";
          const size = isOwn ? 7 : one.level === "low" ? 4 : 5;
          const open = () => go(address("", { case: one.payment_id }));
          const mark = { class: `dot ${toneOf(one.level)}`, role: "button", tabindex: isOwn || one.level !== "low" ? 0 : -1,
            "aria-label": `${euros(one.amount)}, ${moment(one.event_time)}, ${percent(one.probability)}`,
            onClick: open, onKeyDown: (event) => event.key === "Enter" && open(),
            ...withTip(() => html`<${Tip} title=${`${euros(one.amount)} for ${said(one.category)}`} rows=${[{ tone: toneOf(one.level), value: percent(one.probability), name: "score" }]}
              note=${`${moment(one.event_time)}, ${one.channel}, ${one.city} ${one.country}${OUTCOMES[one.outcome] ? `, ${OUTCOMES[one.outcome]}` : ""}`} />`) };
          const [cx, cy] = [x(times[place]), y(amounts[place])];
          return html`<g key=${one.payment_id} class="pay">
            ${isFraud && html`<circle class="known" cx=${cx} cy=${cy} r=${size + 3.5} />`}
            ${one.channel === "online" ? html`<rect x=${cx - size * 0.9} y=${cy - size * 0.9} width=${size * 1.8} height=${size * 1.8} rx="1.5" ...${mark} />` : html`<circle cx=${cx} cy=${cy} r=${size} ...${mark} />`}</g>`;
        })}
        ${ownLabel(x, y, width)}`}
    <//>`;
}

// --- Connections ---

/** What is said about the payments of other cards at the shop if none of them has an alert. */
const atTheShop = (others) => {
  if (others === 0) return "No other card paid there.";
  return others === 1 ? "Another card paid there, without an alert." : `${count(others)} payments of other cards, none with an alert.`;
};

function Connected({ payment, data }) {
  const [view, setView] = useState("table");
  const alerts = data.card.filter((one) => one.is_alert && one.payment_id !== payment.payment_id);
  const groups = [
    { name: "Other alerts of this card", icon: "case", rows: alerts, all: alerts.length, none: "This card has no other alert in the last weeks." },
    { name: "Same device, other cards", icon: "link", rows: data.device.newest, all: data.device.payments, none: payment.device_id ? "No other card paid with this device." : payment.channel === "online" ? "The device hides its identity." : "Payments in a shop tell no device." },
    { name: "Other alerts at this shop within a day", icon: "pattern", rows: data.shop.newest, all: data.shop.alerts, none: atTheShop(data.shop.payments) },
  ];
  // Two cards on one device may pay at the same shop. The server sends the newest of each group.
  const shown = [...new Map(groups.flatMap((one) => one.rows).map((one) => [one.payment_id, one])).values()];
  const total = shown.length;
  const isCut = groups.some((one) => one.all > one.rows.length);
  const isFraud = (one) => one.outcome === "reported" || one.outcome === "fraud";
  const known = shown.filter(isFraud).length;
  return html`
    <section class="card">
      <header class="row spread wrap"><div><h2>Connected payments</h2>
        <p class="soft">${total
          ? `${isCut ? "More than " : ""}${many(total, "payment")} ${total === 1 ? "shares" : "share"} the card, the device or the shop. ${known ? count(known) : "None"} ${isCut ? `of the newest ${count(total)} ` : ""}${known === 1 || !known ? "is" : "are"} known as fraud.`
          : "No other alert of this card or at this shop, and no other card on this device."}</p></div>
        ${total > 0 && html`<${Choice} label="Show the connections" value=${view} onChange=${setView} items=${[{ value: "table", name: "List" }, { value: "graph", name: "Graph" }]} />`}</header>
      ${view === "graph" && total
        ? html`<${Graph} payment=${payment} groups=${groups} isFraud=${isFraud} />`
        : html`<div class="columns" style=${{ "--least": "230px" }}>${groups.map((group) => html`
            <div key=${group.name} class="links-of"><h3><${Icon} name=${group.icon} size="15" /> ${group.name}</h3>
              ${group.rows.length
                ? html`<ul>${group.rows.slice(0, 6).map((one) => html`
                    <li key=${one.payment_id}><${To} href=${address("", { case: one.payment_id })}><${Lamp} level=${one.level} /><b>${euros(one.amount)}</b><span>${percent(one.probability)}</span>
                      <small class="soft">${dayShort(one.event_time)}, ${one.card_id === payment.card_id ? said(one.category) : one.card_id}</small>${isFraud(one) && html`<span class="pill orange-pill">Fraud</span>`}<//></li>`)}</ul>
                    ${group.all > 6 && html`<small class="soft">and ${count(group.all - 6)} more</small>`}`
                : html`<p class="soft">${group.none}</p>`}</div>`)}</div>`}
      <${Note} sources=${[SOURCES.cardTesting]}>
        Card testers try a large number of stolen cards on the website of one shop. In this bank they also keep their device. Of the reported frauds in the demo, about 3 in 10 share their device with other cards, and most of those other payments were reported too.
        The same amount at the same shop says nothing here, so it is left out.
      <//>
    </section>`;
}

/** The payment in the middle, what it shares around it, and the other payments outside. */
function Graph({ payment, groups, isFraud }) {
  const shared = [
    { ...groups[0], label: payment.card_id },
    { ...groups[1], label: "device" },
    { ...groups[2], label: payment.merchant_id },
  ].filter((one) => one.rows.length);
  const height = 320;
  return html`
    <${Plot} height=${height} left=${0} right=${0} top=${0} bottom=${0} label="Payments that share the card, the device or the shop"
      x=${(range) => linear([0, 1], range)} y=${(range) => linear([0, 1], range)}>
      ${(_, __, width) => {
        const [cx, cy] = [width / 2, height / 2];
        const inner = Math.min(width * 0.2, 130);
        const outer = Math.min(width * 0.4, 330);
        return shared.map((group, number) => {
          const middle = -Math.PI / 2 + (2 * Math.PI * (number + 0.5)) / shared.length;
          const [hx, hy] = [cx + inner * Math.cos(middle), cy + 88 * Math.sin(middle)];
          const rows = group.rows.slice(0, 12);
          const wide = (2 * Math.PI * 0.82) / shared.length;
          return html`<g key=${group.name}>
            <line class="edge strong" x1=${cx} y1=${cy} x2=${hx} y2=${hy} />
            ${rows.map((one, place) => {
              const angle = middle + (rows.length === 1 ? 0 : wide * (place / (rows.length - 1) - 0.5));
              const [px, py] = [cx + outer * Math.cos(angle), cy + 140 * Math.sin(angle)];
              const open = () => go(address("", { case: one.payment_id }));
              return html`<g key=${one.payment_id}><line class="edge" x1=${hx} y1=${hy} x2=${px} y2=${py} />
                ${isFraud(one) && html`<circle class="known" cx=${px} cy=${py} r="10" />`}
                <circle class=${`dot ${toneOf(one.level)}`} cx=${px} cy=${py} r="6.5" tabindex="0" role="button" aria-label=${`${euros(one.amount)}, ${percent(one.probability)}`} onClick=${open} onKeyDown=${(event) => event.key === "Enter" && open()}
                  ...${withTip(() => html`<${Tip} title=${`${euros(one.amount)} for ${said(one.category)}`} rows=${[{ tone: toneOf(one.level), value: percent(one.probability), name: "score" }]} note=${`${moment(one.event_time)}, ${one.card_id}${OUTCOMES[one.outcome] ? `, ${OUTCOMES[one.outcome]}` : ""}`} />`)} /></g>`;
            })}
            <g class="hub" transform=${`translate(${hx} ${hy})`}><rect x="-48" y="-12" width="96" height="24" rx="12" /><text text-anchor="middle" dy="0.34em">${group.label}</text></g></g>`;
        }).concat(html`<g class="hub own" key="own" transform=${`translate(${cx} ${cy})`}><rect x="-44" y="-15" width="88" height="30" rx="15" /><text text-anchor="middle" dy="0.34em">${euros(payment.amount)}</text></g>`);
      }}
    <//>
    <${Legend} items=${[...KEY.slice(0, 4)]} />`;
}
