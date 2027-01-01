// Four weeks of one card: what is usual for its owner, and what a thief did with it.
import { html, useState } from "../kit/dom.js";
import { capital, count, day as dayName, dayShort, decimal, euros, listed, many, moment, share, time } from "../kit/format.js";
import { address, ask, go, useData, useRoute } from "../kit/live.js";
import { Dot, Plot, Tip, withTip } from "../kit/plot.js";
import { band, linear } from "../kit/scales.js";
import { Button, Card, Empty, Fact, Figure, Icon, say, Waiting } from "../kit/ui.js";
import { Bankside, bankDay, DAY, LAB, today } from "../lab.js";

const DAYS = 28;
const HOUR = 3_600_000;

export const Cardholder = () => html`
  <${Bankside} title="A cardholder" intro="Nobody at a real bank can see this page: who the cardholder is, and which payments a thief made. The scorecard has to tell them apart by the messages alone.">
    ${(status) => html`<${Page} status=${status} />`}
  <//>`;

function Page({ status }) {
  const { query } = useRoute();
  const { data: world } = useData(`${LAB}/world`);
  const card = Number(query.card ?? 7);
  const url = `${LAB}/cardholders/${card}?days=${DAYS}`;
  const { data, error, old } = useData(url);
  const choose = (one) => go(address("cardholder", { card: one }), { replace: true });
  const withTheft = async () => {
    // One by chance, of a day of the last week that has any. A small bank has days without.
    const days = Array.from({ length: 7 }, (_, place) => status.day - 1 - place).filter((day) => day >= 0);
    for (const day of days.toSorted(() => Math.random() - 0.5)) {
      const { sample } = await ask(`${LAB}/days/${day}?only_fraud=true&limit=500`);
      if (sample.length) return choose(Number(sample[Math.floor(Math.random() * sample.length)].card_id.split("-")[1]));
    }
    return say("There was no theft in the last week");
  };
  if (!world) return null;
  return html`
    <${Card} kind="row wrap finder">
      <${Finder} card=${card} choose=${choose} />
      <${Button} icon="shuffle" action=${() => choose(Math.floor(Math.random() * world.settings.cards))}>Any card<//>
      <${Button} icon="thief" action=${withTheft}>A card with a theft<//>
    <//>
    ${error && old ? html`<${Waiting} error=${error} url=${url} />` : data && html`<${Person} data=${data} old=${old} world=${world} status=${status} />`}`;
}

function Finder({ card, choose }) {
  const [text, setText] = useState("");
  const submit = (event) => {
    event.preventDefault();
    const found = text.match(/\d+/);
    if (found) choose(Number(found[0]));
    setText("");
  };
  return html`
    <form class="row" onSubmit=${submit} role="search">
      <input type="search" aria-label="Number of a card" placeholder=${`card-${String(card).padStart(5, "0")}`} value=${text} onInput=${(event) => setText(event.target.value)} />
      <button type="submit" class="button only-icon" aria-label="Show this card"><${Icon} name="search" /></button>
    </form>`;
}

const plain = (name) => name.replaceAll("_", " ");
const CHANNELS = { chip: "with the chip", contactless: "contactless", swipe: "with the magnetic stripe", online: "online" };

function Person({ data, old, world, status }) {
  const { payments } = data;
  const stolen = payments.filter((one) => one.scheme);
  const own = payments.length - stolen.length;
  const schemes = [...new Set(stolen.map((one) => one.scheme))];
  const joined = data.opened_day > 0 && new Date(today(status).getTime() + (data.opened_day - status.day) * DAY);
  return html`
    <div class=${`stack ${old ? "old" : ""}`}>
      <${Card}>
        <div class="facts flat">
          <${Fact} name=${data.card_id} value=${`${data.home}, ${data.country}`} sub=${joined ? `Joined the bank on ${dayName(joined)}` : "Pays around home, and sometimes travels"} />
          <${Fact} name="Own payments" value=${`${decimal(data.payments_per_day)} a day`} sub=${`${share(data.online_share)} of them online`} />
          <${Fact} name="Buys most" value=${capital(data.favourite_categories[0])} sub=${`then ${listed(data.favourite_categories.slice(1).map(plain))}`} />
          <${Fact} name="Usual hours" value=${listed(data.usual_hours.map((hour) => `${String(Math.floor(hour)).padStart(2, "0")}:${String(Math.floor((hour % 1) * 60)).padStart(2, "0")}`))} sub="most payments fall near them" />
          <${Fact} name="Pays online with" value=${many(data.devices, "device")} sub=${`returns to a known shop ${share(data.loyalty)} of the time`} />
        </div>
      <//>
      <${Month} data=${data} status=${status} own=${own} stolen=${stolen.length} />
      ${schemes.length === 0
        ? html`<div class="banner"><${Icon} name="check" /><p>No thief used this card in these four weeks.</p></div>`
        : schemes.map((scheme) => html`<${Theft} key=${scheme} payments=${stolen.filter((one) => one.scheme === scheme)} scheme=${world.schemes.find((one) => one.name === scheme)} home=${data} />`)}
    </div>`;
}

/** Each payment as a dot: its day across, its hour down. */
function Month({ data, status, own, stolen }) {
  const days = Array.from({ length: DAYS }, (_, place) => today(status, place - DAYS + 1).getTime());
  const names = days.map(bankDay);
  const hourOf = (value) => ((Date.parse(value) - 4 * HOUR) % DAY) / HOUR; // since 04:00
  const size = (amount) => Math.min(12, 4 + Math.sqrt(amount) / 5);
  const clock = (hour) => `${String((hour + 4) % 24).padStart(2, "0")}:00`;
  return html`
    <${Figure} title="Four weeks of this card" sub=${`${count(own)} payments by the cardholder${stolen ? `, ${count(stolen)} by a thief` : ""}. A larger dot is a larger amount.`}
      legend=${[{ tone: "blue", name: "In a shop", shape: "dot" }, { tone: "blue", name: "Online", shape: "ring blue-ring" }, stolen > 0 && { tone: "orange", name: "A thief", shape: "dot" }, { tone: "gray", name: "Around the usual hours", shape: "wash" }]}
      table=${() => ({ head: ["Time", "Amount", "Shop", "How", "Where", "Who"], numbers: [1], rows: data.payments.toReversed().map((one) => [moment(one.event_time), euros(one.amount), capital(one.category), CHANNELS[one.channel], one.city, one.scheme ? "A thief" : "Cardholder"]) })}>
      <${Plot} height=${360} left=${46} right=${8} label="Payments of the card by day and hour"
        x=${(range) => band(names, range, 2)} y=${([bottom, top]) => linear([0, 24], [top, bottom])}
        yTicks=${{ values: [2, 8, 14, 20], format: clock }} xTicks=${{ format: dayShort, space: 58 }}>
        ${(x, y, width) => html`
          ${data.usual_hours.map((hour) => {
            const from = (hour + 20) % 24;
            return html`<rect key=${hour} class="area usual" width=${width} y=${y(Math.max(0, from - 1.5))} height=${y(3)} />`;
          })}
          ${data.payments.toSorted((a, b) => Boolean(a.scheme) - Boolean(b.scheme)).map((one) => html`
            <g key=${one.payment_id} tabindex="0" ...${withTip(() => html`<${Tip} title=${`${dayName(one.event_time)}, ${time(one.event_time)}`} rows=${[
              { tone: one.scheme ? "orange" : "blue", value: euros(one.amount), name: `${plain(one.category)}, ${CHANNELS[one.channel]}` },
              { value: one.city, name: one.country },
            ]} note=${one.scheme ? `A thief: ${plain(one.scheme)}` : null} />`)}>
              <${Dot} x=${x.middle(bankDay(one.event_time))} y=${y(hourOf(one.event_time))} r=${size(one.amount)} tone=${one.scheme ? "orange" : "blue"} kind=${one.channel === "online" ? "hollow" : ""} />
            </g>`)}`}
      <//>
    <//>`;
}

/** What a thief did, next to what the cardholder does. */
function Theft({ payments, scheme, home }) {
  const total = payments.reduce((sum, one) => sum + one.amount, 0);
  return html`
    <${Figure} title=${`${capital(scheme.name)}: ${many(payments.length, "payment")}, ${euros(total)}`} sub=${`${scheme.story}.`} kind="theft">
      <ul class="thefts">
        ${payments.map((one) => html`
          <li key=${one.payment_id}><b class="number">${euros(one.amount)}</b>
            <span>${moment(one.event_time)}, ${plain(one.category)}, ${CHANNELS[one.channel]}</span>
            <small class="soft">${one.city === home.home ? "in the cardholder's city" : `in ${one.city}, ${one.country}`}</small></li>`)}
      </ul>
    <//>`;
}
