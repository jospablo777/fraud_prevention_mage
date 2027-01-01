// Charts as SVG. `Plot` draws the frame, and the marks go inside it.
//
//   <Plot height=${200} label="Alerts per day"
//         x=${(range) => band(days, range)} y=${(range) => linear([0, 400], range)}
//         yTicks=${{ format: short }}>
//     ${(x, y, width, height) => html`<${Line} points=${…} />`}
//   </Plot>
//
// Colors come from the classes blue, orange, green, gray, alarm and watch in base.css.
import { html, useLayoutEffect, useRef, useState } from "./dom.js";
import { labels } from "./format.js";
import { nearest, thinned } from "./scales.js";

/** The width of an element, also after the window changed or another element took its place. */
export function useWidth() {
  const [element, ref] = useState(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    if (!element) return undefined;
    const observer = new ResizeObserver(([entry]) => setWidth(Math.floor(entry.contentRect.width)));
    observer.observe(element);
    setWidth(Math.floor(element.clientWidth));
    return () => observer.disconnect();
  }, [element]);
  return [ref, width];
}

export function Plot({
  height = 180, left = 44, right = 12, top = 10, bottom = 24,
  x, y, xTicks, yTicks, label, children,
}) {
  const [ref, full] = useWidth();
  const width = Math.max(0, full - left - right);
  const inner = height - top - bottom;
  const across = x([0, width]);
  const up = y([inner, 0]);
  return html`
    <div class="plot" ref=${ref} style=${{ height: `${height}px` }}>
      ${full > 0 && html`
        <svg width=${full} height=${height} role="group" aria-label=${label}>
          <g transform=${`translate(${left} ${top})`}>
            ${yTicks && html`<${Rungs} scale=${up} width=${width} ...${yTicks} />`}
            ${xTicks && html`<${Names} scale=${across} height=${inner} width=${width} ...${xTicks} />`}
            ${children(across, up, width, inner)}
          </g>
        </svg>`}
    </div>`;
}

/** Horizontal grid lines with their values. */
function Rungs({ scale, width, wanted = 4, values, format = String }) {
  const all = values ?? scale.ticks(wanted);
  const names = labels(all, format);
  return all.map(
    (value, place) => html`
      <g transform=${`translate(0 ${scale(value)})`} key=${value}>
        <line class="grid" x2=${width} />
        <text class="tick" x="-8" dy="0.32em" text-anchor="end">${names[place]}</text>
      </g>`,
  );
}

/** Labels below the chart. `space` is the width that one of them needs. */
function Names({ scale, height, width, wanted = 6, values, format = String, space = 56 }) {
  const middle = scale.middle ?? scale;
  const all = values ?? (scale.middle ? scale.domain : scale.ticks(wanted));
  return html`
    <line class="axis" x2=${width} y1=${height} y2=${height} />
    ${thinned(all, width, space).map(
      (value) => html`
        <text class="tick" key=${value} x=${middle(value)} y=${height + 16} text-anchor="middle">
          ${format(value)}
        </text>`,
    )}`;
}

// --- Marks. All positions are pixels. ---

const known = (point) => point && point.every((value) => Number.isFinite(value));

/** A line through [x, y] points. It has a gap where a point is missing. */
export function Line({ points, tone = "blue", kind = "" }) {
  let path = "";
  let open = false;
  points.forEach((point) => {
    if (known(point)) path += `${open ? "L" : "M"}${point[0].toFixed(1)} ${point[1].toFixed(1)}`;
    open = known(point);
  });
  return html`<path class=${`line ${tone} ${kind}`} d=${path} />`;
}

/** The space between two heights, from [x, low, high] points. */
export function Area({ points, tone = "gray", kind = "" }) {
  const parts = [];
  let run = [];
  for (const point of [...points, null]) {
    if (known(point)) run.push(point);
    else if (run.length) {
      parts.push(run);
      run = [];
    }
  }
  const path = parts
    .map((part) => {
      const there = part.map(([x, low]) => `${x.toFixed(1)} ${low.toFixed(1)}`);
      const back = part.toReversed().map(([x, , high]) => `${x.toFixed(1)} ${high.toFixed(1)}`);
      return `M${there.join("L")}L${back.join("L")}Z`;
    })
    .join("");
  return html`<path class=${`area ${tone} ${kind}`} d=${path} />`;
}

/** A bar whose end is round. It grows `up`, `down`, `right` or `left` from its square side. */
export function Bar({ x, y, width, height, grows = "up", tone = "blue", kind = "", ...rest }) {
  if (!(width > 0 && height > 0)) return null;
  const flat = grows === "left" || grows === "right";
  const r = Math.min(4, (flat ? height : width) / 2, flat ? width : height);
  const [a, b] = [x + width, y + height];
  const path = {
    up: `M${x} ${b}V${y + r}Q${x} ${y} ${x + r} ${y}H${a - r}Q${a} ${y} ${a} ${y + r}V${b}Z`,
    down: `M${x} ${y}V${b - r}Q${x} ${b} ${x + r} ${b}H${a - r}Q${a} ${b} ${a} ${b - r}V${y}Z`,
    right: `M${x} ${y}H${a - r}Q${a} ${y} ${a} ${y + r}V${b - r}Q${a} ${b} ${a - r} ${b}H${x}Z`,
    left: `M${a} ${y}H${x + r}Q${x} ${y} ${x} ${y + r}V${b - r}Q${x} ${b} ${x + r} ${b}H${a}Z`,
    none: `M${x} ${y}H${a}V${b}H${x}Z`,
  }[grows];
  return html`<path class=${`bar ${tone} ${kind}`} d=${path} ...${rest} />`;
}

export const Dot = ({ x, y, r = 4, tone = "blue", kind = "", ...rest }) =>
  Number.isFinite(x) && Number.isFinite(y)
    ? html`<circle class=${`dot ${tone} ${kind}`} cx=${x} cy=${y} r=${r} ...${rest} />`
    : null;

/** A dashed line across the chart for a limit or a usual value, with its name at the end. */
export function Limit({ y, width, name, below = false, end = "right" }) {
  if (!Number.isFinite(y)) return null;
  return html`
    <g class="limit" transform=${`translate(0 ${y})`}>
      <line x2=${width} />
      ${name && html`
        <text x=${end === "right" ? width : 0} y=${below ? 13 : -5}
              text-anchor=${end === "right" ? "end" : "start"}>${name}</text>`}
    </g>`;
}

/** A vertical line with a small label at its top, for something that happened. */
export const Moment = ({ x, height, tone = "alarm", name, anchor = "start" }) => html`
  <g class=${`event ${tone}`} transform=${`translate(${x} 0)`}>
    <line y2=${height} />
    ${name && html`<text x=${anchor === "start" ? 5 : -5} y="9" text-anchor=${anchor}>${name}</text>`}
  </g>`;

/**
 * Finds the nearest position under the pointer and shows its values. Left and right do the
 * same from the keyboard. `at` has the pixels, `tip(index)` the text, `pick(index)` a click.
 */
export function Cursor({ at, width, height, tip, pick, marks, column = 0, label }) {
  const [place, setPlace] = useState(null);
  const ref = useRef(null);
  if (!at.length) return null;
  const show = (index, x, y) => {
    setPlace(index);
    showTip(tip(index), x, y);
  };
  const leave = () => {
    setPlace(null);
    hideTip();
  };
  const move = (event) => {
    const box = ref.current.getBoundingClientRect();
    show(nearest(at, event.clientX - box.left), event.clientX, event.clientY);
  };
  const press = (event) => {
    const step = { ArrowLeft: -1, ArrowRight: 1 }[event.key];
    if (event.key === "Escape") leave();
    if (pick && (event.key === "Enter" || event.key === " ")) {
      event.preventDefault();
      if (place !== null) pick(place);
    }
    if (!step) return;
    event.preventDefault();
    const next = Math.min(at.length - 1, Math.max(0, (place ?? at.length - (step > 0 ? 1 : 0)) + step));
    const box = ref.current.getBoundingClientRect();
    show(next, box.left + at[next], box.top + height / 3);
  };
  return html`
    <g class="cursor">
      ${place !== null && (column
        ? html`<rect class="column" x=${at[place] - column / 2} width=${column} height=${height} />`
        : html`<line x1=${at[place]} x2=${at[place]} y2=${height} />`)}
      ${place !== null && marks?.(place)}
      <rect ref=${ref} class=${pick ? "catch can-pick" : "catch"} width=${width} height=${height}
            tabindex="0" role="button" aria-label=${label ?? "Read the values with the arrow keys"}
            onPointerMove=${move} onPointerDown=${move} onPointerLeave=${leave} onBlur=${leave}
            onKeyDown=${press} onClick=${() => place !== null && pick?.(place)} />
    </g>`;
}

/** A line without a frame, for a table or a tile. The last value has a dot. */
export function Spark({ values, low, high, limit, width = 96, height = 24, tone = "blue", picked }) {
  const all = [...values, low, high, limit].filter(Number.isFinite);
  if (!all.length) return null;
  const [least, most] = [Math.min(...all), Math.max(...all)];
  const x = (index) => 3 + (index * (width - 6)) / Math.max(1, values.length - 1);
  const y = (value) => height - 3 - ((value - least) / (most - least || 1)) * (height - 6);
  const last = picked ?? values.findLastIndex(Number.isFinite);
  return html`
    <svg class="spark" width=${width} height=${height} aria-hidden="true">
      ${Number.isFinite(low) && Number.isFinite(high) && html`
        <rect class="area gray" width=${width} y=${y(high)} height=${Math.max(1, y(low) - y(high))} />`}
      ${Number.isFinite(limit) && html`<g class="limit" transform=${`translate(0 ${y(limit)})`}><line x2=${width} /></g>`}
      <${Line} tone=${tone} points=${values.map((value, index) => (Number.isFinite(value) ? [x(index), y(value)] : null))} />
      <${Dot} tone=${tone} r="3" x=${x(last)} y=${y(values[last])} />
    </svg>`;
}

// --- The tooltip. The whole page has one. ---

let setTip = () => {};
export const showTip = (content, x, y) => setTip({ content, x, y });
export const hideTip = () => setTip(null);

/** Attributes that show a tooltip for a mark, by pointer and by keyboard. */
export const withTip = (content) => ({
  onPointerMove: (event) => showTip(content(), event.clientX, event.clientY),
  onPointerLeave: hideTip,
  onFocus: (event) => {
    const box = event.currentTarget.getBoundingClientRect();
    showTip(content(), box.left + box.width / 2, box.top);
  },
  onBlur: hideTip,
});

export function TipLayer() {
  const [tip, set] = useState(null);
  const ref = useRef(null);
  setTip = set;
  useLayoutEffect(() => {
    if (!tip) return;
    const { offsetWidth: width, offsetHeight: height } = ref.current;
    const left = tip.x + 16 + width > innerWidth - 8 ? tip.x - width - 16 : tip.x + 16;
    const top = Math.min(innerHeight - height - 8, Math.max(8, tip.y - height / 2));
    ref.current.style.transform = `translate(${Math.max(8, left)}px, ${top}px)`;
  }, [tip]);
  return html`<div ref=${ref} class="tip" role="status" hidden=${!tip}>${tip?.content}</div>`;
}

/** What a tooltip says: a title, and rows with a color, a value and a name. */
export const Tip = ({ title, rows = [], note }) => html`
  <strong>${title}</strong>
  ${rows.length > 0 && html`
    <dl>
      ${rows.filter(Boolean).map(({ tone, value, name }) => html`
        <div key=${name}><i class=${`key ${tone ?? "none"}`} /><dd>${value}</dd><dt>${name}</dt></div>`)}
    </dl>`}
  ${note && html`<p>${note}</p>`}`;
