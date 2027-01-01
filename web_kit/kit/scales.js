// From data to pixels. A scale is a function with `domain`, `range` and `ticks()`.

/** Round numbers between two values, about `wanted` of them. */
export function ticks([low, high], wanted = 4) {
  if (!(high > low)) return [low];
  const rough = (high - low) / Math.max(1, wanted);
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = power * [1, 2, 2.5, 5, 10].find((one) => one * power >= rough * 0.999);
  const values = [];
  for (let place = Math.ceil(low / step - 1e-9); place * step <= high + step * 1e-9; place += 1) {
    values.push(Number((place * step).toPrecision(12)));
  }
  return values;
}

/** A domain that ends on round numbers. `floor` keeps a scale of counts at zero. */
export function around(values, { floor, ceiling, wanted = 4, least = 0 } = {}) {
  const known = values.filter((one) => one !== null && one !== undefined && Number.isFinite(one));
  let low = floor ?? Math.min(...known);
  let high = Math.max(...known, ceiling ?? -Infinity, low + least);
  if (!known.length) [low, high] = [floor ?? 0, (floor ?? 0) + (least || 1)];
  if (high === low) high = low + (Math.abs(low) || 1);
  const [first, second] = ticks([low, high], wanted);
  const step = second === undefined ? high - low : second - first;
  const round = (value, way) => Number((way(value / step - (way === Math.ceil ? 1e-9 : -1e-9)) * step).toPrecision(12));
  return [floor ?? round(low, Math.floor), round(high, Math.ceil)];
}

export function linear(domain, range) {
  const [low, high] = domain;
  const [start, end] = range;
  const slope = (end - start) / (high - low || 1);
  const scale = (value) => start + (value - low) * slope;
  return Object.assign(scale, {
    domain,
    range,
    ticks: (wanted) => ticks(domain, wanted),
    invert: (pixel) => low + (pixel - start) / (slope || 1),
  });
}

/** Factors of ten have the same length. The domain must be above zero. */
export function logarithmic(domain, range) {
  const inner = linear(domain.map(Math.log10), range);
  const scale = (value) => inner(Math.log10(Math.max(value, domain[0])));
  const powers = () => {
    const values = [];
    for (let power = Math.ceil(inner.domain[0] - 1e-9); power <= inner.domain[1] + 1e-9; power += 1) {
      values.push(10 ** power);
    }
    return values;
  };
  return Object.assign(scale, {
    domain,
    range,
    ticks: powers,
    invert: (pixel) => 10 ** inner.invert(pixel),
  });
}

/** One place per item. `scale(item)` is its left edge and `scale.width` its width. */
export function band(items, range, gap = 2) {
  const [start, end] = range;
  const step = (end - start) / Math.max(1, items.length);
  const place = new Map(items.map((item, index) => [item, index]));
  const space = Math.min(gap, step / 3);
  const scale = (item) => start + place.get(item) * step + space / 2;
  return Object.assign(scale, {
    domain: items,
    range,
    step,
    width: Math.max(0.5, step - space),
    middle: (item) => start + (place.get(item) + 0.5) * step,
    at: (pixel) => items[Math.min(items.length - 1, Math.max(0, Math.floor((pixel - start) / step)))],
  });
}

/** The index of the value that is closest. `values` rise. */
export function nearest(values, wanted) {
  let low = 0;
  let high = values.length - 1;
  while (high - low > 1) {
    const middle = (low + high) >> 1;
    if (values[middle] < wanted) low = middle;
    else high = middle;
  }
  return wanted - values[low] <= values[high] - wanted ? low : high;
}

/** Every n-th item, so that labels of `width` pixels do not touch. The last one stays. */
export function thinned(items, length, width) {
  const every = Math.max(1, Math.ceil((items.length * width) / Math.max(1, length)));
  return items.filter((_, index) => (items.length - 1 - index) % every === 0);
}
