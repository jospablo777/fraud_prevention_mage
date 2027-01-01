import assert from "node:assert/strict";
import { test } from "node:test";

import { ago, capital, count, decimal, euros, labels, listed, many, moment, share, short, signed } from "../kit/format.js";
import { around, band, linear, logarithmic, nearest, thinned, ticks } from "../kit/scales.js";

test("numbers have the digits that tell them apart", () => {
  assert.equal(count(1284.4), "1,284");
  assert.equal(short(12_900), "12.9k");
  assert.deepEqual([0, 0.0004, 0.13, 2.4, 12.34, 184.2].map((v) => decimal(v)), ["0", "0.0004", "0.13", "2.4", "12.3", "184"]);
  assert.deepEqual([0, 0.0004, 0.032, 0.41, 1].map((v) => share(v)), ["0%", "0.04%", "3.2%", "41%", "100%"]);
  assert.deepEqual([1.236, -0.314, -0.001].map((v) => signed(v)), ["+1.24", "−0.31", "0.00"]);
  assert.equal(euros(4.5), "€4.50");
  assert.equal(euros(1234.5), "€1,235");
  assert.equal(share(null), "–");
});

test("no two labels of an axis are the same", () => {
  assert.deepEqual(labels([0, 0.00005, 0.0001, 0.00015], share), ["0%", "0.005%", "0.010%", "0.015%"]);
  assert.deepEqual(labels([0, 0.2, 0.4], share), ["0%", "20%", "40%"]);
  assert.deepEqual(labels([5, 5], count), ["5", "5"]);
});

test("times are read in UTC", () => {
  assert.equal(moment("2026-03-04T13:20:00Z"), "Wed 4 Mar, 13:20");
  assert.equal(ago("2026-03-04T13:20:00Z", Date.parse("2026-03-04T13:20:07Z")), "7 seconds ago");
  assert.equal(ago("2026-03-04T13:20:00Z", Date.parse("2026-03-04T13:21:01Z")), "1 minute ago");
});

test("words", () => {
  assert.equal(many(1, "day"), "1 day");
  assert.equal(many(3, "day"), "3 days");
  assert.equal(listed(["a", "b", "c"]), "a, b and c");
  assert.equal(listed(["a"]), "a");
  assert.equal(capital("card_testing"), "Card testing");
});

test("ticks are round and stay inside", () => {
  assert.deepEqual(ticks([0, 1]), [0, 0.25, 0.5, 0.75, 1]);
  assert.deepEqual(ticks([0, 7]), [0, 2, 4, 6]);
  assert.deepEqual(ticks([-0.3, 0.3], 3), [-0.2, 0, 0.2]);
  assert.deepEqual(ticks([5, 5]), [5]);
});

test("a domain ends on round numbers", () => {
  assert.deepEqual(around([3, 18], { floor: 0 }), [0, 20]);
  assert.deepEqual(around([]), [0, 1]);
  assert.deepEqual(around([null, 4, NaN], { floor: 0 }), [0, 4]);
  assert.deepEqual(around([0.41, 0.73], { floor: 0, ceiling: 1 }), [0, 1]);
});

test("scales", () => {
  const x = linear([0, 10], [0, 100]);
  assert.equal(x(5), 50);
  assert.equal(x.invert(50), 5);
  const y = logarithmic([1, 1000], [0, 300]);
  assert.equal(Math.round(y(10)), 100);
  assert.deepEqual(y.ticks(), [1, 10, 100, 1000]);
  const b = band(["a", "b"], [0, 100], 10);
  assert.deepEqual([b("a"), b("b"), b.width, b.middle("b")], [5, 55, 40, 75]);
  assert.equal(b.at(-3), "a");
  assert.equal(b.at(99), "b");
});

test("the closest value", () => {
  assert.equal(nearest([0, 10, 20], 14), 1);
  assert.equal(nearest([0, 10, 20], 16), 2);
  assert.equal(nearest([0, 10, 20], 99), 2);
  assert.equal(nearest([7], 1), 0);
});

test("labels do not touch, and the last one stays", () => {
  assert.deepEqual(thinned([1, 2, 3, 4, 5, 6, 7], 70, 20), [1, 3, 5, 7]);
  assert.deepEqual(thinned([1, 2], 500, 20), [1, 2]);
});
