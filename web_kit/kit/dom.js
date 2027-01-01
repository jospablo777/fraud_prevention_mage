// Preact, with HTML in template strings. The pages run as they are, without a build step.
import { h } from "./vendor/preact.js";
import htm from "./vendor/htm.js";

export { createContext, Fragment, render } from "./vendor/preact.js";
export * from "./vendor/hooks.js";
export const html = htm.bind(h);
