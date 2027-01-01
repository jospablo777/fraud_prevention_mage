// The frame of the app, and which page is open.
import { html, render } from "./kit/dom.js";
import { useRoute } from "./kit/live.js";
import { Shell } from "./kit/ui.js";
import { settings } from "./desk.js";
import { Cases } from "./pages/cases.js";
import { Model } from "./pages/model.js";
import { Patterns } from "./pages/patterns.js";
import { Practice } from "./pages/practice.js";
import { Specialists } from "./pages/specialists.js";

const PAGES = { "": Cases, patterns: Patterns, model: Model, specialists: Specialists, practice: Practice };
const GROUPS = [
  {
    name: "Case desk",
    items: [
      { page: "", name: "Cases", icon: "case" },
      { page: "patterns", name: "Patterns", icon: "pattern" },
      { page: "model", name: "The model", icon: "model" },
      { page: "specialists", name: "Specialists", icon: "specialist" },
      { page: "practice", name: "Practice", icon: "target" },
    ],
  },
];
const beside = (port) => `${location.protocol}//${location.hostname}:${port}`;
const LINKS = [
  { name: "Dashboard", href: beside(settings.dashboard_port) },
  { name: "Model watch", href: beside(settings.watch_port) },
];

function App() {
  const { page } = useRoute();
  const Page = PAGES[page] ?? Cases;
  return html`
    <${Shell} title="Case desk" logo="scales" groups=${GROUPS} links=${LINKS} compact>
      ${Page === Cases ? html`<${Cases} />` : html`<div class="page"><${Page} key=${page} /></div>`}
    <//>`;
}

render(html`<${App} />`, document.getElementById("app"));
