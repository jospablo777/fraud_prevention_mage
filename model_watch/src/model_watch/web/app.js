// The frame of the app: which page is open, and what every page of the monitor shares.
import { html, render } from "./kit/dom.js";
import { useData, useRoute } from "./kit/live.js";
import { Shell } from "./kit/ui.js";
import { MONITOR, settings, worst } from "./monitor.js";
import { Bank } from "./pages/bank.js";
import { Cardholder } from "./pages/cardholder.js";
import { Changes } from "./pages/changes.js";
import { Data } from "./pages/data.js";
import { Fraud } from "./pages/fraud.js";
import { Inputs } from "./pages/inputs.js";
import { Lessons } from "./pages/lessons.js";
import { Overview } from "./pages/overview.js";
import { Score } from "./pages/score.js";

const PAGES = {
  "": Overview, data: Data, inputs: Inputs, score: Score, fraud: Fraud,
  bank: Bank, changes: Changes, lessons: Lessons, cardholder: Cardholder,
};

function App() {
  const { page } = useRoute();
  const { data } = useData(MONITOR, { every: 5 });
  const today = data?.states?.at(-1) ?? {};
  const groups = [
    {
      name: "Monitor",
      items: [
        { page: "", name: "Overview", icon: "overview", state: worst(Object.values(today)) },
        { page: "data", name: "Data", icon: "data", state: today.data },
        { page: "inputs", name: "Inputs", icon: "inputs", state: today.inputs },
        { page: "score", name: "Score", icon: "gauge", state: today.score },
        { page: "fraud", name: "Fraud found", icon: "shield", state: today.fraud },
      ],
    },
    settings.lab && {
      name: "Simulated bank",
      items: [
        { page: "bank", name: "How a day is made", icon: "bank" },
        { page: "changes", name: "Changes", icon: "wrench" },
        { page: "lessons", name: "Lessons", icon: "book" },
        { page: "cardholder", name: "A cardholder", icon: "person" },
      ],
    },
  ].filter(Boolean);
  const beside = (port) => `${location.protocol}//${location.hostname}:${port}`;
  const links = [{ name: "Dashboard", href: beside(settings.dashboard_port) }, { name: "Case desk", href: beside(settings.desk_port) }];
  const Page = PAGES[page] ?? Overview;
  return html`
    <${Shell} title="Model watch" logo="trend" groups=${groups} kept=${["day"]} links=${links}>
      <div class="page"><${Page} key=${page} /></div>
    <//>`;
}

render(html`<${App} />`, document.getElementById("app"));
