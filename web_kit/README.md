# Web kit

What the two web apps of this project share: colors, type, controls, charts, the server around the pages, and the checks of their tests. [Model watch](../model_watch) and the [Case desk](../case_desk) use it.

A browser loads these files as they are. There is no build step, so an image needs no Node.js, and the file in the browser's debugger is the one in this folder. [Decisions](../docs/decisions.md#model-watch-is-a-web-app-of-its-own) has the reasons.

| File | What it holds |
| --- | --- |
| `kit/base.css` | the colors of the light and the dark theme, type, cards, tables, controls |
| `kit/ui.js` | the frame of a page (wide or `compact`), cards, figures with a legend and a table, buttons, sliders, dialogs, messages, and notes with sources |
| `kit/plot.js` | charts in SVG: axes, lines, areas, bars, dots, limits, events, and a cursor with a tip |
| `kit/scales.js` | the way from data to pixels, and round numbers for an axis |
| `kit/format.js` | numbers, money and times as people read them |
| `kit/live.js` | the address of a page as its state, requests, and data that comes again every few seconds. If the server is gone, the page says since when |
| `kit/dom.js` | Preact with `htm`, which writes HTML inside JavaScript |
| `kit/icons.js`, `kit/vendor/` | files of other people. `vendor.py` fetches them and checks their hashes |
| `serve.py` | the server: settings, the connection to PostgreSQL, answers with a hash, headers that protect the pages, and the names in an address that it answers to |
| `testing.py` | the tests: a database with tables from an example, a browser, and the search for what is wrong on a page |

An image takes the folder as a second build context, which [compose.yaml](../compose.yaml) names `kit`. During development the apps read it from here.

## Rules of the charts

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/diagrams/colors-dark.svg">
  <img alt="Seven colors with their meaning. Gray: usual, and what was there before. Blue: measured now, or selected. Orange: fraud and alerts. Green: low risk, or lowers it. Amber: medium risk, or a change. Red: high risk, or needs attention. Violet: unusual, which is no level of risk." src="../docs/images/diagrams/colors-light.svg">
</picture>

- A chart has one vertical axis. Two measures with different units get two charts.
- Gray means usual. The states "changed" and "needs attention" have a color, an icon and a word. A line takes one of these colors only while its own value has changed or needs attention.
- Green, amber and red are the levels of risk, and red and green bars raise or lower it. Violet belongs to "unusual", always with a diamond and the word. Blue is for payments and for what is selected, orange for alerts and fraud.
- Two colors next to each other differ for people with color blindness, in both themes. A script measured their distance.
- Every chart has a table with its numbers, a name for screen readers, and a cursor that the arrow keys move.
- A chart with two or more series has a legend.

## Files of other people

| Name | Version | License | Used for |
| --- | --- | --- | --- |
| [Preact](https://preactjs.com) | 11.3.0 | MIT | changes only the parts of a page that are new |
| [htm](https://github.com/developit/htm) | 3.1.1 | Apache 2.0 | HTML templates without a compiler |
| [Inter](https://rsms.me/inter/), from [Fontsource](https://fontsource.org/fonts/inter) | 6.0.2 | OFL 1.1 | the typeface |
| [Phosphor Icons](https://phosphoricons.com) | 2.1.1 | MIT | the icons |

The licenses are in `kit/vendor/licenses`. To update a file, change its version and hash in `vendor.py` and run `uv run web_kit/vendor.py`.

## Tests

```bash
make test-web
```

Node.js 22 or newer runs the tests of the scales and formats, and checks the names in every script of both apps. The tests of the apps open every page in a browser.
