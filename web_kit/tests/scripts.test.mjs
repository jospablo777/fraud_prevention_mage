import assert from "node:assert/strict";
import { globSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const REPOSITORY = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const FILES = globSync(["web_kit/kit/*.js", "*/src/*/web/**/*.js"], { cwd: REPOSITORY });
// Node.js has the names of the language and some of a browser. These are in browsers only.
const IN_BROWSERS = new Set(["Attr", "Audio", "Comment", "Document", "Element", "Image", "Node", "Option", "Plugin", "Range", "Selection", "Text"]);

// A component begins with a capital letter, as the classes of the language do. A component
// called Number once took the place of the function that reads a number, and a slider broke.
test("no component hides a name of the language or the browser", () => {
  assert.ok(FILES.length > 20, `found ${FILES.length} scripts`);
  const hidden = FILES.flatMap((file) => {
    const text = readFileSync(join(REPOSITORY, file), "utf8");
    const declared = [...text.matchAll(/^(?:export )?(?:const|let|function|class) ([A-Z]\w*)/gm)];
    return declared.map(([, name]) => name).filter((name) => name in globalThis || IN_BROWSERS.has(name)).map((name) => `${file}: ${name}`);
  });
  assert.deepEqual(hidden, []);
});
