# /// script
# requires-python = ">=3.12"
# ///
"""Fetches the few files of other people that the pages use, and checks their hashes.

usage: uv run web_kit/vendor.py

The pages need no build step: a browser loads these files as they are. A new version means a
new line in PACKAGES, with the `dist.integrity` that https://registry.npmjs.org shows for it.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import re
import tarfile
import urllib.request
from pathlib import Path

KIT = Path(__file__).with_name("kit")
VENDOR = KIT / "vendor"

PACKAGES = {
    "preact": (
        "11.3.0",
        "sha512-wVrk8JgYg6prRFvdGssPI+ZDFNKc5sAlihtovQ/9ZiLYgqctQMGCzlXuPUeYuAO7WwjTPLhvsrD+xMrHZqdKfg==",
        {"dist/preact.mjs": "preact.js", "hooks/dist/hooks.mjs": "hooks.js"},
    ),
    "htm": (
        "3.1.1",
        "sha512-983Vyg8NwUE7JkZ6NmOqpCZ+sh1bKv2iYTlUkzlWmA5JD2acKoxd4KVxbMmxX/85mtfdnDmTFoNKcg5DGAvxNQ==",
        {"dist/htm.mjs": "htm.js"},
    ),
    "@fontsource-variable/inter": (
        "6.0.2",
        "sha512-uAlj+iKhhJb1UCISBoaEvsUrZXHK/ku2MP63EB9jTkODXic6Huob0PSAkXhWLuGEN7Ug5lpjDtGF/T56ku3tNA==",
        {"files/inter-latin-wght-normal.woff2": "inter.woff2"},
    ),
    "@phosphor-icons/core": (
        "2.1.1",
        "sha512-v4ARvrip4qBCImOE5rmPUylOEK4iiED9ZyKjcvzuezqMaiRASCHKcRIuvvxL/twvLpkfnEODCOJp5dM4eZilxQ==",
        {},
    ),
}

# The names on the left are used in the pages, those on the right are Phosphor's.
ICONS = {
    "alarm": "fill/warning-octagon-fill",
    "arrow": "bold/arrow-right-bold",
    "ask": "regular/phone",
    "bank": "regular/bank",
    "bell": "regular/bell",
    "book": "regular/book-open",
    "bookmark": "regular/bookmark-simple",
    "bot": "regular/robot",
    "broadcast": "regular/broadcast",
    "calendar": "regular/calendar-blank",
    "card": "regular/credit-card",
    "cart": "regular/shopping-cart-simple",
    "case": "regular/tray",
    "chat": "regular/chat-text",
    "check": "bold/check-bold",
    "clock": "regular/clock",
    "close": "bold/x-bold",
    "code": "regular/code",
    "copy": "regular/copy",
    "data": "regular/database",
    "device": "regular/device-mobile",
    "done": "fill/check-circle-fill",
    "down": "bold/caret-down-bold",
    "download": "regular/download-simple",
    "envelope": "regular/envelope-simple",
    "eye": "bold/eye-bold",
    "file": "regular/file-text",
    "flask": "regular/flask",
    "follows": "bold/arrow-bend-down-right-bold",
    "fork": "regular/git-fork",
    "gauge": "regular/gauge",
    "globe": "regular/globe-hemisphere-west",
    "graph": "regular/graph",
    "hidden": "regular/eye-slash",
    "history": "regular/clock-counter-clockwise",
    "inputs": "regular/sliders-horizontal",
    "left": "bold/caret-left-bold",
    "lightbulb": "regular/lightbulb",
    "link": "regular/arrow-square-out",
    "list": "regular/list",
    "lock": "fill/lock-fill",
    "minus": "bold/minus-bold",
    "model": "regular/calculator",
    "moon": "regular/moon",
    "overview": "regular/squares-four",
    "past": "regular/folders",
    "pattern": "regular/shapes",
    "pause": "fill/pause-fill",
    "person": "regular/user",
    "play": "fill/play-fill",
    "plus": "bold/plus-bold",
    "question": "regular/question",
    "rare": "fill/diamond-fill",
    "right": "bold/caret-right-bold",
    "scales": "regular/scales",
    "search": "regular/magnifying-glass",
    "second": "regular/users",
    "send": "regular/paper-plane-tilt",
    "shield": "regular/shield-check",
    "shuffle": "regular/shuffle",
    "skip": "fill/fast-forward-fill",
    "specialist": "regular/microscope",
    "stop": "fill/stop-fill",
    "store": "regular/storefront",
    "sun": "regular/sun",
    "table": "regular/table",
    "target": "regular/target",
    "thief": "regular/mask-happy",
    "trash": "regular/trash",
    "trend": "regular/trend-up",
    "undo": "regular/arrow-counter-clockwise",
    "unlock": "regular/lock-open",
    "up": "bold/caret-up-bold",
    "upload": "regular/upload-simple",
    "versions": "regular/stack",
    "wrench": "regular/wrench",
}


def main() -> None:
    (VENDOR / "licenses").mkdir(parents=True, exist_ok=True)
    for name, (version, integrity, files) in PACKAGES.items():
        package = fetch(name, version, integrity)
        short = name.rsplit("/")[-1] if "phosphor" not in name else "phosphor"
        (VENDOR / "licenses" / f"{short}.txt").write_bytes(package["LICENSE"])
        for source, target in files.items():
            (VENDOR / target).write_bytes(adapted(package[source], target))
        if "phosphor" in name:
            (KIT / "icons.js").write_text(icons(package))
        print(f"{name} {version}")


def fetch(name: str, version: str, integrity: str) -> dict[str, bytes]:
    """The files of a package by path, if its archive has the expected hash."""
    url = f"https://registry.npmjs.org/{name}/-/{name.rsplit('/')[-1]}-{version}.tgz"
    with urllib.request.urlopen(url, timeout=60) as response:
        archive = response.read()
    found = "sha512-" + base64.b64encode(hashlib.sha512(archive).digest()).decode()
    if found != integrity:
        raise SystemExit(f"{url} has another hash than expected: {found}")
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        return {
            member.name.removeprefix("package/"): tar.extractfile(member).read()
            for member in tar
            if member.isfile()
        }


def adapted(content: bytes, target: str) -> bytes:
    """A script finds its neighbour by its path, and names no source map, which is not here."""
    if not target.endswith(".js"):
        return content
    text = re.sub(r"\n//# sourceMappingURL=\S+", "", content.decode())
    return text.replace('from"preact"', 'from"./preact.js"').encode()


def icons(package: dict[str, bytes]) -> str:
    """The drawings in one module, so that a page loads them with a single request."""
    paths = {
        name: "".join(re.findall(r' d="([^"]+)"', package[f"assets/{source}.svg"].decode()))
        for name, source in sorted(ICONS.items())
    }
    lines = "\n".join(f"  {name}: {json.dumps(path)}," for name, path in paths.items())
    return (
        "// Phosphor Icons 2.1.1, MIT license, https://phosphoricons.com. vendor.py wrote this.\n"
        f"export const ICONS = {{\n{lines}\n}};\n"
    )


if __name__ == "__main__":
    main()
