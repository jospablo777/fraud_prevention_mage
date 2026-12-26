# /// script
# requires-python = ">=3.12"
# dependencies = ["shapely>=2.1"]
# ///
"""Writes src/risk_viewer/land.json, the coastlines behind the dashboard's maps.

    uv run tools/land.py

The outlines are Natural Earth's (public domain, https://www.naturalearthdata.com): Europe
at a scale of 1:50 million and the world at 1:110 million, simplified to about 60 kB.
"""

import json
from pathlib import Path
from urllib.request import urlopen

import shapely
from shapely.geometry.polygon import orient

SOURCE = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/v5.1.2/geojson"
TARGET = Path(__file__).parents[1] / "src/risk_viewer/land.json"
WORLD, EUROPE = (-180, -58, 180, 84), (-30, 26, 50, 66)


def outline(name: str, box: tuple[int, ...], tolerance: float, smallest: float) -> list:
    """Rings of longitude and latitude inside a box, without the smallest islands."""
    with urlopen(f"{SOURCE}/{name}.geojson") as answer:
        shapes = [shapely.geometry.shape(f["geometry"]) for f in json.load(answer)["features"]]
    land = shapely.simplify(shapely.clip_by_rect(shapely.unary_union(shapes), *box), tolerance)
    parts = [part for part in shapely.get_parts(land) if part.area > smallest]
    # The maps are drawn with d3, which fills the inside of a clockwise ring.
    return [
        [
            [[round(x, 2), round(y, 2)] for x, y in ring.coords]
            for ring in (p.exterior, *p.interiors)
        ]
        for p in (orient(part, -1) for part in parts)
    ]


def main() -> None:
    maps = {
        "world": outline("ne_110m_land", WORLD, 0.25, 1.0),
        "europe": outline("ne_50m_land", EUROPE, 0.05, 0.1),
    }
    geometry = {
        name: {"type": "MultiPolygon", "coordinates": rings} for name, rings in maps.items()
    }
    TARGET.write_text(json.dumps(geometry, separators=(",", ":")) + "\n")
    print(f"{TARGET.name}: {TARGET.stat().st_size / 1000:.0f} kB")


if __name__ == "__main__":
    main()
