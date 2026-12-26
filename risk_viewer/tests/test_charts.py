"""What the charts say, read from the form that the browser gets."""

from typing import Any

from risk_viewer import charts

GHENT, MILAN, MUMBAI = ("Ghent", 51.05, 3.72), ("Milan", 45.46, 9.19), ("Mumbai", 19.08, 72.88)


def trip(*places: tuple[str, float, float]) -> list[dict[str, Any]]:
    names = ("city", "latitude", "longitude")
    return [
        {"payment_id": f"p-{number}", **dict(zip(names, place, strict=True))}
        for number, place in enumerate(places)
    ]


def names_on(map_: dict[str, Any]) -> list[str]:
    """The labels of a map. Each is drawn twice: a halo, and the text over it."""
    texts = [layer for layer in map_["layer"] if layer["mark"]["type"] == "text"]
    rows = [row for layer in texts for row in map_["datasets"][layer["data"]["name"]]]
    return list(dict.fromkeys(row["city"] for row in rows))


def test_a_map_names_home_and_the_place_under_review() -> None:
    abroad = charts.journey(trip(GHENT, GHENT, MILAN, MUMBAI), "p-3").to_dict()
    assert names_on(abroad) == ["Ghent", "Mumbai"]
    assert abroad["projection"]["type"] == "naturalEarth1"
    near = charts.journey(trip(GHENT, GHENT, MILAN), "p-0").to_dict()
    assert names_on(near) == ["Ghent"]
    assert near["projection"]["type"] == "mercator"


def test_a_waterfall_has_no_negative_zero() -> None:
    steps = [("Online payment", 2.0), ("9 other features", -0.03)]
    chart = charts.waterfall(-6.0, steps, None).to_dict()
    shown = [row["shown"] for rows in chart["datasets"].values() for row in rows if "shown" in row]
    assert [str(value) for value in shown] == ["2.0", "0.0"]
