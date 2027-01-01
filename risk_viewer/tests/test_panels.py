"""What the panels say, and if everybody can read it."""

import re

import pytest

from fraud_prevention_pipeline import risk
from risk_viewer import panels
from risk_viewer.charts import DARK, LIGHT, Colors


def words(html: str) -> str:
    """The text of a panel, as a screen reader gets it."""
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html)).strip()


def luminance(color: str) -> float:
    """Relative luminance, as WCAG 2.2 defines it."""
    parts = [part / 255 for part in bytes.fromhex(color[1:])]
    red, green, blue = (
        part / 12.92 if part <= 0.04045 else ((part + 0.055) / 1.055) ** 2.4 for part in parts
    )
    return 0.2126 * red + 0.7152 * green + 0.0722 * blue


def contrast(one: str, other: str) -> float:
    dark, light = sorted((luminance(one), luminance(other)))
    return (light + 0.05) / (dark + 0.05)


@pytest.mark.parametrize("colors", [LIGHT, DARK], ids=["light", "dark"])
@pytest.mark.parametrize("level", risk.LEVELS, ids=lambda level: level.name)
def test_text_can_be_read_on_the_color_of_each_level(colors: Colors, level: risk.Level) -> None:
    """https://www.w3.org/WAI/WCAG22/Understanding/contrast-minimum.html asks for 4.5."""
    assert contrast(colors.ink, colors.tint(level, panels.CELL)) >= 4.5
    panel = colors.tint(level, panels.soft(colors))
    assert min(contrast(ink, panel) for ink in (colors.ink, colors.muted)) >= 4.5


@pytest.mark.parametrize(
    ("value", "level", "lamp"), [(0.98, "High", 0), (0.2, "Medium", 1), (0.004, "Low", 2)]
)
def test_the_lamp_of_a_level_has_its_place(value: float, level: str, lamp: int) -> None:
    html = panels.probability(value, "€12.00", {}, LIGHT)
    lamps = re.findall(r"<i(| class=on)></i>", html)
    assert [place for place, state in enumerate(lamps) if state] == [lamp]
    assert f"{panels.percent(value)} {level} probability of fraud" in words(html)
    assert f'class="here" style="left: {100 * value:.1f}%"' in html


def test_a_probability_comes_with_what_became_of_others_like_it() -> None:
    html = panels.probability(0.3, "€12.00", {"payments": 100, "fraud": 31}, LIGHT)
    expected = "Of the 100 payments with the closest probability, 31 were reported as fraud"
    assert expected in words(html)
    assert "closest" not in words(panels.probability(0.3, "€12.00", {}, LIGHT))


def test_the_levels_say_where_they_begin_and_what_came_true() -> None:
    said = words(panels.levels({"low": 0.0003, "high": 0.72}, LIGHT))
    low, medium, high = "Low below 5%", "Medium 5% to 50%", "High from 50%"
    assert said == f"{low} 0.03% reported as fraud {medium} {high} 72.0% reported as fraud"


def test_small_shares_get_more_places() -> None:
    shown = [panels.percent(share) for share in (0.98, 0.0242, 0.0004, 0.00002)]
    assert shown == ["98.0%", "2.4%", "0.04%", "<0.01%"]


def test_reasons_add_up() -> None:
    rows = [("First payment in this country", 26.07), ("The terminal read the chip", -10.3)]
    html = panels.reasons(rows, [3.2, -0.9], 0.002, LIGHT)
    said = words(html)
    assert "First payment in this country +26.1" in said
    assert "The terminal read the chip \N{MINUS SIGN}10.3" in said
    assert "2 other features +2.3" in said
    assert said.endswith("+29.3 raised \N{MINUS SIGN}11.2 lowered = 18.1%")


def test_bars_go_to_their_side_of_zero() -> None:
    html = panels.reasons([("Up", 30.0), ("Down", -10.0)], [], 0.0, LIGHT)
    assert "--zero: 25.00%" in html
    bars = re.findall(r'<tr class="(\w+)">.*?--from: ([\d.]+)%; --size: ([\d.]+)%', html)
    assert bars == [("raises", "25.00", "75.00"), ("lowers", "0.00", "25.00")]


def test_small_probabilities_get_more_decimals() -> None:
    said = words(panels.reasons([("Online payment", 0.0123)], [-0.0004], 0.0018, LIGHT))
    assert "Online payment +0.012" in said
    assert said.endswith("= 0.014%")


def test_texts_from_the_data_are_escaped() -> None:
    html = panels.reasons([("<b>shop</b>", 1.0)], [], 0.0, LIGHT)
    assert "<b>shop</b>" not in html
    assert "&lt;b&gt;shop&lt;/b&gt;" in html
