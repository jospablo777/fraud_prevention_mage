"""Every page in a browser: without an error, on all screens, in both sets of colors.

The browser is Chromium. `uv run playwright install --only-shell chromium` fetches one, and
TEST_BROWSER can name another.
"""

import os
import re

import httpx2
import pytest
from axe_playwright_python.sync_playwright import Axe
from playwright.sync_api import Browser, Error, Page, expect, sync_playwright

from model_watch.app import PAGES

pytestmark = pytest.mark.postgres

SCREENS = {
    "light": {"viewport": {"width": 1440, "height": 900}, "color_scheme": "light"},
    "dark": {"viewport": {"width": 1440, "height": 900}, "color_scheme": "dark"},
    "phone": {"viewport": {"width": 390, "height": 844}, "color_scheme": "light"},
}


@pytest.fixture(scope="module")
def browser():
    with sync_playwright() as playwright:
        try:
            opened = playwright.chromium.launch(executable_path=os.environ.get("TEST_BROWSER"))
        except Error:
            if "CI" in os.environ:
                raise
            pytest.skip("There is no browser: uv run playwright install --only-shell chromium")
        yield opened
        opened.close()


@pytest.fixture
def open_page(browser: Browser, site: str):
    """Opens a page. At the end of the test it must have reported no error."""
    contexts, errors = [], []

    def go(path: str, screen: str = "light") -> Page:
        context = browser.new_context(**SCREENS[screen], base_url=site)
        contexts.append(context)
        page = context.new_page()
        page.on("pageerror", lambda error: errors.append(f"{path}: {error}"))
        page.on(
            "console",
            lambda message: message.type == "error" and errors.append(f"{path}: {message.text}"),
        )
        page.goto(path)
        expect(page.locator("h1")).to_be_visible()
        expect(page.locator(".waiting")).to_have_count(0)
        return page

    yield go
    for context in contexts:
        context.close()
    # The tests run without a monitoring service, and one of them loads a wrong file.
    assert [one for one in errors if "status of 422" not in one] == []


@pytest.mark.parametrize("screen", SCREENS)
@pytest.mark.parametrize("path", PAGES)
def test_a_page_fits_and_can_be_read(open_page, path: str, screen: str) -> None:
    page = open_page(f"/{path}", screen)
    page.wait_for_load_state("networkidle")
    wider = "document.documentElement.scrollWidth - document.documentElement.clientWidth"
    assert page.evaluate(wider) <= 0, "The page is wider than the screen"
    # WCAG 2.2 AA: names for all controls, contrast of all texts, a sound structure.
    found = Axe().run(page, options={"runOnly": ["wcag2a", "wcag2aa", "wcag21aa", "wcag22aa"]})
    problems = [
        f"{one['id']}: {node['target']} {node['failureSummary']}"
        for one in found.response["violations"]
        for node in one["nodes"][:3]
    ]
    assert not problems, "\n".join(problems)


def test_a_finding_leads_to_its_evidence(open_page) -> None:
    page = open_page("/")
    finding = page.locator(".finding.big")
    expect(finding).to_contain_text("The scorecard finds")
    finding.get_by_role("link", name="Missed payments").click()
    expect(page).to_have_url(re.compile("/fraud#missed$"))
    expect(page.locator("h1")).to_have_text("Does it still find the fraud?")
    page.locator("#missed summary").first.click()
    expect(page.locator("#missed details[open]")).to_contain_text("Lowered the score")


def test_a_day_is_chosen_for_all_pages(open_page) -> None:
    page = open_page("/")
    page.get_by_role("button", name="The day before").click()
    expect(page).to_have_url(re.compile(r"day=2026-03-20"))
    page.get_by_role("link", name="Inputs").first.click()
    expect(page.get_by_label("Day", exact=True)).to_have_value("2026-03-20")
    page.go_back()
    expect(page.locator("h1")).to_have_text("Overview")
    page.get_by_role("button", name="Latest").click()
    expect(page).not_to_have_url(re.compile("day="))


def test_a_chart_can_be_read_without_a_mouse(open_page) -> None:
    page = open_page("/fraud")
    chart = page.get_by_role("button", name="Fraud by day")
    chart.focus()
    chart.press("ArrowLeft")
    expect(page.locator(".tip")).to_contain_text("cards had an alert")
    chart.press("Escape")
    expect(page.locator(".tip")).to_be_hidden()
    figure = page.locator(".figure", has_text="Fraud by the day of the payment")
    figure.get_by_role("button", name="Show the numbers").click()
    expect(figure.locator("table")).to_contain_text("Had an alert")


STEPS = ("cardholders", "purchases", "attacks", "messages", "reports")


@pytest.mark.parametrize("path", [*PAGES, *(f"bank?step={step}" for step in STEPS)])
def test_every_chart_has_its_numbers(open_page, path: str) -> None:
    page = open_page(f"/{path}")
    page.wait_for_load_state("networkidle")
    figures = page.locator(".figure")
    for place in range(figures.count()):
        figure = figures.nth(place)
        if not figure.locator(".plot, .map, .pairs").count():
            continue
        figure.get_by_role("button", name="Show the numbers").click()
        rows = figure.locator("tbody tr")
        assert rows.count() > 1, figure.locator("h3").inner_text()
        assert not re.search("NaN|undefined|null", figure.inner_text())


def test_a_slider_changes_the_copy_and_a_button_the_bank(open_page, bank: str) -> None:
    page = open_page("/bank?step=purchases")
    slider = page.get_by_label("Prices rise")
    slider.focus()
    slider.press("End")
    expect(page.locator(".legend").first).to_contain_text("With your changes")
    before = len(httpx2.get(f"{bank}/changes").json())
    page.get_by_role("button", name="Let it happen").click()
    page.get_by_role("dialog").get_by_role("radio", name="Slowly").click()
    page.get_by_role("dialog").get_by_role("button", name="Let it happen").click()
    expect(page.locator(".message")).to_contain_text("It begins on")
    after = httpx2.get(f"{bank}/changes").json()
    assert len(after) == before + 1
    assert (after[-1]["kind"], after[-1]["shape"]) == ("price_rise", "gradual")
    page.get_by_role("link", name="Changes").click()
    expect(page.locator(".line-row").first).to_contain_text("Prices rise")
    page.get_by_role("button", name="End all changes").click()
    expect(page.locator(".message").last).to_contain_text("calm")


def test_the_truth_waits_until_a_mystery_is_solved(open_page, bank: str) -> None:
    page = open_page("/changes")
    schemes = page.locator(".figure", has_text="Which thieves get through")
    expect(schemes).to_contain_text("100% found")
    hidden = {"kind": "price_rise", "hidden": True}
    number = httpx2.post(f"{bank}/changes", json=hidden).json()["number"]
    expect(page.locator(".banner")).to_contain_text("A hidden change is waiting")
    expect(schemes).to_have_count(0)
    httpx2.post(f"{bank}/changes/{number}/reveal")
    expect(schemes).to_be_visible()


def test_a_file_with_a_mistake_is_not_loaded(open_page) -> None:
    page = open_page("/changes")
    page.get_by_role("button", name="Load a file").click()
    dialog = page.get_by_role("dialog", name="Load a file")
    dialog.locator("textarea").fill("title: x\nchanges:\n  - kind: price_ris\n    strength: 3")
    dialog.get_by_role("button", name="Load it").click()
    expect(dialog.get_by_role("alert")).to_contain_text("changes.0.strength")
    dialog.locator("textarea").fill("title: From a test\nchanges:\n  - kind: price_rise")
    dialog.get_by_role("button", name="Load it").click()
    expect(page.locator(".message")).to_contain_text("Loaded “From a test”: 1 change")


def test_a_mystery_is_solved(open_page, bank: str) -> None:
    page = open_page("/lessons")
    page.get_by_role("button", name="Start a mystery").click()
    truth = httpx2.get(f"{bank}/changes", params={"reveal": True}).json()[-1]
    kinds = httpx2.get(f"{bank}/changes/kinds").json()["kinds"]
    title = next(one["title"] for one in kinds if one["name"] == truth["kind"])
    page.get_by_role("radio", name=title, exact=True).click()
    page.get_by_role("button", name=f"It is “{title}”").click()
    expect(page.locator(".verdict.right")).to_contain_text(f"Yes, it is “{title}”.")
    expect(page.locator(".mystery")).to_contain_text("1 of 1 found")


def test_a_lesson_starts(open_page) -> None:
    page = open_page("/lessons")
    lesson = page.locator(".lesson", has_text="Devices go missing")
    lesson.get_by_role("button", name="Start").click()
    expect(page.locator(".finding.big h2")).to_have_text("Devices go missing")
    page.get_by_text("Show the answer").click()
    expect(page.locator(".answer-text")).to_contain_text("broken data")


def test_a_card_is_found_by_its_number(open_page) -> None:
    page = open_page("/cardholder")
    page.get_by_label("Number of a card").fill("card-00012")
    page.get_by_role("button", name="Show this card").click()
    expect(page).to_have_url(re.compile("card=12"))
    expect(page.locator(".facts")).to_contain_text("card-00012")
