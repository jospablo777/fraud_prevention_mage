"""Every page in a browser: without an error, on all screens, in both sets of colors."""

import re

import httpx2
import pytest
from playwright.sync_api import Browser, expect

from model_watch.app import PAGES
from web_kit.testing import SCREENS, charts_without_numbers, chromium, problems, visitor

pytestmark = pytest.mark.postgres


@pytest.fixture(scope="module")
def browser():
    with chromium() as opened:
        yield opened


@pytest.fixture
def open_page(browser: Browser, site: str):
    with visitor(browser, site, refused=[422]) as go:  # one test loads a wrong file
        yield go


@pytest.mark.parametrize("screen", SCREENS)
@pytest.mark.parametrize("path", PAGES)
def test_a_page_fits_and_can_be_read(open_page, path: str, screen: str) -> None:
    assert problems(open_page(f"/{path}", screen)) == []


@pytest.mark.parametrize("path", PAGES)
def test_a_page_of_a_new_system_says_what_it_waits_for(browser, new_site, path: str) -> None:
    with visitor(browser, new_site) as go:
        page = go(f"/{path}")
        assert problems(page) == []
        if path in ("", "data", "inputs", "score", "fraud"):
            expect(page.get_by_text("The monitor has no verdict yet")).to_be_visible()


def test_the_other_apps_are_one_click_away(open_page) -> None:
    page = open_page("/")
    for name, port in (("Dashboard", 8501), ("Case desk", 8503)):
        link = page.get_by_role("link", name=name, exact=True)
        expect(link).to_have_attribute("href", f"http://127.0.0.1:{port}")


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
    assert charts_without_numbers(open_page(f"/{path}")) == []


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
