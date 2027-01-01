"""Every page in a browser: without an error, on all screens, in both sets of colors."""

import re

import httpx2
import pytest
from playwright.sync_api import Browser, Route, expect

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


def test_the_overview_names_the_days_of_the_comparison(open_page) -> None:
    """After a release on an old bank the days of the test are gone, and a week stands in."""
    page = open_page("/")
    head, strip = page.locator("header.head"), page.locator(".day-strip")
    expect(head).to_contain_text("compared with the 14 days on which it was tested")
    expect(strip).to_contain_text("Days of the test")

    def of_an_old_bank(route) -> None:
        answer = route.fetch()
        monitor = answer.json() | {"has_older": True}
        monitor["facts"]["of_test"] = False
        monitor["reference"] |= {"first_day": "2026-03-05", "last_day": "2026-03-11"}
        route.fulfill(response=answer, json=monitor)

    page.route("**/api/monitor", of_an_old_bank)
    page.reload()
    expect(head).to_contain_text("compared with the days from 5 Mar to 11 Mar")
    expect(strip).to_contain_text("Days of the reference")
    expect(page.get_by_role("heading", name="The last 34 days")).to_be_visible()


def test_a_link_leads_to_a_part_of_a_page(open_page) -> None:
    page = open_page("/fraud#missed")
    expect(page.locator("#missed")).to_be_in_viewport()


def test_on_a_phone_the_worse_day_has_the_higher_bar(open_page) -> None:
    """Its columns are too narrow for the signs that stand for the colors."""
    page = open_page("/", "phone")
    heights = {
        state: float(page.locator(f"rect.cell.{state}").first.get_attribute("height"))
        for state in ("ok", "alarm")
    }
    assert heights["alarm"] > 2 * heights["ok"]


def test_a_signal_that_is_off_for_weeks_still_says_so(open_page) -> None:
    """The chart shows ten days, and the change is older."""

    def with_a_change(route) -> None:
        answer = route.fetch()
        times = dict.fromkeys(("found_at", "started_at"), "2026-03-04T10:00:00Z")
        change = {"signal": "online", "value": 0.5, "usual": 0.25, "size": 1, "is_back": False}
        route.fulfill(response=answer, json=answer.json() | {"shifts": [times | change]})

    page = open_page("/")
    page.route("**/api/hours*", with_a_change)
    page.reload()
    figure = page.locator(".figure", has=page.get_by_role("heading", name="Share of online"))
    expect(figure).to_contain_text("50% in place of 25%")


@pytest.mark.parametrize(
    ("run", "says"),
    [
        (None, "It has not run yet"),
        ({"status": "completed", "started_at": "2026-03-21T09:50:00Z"}, "should run every minute"),
        (
            {"status": "failed", "started_at": "2026-03-21T09:59:00Z", "error": "disk full"},
            "failed 1 minute ago: disk full",
        ),
    ],
)
def test_a_quiet_or_broken_monitoring_is_an_alarm(open_page, run, says) -> None:
    calm = {"status": "completed", "started_at": "2026-03-21T09:59:30Z"}
    pipelines = {"set_reference": calm, "judge_days": calm, "watch_hours": run}
    answer = {"reachable": True, "now": "2026-03-21T10:00:00Z", "pipelines": pipelines}
    page = open_page("/")
    page.clock.set_fixed_time("2026-03-21T10:00:00Z")
    page.route("**/api/service", lambda route: route.fulfill(json=answer))
    page.reload()
    banner = page.get_by_role("alert")
    expect(banner).to_contain_text("The monitoring itself has a problem")
    expect(banner).to_contain_text("watch_hours")
    expect(banner).to_contain_text(says)


def test_the_page_says_so_when_the_server_is_gone(browser, site) -> None:
    with visitor(browser, site, is_cut=True) as open_page:
        page = open_page("/inputs")
        page.clock.install()
        page.reload()
        expect(page.locator("h1")).to_be_visible()
        warning = page.locator(".trouble")
        expect(warning).to_have_count(0)
        page.context.set_offline(True)
        page.clock.fast_forward(20_000)
        expect(warning).to_contain_text("The server of this page does not answer")
        page.context.set_offline(False)
        warning.get_by_role("button", name="Try again").click()
        expect(warning).to_have_count(0)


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


def test_a_file_without_days_or_a_task_leaves_no_empty_words(open_page) -> None:
    """Only the title of a scenario is required."""

    def with_a_short_file(route: Route) -> None:
        answer = route.fetch()
        lessons = answer.json()
        lessons[1] |= {"days": 0, "task": "", "answer": ""}
        route.fulfill(response=answer, json=lessons)

    page = open_page("/lessons")
    page.route("**/api/lab/scenarios", with_a_short_file)
    page.reload()
    lesson = page.locator(".lesson", has_text="Prices rise")
    expect(lesson).to_contain_text("Live, from the next day on")
    lesson.get_by_role("button", name="Start").click()
    expect(page.locator(".finding.big h2")).to_have_text("Prices rise")
    expect(page.locator(".finding.big")).not_to_contain_text("Your task")
    expect(page.locator(".answer-text")).to_have_count(0)


def test_a_card_is_found_by_its_number(open_page) -> None:
    page = open_page("/cardholder")
    page.get_by_label("Number of a card").fill("card-00012")
    page.get_by_role("button", name="Show this card").click()
    expect(page).to_have_url(re.compile("card=12"))
    expect(page.locator(".facts")).to_contain_text("card-00012")
