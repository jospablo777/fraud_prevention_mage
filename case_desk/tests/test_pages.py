"""The pages in a browser: they fit, can be read by everybody, and do what an analyst asks."""

from __future__ import annotations

import re

import pytest
from playwright.sync_api import Browser, Page, Route, expect

from web_kit.testing import (
    SCREENS,
    charts_without_numbers,
    chromium,
    connect,
    problems,
    visitor,
)

pytestmark = pytest.mark.postgres

VIEWS = (
    "",
    "?list=unusual",
    "?list=decided",
    "patterns",
    "patterns?view=rules",
    "patterns?view=results",
    "patterns?view=changes",
    "model",
    "specialists",
    "specialists?view=alerts",
    "specialists?view=quality",
    "specialists?view=labels",
    "specialists?view=origin",
    "practice",
)


@pytest.fixture(scope="module")
def browser():
    with chromium() as opened:
        yield opened


@pytest.fixture
def open_page(browser: Browser, site: str):
    with visitor(browser, site) as go:
        yield go


def rows(page: Page):
    return page.locator(".queue .case")


def percents(page: Page) -> list[float]:
    """The scores in the list, from the first to the last case."""
    texts = rows(page).locator(".number").all_inner_texts()
    return [float(text.strip("<%")) for text in texts]


# --- The first minute, and a bank that changes ---


@pytest.mark.parametrize("path", VIEWS)
def test_a_page_of_a_new_system_says_what_it_waits_for(browser, new_site, path: str) -> None:
    with visitor(browser, new_site, refused=(404, 503)) as go:
        page = go(f"/{path}")
        assert problems(page) == []
        said = "They come with the first alerts" if path == "" else "a full week of payments"
        if path in ("", "patterns", "patterns?view=rules", "patterns?view=results", "model"):
            expect(page.get_by_text(said).first).to_be_visible()


def test_a_rule_of_thumb_that_no_longer_holds_is_counted(open_page) -> None:
    def without_rules(route: Route) -> None:
        answer = route.fetch()
        fact = answer.json()
        fact["content"] |= {"rules": [], "left_out": 2}
        route.fulfill(response=answer, json=fact)

    page = open_page("/model")
    page.route("**/api/facts/rules_of_thumb", without_rules)
    page.reload()
    expect(page.get_by_text("2 rules fitted the days before and no longer hold.")).to_be_visible()


@pytest.mark.parametrize(
    ("name", "missing", "said"),
    [
        ("Pattern", {"pattern": None, "compared_until": None}, "Not compared yet"),
        ("Pattern", {"pattern": None, "compared_until": "2026-03-01"}, "None fits"),
        ("Unusual", {"unusual": None}, "The forest has not learned from these days."),
    ],
)
def test_a_missing_answer_says_why(open_page, name: str, missing: dict, said: str) -> None:
    def without_answer(route: Route) -> None:
        answer = route.fetch()
        route.fulfill(response=answer, json=answer.json() | missing)

    page = open_page("")
    page.route(re.compile(r"/api/cases/\w+$"), without_answer)
    page.reload()
    expect(page.locator(".check", has_text=name)).to_contain_text(said)


# --- Everybody can read them ---


@pytest.mark.parametrize("screen", SCREENS)
@pytest.mark.parametrize("path", VIEWS)
def test_a_page_fits_and_can_be_read(open_page, path: str, screen: str) -> None:
    assert problems(open_page(f"/{path}", screen)) == []


def test_a_case_fits_on_a_phone(open_page) -> None:
    page = open_page("/", "phone")
    rows(page).first.click()
    expect(page.locator(".case-page")).to_be_visible()
    expect(page.locator(".queue")).to_be_hidden()
    assert problems(page) == []
    page.get_by_role("link", name="All cases").click()
    expect(page.locator(".queue")).to_be_visible()


@pytest.mark.parametrize("path", VIEWS)
def test_every_chart_has_its_numbers(open_page, path: str) -> None:
    assert charts_without_numbers(open_page(f"/{path}")) == []


@pytest.mark.parametrize("path", ["", "patterns?view=rules", "model", "specialists", "practice"])
def test_the_explanations_name_their_sources(open_page, path: str) -> None:
    page = open_page(f"/{path}")
    expect(page.locator(".note")).to_have_count(0)
    page.get_by_text("Explain").click()
    notes = page.locator(".note")
    expect(notes.first).to_be_visible()
    assert "undefined" not in " ".join(notes.all_inner_texts())
    for link in notes.get_by_role("link").all():
        assert link.get_attribute("href").startswith("https://")
    assert problems(page) == []


# --- The queue ---


def test_the_cases_with_a_high_risk_come_first(open_page, content) -> None:
    page = open_page("/")
    headings = page.locator(".queue .heading b")
    expect(headings).to_have_text(["High risk", "Medium risk", "Low risk"])
    expect(page.locator(".case-head h1")).to_contain_text(
        rows(page).first.locator("b").inner_text()
    )
    order = page.get_by_label("Sort by")
    order.select_option("Highest risk")
    expect(headings).to_have_text(["Open"])
    assert percents(page) == sorted(percents(page), reverse=True)
    order.select_option("Newest")
    newest = max(content["alerts"], key=lambda one: one["event_time"])
    expect(rows(page).first).to_have_attribute("data-case", newest["payment_id"])
    page.reload()
    expect(order).to_have_value("newest")


def test_a_filter_shows_as_many_cases_as_it_says(open_page) -> None:
    page = open_page("/")
    for name in ("High", "Low", "Unusual", "Models differ"):
        button = page.get_by_role("radio", name=re.compile(f"^{name}"))
        button.click()
        expect(rows(page)).to_have_count(int(button.locator("small").inner_text()))


def test_the_queue_needs_no_mouse(open_page) -> None:
    page = open_page("/")
    chosen = page.locator(".queue .case[aria-current=true]")
    numbers = rows(page).evaluate_all("all => all.map(one => one.dataset.case)")
    expect(chosen).to_have_attribute("data-case", numbers[0])
    page.keyboard.press("j")
    page.keyboard.press("j")
    expect(chosen).to_have_attribute("data-case", numbers[2])
    page.keyboard.press("k")
    expect(chosen).to_have_attribute("data-case", numbers[1])
    expect(page).to_have_url(re.compile(f"case={numbers[1]}"))
    page.keyboard.press("/")
    expect(page.get_by_label("Find a payment, a card or a shop")).to_be_focused()
    page.keyboard.type("jk")
    expect(page).to_have_url(re.compile(f"case={numbers[1]}"))


def test_a_card_is_found_by_its_number(open_page) -> None:
    page = open_page("/")
    card = page.locator(".case-head .ids span").first.inner_text()
    page.get_by_label("Find a payment, a card or a shop").fill(card)
    expect(page.locator(".queue")).to_contain_text("newest")
    rows(page).last.click()
    expect(page.locator(".case-head .ids")).to_contain_text(card)


# --- A case ---


def test_a_case_is_decided(open_page) -> None:
    page = open_page("/?case=")
    rows(page).nth(1).click()
    number = page.locator(".queue .case[aria-current=true]").get_attribute("data-case")
    waiting = page.get_by_role("radio", name=re.compile("^All")).locator("small")
    before = int(waiting.inner_text())
    page.locator(".decide").get_by_role("button", name="Genuine").click()
    dialog = page.get_by_role("dialog")
    dialog.get_by_role("button", name="Mark as genuine").click()
    expect(page.locator(".message")).to_contain_text("Write your name first")
    dialog.get_by_label("Your name").fill("Ana")
    dialog.get_by_label("Note").fill("On holiday, paid it")
    dialog.get_by_role("button", name="Mark as genuine").click()
    expect(page.locator(".message").last).to_contain_text("Marked as genuine")
    expect(page.locator(".decide")).to_contain_text("Ana")
    expect(waiting).to_have_text(str(before - 1))
    expect(page.locator(f'.queue [data-case="{number}"]')).to_have_count(0)
    page.get_by_role("radio", name="Decided").click()
    expect(rows(page).first).to_contain_text("genuine by Ana")
    page.get_by_role("button", name="Change to fraud").click()
    dialog.get_by_role("button", name="Mark as fraud").click()
    expect(page.locator(".decide")).to_contain_text("Fraud, says Ana")
    expect(rows(page).first).to_contain_text("fraud by Ana")


def test_a_case_waits_for_the_cardholder(open_page) -> None:
    page = open_page("/")
    rows(page).nth(3).click()
    page.get_by_label("Decide later").click()
    page.get_by_role("button", name="Ask the cardholder").click()
    dialog = page.get_by_role("dialog")
    dialog.get_by_label("Your name").fill("Ana")
    dialog.get_by_role("button", name="Keep it open and save").click()
    expect(page.locator(".decide")).to_contain_text("Waits for the cardholder")
    page.get_by_role("radio", name=re.compile("^Waiting")).click()
    expect(rows(page)).to_have_count(1)


def test_the_reasons_can_be_read_in_three_ways(open_page) -> None:
    page = open_page("/")
    why = page.locator("#why")
    expect(why).to_contain_text("raises →")
    why.get_by_role("button", name="Show all 17 details").click()
    expect(why.locator(".reason, .bar-row, li").first).to_be_visible()
    why.get_by_role("radio", name="By theme").click()
    expect(why).to_contain_text("Device and channel")
    why.get_by_role("radio", name="Step by step").click()
    expect(why).to_contain_text("An average payment")


def test_the_list_of_reasons_hides_no_strong_one(open_page) -> None:
    """Either the others add little, or ten details have a bar of their own."""
    page = open_page("/")
    why = page.locator("#why")
    for place in range(6):
        rows(page).nth(place).click()
        expect(why.locator("button.reason").first).to_be_visible()
        numbers = why.locator(".reason:not(.head) b.number").all_inner_texts()
        *own, rest = [float(one.replace("\N{MINUS SIGN}", "-")) for one in numbers]
        assert 7 <= len(own) <= 10
        assert len(own) == 10 or abs(rest) <= 0.26 * max(map(abs, own)), numbers


def test_a_reason_counts_the_fraud_among_such_payments(open_page) -> None:
    page = open_page("/")
    why = page.locator("#why")
    why.locator("button.reason").first.click()
    expect(why.locator(".about-detail")).to_contain_text(
        re.compile(
            r"Of 10,000 payments with such a value, [\d,]+ were reported as fraud\. "
            r"Of 10,000 payments of all kinds, \d+ were\."
        )
    )


def test_a_suggested_change_opens_as_a_question(open_page) -> None:
    page = open_page("/")
    option = page.locator("#change .option").first
    expect(option).to_be_visible()
    landed = option.locator(".lands .level").inner_text()
    option.get_by_role("button", name="Try it").click()
    result = page.locator("#whatif .result")
    expect(result).to_contain_text(re.search(r"[\d.]+%", landed)[0])
    expect(result).to_contain_text("versions give it this level")
    page.get_by_label("Name", exact=True).fill("The suggestion")
    page.get_by_role("button", name="Save", exact=True).click()
    expect(page.locator("#whatif table")).to_contain_text("The suggestion")


@pytest.mark.parametrize(
    ("tool", "text"),
    [
        ("One detail", "Here:"),
        ("Several details", "The same payment so far"),
        ("Smallest changes", "What the level depends on"),
        ("How firm", "of 17 details"),
        ("Two at once", "%"),
    ],
)
def test_each_way_to_ask_what_if_has_an_answer(open_page, tool: str, text: str) -> None:
    page = open_page("/")
    page.locator("#whatif").get_by_role("tab", name=tool).click()
    panel = page.locator("#whatif").get_by_role("tabpanel")
    expect(panel).to_contain_text(text)
    assert not re.search("NaN|undefined", panel.inner_text())
    assert problems(page) == []


def test_a_payment_that_cannot_exist_gets_a_reason(open_page) -> None:
    page = open_page("/")
    page.locator("#whatif").get_by_role("tab", name="Several details").click()
    choose = page.get_by_label("Change another detail")
    choose.select_option("device_days")
    choose.select_option("channel")
    page.locator("#whatif .editor", has_text="Channel").locator("select").select_option("chip")
    result = page.locator("#whatif .result")
    expect(result).to_contain_text("No payment can be like this")
    expect(result).to_contain_text("Only online payments tell the device")
    result.get_by_role("button", name="Fix it").click()
    expect(result).to_contain_text("versions give it this level")


def test_feedback_about_the_reasons_is_kept(open_page) -> None:
    page = open_page("/")
    feedback = page.locator("#feedback")
    feedback.get_by_role("radio", name="Wrong").click()
    feedback.get_by_label("Your name").fill("Ana")
    feedback.get_by_role("button", name="Send").click()
    expect(page.locator(".message").last).to_be_visible()
    page.get_by_role("link", name="Patterns").first.click()
    page.get_by_role("link", name="Changes and feedback").click()
    expect(page.locator("main")).to_contain_text("wrong")


# --- The other pages ---


def test_a_rule_is_designed_tested_and_proposed(open_page) -> None:
    page = open_page("/patterns?view=rules")
    tested = page.locator(".tested")
    title = tested.locator("h2")
    before = title.inner_text()
    page.get_by_label("Add a condition").select_option("amount")
    expect(title).not_to_have_text(before)
    expect(title).to_contain_text("amount from €")
    limit = page.get_by_label("Amount, limit", exact=True)
    limit.press("Home")
    expect(title).to_contain_text("amount from €1")
    page.get_by_role("button", name="Propose this rule").click()
    page.get_by_label("Your name").fill("Ana")
    page.get_by_role("button", name="Propose", exact=True).click()
    proposed = page.locator(".proposed li")
    expect(proposed).to_have_count(1)
    proposed.get_by_role("button", name="Withdraw").click()
    expect(page.locator(".proposed")).to_have_count(0)


def test_a_rule_that_stopped_working_says_so_and_comes_last(open_page) -> None:
    """Thieves change their ways, and the two weeks after the search show it."""

    def with_two_rules(route: Route) -> None:
        answer = route.fetch()
        fact = answer.json()
        rules = fact["content"]["questions"]["review"]["rules"]
        works = rules[0] | {"conditions": [{"feature": "amount", "sign": ">=", "value": 100.0}]}
        stopped = rules[0] | {
            "tested": rules[0]["tested"] | {"fraud": 0, "amount": 0, "payments": 43},
            "found": rules[0]["found"] | {"fraud": 24, "payments": 41},
        }
        rules[:] = [stopped | {"text": "The old way"}, works | {"text": "The new way"}]
        route.fulfill(response=answer, json=fact)

    page = open_page("/patterns?view=rules")
    page.route("**/api/facts/rules", with_two_rules)
    page.reload()
    rules = page.locator(".starts ul").first.locator("li")
    expect(rules).to_have_count(2)
    expect(rules.first).to_contain_text("The new way")
    expect(rules.first.get_by_role("button")).to_have_attribute("aria-pressed", "true")
    expect(rules.first).not_to_contain_text("Stopped working")
    expect(rules.last).to_contain_text("The old way")
    expect(rules.last).to_contain_text("0 of 43 were fraud, before that 24 of 41")
    expect(rules.last).to_contain_text("Stopped working")


def test_values_are_written_as_people_write_them(open_page) -> None:
    values = {
        "amount": {21.8: "€21.80", 50: "€50", 912.79: "€913"},
        "minutes_since_last": {0.5: "0.5 min", 59.7: "60 min", 538.8: "9 h", 9000: "6.3 d"},
        "device_days": {0: "new", 0.5: "12 h", 6.83: "6.8 d", 13.96: "14 d"},
    }
    asked = [[name, value] for name, texts in values.items() for value in texts]
    page = open_page("/model")
    written = page.evaluate(
        "async (asked) => { const { write } = await import('/desk.js');"
        " return asked.map(([name, value]) => write(name, value)); }",
        asked,
    )
    assert written == [text for texts in values.values() for text in texts.values()]


def test_a_kind_of_fraud_leads_to_a_rule_and_to_a_case(open_page) -> None:
    page = open_page("/patterns")
    page.locator(".kind code").first.click()
    expect(page.locator(".case-page")).to_be_visible()
    page.go_back()
    page.get_by_role("button", name="Design a rule").click()
    expect(page.locator(".tested h2")).to_be_visible()


def test_a_dot_leads_to_its_case(open_page) -> None:
    page = open_page("/specialists?view=alerts")
    dots = page.get_by_role("button", name="The alerts as dots")
    # On a wide screen, the names of the details stand beside the dots.
    assert page.locator(".tick.label").first.bounding_box()["x"] < dots.bounding_box()["x"]
    tip = page.locator(".tip")
    dots.press("ArrowRight")
    first = tip.inner_text()
    dots.press("ArrowDown")
    expect(tip).not_to_have_text(first)
    dots.press("Enter")
    expect(page.locator(".case-page")).to_be_visible()


def test_a_case_says_who_else_paid_at_the_shop(open_page) -> None:
    page = open_page("")
    connected = page.locator("#around .links-of", has_text="Other alerts at this shop")
    expect(connected).to_be_visible()
    payment = re.search(r"case=(\w+)", page.url)
    first = page.request.get("/api/queue").json()["cases"][0]["payment_id"]
    around = page.request.get(f"/api/cases/{payment[1] if payment else first}/around").json()
    others, alerts = around["shop"]["payments"], around["shop"]["alerts"]
    if alerts:
        expect(connected.locator("li")).to_have_count(min(alerts, 6))
    else:
        words = {0: "No other card paid there.", 1: "Another card paid there"}
        expect(connected).to_contain_text(words.get(others, f"{others} payments of other cards"))


def test_a_round_of_practice_hides_the_outcome_until_the_answer(open_page) -> None:
    page = open_page("/practice")
    page.get_by_label("Your name").fill("Ben")
    page.get_by_role("button", name="Start").click()
    told = page.locator(".told")
    for key in ("g", "f", "g"):
        expect(page.get_by_text("Your decision")).to_be_visible()
        expect(told).to_have_count(0)
        page.keyboard.press(key)
        expect(told).to_be_visible()
        page.keyboard.press("n")
    expect(page.locator("main")).to_contain_text("3")


def test_an_alert_of_an_older_scorecard_says_where_the_changes_start(
    open_page, site_database: str
) -> None:
    page = open_page("/")
    chosen = page.request.get("/api/queue").json()["cases"][0]["payment_id"]
    with connect(site_database) as connection:
        set_version = "UPDATE alerts SET model_version = %s WHERE payment_id = %s RETURNING 1"
        [[before]] = connection.execute(
            "SELECT model_version FROM alerts WHERE payment_id = %s", [chosen]
        )
        connection.execute(set_version, ["1.9.0", chosen])
        connection.commit()
        try:
            page.goto(f"/?case={chosen}")
            note = "Another scorecard gave this payment its"
            expect(page.locator("#change")).to_contain_text(note)
        finally:
            connection.execute(set_version, [before, chosen])


def test_the_page_says_so_when_the_server_is_gone(browser, site) -> None:
    """The last data stays, and a message tells why nothing new comes.

    The queue and the case have addresses of their own. One click asks for both again.
    """
    with visitor(browser, site, is_cut=True) as open_page:
        page = open_page("/")
        page.clock.install()
        page.reload()
        expect(page.locator("#change")).to_be_visible()
        warning = page.get_by_role("alert")
        expect(warning).to_have_count(0)
        page.context.set_offline(True)
        with (
            page.expect_event("requestfailed", lambda request: "/api/queue" in request.url),
            page.expect_event("requestfailed", lambda request: "/api/cases/" in request.url),
        ):
            page.clock.fast_forward(20_000)
        expect(warning).to_contain_text("The server of this page does not answer")
        expect(rows(page).first).to_be_visible()
        assert problems(page) == []
        page.context.set_offline(False)
        warning.get_by_role("button", name="Try again").click()
        expect(warning).to_have_count(0)
