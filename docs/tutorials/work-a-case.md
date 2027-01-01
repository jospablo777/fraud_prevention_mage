# Work a case

In this tutorial you are a fraud analyst of the simulated bank. Two payments wait for your decision, and the scorecard sees nearly the same in both. One of them is a theft. The other was made by a customer on a journey. The Case desk has what you need to tell them apart, and the tour takes about 15 minutes.

Start the system with `make up` in the root folder. Four minutes later, http://127.0.0.1:8503 has all its answers about the open cases. The bank is the same on every computer as long as `SEED` is 1, so you find the two payments of this page. A few counts can differ from the text, because cardholders go on reporting fraud.

## 1. Choose a case

The list on the left begins with the red cases, and among them with the largest expected loss. That is the probability of fraud times the amount and the fee of €25. "Sort by" has three other orders, and the buttons above it show a part of the cases, for example those where two models disagree. The keys J and K go down and up.

The first case is a payment of €1,224 for clothing in Mumbai. This address opens it, also after the list has changed:

http://127.0.0.1:8503/?case=5caaa15ac77e8393

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/screenshots/desk-case-dark.png">
  <img alt="The first case. On the left the open cases, the red ones first. On the right the score of 82.4%, the answers of five other checks, and the reasons as red and green bars." src="../images/screenshots/desk-case-light.png">
</picture>

## 2. Read the score

The light is red. Of 100 payments with this score, about 82 are fraud. The row below has five more answers:

| Answer | What it says about this payment |
| --- | --- |
| Unusual | The payment has this label, which 1 in 200 payments gets. Most rare payments are genuine, so it is a reason to look closer. It does not change the score |
| Second model | Another model, trained on the same payments, says 98% |
| Eight versions | The scorecard is the mean of eight models. All of them say high |
| Similar cases | Of the 20 closed alerts with the most similar reasons, 12 or 13 were fraud |
| Pattern | It looks like "Large payments in a new country". Of the closed alerts of this kind, 4 in 10 were fraud |

"Explain" in the menu on the left shows below each part what it means, with the research behind it.

## 3. Read the reasons

All bars start at one line. Red ones raise the score, green ones lower it, and the number at the side says by how many percentage points. The first payment in this country adds 21.4, and the swipe of the magnetic stripe 15.8.

Click on the line of the stripe. Of the reported frauds 3.5% were swiped, and of all payments 0.9%. "By theme" puts the 17 details into six groups. "Step by step" follows the score from 0.002%, that of an average payment, to 82.4%.

The reasons tell what the scorecard made of the payment. What happened in Mumbai is still open. "Check first" has four questions that lead there, beginning with "Ask if the cardholder was in Mumbai that day."

## 4. Change the payment

"What would change it" has the smallest changes that bring this payment to a lower level. If the terminal had read the chip, the score would be 4.5%. Click on "Try it" beside that line. "What if" opens with the change, and you can add others.

Then open "Two at once", a map of the score for two details. A swipe keeps at least 9%, however long the card has known the country. With the chip, 5% is the most.

All of this describes the scorecard. For an analyst it names the two facts to check: the swipe, and the journey to a new country.

## 5. See what the card did

"Card and connections" has the history of the card. The upper chart belongs to this case:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/screenshots/desk-cards-dark.png">
  <img alt="The histories of both cards. The first one paid in Milan for a week, once in Mumbai, and a day later in Milan again. The second one paid in Rotterdam for three weeks, then in San José, and stayed there." src="../images/screenshots/desk-cards-light.png">
</picture>

The button at the right edge of the chart shows the payments as a table. Three facts speak for a copy of the card:

- The terminal read the magnetic stripe. Thieves copy it at manipulated card readers, and use the copy in countries whose terminals still accept it [[1](#references)].
- From the payment before, the card would have traveled at 756 km/h. That leaves hardly any time for the airports.
- On the next day, 1 March at 12:14, the card paid with its chip in a pharmacy in Milan.

The score was made at the moment of the payment, so it could not know the third one.

## 6. Decide

Click on "Fraud" at the top. Write your name and what decided it, such as "Chip used in Milan a day later", and click on "Mark as fraud". The case moves to the list "Decided". If you learn more, "Change to genuine" takes the other decision. "Later" keeps a case open while you wait for somebody's answer.

This cardholder will never call the bank, like one victim in six. Without your decision, the alert would count as a false one after a week of silence, also among the similar cases of the next payments.

## 7. Look at the second case

http://127.0.0.1:8503/?case=3da736b0a445e86e

Here a card from Rotterdam bought electronics for €1,531 in San José. The score is 65%. The headline, the two strongest reasons and the pattern are those of the first case, and about as many of the 20 similar cases were fraud.

The history is the lower chart. Two minutes after the swipe, the card paid €6.30 for transport in San José, and this time with its chip. A day later it bought groceries there. So the card itself is in San José, in the hands of its owner. Mark the payment as genuine, and leave a note for the next analyst.

Travelers are a weak spot of this scorecard. Of their genuine payments in shops abroad 1.1% raise an alert, and 0.03% of the payments in shops at home ([Model card](../model-card.md#limits)).

## 8. Ask for the truth

A bank would have to wait for a call. The simulator knows every fraud and its scheme. It counts days from 5 January 2026, so the two payments are from day 54 and day 52:

```bash
for DAY in 54 52; do
  curl -s "http://127.0.0.1:8000/days/$DAY?only_fraud=true&limit=1000" |
    tr '{' '\n' | grep -E "5caaa15ac77e8393|3da736b0a445e86e"
done
```

One line comes back, the payment in Mumbai. Its scheme is `cloned_card`, a copy of the magnetic stripe. The payment in San José is not among the frauds.

## 9. Turn the case into a rule

The page Patterns shows what the reported fraud of four weeks has in common. Click on "Large payments in a new country" and then on "Design a rule". You get a rule from the two clearest details of this group: the card has known the country for less than 3 days, and it traveled there at 50 km/h or more. The page tests it on all stored payments.

The rule finds more than a quarter of the reported fraud, and its reviews are worth about €70,000. The line with the bell says why the bank still does without it. Nearly all of this fraud had an alert already. Of the 1,900 or so payments without one, 17 were fraud, and the reviews would cost about €8,000 more than they save.

Move the limits, or add a condition, and look for a rule that pays on that line. In a study with six banks, 3 of 40 did ([Kinds of fraud, and rules](../interpretation.md#kinds-of-fraud-and-rules)). "Propose this rule" puts it on a list for the team. Nothing on the page can switch a rule on.

## 10. Practice

The page Practice gives you closed cases by chance. One comes with the facts only, the next with the score, another with the reasons as well. Press G for genuine, F for fraud and N for the next case. You see at once how it ended.

A table counts how often you were right with each of the three. With fewer than 50 cases of each, a difference says little.

## Where to go next

- [From a score to a decision](../interpretation.md) explains how each part is made, and what it was worth in a study.
- [Follow a payment](follow-a-payment.md) finds a case in Kafka, PostgreSQL and the Delta table.
- [The monitoring lab](../monitoring-lab.md) changes the bank until the scorecard is wrong more often, and shows how to notice.

## References

1. UK Finance, ["Annual Fraud Report 2026"](https://www.ukfinance.org.uk/system/files/2026-06/UK%20Finance%20Fraud%20Report%202026.pdf), page 24 on counterfeit cards.
