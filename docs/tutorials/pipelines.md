# Explore the streaming pipelines

In this tutorial you open the streams in the MageML editor, run them on sample payments and change one of them. It takes about 15 minutes. You need [uv](https://docs.astral.sh/uv/) and 1.9 GB of disk for the packages. Docker is not needed.

## Open the editor

In the root folder of the repository:

```bash
make editor
```

Open http://localhost:6789 and sign in:

| Email | Password |
| --- | --- |
| `admin@admin.com` | `admin` |

MageML creates this account on your computer at the first start. Ctrl+C in the terminal stops the editor.

## Find your way

The page Pipelines lists all 14 pipelines of the project. Six of them belong to the scoring service, five streams and a batch pipeline. A payment meets them in this order:

| Pipeline | What it does |
| --- | --- |
| [score_payments](http://localhost:6789/pipelines/score_payments/edit) | compares a payment with the past of its card, scores it and explains the alerts |
| [detect_card_testing](http://localhost:6789/pipelines/detect_card_testing/edit) | finds devices that pay with many cards within an hour |
| [archive_scores](http://localhost:6789/pipelines/archive_scores/edit) | appends the scored payments to the Delta table |
| [store_alerts](http://localhost:6789/pipelines/store_alerts/edit) | writes the alerts to PostgreSQL |
| [store_reports](http://localhost:6789/pipelines/store_reports/edit) | checks the reports of cardholders and writes them to PostgreSQL |
| [maintain_lake](http://localhost:6789/pipelines/maintain_lake/edit) | cleans up the Delta table every ten minutes |

Open `score_payments`. The blocks are in the middle, and the tree on the right shows how they are connected:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/screenshots/editor-dark.png">
  <img alt="The pipeline score_payments in the MageML editor, with its blocks as a graph" src="../images/screenshots/editor-light.png">
</picture>

Blue blocks read from Kafka, purple ones compute, and yellow ones write. Reading and writing are a few lines of YAML. The logic is in Python, for example in [card_features.py](../../fraud_prevention_pipeline/transformers/card_features.py).

## Run a stream on samples

The project comes with sample messages, so you can run the blocks without Kafka.

1. Click the flask at the top right. The panel Samples opens. Press Use next to `payments`, unless this sample already has the blue frame. It holds 211 payments: the whole past of a few cards.
2. Go to the block `card_features` and press its round play button. Below the code you see the 211 payments with their new fields, such as `times_usual_amount` and `travel_kmh`.
3. Do the same at `model_alerts`. MageML runs the blocks before it too. Of 211 payments, 12 become alerts, and `reasons` says why.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/screenshots/editor-sample-dark.png">
  <img alt="The block model_alerts after a run on the sample: 211 payments in, 12 alerts out, with the reasons of the first one" src="../images/screenshots/editor-sample-light.png">
</picture>

Two more samples to try:

- In `score_payments`, press Use next to the sample `refused` and run `refused_payments`. These messages break the contract in different ways, and each one gets a reason.
- In `detect_card_testing`, run `card_testing`. It finds a bot that pays with several cards from one device.

## Change something

Alerts give three reasons. To see five, change this line in `model_alerts` and run the block on `payments` again:

```python
REASONS = 5
```

The editor saves into the files of the repository. It also writes the file of the pipeline anew, with the same blocks and without its comments. This command takes both changes back:

```bash
git restore fraud_prevention_pipeline
```

To see a change in the running system, keep it and run `make up`. The build tests the blocks on the same samples before it replaces the container.

## What the editor does not show

The editor works on the files. The live streams run in the container `scoring`, exported as a service. The buttons Execute pipeline and Capture 100 messages need a connection to Kafka, which `make editor` does not set up.

The next tutorial goes to the live streams: [Follow a payment through the system](follow-a-payment.md).
