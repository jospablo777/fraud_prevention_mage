# Scenarios

Each file describes what changes at the simulated bank, and on which day. Together they are the lessons of [the monitoring lab](../docs/monitoring-lab.md). The page [Lessons](http://127.0.0.1:8502/lessons) of Model watch lists every `.yaml` file of this folder with its story and its task.

| File | Lesson | Days it sends |
| --- | --- | ---: |
| [01-calm.yaml](01-calm.yaml) | A calm fortnight | 14 |
| [02-prices-rise.yaml](02-prices-rise.yaml) | Prices rise | 12 |
| [03-devices-go-missing.yaml](03-devices-go-missing.yaml) | Devices go missing | 9 |
| [04-holidays.yaml](04-holidays.yaml) | The holidays begin | 16 |
| [05-fraudsters-learn.yaml](05-fraudsters-learn.yaml) | Fraudsters learn | 14 |
| [06-a-new-habit.yaml](06-a-new-habit.yaml) | A new habit | 8 |
| [07-a-wave-of-fraud.yaml](07-a-wave-of-fraud.yaml) | A wave of fraud | 9 |
| [08-silence.yaml](08-silence.yaml) | Silence | 10 |
| [09-two-at-once.yaml](09-two-at-once.yaml) | Two at once | 14 |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/charts/lessons-dark.svg">
  <img alt="The nine lessons as rows over sixteen days, with the days on which each change acts and its strength. Eight of them change the bank from the third day on." src="../docs/images/charts/lessons-light.svg">
</picture>

Each bar shows when a change acts and how strong it is. The files also contain the answers. To find the cause yourself, start a lesson on the page, or from here:

```bash
make scenario FILE=scenarios/02-prices-rise.yaml
```

For a lesson of your own, copy a file and change it. The page finds it by its ending. [Change the bank with a file](../docs/monitoring-lab.md#change-the-bank-with-a-file) explains every field, and [scenario.schema.json](../contracts/scenario.schema.json) describes them for your editor.
