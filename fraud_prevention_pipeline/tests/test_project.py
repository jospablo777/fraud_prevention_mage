"""Checks of the project's files against each other and the rest of the repository."""

import re
from pathlib import Path

import yaml

PROJECT = Path(__file__).resolve().parents[1]
REPOSITORY = PROJECT.parent


def blocks(folder: str) -> dict[str, dict]:
    return {p.stem: yaml.safe_load(p.read_text()) for p in (PROJECT / folder).glob("*.yaml")}


def test_every_topic_is_created_with_a_size_limit() -> None:
    script = (REPOSITORY / "infra/kafka/create-topics.sh").read_text()
    created = {line.split()[1] for line in script.splitlines() if line.startswith("limited ")}
    connectors = {**blocks("data_loaders"), **blocks("data_exporters")}
    used = {c["topic"] for c in connectors.values() if c["connector_type"] == "kafka"}
    assert used <= created


def test_every_stream_stores_a_result_once() -> None:
    """Exactly once, or at least once into tables that skip a key they already have."""
    sources, sinks = blocks("data_loaders"), blocks("data_exporters")
    for file in PROJECT.glob("pipelines/*/metadata.yaml"):
        names = [block["uuid"] for block in yaml.safe_load(file.read_text())["blocks"]]
        for source in (sources[name] for name in names if name in sources):
            if source["delivery"] == "at_least_once":
                written = [sinks[name] for name in names if name in sinks]
                written = [sink for sink in written if not sink.get("dead_letter")]
                assert {sink["unique_conflict_method"] for sink in written} == {"IGNORE"}
                assert all(sink["unique_constraints"] for sink in written)
            else:
                assert source["delivery"] == "exactly_once"


def test_a_stream_with_a_memory_never_tries_a_batch_again() -> None:
    """A second attempt would come after later payments. Docker starts the service again."""
    remembering = set()
    for file in PROJECT.glob("pipelines/*/metadata.yaml"):
        pipeline = yaml.safe_load(file.read_text())
        if any("state_key" in block.get("configuration", {}) for block in pipeline["blocks"]):
            remembering.add(pipeline["uuid"])
            assert pipeline["retry_config"] == {"retries": 0}
    assert remembering == {"score_payments", "detect_card_testing"}
    scoring = yaml.safe_load((REPOSITORY / "compose.yaml").read_text())["services"]["scoring"]
    assert scoring["environment"]["MAGE_SERVICE_EXIT_ON_STREAM_FAILURE"] == "on"
    assert scoring["restart"] == "unless-stopped"


def test_an_image_has_every_module_that_its_modules_import() -> None:
    """Two web apps copy single files of the pipeline into their images."""
    for app in ("risk_viewer", "case_desk"):
        lines = (REPOSITORY / app / "Dockerfile").read_text().replace("\\\n", " ").splitlines()
        copies = [line.split() for line in lines if line.startswith("COPY --from=pipeline")]
        copied = {Path(word).stem for words in copies for word in words if word.endswith(".py")}
        for name in copied:
            source = (PROJECT / f"{name}.py").read_text()
            assert (
                set(re.findall(r"from fraud_prevention_pipeline\.(\w+) import", source)) <= copied
            )


def test_every_stream_has_a_group_of_its_own() -> None:
    groups = [source["consumer_group"] for source in blocks("data_loaders").values()]
    assert len(set(groups)) == len(groups)


def test_the_lake_has_the_columns_of_the_contract(contract) -> None:
    columns = blocks("data_exporters")["scored_to_lake"]["columns"]
    assert set(columns) == set(contract("scored-payment").schema["properties"])


def test_the_alerts_table_has_the_columns_of_the_contract(contract) -> None:
    schema = (REPOSITORY / "infra/postgres/schema.sql").read_text()
    table = schema.split("CREATE TABLE alerts (")[1].split(");")[0]
    for name in contract("fraud-alert").schema["properties"]:
        assert f"\n    {name} " in table


def test_every_pipeline_runs_in_one_service() -> None:
    files = PROJECT.glob("services/*/service.yaml")
    running = [name for file in files for name in yaml.safe_load(file.read_text())["pipelines"]]
    folders = {p.parent.name for p in PROJECT.glob("pipelines/*/metadata.yaml")}
    assert sorted(running) == sorted(folders)
