"""Checks of the project's files against each other and the rest of the repository."""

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
                assert {sink["unique_conflict_method"] for sink in written} == {"IGNORE"}
                assert all(sink["unique_constraints"] for sink in written)
            else:
                assert source["delivery"] == "exactly_once"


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
