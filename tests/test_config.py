import pytest

from lakehouse import config


def test_table_names():
    assert config.bronze_table("c", "loans") == "c.bronze.bronze_loans"
    assert config.quarantine_table("c", "loans") == "c.bronze.loans_quarantine"
    assert config.silver_table("c", "loans") == "c.silver.streaming_silver_loans"
    assert config.gold_table("c", "dim_date") == "c.gold.dim_date"


def test_every_source_has_a_format():
    for name, cfg in config.bronze_settings()["sources"].items():
        assert cfg["format"] in ("csv", "json"), name


def test_silver_entities_match_bronze_sources():
    assert set(config.load_yaml("sources.yml")["silver"]) == set(config.bronze_settings()["sources"])


def test_silver_references_point_to_known_entities():
    entities = config.load_yaml("sources.yml")["silver"]
    for name, spec in entities.items():
        for ref in spec["references"]:
            assert ref["entity"] in entities, f"{name} references unknown {ref['entity']}"


def test_unknown_names_are_rejected():
    with pytest.raises(ValueError):
        config.bronze_source("nope")
    with pytest.raises(ValueError):
        config.silver_entity("nope")


def test_bundle_has_three_separate_environments():
    import yaml
    from lakehouse.config import ROOT
    bundle = yaml.safe_load(open(ROOT / "databricks.yml"))
    targets = bundle["targets"]
    assert set(targets) == {"dev", "stage", "prod"}
    default_catalog = bundle["variables"]["catalog"]["default"]
    catalogs = [targets[t].get("variables", {}).get("catalog", default_catalog) for t in ("dev", "stage", "prod")]
    assert len(set(catalogs)) == 3, f"environments must not share a catalog: {catalogs}"
    assert targets["prod"]["variables"]["schedule_status"] == "UNPAUSED"
    assert targets["stage"]["variables"]["schedule_status"] == "PAUSED"
