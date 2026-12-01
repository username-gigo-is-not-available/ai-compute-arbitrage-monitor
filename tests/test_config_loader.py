"""ConfigLoader reads settings.yaml into the typed configs."""

import logging

import pytest
import yaml

from common.enums import CloudRunJobType, ExecutionType
from config.loader import ConfigLoader


@pytest.mark.parametrize(
    ("setting", "expected"),
    [("execution_type: gcp", ExecutionType.GCP), ("logging: {}", ExecutionType.LOCAL)],
    ids=["set", "missing"],
)
def test_execution_type_comes_from_settings(tmp_path, setting, expected):
    path = tmp_path / "settings.yaml"
    path.write_text(setting, encoding="utf-8")

    assert ConfigLoader(path).get_execution_type() == expected


def test_an_unknown_execution_type_fails(tmp_path):
    path = tmp_path / "settings.yaml"
    path.write_text("execution_type: gpc", encoding="utf-8")

    with pytest.raises(ValueError, match="Unknown execution_type 'gpc'.*local, gcp"):
        ConfigLoader(path).get_execution_type()


def test_a_missing_settings_file_fails_at_once(tmp_path):
    with pytest.raises(FileNotFoundError, match="no-such-settings.yaml"):
        ConfigLoader(tmp_path / "no-such-settings.yaml")


@pytest.mark.parametrize("content", ["", "just a string"], ids=["empty", "not-a-mapping"])
def test_an_empty_or_non_mapping_settings_file_fails_at_once(tmp_path, content):
    path = tmp_path / "settings.yaml"
    path.write_text(content, encoding="utf-8")

    with pytest.raises(TypeError, match="empty or not a YAML mapping"):
        ConfigLoader(path)


def test_broken_yaml_fails_at_once(tmp_path):
    path = tmp_path / "settings.yaml"
    path.write_text("http: [unclosed", encoding="utf-8")

    with pytest.raises(yaml.YAMLError):
        ConfigLoader(path)


def test_a_misspelled_required_key_fails(tmp_path):
    path = tmp_path / "settings.yaml"
    evn = {"enabled": True, "tariff_tiers_ur": "https://evn.test", "tariff_system_url": "https://evn.test"}
    path.write_text(yaml.safe_dump({"apis": {"evn": evn}}), encoding="utf-8")

    with pytest.raises(KeyError, match="tariff_tiers_url"):
        ConfigLoader(path).get_evn()


def test_building_a_loader_leaves_logging_alone(tmp_path):
    # Airflow builds ConfigLoaders while parsing the DAGs; that must not reset its handlers (#126)
    path = tmp_path / "settings.yaml"
    path.write_text("logging: {level: DEBUG}", encoding="utf-8")
    root = logging.getLogger()
    before = (list(root.handlers), root.level)

    ConfigLoader(path)

    assert (list(root.handlers), root.level) == before


def test_setup_logging_uses_the_settings(tmp_path, monkeypatch):
    # basicConfig itself is replaced: with force=True it would remove pytest's log capture handler
    calls = []
    monkeypatch.setattr(logging, "basicConfig", lambda **kwargs: calls.append(kwargs))
    path = tmp_path / "settings.yaml"
    path.write_text("logging: {level: DEBUG}", encoding="utf-8")

    ConfigLoader(path).setup_logging()

    [kwargs] = calls
    assert kwargs["level"] == "DEBUG"
    assert kwargs["force"] is True


def test_the_loader_reads_the_api_key_from_the_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("EXCHANGE_RATE_API_KEY", "from-env")
    path = tmp_path / "settings.yaml"
    exchange_rate = {"enabled": True, "base_url": "https://er.test", "from_currency": "USD", "to_currency": "MKD"}
    path.write_text(yaml.safe_dump({"apis": {"exchange_rate": exchange_rate}}), encoding="utf-8")

    assert ConfigLoader(path).get_exchange_rate().api_key == "from-env"


@pytest.mark.parametrize(
    ("job", "job_name"), [(CloudRunJobType.DBT, "dbt-job"), (CloudRunJobType.PYTHON, "python-job")]
)
def test_get_cloud_run_reads_the_job_name_for_each_job(tmp_path, monkeypatch, job, job_name):
    monkeypatch.setenv("GCP_PROJECT_ID", "test-project")
    path = tmp_path / "settings.yaml"
    cloud_run = {"dbt": {"job_name": "dbt-job"}, "python": {"job_name": "python-job"}}
    path.write_text(yaml.safe_dump({"gcp": {"region_name": "europe-west3", "cloud_run": cloud_run}}), encoding="utf-8")

    assert ConfigLoader(path).get_cloud_run(job).job_name == job_name
