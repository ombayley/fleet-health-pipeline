"""Starter tests so CI has something to run. Replace with real tests."""

import dataclasses

import pytest

from fleet_health_pipeline.common.config import PROJECT_ROOT, Config


def test_paths_point_into_project() -> None:
    config = Config()
    assert config.data_dir == PROJECT_ROOT / "data"
    assert config.raw_dir == PROJECT_ROOT / "data" / "raw"
    assert config.lake_dir == PROJECT_ROOT / "data" / "lake"
    assert (PROJECT_ROOT / "pyproject.toml").is_file()


def test_config_is_immutable() -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        Config().seed = 0  # type: ignore[misc]  # deliberately mutating a frozen dataclass
