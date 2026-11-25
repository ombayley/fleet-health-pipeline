"""Project configuration: paths, seeds and hyperparameters in one place."""

from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class Config:
    """Settings shared across the project.

    Attributes:
        data_dir: Root of the data folder.
        raw_dir: Downloaded source files; immutable.
        lake_dir: Bronze/silver parquet written by Spark.
        seed: Random seed for every source of randomness.
        max_moteid: Highest real mote id (the lab had motes 1-54).
        temperature_range: Plausible indoor temperature, deg C (inclusive).
        humidity_range: Plausible relative humidity, % (inclusive).
        voltage_range: Plausible battery voltage, V (inclusive).
        dropout_gap_s: Seconds without a reading before it counts as a dropout.
        zscore_window: Number of previous readings in the rolling temperature window.
        zscore_threshold: ``|z|`` above this flags a temperature outlier.
    """

    data_dir: Path = PROJECT_ROOT / "data"
    raw_dir: Path = PROJECT_ROOT / "data" / "raw"
    lake_dir: Path = PROJECT_ROOT / "data" / "lake"
    seed: int = 42
    max_moteid: int = 54
    temperature_range: tuple[float, float] = (-10.0, 60.0)
    humidity_range: tuple[float, float] = (0.0, 100.0)
    voltage_range: tuple[float, float] = (2.0, 3.5)
    dropout_gap_s: int = 300
    zscore_window: int = 20
    zscore_threshold: float = 3.0
    app_name: str = "fleet_health"
    log_dir: Path = PROJECT_ROOT / "logs"
