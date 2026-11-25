"""Download the Intel Berkeley Research Lab sensor dataset into ``data/raw/``."""

import kagglehub

from fleet_health_pipeline.common.config import Config

DATASET = "divyansh22/intel-berkeley-research-lab-sensor-data"


def get_dataset() -> None:
    """Download the latest dataset version to ``Config().raw_dir``, overwriting any copy."""
    kagglehub.dataset_download(
        handle=DATASET, output_dir=str(Config().raw_dir), force_download=True
    )


if __name__ == "__main__":
    get_dataset()
