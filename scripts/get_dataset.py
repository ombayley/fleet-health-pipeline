#!/usr/bin/env python3
"""
get_dataset.py
Author: O. Bayley
Description: Downloads the intel-berkeley-research-lab-sensor-data dataset to the data/raw/ directory.
"""
import kagglehub
from pathlib import Path

def get_dataset():
    """Simple fn to download the intel-berkeley-research-lab-sensor-data dataset to the data/raw/ directory."""
    # Realtive local path
    RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
    # Intel Berkley dataset
    ds = "divyansh22/intel-berkeley-research-lab-sensor-data"
    # Download latest version
    kagglehub.dataset_download(
        handle=ds,
        output_dir=str(RAW_DIR),
        force_download=True
    )

if __name__ == "__main__":
    get_dataset()
