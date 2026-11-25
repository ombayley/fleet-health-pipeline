#!/usr/bin/env python3
"""Simple script to visualise N motes over the recorded time period.

Author: O. Bayley
"""

from matplotlib import pyplot as plt
from pyspark.sql import functions as F

from fleet_health_pipeline.common.config import Config
from fleet_health_pipeline.common.session import get_session
from fleet_health_pipeline.to_postgres import read_silver

CHANNELS = ["temperature", "humidity", "light", "voltage"]
N_MOTES = 5


def main() -> None:
    """Save a 2x2 plot of each channel over time for the first ``N_MOTES`` motes."""
    spark = get_session()
    df = read_silver(spark)
    out_dir = Config().data_dir / "plots"
    out_dir.mkdir(parents=True, exist_ok=True)

    motes = [
        r.moteid for r in df.select("moteid").distinct().orderBy("moteid").limit(N_MOTES).collect()
    ]

    for mote in motes:
        rows = (
            df.filter(F.col("moteid") == mote)
            .select("timestamp", *CHANNELS)
            .orderBy("timestamp")
            .collect()
        )
        times = [r.timestamp for r in rows]

        fig, axes = plt.subplots(2, 2, figsize=(12, 7), sharex=True)
        for ax, channel in zip(axes.flat, CHANNELS, strict=True):
            # dots, not lines: a line would join across dropouts and hide the gaps
            ax.plot(times, [r[channel] for r in rows], ".", markersize=1)
            ax.set_title(channel)
        fig.suptitle(f"Mote {mote}")
        fig.autofmt_xdate()
        fig.savefig(out_dir / f"mote_{mote}.png", dpi=120)
        plt.close(fig)  # free memory; otherwise every figure stays open

    spark.stop()


if __name__ == "__main__":
    main()
