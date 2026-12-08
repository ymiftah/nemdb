from pathlib import Path

import polars as pl

from nemdb.config import config
from nemdb.dnsp.dnsp import DNSPDataSource


def test_scan_inserts_missing_columns_across_year_partitions(tmp_path):
    config.cache_dir = tmp_path
    ds = DNSPDataSource("ZONE_SUBSTATION", ["network", "name", "rating"])
    frames = {
        2024: pl.DataFrame({"network": ["A"], "name": ["X"], "rating": [1.5]}),
        2025: pl.DataFrame({"network": ["A"], "name": ["Y"]}),
    }
    for year, frame in frames.items():
        partition = Path(ds.path) / f"year={year}"
        partition.mkdir()
        frame.write_parquet(partition / "data_0.parquet")

    result = ds.read().sort("year")
    assert result["name"].to_list() == ["X", "Y"]
    assert result["rating"].to_list() == [1.5, None]
