import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "tests"), str(ROOT / "lakehouse")]
BASE = Path(os.environ.get("MERIDIAN_BASE", ROOT / "base"))   # a checkout of meridian-warehouse-tsql


@pytest.fixture(scope="session")
def base():
    if not (BASE / "data" / "raw").exists():
        pytest.fail(f"No checkout of meridian-warehouse-tsql in {BASE}. Set MERIDIAN_BASE.")
    return BASE


@pytest.fixture(scope="session")
def files(base, tmp_path_factory):
    """The two data folders side by side, the way they sit in the lakehouse."""
    root = tmp_path_factory.mktemp("files")
    for place in (base / "data", ROOT / "data"):
        for folder in [p for p in place.rglob("*") if p.is_dir() and any(p.glob("*.csv"))]:
            target = root / folder.relative_to(place)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.symlink_to(folder)
    return root


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.master("local[3]").config("spark.sql.shuffle.partitions", 2)
               .config("spark.ui.enabled", False).config("spark.databricks.delta.snapshotPartitions", 2).config("spark.driver.host", "localhost")
               .config("spark.driver.bindAddress", "127.0.0.1").config("spark.driver.memory", "2g")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
