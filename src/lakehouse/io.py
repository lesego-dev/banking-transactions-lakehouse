"""Table read/write helpers so the format (Delta or Parquet) is set in one place."""
from pyspark.sql import DataFrame, SparkSession

from .config import Config


def write_table(df: DataFrame, cfg: Config, layer: str, name: str, mode: str = "overwrite") -> None:
    (
        df.write.format(cfg.table_format)
        .mode(mode)
        .option("overwriteSchema", "true")
        .save(cfg.table_path(layer, name))
    )


def read_table(spark: SparkSession, cfg: Config, layer: str, name: str) -> DataFrame:
    return spark.read.format(cfg.table_format).load(cfg.table_path(layer, name))
