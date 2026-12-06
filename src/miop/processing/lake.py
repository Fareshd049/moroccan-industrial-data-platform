"""Lake I/O helpers shared by Silver and Gold jobs (Delta or Parquet)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from miop.common.config import Settings, get_settings

REJECT_COL = "_reject_reason"


class MissingBronzeDataError(RuntimeError):
    """The Bronze dataset has no data yet (ingestion has not run)."""


def lake_format(settings: Settings | None = None) -> str:
    return "delta" if (settings or get_settings()).lake_use_delta else "parquet"


def layer_path(layer: str, name: str, settings: Settings | None = None) -> str:
    s = settings or get_settings()
    root = {"silver": s.lake.silver, "gold": s.lake.gold}[layer]
    return str(root / name)


def read_bronze(spark: SparkSession, source_system: str, dataset: str, settings: Settings | None = None) -> DataFrame:
    s = settings or get_settings()
    root = s.lake.bronze / source_system / dataset
    if not list(root.glob("ingestion_date=*/*.parquet")):
        raise MissingBronzeDataError(f"no Bronze data for {source_system}/{dataset} under {root}")
    return spark.read.option("basePath", str(root)).parquet(str(root / "ingestion_date=*"))


def write_table(
    df: DataFrame,
    layer: str,
    name: str,
    partition_by: list[str] | None = None,
    settings: Settings | None = None,
) -> str:
    """Full-refresh write (atomic with Delta: readers see the old or the new version).

    Always a *static* overwrite: the whole table is replaced, so partitions that no longer exist
    disappear. (Delta also rejects ``overwriteSchema`` combined with dynamic partition overwrite.)
    """
    fmt = lake_format(settings)
    path = layer_path(layer, name, settings)
    writer = df.write.format(fmt).mode("overwrite").option("partitionOverwriteMode", "static")
    if fmt == "delta":
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)
    return path


def read_table(spark: SparkSession, layer: str, name: str, settings: Settings | None = None) -> DataFrame:
    return spark.read.format(lake_format(settings)).load(layer_path(layer, name, settings))


def table_exists(layer: str, name: str, settings: Settings | None = None) -> bool:
    return Path(layer_path(layer, name, settings)).exists()


# --- transformation helpers ---------------------------------------------------


def clean_str(col: str | Column) -> Column:
    """Trim; empty string -> NULL."""
    c = F.trim(F.col(col) if isinstance(col, str) else col)
    return F.when(c == "", None).otherwise(c)


def to_decimal(col: str, scale: int = 2) -> Column:
    """Parse numbers written with a decimal point or a decimal comma ('45,30')."""
    return F.round(F.regexp_replace(clean_str(col), ",", ".").cast("double"), scale)


def latest_per_key(df: DataFrame, keys: list[str], order_desc: list[str]) -> DataFrame:
    """Keep the most recent version of each key (CDC / snapshot de-duplication)."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_desc])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def latest_snapshot(df: DataFrame) -> DataFrame:
    """For full-snapshot feeds (master data): keep only rows of the most recent batch."""
    last = df.agg(F.max("_ingested_at").alias("m")).collect()[0]["m"]
    return df.filter(F.col("_ingested_at") == F.lit(last))


def latest_delivery(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep, for each business key, only the rows of the most recent delivery (max ``_ingested_at``) containing it.

    A record re-delivered in a later file is a *new version* (e.g. a corrected work order): it supersedes the older
    one, which is dropped - not quarantined. Duplicates *within* one delivery are left for ``flag_duplicates``.
    """
    w = Window.partitionBy(*keys)
    return (
        df.withColumn("_latest_delivery", F.max("_ingested_at").over(w))
        .filter(F.col("_ingested_at") == F.col("_latest_delivery"))
        .drop("_latest_delivery")
    )


def flag_duplicates(df: DataFrame, keys: list[str], order: list[str], flag: str = "_dup_rank") -> DataFrame:
    """Rank rows sharing the same business key (1 = kept, >1 = duplicate)."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c) for c in order])
    return df.withColumn(flag, F.row_number().over(w))


def apply_rules(df: DataFrame, rules: list[tuple[str, Column]]) -> DataFrame:
    """Tag each row with the first failing rule (NULL = valid). NULL conditions count as 'pass'."""
    reason = F.coalesce(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules])
    return df.withColumn(REJECT_COL, reason)


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    return df.filter(F.col(REJECT_COL).isNull()).drop(REJECT_COL), df.filter(F.col(REJECT_COL).isNotNull())


def to_quarantine(rejects: DataFrame, dataset: str, key_col: str, raw_cols: list[str]) -> DataFrame:
    """Uniform quarantine record: reason + original raw values + lineage."""
    return rejects.select(
        F.lit(dataset).alias("dataset"),
        F.col(REJECT_COL).alias("reject_reason"),
        F.col(key_col).cast("string").alias("record_key"),
        F.to_json(F.struct(*[F.col(c) for c in raw_cols])).alias("raw_record"),
        F.col("_batch_id"),
        F.col("_ingested_at"),
        F.col("_source_name"),
        F.lit(datetime.now(UTC)).cast("timestamp").alias("quarantined_at"),
    )
