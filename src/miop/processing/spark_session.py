"""SparkSession factory (local mode, Delta Lake optional).

Inside the Airflow image the Delta and PostgreSQL JDBC jars are pre-downloaded
in ``$SPARK_EXTRA_JARS_DIR``; elsewhere (CI) ``configure_spark_with_delta_pip``
resolves them from Maven.
"""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

from miop.common.config import get_settings
from miop.common.logging import get_logger

log = get_logger(__name__)


def get_spark(app_name: str = "miop") -> SparkSession:
    settings = get_settings()
    # scratch space lives inside the project's data dir (D:, bind-mounted in Docker), never in the OS temp dir
    tmp = settings.lake.root / "_tmp" / "spark"
    for sub in ("local", "warehouse", "ivy", "java"):
        (tmp / sub).mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", str(settings.spark_shuffle_partitions))
        # every timestamp is stored in UTC; local Moroccan time is converted explicitly
        .config("spark.sql.session.timeZone", "UTC")
        # JDBC converts java.sql.Timestamp with the JVM zone: pin it to UTC as well
        .config("spark.driver.extraJavaOptions", f"-Duser.timezone=UTC -Djava.io.tmpdir={tmp / 'java'}")
        .config("spark.local.dir", str(tmp / "local"))
        .config("spark.sql.warehouse.dir", str(tmp / "warehouse"))
        .config("spark.jars.ivy", str(tmp / "ivy"))
        # unparseable dates become NULL (and are quarantined) instead of raising
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        # lake tables are full refreshes: never dynamic partition overwrite (see lake.write_table)
        .config("spark.sql.sources.partitionOverwriteMode", "static")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
    )
    jars_dir = os.getenv("SPARK_EXTRA_JARS_DIR")
    jars = sorted(str(p) for p in Path(jars_dir).glob("*.jar")) if jars_dir and Path(jars_dir).exists() else []
    if jars:
        builder = builder.config("spark.jars", ",".join(jars))
    if settings.lake_use_delta:
        builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        if not any("delta-spark" in j for j in jars):
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder, extra_packages=["org.postgresql:postgresql:42.7.4"])
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    log.info(
        "spark session ready",
        extra={"fields": {"version": spark.version, "delta": settings.lake_use_delta, "jars": len(jars)}},
    )
    return spark
