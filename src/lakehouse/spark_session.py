"""Local SparkSession factory. On Databricks or Fabric, use the session provided there."""
from pyspark.sql import SparkSession


def get_spark(table_format: str = "delta", app_name: str = "banking-lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Invalid date strings become null instead of raising, so rules can catch them.
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    )
    if table_format == "delta":
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
