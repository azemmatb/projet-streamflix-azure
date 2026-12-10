# ==============================================================================
# STREAMFLIX - BRONZE LAYER
# Raw ingestion: land the source CSV files as Delta tables, unchanged,
# with ingestion metadata so every row can be traced back to its load.
# ==============================================================================

from pyspark.sql.functions import col, current_timestamp


def run_bronze_ingestion(spark, file_path, table_name):
    """Load one raw CSV file into a Bronze Delta table (full reload)."""
    print(f"[BRONZE] {file_path} -> {table_name}")

    # Bronze keeps the data as delivered: every column stays a string.
    # Types are enforced in Silver, so a badly formatted value never
    # makes the raw load fail and the original value is never lost.
    df_raw = (
        spark.read.format("csv")
        .option("header", "true")
        .load(file_path)
    )

    df_bronze = (
        df_raw
        .withColumn("ingestion_date", current_timestamp())
        .withColumn("source_file", col("_metadata.file_path"))
    )

    (df_bronze.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name))

    print(f"[BRONZE] {table_name}: {df_bronze.count()} rows loaded")
