# ==============================================================================
# STREAMFLIX - SILVER LAYER
# Cleansing and standardisation: trimmed text, one row per business key,
# and business rules applied to the subscribers table.
# ==============================================================================

from pyspark.sql.functions import col, lit, coalesce, trim

DEFAULT_PLAN = "Gratuit"  # a subscriber with no plan is on the free plan


def standardise_subscribers(df):
    """Business rules for the subscribers table."""
    return (
        df
        .withColumn("plan_abonnement", coalesce(trim(col("plan_abonnement")), lit(DEFAULT_PLAN)))
        .withColumn("est_premium", col("plan_abonnement") == lit("Premium"))
    )


def run_silver_transformation(spark, source_table, target_table, key_columns, rules=None):
    """
    Clean one Bronze table into Silver.

    key_columns: business key used for deduplication (e.g. ["user_id"]).
    rules:       optional function with table-specific business rules.
    """
    print(f"[SILVER] {source_table} -> {target_table}")

    df = spark.read.table(source_table).drop("ingestion_date", "source_file")

    # Trim every text column so joins and filters are not broken by stray spaces
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, trim(col(name)))

    # Rows without a key cannot be joined later: drop them and say how many
    missing_key = df.filter(" OR ".join(f"{k} IS NULL" for k in key_columns))
    dropped = missing_key.count()
    df = df.dropna(subset=key_columns)

    # One row per business key
    df = df.dropDuplicates(key_columns)

    if rules is not None:
        df = rules(df)

    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table))

    print(f"[SILVER] {target_table}: {df.count()} rows written, {dropped} rows without a key dropped")


# Example calls (see the README for the full run order):
# run_silver_transformation(spark, "bronze_users", "silver_users", ["user_id"], standardise_subscribers)
# run_silver_transformation(spark, "bronze_streams", "silver_streams", ["stream_id"])
