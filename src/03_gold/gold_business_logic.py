# ==============================================================================
# STREAMFLIX - GOLD LAYER
# Business KPIs for Power BI: viewing activity per subscription plan.
# ==============================================================================

from pyspark.sql.functions import count, countDistinct


def run_gold_aggregation(spark, users_silver_table, streams_silver_table, target_table):
    """Build the Gold KPI table: streams and active viewers per plan."""
    print(f"[GOLD] building {target_table}")

    df_users = spark.read.table(users_silver_table).select("user_id", "plan_abonnement")
    df_streams = spark.read.table(streams_silver_table)

    # Joining on the column name (not on two expressions) keeps a single user_id column.
    # Inner join: a stream must belong to a known subscriber to be counted.
    df_joined = df_streams.join(df_users, on="user_id", how="inner")

    orphan_streams = df_streams.count() - df_joined.count()

    df_gold = (
        df_joined
        .groupBy("plan_abonnement")
        .agg(
            count("stream_id").alias("total_visionnages"),
            countDistinct("user_id").alias("spectateurs_actifs"),
        )
    )

    (df_gold.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table))

    print(
        f"[GOLD] {target_table}: {df_gold.count()} plans, "
        f"{orphan_streams} streams without a known subscriber excluded"
    )
