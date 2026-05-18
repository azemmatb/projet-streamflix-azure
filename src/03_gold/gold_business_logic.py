# ==============================================================================
# PROJET STREAMFLIX - COUCHE GOLD
# Objectif : Jointures, Agrégations et KPIs métier (Prêt pour Power BI)
# ==============================================================================

from pyspark.sql.functions import col, count

def run_gold_aggregation(spark, users_silver_table, streams_silver_table, target_table):
    """
    Fonction principale pour générer la table Gold des KPIs.
    """
    print(f"🚀 [START] Démarrage de l'agrégation Gold pour {target_table}...")
    
    # 1. Lecture des données propres (Silver)
    # pour df_users lit la table user silver table en format delta et de meme pour df streams mais cette fois pour la table streams_silver_table
    print("📖 Lecture des tables Silver...")
    df_users = spark.read.format("delta").table(users_silver_table)
    df_streams = spark.read.format("delta").table(streams_silver_table)
    
    # 2. Le "Jointure Pattern" : Croisement des données
    # je veux que df stream soit lie avec df user lie les par la cle primaire qui est user_id et faire une simple jointure inner
    print("🔗 Croisement des données (Jointure)...")
    df_joined = df_streams.join(
        df_users,
        df_streams["user_id"] == df_users["user_id"],
        "inner"
    )
    
    # 3. Agrégation : Calcul du nombre de visionnages par type d'abonnement
    print("📊 Calcul des agrégations métier...")
    df_gold = df_joined \
        .groupBy("plan_abonnement") \
        .agg(count("stream_id").alias("total_visionnages"))
    
    # 4. Sauvegarde dans la couche Gold
    print(f"💾 Sauvegarde dans la table Delta Gold : {target_table}...")
    df_gold.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(target_table)
    
    print(f"✅ [SUCCESS] Modélisation Gold terminée avec succès pour {target_table} !")