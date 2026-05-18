# ==============================================================================
# PROJET STREAMFLIX - COUCHE SILVER
# Objectif : Nettoyage, déduplication et standardisation (Data Quality)
# ==============================================================================

from pyspark.sql.functions import col, lit, coalesce, when

#j'appelle la machine run silver et branche le moteur, prend dans une source et cible cette table precise
def run_silver_transformation(spark, source_table, target_table):
    """
    Fonction principale pour nettoyer les données de Bronze vers Silver.
    """
    print(f"🚀 [START] Démarrage du pipeline de nettoyage Silver pour {target_table}...")
    
    # 1. Lecture de la donnée Bronze sécurisée
    #li la table en format delta et prend la table source
    print(f"📖 Lecture de la table source : {source_table}")
    df_bronze = spark.read.format("delta").table(source_table)
    
    # 2. Application des "Data Quality Patterns"
    # enleve les doublons, si vide dans la colonne plan abonnement met grastuit a la place et tous ce qui est premium sera dans la table est premium car vrai si non, non
    print("🧹 Nettoyage et standardisation en cours...")
    df_silver = df_bronze \
        .dropDuplicates() \
        .withColumn("plan_abonnement", coalesce(col("plan_abonnement"), lit("Gratuit"))) \
        .withColumn("est_premium", when(col("plan_abonnement") == "Premium", True).otherwise(False))
    
    # 3. Sauvegarde dans la couche Silver
    # une fois tous fais, met le fichier tranformner en delta, rremplace les donner par les nouvelle et sauvegarde en tant que cette table
    print(f"💾 Sauvegarde dans la table Delta Silver : {target_table}...")
    df_silver.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(target_table)
    
    print(f"✅ [SUCCESS] Transformation Silver terminée avec succès pour {target_table} !")