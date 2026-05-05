from pyspark.sql.functions import current_timestamp

def run_bronze_ingestion(spark, file_path, table_name):
    """
    Fonction principale pour exécuter l'ingestion de la couche Bronze.
    """
    print(f"🚀 [START] Démarrage de l'ingestion vers la table {table_name}...")
    
    # 1. Lire les données brutes (Exemple avec un fichier CSV)
    print(f"📖 Lecture du fichier source : {file_path}")
    df_raw = spark.read.format("csv") \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .load(file_path)
    
    # 2. Ajouter la colonne de métadonnées (date d'ingestion)
    print("⏳ Ajout de la colonne de métadonnées 'ingestion_date'...")
    df_bronze = df_raw.withColumn("ingestion_date", current_timestamp())
    
    # 3. Sauvegarder en format Delta (Le fameux Delta Save Pattern)
    print(f"💾 Sauvegarde dans la table Delta : {table_name}...")
    df_bronze.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(table_name)
    
    print(f"✅ [SUCCESS] Ingestion Bronze terminée avec succès pour {table_name} !")