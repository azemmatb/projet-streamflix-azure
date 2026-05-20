# 🎬 Streamflix : Architecture Medallion End-to-End (Microsoft Fabric)

**Conception d'une usine de données complète pour une plateforme de VOD.** Ce projet démontre l'intégration de données hybrides (Batch & Temps Réel) via une architecture Medallion stricte sur l'écosystème Microsoft Fabric.

## ⚙️ Stack Technologique
* **Plateforme :** Microsoft Fabric, OneLake
* **Langages :** PySpark, SQL
* **Stockage :** Delta Lake (Parquet)
* **Temps Réel :** Eventstream
* **Orchestration :** Fabric Data Pipelines, Outlook Alerting
* **Exposition :** Power BI (Mode Direct Lake)

---

## 🏗️ Architecture du Projet

Le pipeline suit la norme **Medallion Architecture** pour garantir la qualité et la sécurité des données :

1. **🥉 Couche Bronze (Raw) :** Ingestion brute des fichiers CSV (Abonnés, Streams) et capture du trafic en temps réel via Eventstream.
2. **🥈 Couche Silver (Cleansed) :** Nettoyage et typage avec PySpark (gestion des valeurs nulles avec `COALESCE`, déduplication, standardisation).
3. **🥇 Couche Gold (Curated) :** Modélisation pour l'analyse métier (Jointures, agrégations, calculs de KPI de visionnage).

---

## 🚀 Fonctionnalités Clés & Preuves de Concept

### 1. Transformations PySpark Avancées
Orchestration modulaire du code et nettoyage rigoureux des données (remplacement des valeurs manquantes et typage).
*(Aperçu de l'exécution du Pipeline Master et du résultat Silver :)*
<img width="1720" height="1269" alt="image" src="https://github.com/user-attachments/assets/c69753be-bd7c-4153-87f2-064df47d8fe0" />

### 2. Ingestion en Temps Réel (Streaming)
Capture continue des événements (clics utilisateurs) directement dans la couche Bronze.
*(Aperçu de l'Eventstream :)*
<img width="1717" height="1307" alt="image" src="https://github.com/user-attachments/assets/553f120f-9000-47b4-9b83-96988c5de853" />


### 3. Orchestration et Alertes
Automatisation complète du pipeline de bout en bout, incluant un système de notification par email en cas de succès ou d'échec (Alerting de production).
*(Aperçu du Data Pipeline :)*
<img width="1719" height="1241" alt="image" src="https://github.com/user-attachments/assets/9a2f7608-3b88-42e2-aae1-b38ca84fc3ca" />


### 4. Exposition Sémantique (Direct Lake)
Restitution des KPI en mode Direct Lake sur Power BI : performances maximales sans aucune duplication de la donnée.
*(Aperçu du Dashboard :)*
<img width="1716" height="1261" alt="image" src="https://github.com/user-attachments/assets/492dbacc-6bda-49ec-83b7-395577e23589" />

