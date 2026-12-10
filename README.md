# 🎬 Streamflix – End-to-End Medallion Architecture (Microsoft Fabric)

**Design of a complete data platform for a (fictional) video-on-demand service.** This project shows how to combine batch and real-time data in a strict medallion architecture on Microsoft Fabric.

## ⚙️ Tech stack
* **Platform:** Microsoft Fabric, OneLake
* **Languages:** PySpark, SQL
* **Storage:** Delta Lake (Parquet)
* **Real time:** Eventstream
* **Orchestration:** Fabric Data Pipelines, Outlook alerts
* **Reporting:** Power BI (Direct Lake mode)

---

## 🗺️ Architecture overview

```mermaid
flowchart LR
    S1["CSV files<br/>subscribers, streams"] --> BR
    S2["User click events"] --> ES["Eventstream"] --> BR
    BR[("🥉 Bronze<br/>raw data")] -- "PySpark<br/>cleansing & dedup" --> SV[("🥈 Silver<br/>Delta")]
    SV -- "PySpark<br/>joins & KPIs" --> GD[("🥇 Gold<br/>Delta")]
    GD -- "Direct Lake" --> PB["Power BI<br/>dashboard"]
    PL{{"Master Data Pipeline"}} -. "orchestrates" .-> BR
    PL -. "success / failure" .-> AL["📧 Outlook alert"]
```

## 🏗️ Medallion layers

The pipeline follows the **medallion architecture** to guarantee data quality:

1. **🥉 Bronze layer (raw):** CSV files (subscribers, streams) landed as Delta tables exactly as delivered, plus `ingestion_date` and `source_file` for traceability. Real-time click events arrive through Eventstream.
2. **🥈 Silver layer (cleansed):** one reusable PySpark function trims text, drops rows without a business key (and reports how many), deduplicates on that key, then applies table-specific rules (for subscribers: missing plan → `Gratuit`, `est_premium` flag).
3. **🥇 Gold layer (curated):** streams joined to subscribers, then KPIs per plan: total streams and distinct active viewers. Streams without a known subscriber are excluded and counted.

📁 Code by layer in [`/src`](src): `01_bronze`, `02_silver`, `03_gold`

**Run order** (one notebook activity per step in the master pipeline):

```python
run_bronze_ingestion(spark, "Files/data/users.csv.txt", "bronze_users")
run_bronze_ingestion(spark, "Files/data/streams.csv", "bronze_streams")
run_silver_transformation(spark, "bronze_users", "silver_users", ["user_id"], standardise_subscribers)
run_silver_transformation(spark, "bronze_streams", "silver_streams", ["stream_id"])
run_gold_aggregation(spark, "silver_users", "silver_streams", "gold_kpi_visionnages")
```

---

## 🚀 Key features

### 1. PySpark transformations
One function per layer, reused for each table, with a short report of rows loaded, dropped or excluded at every step.
*(Master pipeline run and Silver result:)*
<img width="1720" height="1269" alt="Master pipeline and Silver result" src="https://github.com/user-attachments/assets/c69753be-bd7c-4153-87f2-064df47d8fe0" />

### 2. Real-time ingestion (streaming)
Continuous capture of events (user clicks) directly into the Bronze layer.
*(Eventstream:)*
<img width="1717" height="1307" alt="Eventstream" src="https://github.com/user-attachments/assets/553f120f-9000-47b4-9b83-96988c5de853" />

### 3. Orchestration & alerts
End-to-end pipeline automation, with an email notification on success or failure (production-style alerting).
*(Data pipeline:)*
<img width="1719" height="1241" alt="Data pipeline" src="https://github.com/user-attachments/assets/9a2f7608-3b88-42e2-aae1-b38ca84fc3ca" />

### 4. Semantic layer (Direct Lake)
KPIs served in Power BI with Direct Lake mode: fast reports with no data duplication.
*(Dashboard:)*
<img width="1716" height="1261" alt="Power BI dashboard" src="https://github.com/user-attachments/assets/492dbacc-6bda-49ec-83b7-395577e23589" />

---

## 🚧 Limitations & next steps

- **Full reloads:** each run overwrites every table. Next: incremental loads with a Delta `MERGE`.
- **Types:** Silver standardises text but does not cast every column yet. Next: an explicit schema per table.
- **Streaming:** the Eventstream lands raw click events in Bronze; they are not used in the Gold KPIs yet.
