# Architecture

```mermaid
flowchart LR
  subgraph Sources
    PA[(Policy Admin DB)]
    CL[(Claims DB)]
    BL[(Billing DB)]
  end
  CT[(etl.ingestion_control<br/>Azure SQL)]
  subgraph ADF[Azure Data Factory]
    LK[Lookup control table] --> FE[ForEach table<br/>copy incremental by watermark]
  end
  PA & CL & BL --> FE
  CT --> LK
  FE --> LZ[(ADLS Gen2<br/>landing/)]
  subgraph DBX[Azure Databricks - Delta Lake]
    B[Bronze<br/>Auto Loader, all strings,<br/>+ lineage columns] --> S[Silver<br/>cast, validate, dedupe,<br/>MERGE]
    S -- rule violations --> Q[quarantine.*]
    S --> G[Gold<br/>fact tables + KPIs]
  end
  LZ --> B
  FE -- on success --> JOB{{Databricks Job}}
  G --> SY[Synapse serverless SQL<br/>views over Delta]
  SY --> PBI[Power BI]
```

## Layers

| Layer | Where | What happens | Code |
|---|---|---|---|
| Landing | ADLS `landing/<domain>/` | ADF writes one file per table per run (`policies_20260102.csv`) | `adf/` |
| Bronze | `insurance.bronze.*` | Auto Loader appends new files only; **all columns stay strings**; adds `_source_file`, `_source_system`, `_ingest_ts`; new columns are picked up automatically, misfits go to `_rescued_data` | `lakehouse/bronze.py`, `databricks/bronze/` |
| Silver | `insurance.silver.*` | trim / null tokens, type casting, validation rules, newest version per key, Delta `MERGE` upsert; failures go to `insurance.quarantine.*` | `lakehouse/silver.py`, `databricks/silver/` |
| Gold | `insurance.gold.*` | wide fact tables (`fact_claims`, `fact_billing`) and KPI aggregates | `lakehouse/gold.py`, `databricks/gold/` |
| Serving | Synapse serverless SQL, Power BI | views over the Gold Delta tables; DAX measures | `synapse/`, `powerbi/` |

## Design decisions

* **Bronze never rejects.** A bad value in a source file must not stop ingestion, so Bronze keeps everything as text. Typing and
  validation happen in Silver, where a bad row can be quarantined with its raw values and replayed after the source is fixed.
* **Idempotent upserts.** Silver `MERGE`s on the business key and only replaces a row when the incoming `updated_at` is not older, so a
  re-run or a late file cannot overwrite newer data.
* **Incremental everywhere.** ADF copies only rows past the stored watermark; Auto Loader reads only new files; Silver streams only new
  Bronze rows (`trigger(availableNow=True)`). Each run costs what the new data costs, with no always-on cluster.
* **One shared code base.** `lakehouse/` is plain PySpark. The notebooks are thin wrappers (widgets, table names, `run_silver_stream`), and the
  same functions run in the unit tests on a local Spark session.
* **Metadata-driven ingestion.** Onboarding a new source table is an `INSERT` into `etl.ingestion_control`; the pipeline itself does not change.
* **Secrets** live in Key Vault; the factory and Synapse use managed identities.

## What runs where

| Part | Verified here | Needs Azure to run |
|---|---|---|
| Synthetic data, Silver rules, Gold aggregates | yes: `pytest` (66+ tests, local Spark) | no |
| Auto Loader, Delta MERGE, `OPTIMIZE`, Jobs | no (syntax-checked only) | Databricks workspace |
| ADF pipeline / datasets / linked services | JSON validated | Data Factory, Azure SQL, ADLS |
| Synapse views, Power BI measures | no | Synapse workspace, Power BI |
