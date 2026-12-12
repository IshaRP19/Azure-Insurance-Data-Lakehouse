# Deploying to Azure (outline)

1. **Storage:** ADLS Gen2 account with a `lakehouse` container (hierarchical namespace on). Folders `landing/`, `_checkpoints/`, `_schemas/` are created on first run.
2. **Databricks:** workspace with Unity Catalog; connect the repo (Repos / Git folder). Run `databricks/00_setup.py` with your `catalog` and `storage_root`.
   Create the job from `databricks/workflows/daily_lakehouse_job.json` (fill in the notifications address).
3. **Control database:** Azure SQL database; run `adf/metadata/control_table.sql`.
4. **Key Vault:** store `sql-source-connection-string` and `sql-control-connection-string`; grant the factory's managed identity `get` on secrets.
5. **Data Factory:** create the linked services, datasets, pipeline and trigger from `adf/` (Git integration or `az datafactory`); replace the `<placeholders>`,
   including the Databricks job id in `pl_metadata_driven_ingest.json`. Grant the factory *Storage Blob Data Contributor* on the lake and access to the Databricks workspace.
6. **Synapse:** run `synapse/01_external_sources.sql` then `02_gold_views.sql` in a serverless database; grant the workspace identity *Storage Blob Data Reader*.
7. **Power BI:** connect to the serverless endpoint, import the `gold.vw_*` views and add the measures from `powerbi/measures.dax`.

No file in this repository contains a secret; every connection value is a placeholder or a Key Vault reference.
