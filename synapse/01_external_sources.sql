-- Synapse SERVERLESS SQL pool: expose the Gold Delta tables to SQL users and Power BI without copying data.
-- Run once per environment in a database dedicated to the lakehouse (not master).
CREATE DATABASE insurance_gold;
GO
USE insurance_gold;
GO

CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<generate-a-strong-password-and-keep-it-in-key-vault>';
GO
-- Authenticate to the lake with the workspace managed identity (Storage Blob Data Reader on the storage account)
CREATE DATABASE SCOPED CREDENTIAL lake_msi WITH IDENTITY = 'Managed Identity';
GO
CREATE EXTERNAL DATA SOURCE lakehouse
    WITH (LOCATION = 'https://<storageaccount>.dfs.core.windows.net/lakehouse/', CREDENTIAL = lake_msi);
GO
CREATE SCHEMA gold;
GO
