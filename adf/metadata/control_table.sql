-- Azure SQL (control database): metadata that drives the ingestion pipeline.
-- Adding a source table to the platform = inserting one row here. No pipeline change, no deployment.
CREATE SCHEMA etl;
GO

CREATE TABLE etl.ingestion_control (
    control_id        INT IDENTITY(1,1) PRIMARY KEY,
    domain            VARCHAR(30)   NOT NULL,           -- policy_admin | claims | billing
    source_system     VARCHAR(50)   NOT NULL,
    source_schema     VARCHAR(50)   NOT NULL,
    source_table      VARCHAR(100)  NOT NULL,
    load_type         VARCHAR(12)   NOT NULL CHECK (load_type IN ('INCREMENTAL', 'FULL')),
    watermark_column  VARCHAR(100)  NULL,               -- required for INCREMENTAL
    last_watermark    DATETIME2(3)  NOT NULL DEFAULT '1900-01-01',
    landing_folder    VARCHAR(200)  NOT NULL,           -- folder under landing/ in the lake
    file_prefix       VARCHAR(100)  NOT NULL,
    file_format       VARCHAR(10)   NOT NULL DEFAULT 'csv',
    is_active         BIT           NOT NULL DEFAULT 1,
    CONSTRAINT uq_ingestion_source UNIQUE (source_system, source_schema, source_table)
);
GO

CREATE TABLE etl.pipeline_run_log (
    run_id            VARCHAR(64)   NOT NULL,
    control_id        INT           NOT NULL REFERENCES etl.ingestion_control(control_id),
    rows_copied       BIGINT        NULL,
    new_watermark     DATETIME2(3)  NULL,
    status            VARCHAR(15)   NOT NULL,           -- SUCCEEDED | FAILED
    error_message     NVARCHAR(2000) NULL,
    logged_at         DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY (run_id, control_id)
);
GO

-- Called by the pipeline after a successful copy: moves the watermark forward and logs the run.
CREATE PROCEDURE etl.usp_update_watermark
    @control_id    INT,
    @new_watermark DATETIME2(3),
    @run_id        VARCHAR(64),
    @rows_copied   BIGINT
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRAN;
        UPDATE etl.ingestion_control
           SET last_watermark = @new_watermark
         WHERE control_id = @control_id
           AND @new_watermark > last_watermark;        -- never move the watermark backwards
        INSERT etl.pipeline_run_log (run_id, control_id, rows_copied, new_watermark, status)
        VALUES (@run_id, @control_id, @rows_copied, @new_watermark, 'SUCCEEDED');
    COMMIT;
END
GO

CREATE PROCEDURE etl.usp_log_failure
    @control_id INT, @run_id VARCHAR(64), @error_message NVARCHAR(2000)
AS
BEGIN
    SET NOCOUNT ON;
    INSERT etl.pipeline_run_log (run_id, control_id, status, error_message)
    VALUES (@run_id, @control_id, 'FAILED', LEFT(@error_message, 2000));
END
GO

-- Demo sources (the synthetic data uses these table names)
INSERT etl.ingestion_control
    (domain, source_system, source_schema, source_table, load_type, watermark_column, landing_folder, file_prefix, file_format)
VALUES
    ('policy_admin', 'PolicyAdminDB', 'dbo', 'customers', 'INCREMENTAL', 'updated_at', 'policy_admin', 'customers', 'csv'),
    ('policy_admin', 'PolicyAdminDB', 'dbo', 'policies',  'INCREMENTAL', 'updated_at', 'policy_admin', 'policies',  'csv'),
    ('claims',       'ClaimsDB',      'dbo', 'claims',    'INCREMENTAL', 'updated_at', 'claims',       'claims',    'json'),
    ('billing',      'BillingDB',     'dbo', 'invoices',  'INCREMENTAL', 'updated_at', 'billing',      'invoices',  'csv');
GO
