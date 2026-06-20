-- ============================================================
-- DDL for inbound-outbound-refresh logging tables
-- Target: outbound DB (S1), dbo schema
-- Run once before first use.
-- ============================================================

-- ------------------------------------------------------------
-- Job_Run: one row per CLI invocation
-- ------------------------------------------------------------
IF OBJECT_ID('dbo.Job_Run', 'U') IS NULL
CREATE TABLE dbo.Job_Run (
    job_id          INT             NOT NULL IDENTITY(1,1) PRIMARY KEY,
    app_name        NVARCHAR(100)   NOT NULL,
    app_version     NVARCHAR(20)    NOT NULL,
    trigger_type    NVARCHAR(50)    NOT NULL DEFAULT 'manual',
    requested_by    NVARCHAR(200)   NULL,
    command_args    NVARCHAR(1000)  NULL,
    host_name       NVARCHAR(200)   NULL,
    status          NVARCHAR(20)    NOT NULL DEFAULT 'Running',
    started_at      DATETIME2       NOT NULL DEFAULT SYSDATETIME(),
    ended_at        DATETIME2       NULL,
    duration_ms     BIGINT          NULL,
    tables_total    INT             NULL,
    tables_success  INT             NULL,
    tables_failed   INT             NULL,
    tables_skipped  INT             NULL,
    rows_total      BIGINT          NULL,
    error_message   NVARCHAR(2000)  NULL
);
GO

-- ------------------------------------------------------------
-- Job_Run_Detail: one row per table per run
-- ------------------------------------------------------------
IF OBJECT_ID('dbo.Job_Run_Detail', 'U') IS NULL
CREATE TABLE dbo.Job_Run_Detail (
    detail_id           INT             NOT NULL IDENTITY(1,1) PRIMARY KEY,
    job_id              INT             NOT NULL
        CONSTRAINT FK_Detail_Job REFERENCES dbo.Job_Run(job_id),
    table_name          NVARCHAR(200)   NOT NULL,
    refresh_type        NVARCHAR(20)    NOT NULL,
    status              NVARCHAR(20)    NOT NULL DEFAULT 'Running',
    started_at          DATETIME2       NOT NULL DEFAULT SYSDATETIME(),
    ended_at            DATETIME2       NULL,
    duration_ms         BIGINT          NULL,
    source_row_count    BIGINT          NULL,
    dest_row_count      BIGINT          NULL,
    rows_inserted       BIGINT          NULL,
    rows_updated        BIGINT          NULL,
    rows_deleted        BIGINT          NULL,
    watermark_from      NVARCHAR(100)   NULL,
    watermark_to        NVARCHAR(100)   NULL,
    error_message       NVARCHAR(2000)  NULL,
    error_stack_trace   NVARCHAR(MAX)   NULL,
    attempt_number      INT             NOT NULL DEFAULT 1
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_Detail_JobId' AND object_id = OBJECT_ID('dbo.Job_Run_Detail'))
    CREATE INDEX IX_Detail_JobId ON dbo.Job_Run_Detail (job_id);
GO

-- ------------------------------------------------------------
-- App_Log: structured log sink (best-effort)
-- ------------------------------------------------------------
IF OBJECT_ID('dbo.App_Log', 'U') IS NULL
CREATE TABLE dbo.App_Log (
    log_id      BIGINT          NOT NULL IDENTITY(1,1) PRIMARY KEY,
    job_id      INT             NULL,
    detail_id   INT             NULL,
    level       NVARCHAR(10)    NOT NULL,
    logger_name NVARCHAR(200)   NOT NULL,
    message     NVARCHAR(MAX)   NOT NULL,
    created_at  DATETIME2       NOT NULL DEFAULT SYSDATETIME()
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_AppLog_CreatedAt' AND object_id = OBJECT_ID('dbo.App_Log'))
    CREATE INDEX IX_AppLog_CreatedAt ON dbo.App_Log (created_at);
GO

-- ------------------------------------------------------------
-- Incremental_Watermark: last-seen value per table
-- ------------------------------------------------------------
IF OBJECT_ID('dbo.Incremental_Watermark', 'U') IS NULL
CREATE TABLE dbo.Incremental_Watermark (
    table_name      NVARCHAR(200)   NOT NULL PRIMARY KEY,
    last_watermark  NVARCHAR(100)   NOT NULL,
    last_job_id     INT             NULL,
    last_run_at     DATETIME2       NOT NULL DEFAULT SYSDATETIME(),
    created_at      DATETIME2       NOT NULL DEFAULT SYSDATETIME(),
    updated_at      DATETIME2       NOT NULL DEFAULT SYSDATETIME()
);
GO
