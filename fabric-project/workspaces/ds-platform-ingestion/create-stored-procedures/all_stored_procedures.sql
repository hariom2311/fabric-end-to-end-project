-- =============================================================================
-- All Stored Procedures — ds-platform-ingestion
-- Database: sqldb_plt (SQL Database in Microsoft Fabric)
-- Schema:   dbo
-- Run:      Execute against sqldb_plt in order (1 through 7).
--           All use CREATE OR ALTER — safe to re-run on an existing database.
-- =============================================================================

-- =============================================================================
-- 1. usp_ops_open_batch
--    Opens a new batch record in ctl_batch with RUNNING status.
--    Called by pipelines (pl_brz_ingest_sp, pl_brz_ingest_pro) before loading.
--    Safe to call twice with the same batch_id (idempotent).
-- =============================================================================
CREATE OR ALTER PROCEDURE [dbo].[usp_ops_open_batch]
    @batch_id       UNIQUEIDENTIFIER,
    @pipeline_name  VARCHAR (200),
    @trigger_type   VARCHAR (20),
    @start_ts       DATETIME2 (0),
    @load_group     VARCHAR (200)    = NULL,
    @correlation_id UNIQUEIDENTIFIER = NULL,
    @domain_code    VARCHAR (10)     = 'plt',
    @layer          VARCHAR (10)     = 'brz',
    @updated_by     VARCHAR (128)    = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF EXISTS (SELECT 1 FROM [dbo].[ctl_batch] WHERE [batch_id] = @batch_id)
        RETURN;

    DECLARE @retry_id UNIQUEIDENTIFIER =
        (SELECT TOP (1) CASE WHEN [status] = 'FAILED' THEN [batch_id] END
         FROM   [dbo].[ctl_batch]
         WHERE  [pipeline_name] = @pipeline_name AND [start_ts] <= @start_ts
         ORDER BY [start_ts] DESC, [ingested_ts] DESC);

    INSERT INTO [dbo].[ctl_batch]
            ([batch_id], [domain_code], [layer], [correlation_id], [pipeline_name], [load_group], [trigger_type],
             [start_ts], [end_ts], [status], [retry_id], [error_summary], [ingested_ts], [updated_by])
        VALUES
            (@batch_id, @domain_code, @layer, @correlation_id, @pipeline_name, NULLIF(@load_group, ''), @trigger_type,
             @start_ts, NULL, 'RUNNING', @retry_id, NULL, CONVERT (DATETIME2 (0), SYSUTCDATETIME()),
             COALESCE(@updated_by, @pipeline_name));
END
GO

-- =============================================================================
-- 2. usp_ops_close_batch
--    Closes a batch. Sets status to COMMITTED (all tables succeeded) or
--    FAILED (with error summary). Raises error if any table failed.
--    Called by pipelines after all table loads complete.
-- =============================================================================
CREATE OR ALTER PROCEDURE [dbo].[usp_ops_close_batch]
    @batch_id        UNIQUEIDENTIFIER,
    @expected_tables INT           = NULL,
    @updated_by      VARCHAR (128) = 'pl_brz_ingest_d365'
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @failed VARCHAR (2000) =
        (SELECT STRING_AGG(CONVERT (VARCHAR (MAX), [object]), ', ')
         FROM   [dbo].[ctl_run_log]
         WHERE  [batch_id] = @batch_id AND [status] = 'FAILED');
    DECLARE @logged INT = (SELECT COUNT(*) FROM [dbo].[ctl_run_log] WHERE [batch_id] = @batch_id);
    DECLARE @msg NVARCHAR (2048) =
        CASE
            WHEN @failed IS NOT NULL THEN CONCAT('Failed tables: ', @failed)
            WHEN @expected_tables IS NOT NULL AND @logged < @expected_tables
                THEN CONCAT('Only ', @logged, ' of ', @expected_tables, ' tables were logged')
        END;

    UPDATE [dbo].[ctl_batch]
    SET    [end_ts]        = CONVERT (DATETIME2 (0), SYSUTCDATETIME()),
           [status]        = CASE WHEN @msg IS NULL THEN 'COMMITTED' ELSE 'FAILED' END,
           [error_summary] = LEFT(@msg, 2000),
           [ingested_ts]   = CONVERT (DATETIME2 (0), SYSUTCDATETIME()),
           [updated_by]    = @updated_by
    WHERE  [batch_id] = @batch_id;

    IF @msg IS NOT NULL
        THROW 50001, @msg, 1;
END
GO

-- =============================================================================
-- 3. usp_ops_log_run
--    Logs one table's run result into ctl_run_log.
--    Optionally advances watermark in ctl_watermark (when @move_watermark = 1).
--    Logs quarantine records to ctl_quarantine_log for failed DQ checks.
--    Called per table by nb_brz_ingest_sp / nb_brz_ingest_pro notebooks.
-- =============================================================================
CREATE OR ALTER PROCEDURE [dbo].[usp_ops_log_run]
    @batch_id         UNIQUEIDENTIFIER,
    @domain_code      VARCHAR (10),
    @object           VARCHAR (200),
    @status           VARCHAR (20),
    @layer            VARCHAR (10)   = 'brz',
    @rows_read        BIGINT         = NULL,
    @rows_written     BIGINT         = NULL,
    @watermark_from   VARCHAR (19)   = NULL,
    @watermark_to     VARCHAR (19)   = NULL,
    @error_detail     VARCHAR (MAX)  = NULL,
    @move_watermark   BIT            = 0,
    @updated_by       VARCHAR (128)  = 'pl_brz_ingest_d365',
    @rows_quarantined BIGINT         = NULL,
    @quarantine_table VARCHAR (200)  = NULL,
    @dq_failed        NVARCHAR (MAX) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @wm_from DATETIME2 (0) = CONVERT (DATETIME2 (0), NULLIF(@watermark_from, ''));
    DECLARE @wm_to   DATETIME2 (0) = CONVERT (DATETIME2 (0), NULLIF(@watermark_to, ''));
    DECLARE @now     DATETIME2 (0) = CONVERT (DATETIME2 (0), SYSUTCDATETIME());

    INSERT INTO [dbo].[ctl_run_log]
        ([batch_id], [domain_code], [object], [layer], [rows_read], [rows_written], [rows_quarantined],
         [watermark_from], [watermark_to], [status], [error_detail], [ingested_ts], [updated_by])
    VALUES
        (@batch_id, @domain_code, @object, @layer, @rows_read, @rows_written, @rows_quarantined,
         @wm_from, @wm_to, @status, NULLIF(@error_detail, ''), @now, @updated_by);

    IF NULLIF(@quarantine_table, '') IS NOT NULL AND ISJSON(@dq_failed) = 1
        INSERT INTO [dbo].[ctl_quarantine_log]
            ([batch_id], [domain_code], [layer], [object], [rule_id], [quarantine_table], [row_count], [ingested_ts], [updated_by])
        SELECT @batch_id, @domain_code, @layer, @object, LEFT(j.[key], 100), @quarantine_table,
               CONVERT (BIGINT, j.[value]), @now, @updated_by
        FROM   OPENJSON(@dq_failed) AS j
        WHERE  TRY_CONVERT (BIGINT, j.[value]) > 0;

    IF @status = 'SUCCEEDED' AND @move_watermark = 1 AND @wm_to IS NOT NULL
    BEGIN
        UPDATE [dbo].[ctl_watermark]
        SET    [watermark_value]         = @wm_to,
               [last_committed_batch_id] = @batch_id,
               [ingested_ts]             = @now,
               [updated_by]              = @updated_by
        WHERE  [domain_code] = @domain_code AND [object] = @object AND [layer] = @layer;

        IF @@ROWCOUNT = 0
            INSERT INTO [dbo].[ctl_watermark]
                ([domain_code], [object], [layer], [watermark_value], [last_committed_batch_id], [ingested_ts], [updated_by])
            VALUES
                (@domain_code, @object, @layer, @wm_to, @batch_id, @now, @updated_by);
    END
END
GO

-- =============================================================================
-- 4. usp_ops_get_slv_metadata
--    Returns JSON metadata for a silver target table including:
--    target definition, column mappings, input dependencies, DQ rules,
--    and current watermark value.
--    Called by nb_slv_* and nb_gld_* notebooks via pipeline Lookup activity.
-- =============================================================================
CREATE OR ALTER PROCEDURE [dbo].[usp_ops_get_slv_metadata]
    @domain_code  VARCHAR (10),
    @target_table VARCHAR (200)
AS
BEGIN
    SET NOCOUNT ON;

    IF NOT EXISTS (SELECT 1 FROM [dbo].[ctl_target_object]
                   WHERE [domain_code] = @domain_code AND [layer] = 'slv' AND [target_table] = @target_table)
        THROW 50002, 'usp_ops_get_slv_metadata: target not in ctl_target_object (layer slv)', 1;

    SELECT (
        SELECT
            JSON_QUERY((SELECT t.[load_pattern], t.[business_key]
                        FROM   [dbo].[ctl_target_object] t
                        WHERE  t.[domain_code] = @domain_code AND t.[layer] = 'slv' AND t.[target_table] = @target_table
                        FOR JSON PATH, WITHOUT_ARRAY_WRAPPER)) AS [target],
            JSON_QUERY(COALESCE((SELECT m.[source_column], m.[target_column], m.[data_type]
                                 FROM   [dbo].[ctl_column_mapping] m
                                 WHERE  m.[domain_code] = @domain_code AND m.[target_table] = @target_table
                                 ORDER  BY m.[target_column]
                                 FOR JSON PATH, INCLUDE_NULL_VALUES), '[]')) AS [columns],
            JSON_QUERY(COALESCE((SELECT d.[input_table],
                                        COALESCE(r.[key_columns], 'recid,dataareaid') AS [key_columns]
                                 FROM   [dbo].[ctl_object_dependency] d
                                 LEFT   JOIN [dbo].[ctl_source_registry] r ON r.[target_bronze_table] = d.[input_table]
                                 WHERE  d.[domain_code] = @domain_code AND d.[target_table] = @target_table
                                   AND  d.[input_table] LIKE '%.%'
                                 ORDER  BY d.[input_table]
                                 FOR JSON PATH), '[]')) AS [inputs],
            JSON_QUERY(COALESCE((SELECT q.[rule_id], q.[rule_expression], q.[severity],
                                        CAST(q.[is_active] AS BIT) AS [is_active]
                                 FROM   [dbo].[ctl_dq_rules] q
                                 WHERE  q.[domain_code] = @domain_code AND q.[target_table] = @target_table
                                   AND  q.[is_active] = 1 AND q.[rule_expression] IS NOT NULL
                                 ORDER  BY q.[rule_id]
                                 FOR JSON PATH), '[]')) AS [dq_rules],
            JSON_QUERY(COALESCE((SELECT g.[rule_id], o.[severity], CAST(o.[is_active] AS BIT) AS [is_active]
                                 FROM   [dbo].[ctl_dq_rules] g
                                 CROSS  APPLY (SELECT TOP 1 x.[severity], x.[is_active]
                                               FROM   [dbo].[ctl_dq_rules] x
                                               WHERE  x.[rule_id] = g.[rule_id] AND x.[rule_expression] IS NULL
                                                 AND  (   (x.[domain_code] = @domain_code AND x.[target_table] = @target_table)
                                                       OR (x.[domain_code] = @domain_code AND x.[target_table] = '*')
                                                       OR (x.[domain_code] = 'plt'        AND x.[target_table] = '*'))
                                               ORDER  BY CASE WHEN x.[target_table] = @target_table THEN 0
                                                              WHEN x.[domain_code]  = @domain_code  THEN 1
                                                              ELSE 2 END) o
                                 WHERE  g.[domain_code] = 'plt' AND g.[target_table] = '*' AND g.[rule_expression] IS NULL
                                 ORDER  BY g.[rule_id]
                                 FOR JSON PATH), '[]')) AS [dq_generic],
            JSON_QUERY((SELECT CONVERT (VARCHAR (19), w.[watermark_value], 120) AS [value],
                               CONVERT (VARCHAR (19), w.[ingested_ts], 120)     AS [last_run_ts]
                        FROM   [dbo].[ctl_watermark] w
                        WHERE  w.[domain_code] = @domain_code AND w.[layer] = 'slv' AND w.[object] = @target_table
                        FOR JSON PATH, WITHOUT_ARRAY_WRAPPER)) AS [watermark]
        FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
    ) AS [metadata];
END
GO

-- =============================================================================
-- 5. usp_ops_get_recon_rules
--    Returns reconciliation rules for a domain.
--    Generates implicit landing->bronze rules for every active bronze table
--    and returns configured rules from ctl_recon_rule.
--    Called by pl_ops_reconcile pipeline (Lookup activity).
--    @mode: 'day_end' (default) or 'per_run' (requires @correlation_id)
-- =============================================================================
CREATE OR ALTER PROCEDURE [dbo].[usp_ops_get_recon_rules]
    @domain_code    VARCHAR (10),
    @mode           VARCHAR (10)     = 'day_end',
    @correlation_id UNIQUEIDENTIFIER = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @mode NOT IN ('per_run', 'day_end')
        THROW 50211, 'usp_ops_get_recon_rules: @mode must be per_run or day_end', 1;
    IF @mode = 'per_run' AND @correlation_id IS NULL
        THROW 50212, 'usp_ops_get_recon_rules: per_run needs @correlation_id', 1;

    DECLARE @ran TABLE ([layer] VARCHAR (10), [object] VARCHAR (200), [watermark_from] DATETIME2 (0), [watermark_to] DATETIME2 (0));
    IF @mode = 'per_run'
        INSERT INTO @ran
        SELECT l.[layer], l.[object], MIN(l.[watermark_from]), MAX(l.[watermark_to])
        FROM   [dbo].[ctl_run_log] l
        JOIN   [dbo].[ctl_batch] b ON b.[batch_id] = l.[batch_id]
        WHERE  b.[correlation_id] = @correlation_id AND b.[domain_code] = @domain_code
          AND  l.[status] = 'SUCCEEDED'
        GROUP  BY l.[layer], l.[object];

    DECLARE @gld_cutoff DATETIME2 (0) =
        (SELECT MAX([start_ts]) FROM [dbo].[ctl_batch]
         WHERE  [domain_code] = @domain_code AND [layer] = 'gld' AND [status] = 'COMMITTED');

    WITH rules AS (
        -- implicit landing -> bronze rules
        SELECT 'brz' AS [layer], CONCAT('RC_brz_', s.[source_object], m.[sfx]) AS [rule_id],
               s.[source_object] AS [source_table], s.[target_bronze_table] AS [target_table],
               m.[measure], CAST(0 AS DECIMAL (18, 4)) AS [tolerance], m.[k] AS [source_key], m.[k] AS [target_key],
               CAST(NULL AS VARCHAR (2000)) AS [source_filter], s.[source_object] AS [object],
               s.[load_type], s.[overlap_minutes]
        FROM   [dbo].[ctl_source_registry] s
        CROSS  JOIN (VALUES ('_keys', 'key_coverage', 'Id,SinkModifiedOn'), ('_count', 'row_count', 'Id')) AS m ([sfx], [measure], [k])
        WHERE  s.[domain_code] = @domain_code AND s.[is_active] = 1
          AND  NOT EXISTS (SELECT 1 FROM [dbo].[ctl_recon_rule] o
                           WHERE o.[domain_code] = @domain_code AND o.[layer] = 'brz' AND o.[source_table] = s.[source_object])
        UNION ALL
        -- configured rules
        SELECT r.[layer], r.[rule_id], r.[source_table], r.[target_table], r.[measure], r.[tolerance],
               r.[source_key], r.[target_key], r.[source_filter],
               CASE WHEN r.[layer] = 'brz' THEN r.[source_table] ELSE r.[target_table] END,
               s.[load_type], s.[overlap_minutes]
        FROM   [dbo].[ctl_recon_rule] r
        LEFT   JOIN [dbo].[ctl_source_registry] s
               ON r.[layer] = 'brz' AND s.[domain_code] = r.[domain_code] AND s.[source_object] = r.[source_table]
        WHERE  r.[domain_code] = @domain_code AND r.[is_active] = 1
          AND  (r.[layer] = 'brz' OR EXISTS (SELECT 1 FROM [dbo].[ctl_target_object] t
                                             WHERE t.[domain_code] = r.[domain_code] AND t.[layer] = r.[layer]
                                               AND t.[target_table] = r.[target_table] AND t.[is_active] = 1))
    )
    SELECT x.[layer], x.[rule_id], x.[source_table], x.[target_table], x.[measure], x.[tolerance],
           x.[source_key], x.[target_key], x.[source_filter],
           CONVERT (VARCHAR (19), CASE WHEN @mode = 'day_end' THEN
               CASE x.[layer] WHEN 'gld' THEN @gld_cutoff
                              ELSE (SELECT w.[watermark_value] FROM [dbo].[ctl_watermark] w
                                    WHERE w.[domain_code] = @domain_code AND w.[layer] = x.[layer] AND w.[object] = x.[object]) END
           END, 120) AS [cutoff_ts],
           CONVERT (VARCHAR (19), CASE WHEN x.[layer] = 'brz' AND x.[load_type] = 'incremental'
                                       THEN DATEADD(MINUTE, -COALESCE(x.[overlap_minutes], 0), ran.[watermark_from]) END, 120) AS [window_from],
           CONVERT (VARCHAR (19), CASE WHEN x.[layer] = 'brz' THEN ran.[watermark_to] END, 120) AS [window_to]
    FROM   rules x
    LEFT   JOIN @ran ran ON ran.[layer] = x.[layer] AND ran.[object] = x.[object]
    WHERE  @mode = 'day_end' OR ran.[object] IS NOT NULL
    ORDER  BY CASE x.[layer] WHEN 'brz' THEN 1 WHEN 'slv' THEN 2 ELSE 3 END, x.[rule_id];
END
GO

-- =============================================================================
-- 6. usp_ops_log_recon
--    Logs reconciliation run results into ctl_recon_log.
--    Returns warn_count and warn_summary for RECON_WARN status results.
--    Called by nb_ops_reconcile notebook after running recon checks.
-- =============================================================================
CREATE OR ALTER PROCEDURE [dbo].[usp_ops_log_recon]
    @recon_run_id UNIQUEIDENTIFIER,
    @mode         VARCHAR (10),
    @domain_code  VARCHAR (10),
    @results      NVARCHAR (MAX),
    @updated_by   VARCHAR (128) = 'nb_ops_reconcile'
AS
BEGIN
    SET NOCOUNT ON;

    IF ISJSON(@results) = 0
        THROW 50201, 'usp_ops_log_recon: @results is not JSON', 1;
    IF @mode NOT IN ('per_run', 'day_end')
        THROW 50202, 'usp_ops_log_recon: @mode must be per_run or day_end', 1;

    INSERT INTO [dbo].[ctl_recon_log]
        ([recon_run_id], [mode], [domain_code], [layer], [rule_id], [source_table], [target_table], [measure],
         [tolerance], [source_count], [target_count], [missing_in_target], [missing_in_source], [status],
         [message], [recon_ts], [updated_by])
    SELECT @recon_run_id, @mode, @domain_code, r.[layer], r.[rule_id], r.[source_table], r.[target_table],
           r.[measure], r.[tolerance], r.[source_count], r.[target_count], r.[missing_in_target],
           r.[missing_in_source], r.[status], LEFT(r.[message], 4000),
           CONVERT (DATETIME2 (0), SYSUTCDATETIME()), @updated_by
    FROM   OPENJSON(@results)
           WITH ([layer]             VARCHAR (10)    '$.layer',
                 [rule_id]           VARCHAR (100)   '$.rule_id',
                 [source_table]      VARCHAR (200)   '$.source_table',
                 [target_table]      VARCHAR (200)   '$.target_table',
                 [measure]           VARCHAR (200)   '$.measure',
                 [tolerance]         DECIMAL (18, 4) '$.tolerance',
                 [source_count]      BIGINT          '$.source_count',
                 [target_count]      BIGINT          '$.target_count',
                 [missing_in_target] BIGINT          '$.missing_in_target',
                 [missing_in_source] BIGINT          '$.missing_in_source',
                 [status]            VARCHAR (20)    '$.status',
                 [message]           NVARCHAR (MAX)  '$.message') AS r;

    SELECT COUNT(*) AS [warn_count],
           LEFT(STRING_AGG(CONVERT (VARCHAR (MAX), CONCAT([rule_id], ' (', [layer], ')')), ', '), 2000) AS [warn_summary]
    FROM   [dbo].[ctl_recon_log]
    WHERE  [recon_run_id] = @recon_run_id AND [domain_code] = @domain_code AND [status] = 'RECON_WARN';
END
GO

-- =============================================================================
-- 7. usp_ctl_register_object
--    Registers or updates one object across all control tables atomically.
--    Bronze:       upserts ctl_source_registry
--    Silver/Gold:  upserts ctl_target_object, ctl_object_dependency, ctl_column_mapping
--    @dry_run = 1 (default): shows changes without applying them
--    @dry_run = 0:            applies changes
--    Called by pl_ctl_register_object pipeline (Lookup activity).
-- =============================================================================
CREATE OR ALTER PROCEDURE [dbo].[usp_ctl_register_object]
    @domain_code VARCHAR (10),
    @layer       VARCHAR (10),
    @object      VARCHAR (200),
    @config      NVARCHAR (MAX) = NULL,
    @is_active   VARCHAR (5)    = NULL,
    @dry_run     BIT            = 1,
    @updated_by  VARCHAR (128)  = 'usp_ctl_register_object'
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @changes TABLE (
        [seq]       INT IDENTITY (1, 1),
        [ctl_table] VARCHAR (50),
        [action]    VARCHAR (20),
        [item]      VARCHAR (500),
        [old_value] NVARCHAR (1000),
        [new_value] NVARCHAR (1000));
    DECLARE @now DATETIME2 (0) = CONVERT (DATETIME2 (0), SYSUTCDATETIME());
    DECLARE @msg NVARCHAR (2000);

    -- 1. Parameters
    SET @domain_code = LOWER(LTRIM(RTRIM(@domain_code)));
    SET @layer       = LOWER(LTRIM(RTRIM(@layer)));
    SET @object      = LTRIM(RTRIM(@object));
    SET @config      = NULLIF(LTRIM(RTRIM(@config)), N'');
    SET @config      = COALESCE(@config, N'{}');
    SET @updated_by  = COALESCE(NULLIF(@updated_by, ''), 'usp_ctl_register_object');
    DECLARE @act BIT = TRY_CAST(NULLIF(LTRIM(RTRIM(@is_active)), '') AS BIT);
    IF NULLIF(LTRIM(RTRIM(@is_active)), '') IS NOT NULL AND @act IS NULL
        THROW 50106, 'usp_ctl_register_object: is_active must be true, false, 1, 0 or empty', 1;

    IF @domain_code NOT IN ('sp', 'pro')       THROW 50101, 'usp_ctl_register_object: domain_code must be sp or pro', 1;
    IF @layer NOT IN ('brz', 'slv', 'gld')     THROW 50102, 'usp_ctl_register_object: layer must be brz, slv or gld', 1;
    IF @object IS NULL OR @object = ''         THROW 50103, 'usp_ctl_register_object: object is required', 1;
    IF ISJSON(@config) = 0 OR LEFT(@config, 1) <> N'{'
                                               THROW 50104, 'usp_ctl_register_object: config must be a JSON object', 1;

    DECLARE @keys TABLE ([key] NVARCHAR (200));
    INSERT INTO @keys SELECT [key] FROM OPENJSON(@config);

    SELECT @msg = 'usp_ctl_register_object: unknown config key(s) for layer ' + @layer + ': '
                  + STRING_AGG(CAST([key] AS NVARCHAR (MAX)), ', ')
    FROM   @keys
    WHERE  [key] NOT IN (SELECT v FROM (VALUES
               ('brz', 'source_system'), ('brz', 'load_type'), ('brz', 'change_tracking_column'), ('brz', 'key_columns'),
               ('brz', 'overlap_minutes'), ('brz', 'load_group'),
               ('slv', 'load_pattern'), ('slv', 'business_key'), ('slv', 'load_order'), ('slv', 'inputs'), ('slv', 'parents'),
               ('slv', 'columns'),
               ('gld', 'load_pattern'), ('gld', 'business_key'), ('gld', 'load_order'), ('gld', 'inputs')) a (l, v)
           WHERE  a.l = @layer);
    IF @msg IS NOT NULL THROW 50105, @msg, 1;

    BEGIN TRY
        BEGIN TRANSACTION;

        IF @layer = 'brz'
        BEGIN
            -- 2. Bronze: ctl_source_registry
            DECLARE @r_exists INT, @r_ss VARCHAR (20), @r_lt VARCHAR (20), @r_ctc VARCHAR (128), @r_kc VARCHAR (500),
                    @r_lg VARCHAR (100), @r_om INT, @r_act BIT, @r_tbt VARCHAR (200);
            SELECT @r_exists = COUNT(*) FROM [dbo].[ctl_source_registry] WHERE [domain_code] = @domain_code AND [source_object] = @object;
            IF @r_exists > 1 THROW 50110, 'usp_ctl_register_object: duplicate ctl_source_registry rows for this object; fix by hand first', 1;
            SELECT @r_ss = [source_system], @r_lt = [load_type], @r_ctc = [change_tracking_column], @r_kc = [key_columns],
                   @r_lg = [load_group], @r_om = [overlap_minutes], @r_act = [is_active], @r_tbt = [target_bronze_table]
            FROM   [dbo].[ctl_source_registry] WHERE [domain_code] = @domain_code AND [source_object] = @object;

            DECLARE @j_om NVARCHAR (50) = JSON_VALUE(@config, '$.overlap_minutes');
            IF @j_om IS NOT NULL AND (TRY_CAST(@j_om AS INT) IS NULL OR TRY_CAST(@j_om AS INT) < 0)
                THROW 50111, 'usp_ctl_register_object: overlap_minutes must be an integer >= 0', 1;

            DECLARE @ss VARCHAR (20)  = COALESCE(JSON_VALUE(@config, '$.source_system'), @r_ss, 'd365');
            DECLARE @lt VARCHAR (20)  = LOWER(COALESCE(JSON_VALUE(@config, '$.load_type'), @r_lt, 'incremental'));
            DECLARE @kc VARCHAR (500) = COALESCE(JSON_VALUE(@config, '$.key_columns'), @r_kc, 'recid,dataareaid');
            DECLARE @lg VARCHAR (100) = COALESCE(JSON_VALUE(@config, '$.load_group'), @r_lg, 'lg_d365_' + @domain_code);
            DECLARE @ctc VARCHAR (128), @om INT;
            IF @lt NOT IN ('incremental', 'full') THROW 50112, 'usp_ctl_register_object: load_type must be incremental or full', 1;
            IF @lt = 'full'
                SELECT @ctc = NULL, @om = COALESCE(TRY_CAST(@j_om AS INT), 0);
            ELSE
                SELECT @ctc = COALESCE(JSON_VALUE(@config, '$.change_tracking_column'), NULLIF(@r_ctc, ''), 'SinkModifiedOn'),
                       @om  = COALESCE(TRY_CAST(@j_om AS INT), CASE WHEN @r_om IS NULL OR @r_om = 0 THEN 5 ELSE @r_om END);
            IF NOT EXISTS (SELECT 1 FROM [dbo].[ctl_load_group] WHERE [load_group] = @lg)
            BEGIN
                SET @msg = 'usp_ctl_register_object: load_group ' + @lg + ' is not in ctl_load_group';
                THROW 50113, @msg, 1;
            END
            DECLARE @tbt VARCHAR (200) = @domain_code + '.brz_' + @object;
            SET @act = COALESCE(@act, @r_act, 1);

            IF @r_exists = 0
            BEGIN
                INSERT INTO [dbo].[ctl_source_registry] ([source_system], [source_object], [target_bronze_table], [load_type],
                       [change_tracking_column], [key_columns], [load_group], [overlap_minutes], [is_active], [configured_ts],
                       [updated_by], [domain_code])
                VALUES (@ss, @object, @tbt, @lt, @ctc, @kc, @lg, @om, @act, @now, @updated_by, @domain_code);
                INSERT INTO @changes ([ctl_table], [action], [item], [new_value])
                VALUES ('ctl_source_registry', 'INSERT', @domain_code + '/' + @object,
                        CONCAT(@tbt, ' | ', @ss, ' | ', @lt, ' | ', COALESCE(@ctc, '-'), ' | keys ', @kc, ' | ', @lg,
                               ' | overlap ', @om, ' | ', IIF(@act = 1, 'active', 'inactive')));
            END
            ELSE
            BEGIN
                INSERT INTO @changes ([ctl_table], [action], [item], [old_value], [new_value])
                SELECT 'ctl_source_registry', c.a, @domain_code + '/' + @object + '.' + c.col, c.o, c.n
                FROM (VALUES
                    ('UPDATE', 'source_system',          @r_ss,  @ss),
                    ('UPDATE', 'target_bronze_table',    @r_tbt, @tbt),
                    ('UPDATE', 'load_type',              @r_lt,  @lt),
                    ('UPDATE', 'change_tracking_column', @r_ctc, @ctc),
                    ('UPDATE', 'key_columns',            @r_kc,  @kc),
                    ('UPDATE', 'load_group',             @r_lg,  @lg),
                    ('UPDATE', 'overlap_minutes',        CAST(@r_om AS VARCHAR (20)), CAST(@om AS VARCHAR (20))),
                    (IIF(@act = 1, 'ACTIVATE', 'DEACTIVATE'), 'is_active',
                                                         CAST(@r_act AS VARCHAR (1)), CAST(@act AS VARCHAR (1)))) c (a, col, o, n)
                WHERE ISNULL(c.o, '<null>') COLLATE Latin1_General_BIN <> ISNULL(c.n, '<null>') COLLATE Latin1_General_BIN;

                IF @@ROWCOUNT > 0
                    UPDATE [dbo].[ctl_source_registry]
                    SET    [source_system] = @ss, [target_bronze_table] = @tbt, [load_type] = @lt, [change_tracking_column] = @ctc,
                           [key_columns] = @kc, [load_group] = @lg, [overlap_minutes] = @om, [is_active] = @act,
                           [configured_ts] = @now, [updated_by] = @updated_by
                    WHERE  [domain_code] = @domain_code AND [source_object] = @object;
            END

            IF @act = 0
                INSERT INTO @changes ([ctl_table], [action], [item], [new_value])
                SELECT DISTINCT 'ctl_object_dependency', 'WARNING', d.[target_table] + ' <- ' + d.[input_table],
                       'an active silver table still reads this bronze table'
                FROM   [dbo].[ctl_object_dependency] d
                JOIN   [dbo].[ctl_target_object] t ON t.[domain_code] = d.[domain_code] AND t.[layer] = 'slv'
                                                  AND t.[target_table] = d.[target_table] AND t.[is_active] = 1
                WHERE  d.[domain_code] = @domain_code AND d.[input_table] = @tbt;
        END
        ELSE
        BEGIN
            -- 3. Silver / gold: ctl_target_object
            DECLARE @t_exists INT, @t_lp VARCHAR (20), @t_bk VARCHAR (500), @t_act BIT, @t_lo INT;
            SELECT @t_exists = COUNT(*) FROM [dbo].[ctl_target_object]
            WHERE  [domain_code] = @domain_code AND [layer] = @layer AND [target_table] = @object;
            IF @t_exists > 1 THROW 50120, 'usp_ctl_register_object: duplicate ctl_target_object rows for this object; fix by hand first', 1;
            SELECT @t_lp = [load_pattern], @t_bk = [business_key], @t_act = [is_active], @t_lo = [load_order]
            FROM   [dbo].[ctl_target_object] WHERE [domain_code] = @domain_code AND [layer] = @layer AND [target_table] = @object;

            DECLARE @j_lo NVARCHAR (50) = JSON_VALUE(@config, '$.load_order');
            IF @j_lo IS NOT NULL AND (TRY_CAST(@j_lo AS INT) IS NULL OR TRY_CAST(@j_lo AS INT) < 1)
                THROW 50121, 'usp_ctl_register_object: load_order must be an integer >= 1', 1;

            SET @act = COALESCE(@act, @t_act, 1);
            DECLARE @lp VARCHAR (20)  = UPPER(COALESCE(JSON_VALUE(@config, '$.load_pattern'), @t_lp, IIF(@layer = 'slv', 'SCD2', 'SCD1')));
            DECLARE @bk VARCHAR (500) = COALESCE(JSON_VALUE(@config, '$.business_key'), @t_bk, IIF(@layer = 'slv', 'source_key', NULL));
            DECLARE @lo INT = CASE WHEN @j_lo IS NOT NULL THEN TRY_CAST(@j_lo AS INT)
                                   WHEN @t_exists = 1 THEN @t_lo
                                   WHEN @layer = 'gld' THEN IIF(@object LIKE '%fact[_]%', 3, 2) END;
            IF @lp NOT IN ('SCD1', 'SCD2', 'APPEND') THROW 50122, 'usp_ctl_register_object: load_pattern must be SCD1, SCD2 or APPEND', 1;
            IF @bk IS NULL OR @bk = ''               THROW 50123, 'usp_ctl_register_object: business_key is required for a new gold target', 1;

            IF @t_exists = 0
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM @keys WHERE [key] = 'inputs')
                    THROW 50124, 'usp_ctl_register_object: inputs is required for a new silver or gold target', 1;
                IF @layer = 'slv' AND NOT EXISTS (SELECT 1 FROM @keys WHERE [key] = 'columns')
                    THROW 50125, 'usp_ctl_register_object: columns is required for a new silver target', 1;
                INSERT INTO [dbo].[ctl_target_object] ([domain_code], [layer], [target_table], [load_pattern], [business_key],
                       [is_active], [load_order], [configured_ts], [updated_by])
                VALUES (@domain_code, @layer, @object, @lp, @bk, @act, @lo, @now, @updated_by);
                INSERT INTO @changes ([ctl_table], [action], [item], [new_value])
                VALUES ('ctl_target_object', 'INSERT', @layer + '/' + @object,
                        CONCAT(@lp, ' | ', @bk, ' | load_order ', COALESCE(CAST(@lo AS VARCHAR (10)), '-'), ' | ',
                               IIF(@act = 1, 'active', 'inactive')));
            END
            ELSE
            BEGIN
                INSERT INTO @changes ([ctl_table], [action], [item], [old_value], [new_value])
                SELECT 'ctl_target_object', c.a, @layer + '/' + @object + '.' + c.col, c.o, c.n
                FROM (VALUES
                    ('UPDATE', 'load_pattern', @t_lp, @lp),
                    ('UPDATE', 'business_key', @t_bk, @bk),
                    ('UPDATE', 'load_order',   CAST(@t_lo AS VARCHAR (10)), CAST(@lo AS VARCHAR (10))),
                    (IIF(@act = 1, 'ACTIVATE', 'DEACTIVATE'), 'is_active',
                                               CAST(@t_act AS VARCHAR (1)), CAST(@act AS VARCHAR (1)))) c (a, col, o, n)
                WHERE ISNULL(c.o, '<null>') COLLATE Latin1_General_BIN <> ISNULL(c.n, '<null>') COLLATE Latin1_General_BIN;

                IF @@ROWCOUNT > 0
                    UPDATE [dbo].[ctl_target_object]
                    SET    [load_pattern] = @lp, [business_key] = @bk, [load_order] = @lo, [is_active] = @act,
                           [configured_ts] = @now, [updated_by] = @updated_by
                    WHERE  [domain_code] = @domain_code AND [layer] = @layer AND [target_table] = @object;
            END

            -- 4. ctl_object_dependency
            DECLARE @has_inputs BIT = IIF(EXISTS (SELECT 1 FROM @keys WHERE [key] = 'inputs'), 1, 0);
            DECLARE @has_parents BIT = IIF(EXISTS (SELECT 1 FROM @keys WHERE [key] = 'parents'), 1, 0);
            IF @has_inputs = 1 OR @has_parents = 1
            BEGIN
                DECLARE @cur_dep TABLE ([input_table] VARCHAR (200));
                DECLARE @new_dep TABLE ([input_table] VARCHAR (200), [kind] VARCHAR (10));
                INSERT INTO @cur_dep SELECT DISTINCT [input_table] FROM [dbo].[ctl_object_dependency]
                WHERE  [domain_code] = @domain_code AND [target_table] = @object;

                IF @has_inputs = 1
                BEGIN
                    IF JSON_QUERY(@config, '$.inputs') IS NULL OR NOT EXISTS (SELECT 1 FROM OPENJSON(@config, '$.inputs'))
                        THROW 50130, 'usp_ctl_register_object: inputs must be a non-empty list', 1;
                    INSERT INTO @new_dep SELECT DISTINCT LTRIM(RTRIM(CAST([value] AS VARCHAR (200)))), 'input'
                    FROM OPENJSON(@config, '$.inputs');
                END
                ELSE
                    INSERT INTO @new_dep SELECT [input_table], 'input' FROM @cur_dep WHERE [input_table] LIKE '%.%';

                IF @layer = 'slv'
                BEGIN
                    IF @has_parents = 1
                    BEGIN
                        IF JSON_QUERY(@config, '$.parents') IS NULL THROW 50131, 'usp_ctl_register_object: parents must be a list', 1;
                        INSERT INTO @new_dep SELECT DISTINCT LTRIM(RTRIM(CAST([value] AS VARCHAR (200)))), 'parent'
                        FROM OPENJSON(@config, '$.parents');
                    END
                    ELSE
                        INSERT INTO @new_dep SELECT [input_table], 'parent' FROM @cur_dep WHERE [input_table] NOT LIKE '%.%';

                    SELECT @msg = 'usp_ctl_register_object: silver inputs must be bronze tables named ' + @domain_code
                                  + '.brz_<table>: ' + STRING_AGG(CAST(n.[input_table] AS NVARCHAR (MAX)), ', ')
                    FROM   @new_dep n
                    WHERE  n.[kind] = 'input' AND n.[input_table] NOT LIKE @domain_code + '.brz[_]%';
                    IF @msg IS NOT NULL THROW 50132, @msg, 1;

                    INSERT INTO @changes ([ctl_table], [action], [item], [new_value])
                    SELECT 'ctl_source_registry', 'WARNING', n.[input_table],
                           IIF(r.[target_bronze_table] IS NULL, 'bronze input is not registered (register it with layer brz)',
                               'bronze input is inactive') + ': the silver table is skipped until it has data'
                    FROM   @new_dep n
                    LEFT   JOIN [dbo].[ctl_source_registry] r ON r.[domain_code] = @domain_code AND r.[target_bronze_table] = n.[input_table]
                    WHERE  n.[kind] = 'input' AND ISNULL(r.[is_active], 0) = 0
                      AND  EXISTS (SELECT 1 FROM @keys WHERE [key] = 'inputs');

                    SELECT @msg = 'usp_ctl_register_object: silver parents must be silver targets of the domain (not itself): '
                                  + STRING_AGG(CAST(n.[input_table] AS NVARCHAR (MAX)), ', ')
                    FROM   @new_dep n
                    WHERE  n.[kind] = 'parent' AND (n.[input_table] = @object OR NOT EXISTS (
                               SELECT 1 FROM [dbo].[ctl_target_object] t
                               WHERE  t.[domain_code] = @domain_code AND t.[layer] = 'slv' AND t.[target_table] = n.[input_table]));
                    IF @msg IS NOT NULL THROW 50133, @msg, 1;
                END
                ELSE
                BEGIN
                    SELECT @msg = 'usp_ctl_register_object: gold inputs must be lh_slv_' + @domain_code + '.<silver target> or lh_gld_'
                                  + @domain_code + '.<table>: ' + STRING_AGG(CAST(n.[input_table] AS NVARCHAR (MAX)), ', ')
                    FROM   @new_dep n
                    WHERE  NOT (n.[input_table] LIKE 'lh[_]gld[_]' + @domain_code + '.%'
                                OR (n.[input_table] LIKE 'lh[_]slv[_]' + @domain_code + '.%' AND EXISTS (
                                       SELECT 1 FROM [dbo].[ctl_target_object] t
                                       WHERE  t.[domain_code] = @domain_code AND t.[layer] = 'slv'
                                         AND  t.[target_table] = SUBSTRING(n.[input_table], CHARINDEX('.', n.[input_table]) + 1, 200))));
                    IF @msg IS NOT NULL THROW 50134, @msg, 1;
                END

                INSERT INTO @changes ([ctl_table], [action], [item])
                SELECT 'ctl_object_dependency', 'DELETE', @object + ' <- ' + c.[input_table]
                FROM   @cur_dep c WHERE NOT EXISTS (SELECT 1 FROM @new_dep n WHERE n.[input_table] = c.[input_table]);
                DELETE d FROM [dbo].[ctl_object_dependency] d
                WHERE  d.[domain_code] = @domain_code AND d.[target_table] = @object
                  AND  NOT EXISTS (SELECT 1 FROM @new_dep n WHERE n.[input_table] = d.[input_table]);

                INSERT INTO @changes ([ctl_table], [action], [item])
                SELECT 'ctl_object_dependency', 'INSERT', @object + ' <- ' + n.[input_table]
                FROM   @new_dep n WHERE NOT EXISTS (SELECT 1 FROM @cur_dep c WHERE c.[input_table] = n.[input_table]);
                INSERT INTO [dbo].[ctl_object_dependency] ([domain_code], [target_table], [input_table], [configured_ts], [updated_by])
                SELECT @domain_code, @object, n.[input_table], @now, @updated_by
                FROM   @new_dep n WHERE NOT EXISTS (SELECT 1 FROM @cur_dep c WHERE c.[input_table] = n.[input_table]);

                IF @layer = 'slv'
                BEGIN
                    BEGIN TRY
                        WITH dep AS (SELECT d.[target_table], d.[input_table] FROM [dbo].[ctl_object_dependency] d
                                     JOIN [dbo].[ctl_target_object] p ON p.[domain_code] = d.[domain_code] AND p.[layer] = 'slv'
                                                                    AND p.[target_table] = d.[input_table]
                                     WHERE d.[domain_code] = @domain_code AND d.[input_table] <> d.[target_table]),
                             lvl AS (SELECT [target_table], 1 AS l FROM [dbo].[ctl_target_object]
                                     WHERE [domain_code] = @domain_code AND [layer] = 'slv'
                                     UNION ALL
                                     SELECT d.[target_table], v.l + 1 FROM dep d JOIN lvl v ON v.[target_table] = d.[input_table])
                        SELECT @msg = CAST(MAX(l) AS NVARCHAR (10)) FROM lvl OPTION (MAXRECURSION 50);
                        SET @msg = NULL;
                    END TRY
                    BEGIN CATCH
                        THROW 50135, 'usp_ctl_register_object: these parents make a cycle in the silver dependencies', 1;
                    END CATCH
                END
            END

            -- 5. ctl_column_mapping (silver only)
            IF @layer = 'slv' AND EXISTS (SELECT 1 FROM @keys WHERE [key] = 'columns')
            BEGIN
                DECLARE @new_col TABLE ([source_column] NVARCHAR (4000), [target_column] NVARCHAR (400), [data_type] NVARCHAR (100),
                                        [sensitivity_flag] NVARCHAR (10), [src_len] INT);
                IF JSON_QUERY(@config, '$.columns') IS NULL OR NOT EXISTS (SELECT 1 FROM OPENJSON(@config, '$.columns'))
                    THROW 50140, 'usp_ctl_register_object: columns must be a non-empty list', 1;
                INSERT INTO @new_col
                SELECT COALESCE(NULLIF(LTRIM(RTRIM(j.[source_column])), ''), 'NULL'), LTRIM(RTRIM(j.[target_column])),
                       LOWER(REPLACE(COALESCE(j.[data_type], 'string'), ' ', '')), UPPER(COALESCE(j.[sensitivity_flag], 'N')),
                       LEN(j.[source_column])
                FROM   OPENJSON(@config, '$.columns') WITH (
                           [source_column]    NVARCHAR (4000) '$.source_column',
                           [target_column]    NVARCHAR (400)  '$.target_column',
                           [data_type]        NVARCHAR (100)  '$.data_type',
                           [sensitivity_flag] NVARCHAR (10)   '$.sensitivity_flag') j;

                IF EXISTS (SELECT 1 FROM @new_col WHERE [target_column] IS NULL OR [target_column] = '')
                    THROW 50141, 'usp_ctl_register_object: every column needs a target_column', 1;
                SELECT @msg = 'usp_ctl_register_object: duplicate target_column: ' + STRING_AGG(CAST(t AS NVARCHAR (MAX)), ', ')
                FROM (SELECT [target_column] t FROM @new_col GROUP BY [target_column] HAVING COUNT(*) > 1) x;
                IF @msg IS NOT NULL THROW 50142, @msg, 1;
                SELECT @msg = 'usp_ctl_register_object: unsupported data_type on: ' + STRING_AGG(CAST([target_column] + ' ' + [data_type] AS NVARCHAR (MAX)), ', ')
                FROM   @new_col
                WHERE  [data_type] NOT IN ('string', 'int', 'bigint', 'boolean', 'date', 'timestamp')
                  AND  [data_type] NOT LIKE 'decimal([0-9],[0-9])'
                  AND  [data_type] NOT LIKE 'decimal([0-9][0-9],[0-9])'
                  AND  [data_type] NOT LIKE 'decimal([0-9][0-9],[0-9][0-9])';
                IF @msg IS NOT NULL THROW 50143, @msg, 1;
                SELECT @msg = 'usp_ctl_register_object: sensitivity_flag must be Y or N on: ' + STRING_AGG(CAST([target_column] AS NVARCHAR (MAX)), ', ')
                FROM   @new_col WHERE [sensitivity_flag] NOT IN ('Y', 'N');
                IF @msg IS NOT NULL THROW 50144, @msg, 1;
                SELECT @msg = 'usp_ctl_register_object: source_column longer than 200 characters on: ' + STRING_AGG(CAST([target_column] AS NVARCHAR (MAX)), ', ')
                FROM   @new_col WHERE [src_len] > 200;
                IF @msg IS NOT NULL THROW 50145, @msg, 1;

                DECLARE @cur_col TABLE ([source_column] VARCHAR (200), [target_column] VARCHAR (200), [data_type] VARCHAR (50),
                                        [sensitivity_flag] CHAR (1));
                INSERT INTO @cur_col SELECT [source_column], [target_column], [data_type], [sensitivity_flag]
                FROM   [dbo].[ctl_column_mapping] WHERE [domain_code] = @domain_code AND [target_table] = @object;

                INSERT INTO @changes ([ctl_table], [action], [item], [old_value])
                SELECT 'ctl_column_mapping', 'DELETE', @object + '.' + c.[target_column],
                       CONCAT(COALESCE(c.[source_column], 'NULL'), ' | ', c.[data_type], ' | ', c.[sensitivity_flag])
                FROM   @cur_col c WHERE NOT EXISTS (SELECT 1 FROM @new_col n WHERE n.[target_column] = c.[target_column]);
                DELETE m FROM [dbo].[ctl_column_mapping] m
                WHERE  m.[domain_code] = @domain_code AND m.[target_table] = @object
                  AND  NOT EXISTS (SELECT 1 FROM @new_col n WHERE n.[target_column] = m.[target_column]);

                INSERT INTO @changes ([ctl_table], [action], [item], [old_value], [new_value])
                SELECT 'ctl_column_mapping', 'UPDATE', @object + '.' + n.[target_column],
                       CONCAT(COALESCE(c.[source_column], 'NULL'), ' | ', c.[data_type], ' | ', c.[sensitivity_flag]),
                       CONCAT(COALESCE(n.[source_column], 'NULL'), ' | ', n.[data_type], ' | ', n.[sensitivity_flag])
                FROM   @new_col n JOIN @cur_col c ON c.[target_column] = n.[target_column]
                WHERE  ISNULL(c.[source_column], '<null>') COLLATE Latin1_General_BIN <> ISNULL(n.[source_column], '<null>') COLLATE Latin1_General_BIN
                   OR  c.[data_type] COLLATE Latin1_General_BIN <> n.[data_type] COLLATE Latin1_General_BIN
                   OR  c.[sensitivity_flag] <> n.[sensitivity_flag];
                UPDATE m
                SET    m.[source_column] = n.[source_column], m.[data_type] = n.[data_type], m.[sensitivity_flag] = n.[sensitivity_flag],
                       m.[configured_ts] = @now, m.[updated_by] = @updated_by
                FROM   [dbo].[ctl_column_mapping] m JOIN @new_col n ON n.[target_column] = m.[target_column]
                WHERE  m.[domain_code] = @domain_code AND m.[target_table] = @object
                  AND (ISNULL(m.[source_column], '<null>') COLLATE Latin1_General_BIN <> ISNULL(n.[source_column], '<null>') COLLATE Latin1_General_BIN
                   OR  m.[data_type] COLLATE Latin1_General_BIN <> n.[data_type] COLLATE Latin1_General_BIN
                   OR  m.[sensitivity_flag] <> n.[sensitivity_flag]);

                INSERT INTO @changes ([ctl_table], [action], [item], [new_value])
                SELECT 'ctl_column_mapping', 'INSERT', @object + '.' + n.[target_column],
                       CONCAT(COALESCE(n.[source_column], 'NULL'), ' | ', n.[data_type], ' | ', n.[sensitivity_flag])
                FROM   @new_col n WHERE NOT EXISTS (SELECT 1 FROM @cur_col c WHERE c.[target_column] = n.[target_column]);
                INSERT INTO [dbo].[ctl_column_mapping] ([domain_code], [target_table], [source_column], [target_column], [data_type],
                       [sensitivity_flag], [configured_ts], [updated_by])
                SELECT @domain_code, @object, n.[source_column], n.[target_column], n.[data_type], n.[sensitivity_flag], @now, @updated_by
                FROM   @new_col n WHERE NOT EXISTS (SELECT 1 FROM @cur_col c WHERE c.[target_column] = n.[target_column]);
            END

            -- 6. Warn when an active reader is left behind
            IF @act = 0
                INSERT INTO @changes ([ctl_table], [action], [item], [new_value])
                SELECT DISTINCT 'ctl_object_dependency', 'WARNING', d.[target_table] + ' <- ' + d.[input_table],
                       'an active target still reads this object'
                FROM   [dbo].[ctl_object_dependency] d
                JOIN   [dbo].[ctl_target_object] t ON t.[domain_code] = d.[domain_code] AND t.[target_table] = d.[target_table]
                                                  AND t.[is_active] = 1
                WHERE  d.[domain_code] = @domain_code
                  AND  (d.[input_table] = @object OR d.[input_table] = 'lh_slv_' + @domain_code + '.' + @object);
        END

        IF @dry_run = 1 ROLLBACK TRANSACTION; ELSE COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH

    IF NOT EXISTS (SELECT 1 FROM @changes WHERE [action] <> 'WARNING')
        INSERT INTO @changes ([ctl_table], [action], [item]) VALUES ('-', 'NO_CHANGE', @domain_code + '/' + @layer + '/' + @object);

    SELECT [ctl_table], [action], [item], [old_value], [new_value],
           CAST(IIF(@dry_run = 1 OR [action] IN ('NO_CHANGE', 'WARNING'), 0, 1) AS BIT) AS [applied]
    FROM   @changes ORDER BY [seq];
END
GO
