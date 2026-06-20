"""
Job Log Repository — writes audit and watermark data to the outbound (Dst) DB.

All tables live in the outbound DB, dbo schema:
  - dbo.Job_Run          — one row per CLI invocation
  - dbo.Job_Run_Detail   — one row per table per run
  - dbo.App_Log          — structured log sink (optional, best-effort)
  - dbo.Incremental_Watermark — persists last-seen watermark per table
"""
from __future__ import annotations

import logging
import socket

import pyodbc

from app.db.connection import SD, DbSessionManager
from app.models import JobSummary, TableResult

logger = logging.getLogger(__name__)

_ERROR_MESSAGE_MAX_LENGTH = 2000


def _short_error(message: str | None) -> str | None:
    """Fit an error into the NVARCHAR(2000) audit columns.

    The full diagnostic is retained separately in ``error_stack_trace`` on
    job details, while this field must never prevent failure bookkeeping.
    """
    if message is None or len(message) <= _ERROR_MESSAGE_MAX_LENGTH:
        return message
    return message[: _ERROR_MESSAGE_MAX_LENGTH - 3] + "..."


class JobLogRepository:
    def __init__(
        self,
        dbsm: DbSessionManager,
        app_name: str,
        app_version: str,
    ) -> None:
        self._dbsm = dbsm
        self._app_name = app_name
        self._app_version = app_version

    # ------------------------------------------------------------------ #
    # Job_Run                                                             #
    # ------------------------------------------------------------------ #

    def create_job_run(
        self,
        trigger_type: str,
        requested_by: str | None,
        command_args: str | None,
    ) -> int:
        sql = """
            INSERT INTO [dbo].[Job_Run]
                (app_name, app_version, trigger_type, requested_by, command_args, status, host_name)
            OUTPUT INSERTED.job_id
            VALUES (?, ?, ?, ?, ?, 'Running', ?)
        """
        host_name = socket.gethostname()
        csr = self._dbsm.exec_sql(
            SD.Dst,
            sql,
            [
                self._app_name,
                self._app_version,
                trigger_type,
                requested_by,
                command_args,
                host_name,
            ],
        )
        # ``OUTPUT INSERTED`` returns a result set.  With the SQL Server ODBC
        # driver, committing first can close that result set, so fetch the ID
        # before committing the transaction.
        row = csr.fetchone()
        self._dbsm.commit(SD.Dst)
        return int(row[0])

    def update_job_run(
        self,
        job_id: int,
        summary: JobSummary,
        error_message: str | None = None,
    ) -> None:
        status = "Failed" if summary.has_failures else "Success"
        sql = """
            UPDATE [dbo].[Job_Run] SET
                status           = ?,
                ended_at         = SYSDATETIME(),
                duration_ms      = DATEDIFF(MILLISECOND, started_at, SYSDATETIME()),
                tables_total     = ?,
                tables_success   = ?,
                tables_failed    = ?,
                tables_skipped   = ?,
                rows_total       = ?,
                error_message    = ?
            WHERE job_id = ?
        """
        self._dbsm.exec_sql(
            SD.Dst,
            sql,
            [
                status,
                summary.tables_total,
                summary.tables_success,
                summary.tables_failed,
                summary.tables_skipped,
                summary.rows_total,
                _short_error(error_message),
                job_id,
            ],
        )
        self._dbsm.commit(SD.Dst)

    def mark_job_run_failed(self, job_id: int, error_message: str) -> None:
        sql = """
            UPDATE [dbo].[Job_Run] SET
                status        = 'Failed',
                ended_at      = SYSDATETIME(),
                duration_ms   = DATEDIFF(MILLISECOND, started_at, SYSDATETIME()),
                error_message = ?
            WHERE job_id = ?
        """
        try:
            self._dbsm.exec_sql(SD.Dst, sql, [_short_error(error_message), job_id])
            self._dbsm.commit(SD.Dst)
        except Exception as exc:
            logger.error("failed to mark job_run as failed: %s", exc)

    # ------------------------------------------------------------------ #
    # Job_Run_Detail                                                      #
    # ------------------------------------------------------------------ #

    def create_detail(self, job_id: int, table_name: str, refresh_type: str) -> int:
        sql = """
            INSERT INTO [dbo].[Job_Run_Detail]
                (job_id, table_name, refresh_type, status)
            OUTPUT INSERTED.detail_id
            VALUES (?, ?, ?, 'Running')
        """
        csr = self._dbsm.exec_sql(SD.Dst, sql, [job_id, table_name, refresh_type])
        # As with Job_Run, consume OUTPUT INSERTED before commit: committing
        # invalidates an unconsumed ODBC result set.
        row = csr.fetchone()
        self._dbsm.commit(SD.Dst)
        return int(row[0])

    def update_detail(
        self,
        detail_id: int,
        result: TableResult,
        attempt: int = 1,
    ) -> None:
        sql = """
            UPDATE [dbo].[Job_Run_Detail] SET
                status              = ?,
                ended_at            = SYSDATETIME(),
                duration_ms         = DATEDIFF(MILLISECOND, started_at, SYSDATETIME()),
                source_row_count    = ?,
                dest_row_count      = ?,
                rows_inserted       = ?,
                rows_updated        = ?,
                rows_deleted        = ?,
                watermark_from      = ?,
                watermark_to        = ?,
                error_message       = ?,
                error_stack_trace   = ?,
                attempt_number      = ?
            WHERE detail_id = ?
        """
        self._dbsm.exec_sql(
            SD.Dst,
            sql,
            [
                result.status,
                result.source_row_count,
                result.dest_row_count,
                result.rows_inserted,
                result.rows_updated,
                result.rows_deleted,
                result.watermark_from,
                result.watermark_to,
                _short_error(result.error_message),
                result.error_stack_trace,
                attempt,
                detail_id,
            ],
        )
        self._dbsm.commit(SD.Dst)

    # ------------------------------------------------------------------ #
    # Incremental_Watermark                                               #
    # ------------------------------------------------------------------ #

    def get_watermark(self, table_name: str) -> str | None:
        sql = """
            SELECT last_watermark
            FROM [dbo].[Incremental_Watermark]
            WHERE table_name = ?
        """
        row = self._dbsm.exec_sql(SD.Dst, sql, [table_name]).fetchone()
        return str(row[0]) if row else None

    def update_watermark(self, table_name: str, watermark: str, job_id: int) -> None:
        sql = """
            MERGE INTO [dbo].[Incremental_Watermark] AS tgt
            USING (SELECT ? AS table_name) AS src ON tgt.table_name = src.table_name
            WHEN MATCHED THEN
                UPDATE SET
                    last_watermark = ?,
                    last_job_id    = ?,
                    last_run_at    = SYSDATETIME(),
                    updated_at     = SYSDATETIME()
            WHEN NOT MATCHED THEN
                INSERT (table_name, last_watermark, last_job_id, last_run_at)
                VALUES (?, ?, ?, SYSDATETIME());
        """
        self._dbsm.exec_sql(SD.Dst, sql, [table_name, watermark, job_id, table_name, watermark, job_id])
        self._dbsm.commit(SD.Dst)

    # ------------------------------------------------------------------ #
    # App_Log — best-effort SQL log sink                                 #
    # ------------------------------------------------------------------ #

    def log_message(
        self,
        job_id: int | None,
        detail_id: int | None,
        level: str,
        logger_name: str,
        message: str,
    ) -> None:
        sql = """
            INSERT INTO [dbo].[App_Log]
                (job_id, detail_id, level, logger_name, message)
            VALUES (?, ?, ?, ?, ?)
        """
        try:
            self._dbsm.exec_sql(
                SD.Dst, sql, [job_id, detail_id, level, logger_name, message]
            )
            self._dbsm.commit(SD.Dst)
        except Exception as exc:
            logger.debug("app_log insert failed (non-fatal): %s", exc)

    # ------------------------------------------------------------------ #
    # Cleanup                                                             #
    # ------------------------------------------------------------------ #

    def clean_old_logs(self, rotation_days: int) -> None:
        """Deletes log records older than rotation_days days."""
        neg_days = -abs(rotation_days)
        # App_Log first (no FK dependency)
        self._dbsm.exec_sql(
            SD.Dst,
            "DELETE FROM [dbo].[App_Log] WHERE created_at < DATEADD(DAY, ?, SYSDATETIME())",
            [neg_days],
        )
        # Detail then Job (detail depends on job)
        self._dbsm.exec_sql(
            SD.Dst,
            """
            DELETE d FROM [dbo].[Job_Run_Detail] d
            JOIN [dbo].[Job_Run] j ON d.job_id = j.job_id
            WHERE j.started_at < DATEADD(DAY, ?, SYSDATETIME())
            """,
            [neg_days],
        )
        self._dbsm.exec_sql(
            SD.Dst,
            "DELETE FROM [dbo].[Job_Run] WHERE started_at < DATEADD(DAY, ?, SYSDATETIME())",
            [neg_days],
        )
        self._dbsm.commit(SD.Dst)
        logger.info("cleaned log records older than %d days", abs(rotation_days))

    # ------------------------------------------------------------------ #
    # Lock support                                                        #
    # ------------------------------------------------------------------ #

    def get_outbound_connection(self) -> pyodbc.Connection:
        return self._dbsm.get_connection(SD.Dst)
