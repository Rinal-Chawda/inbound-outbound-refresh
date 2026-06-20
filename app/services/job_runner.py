"""
Job Runner — orchestrates the full run lifecycle.

Lifecycle:
  1. Acquire sp_getapplock (prevents concurrent runs)
  2. Create Job_Run record
  3. Clean old log records
  4. For each resolved table:
       a. Create Job_Run_Detail record
       b. Dispatch to FullRefreshService or IncrementalService
  5. Update Job_Run with summary
  6. Send email notification if failures
  7. Release lock
"""
from __future__ import annotations

import logging
import traceback

from app.config import Settings
from app.models import AppConfig, JobSummary, RunOptions, TableResult
from app.repositories.job_log_repo import JobLogRepository
from app.services.full_refresh import FullRefreshService
from app.services.incremental import IncrementalService
from app.services.lock import SqlApplicationLock
from app.services.notification import NotificationService

logger = logging.getLogger(__name__)


class JobRunner:
    def __init__(
        self,
        settings: Settings,
        app_config: AppConfig,
        full_svc: FullRefreshService,
        inc_svc: IncrementalService,
        log_repo: JobLogRepository,
        notifier: NotificationService,
    ) -> None:
        self._settings = settings
        self._app_config = app_config
        self._full_svc = full_svc
        self._inc_svc = inc_svc
        self._log = log_repo
        self._notifier = notifier

    def run(self, options: RunOptions) -> JobSummary:
        # Resolve the target tables from CLI options
        try:
            tables = options.resolve_tables(self._app_config.tables)
        except ValueError as exc:
            logger.error("table resolution failed: %s", exc)
            raise

        logger.info(
            "job starting tables=%d trigger=%s dry_run=%s",
            len(tables), options.trigger, self._settings.dry_run,
        )

        # Acquire concurrency lock on outbound DB
        conn = self._log.get_outbound_connection()
        lock = SqlApplicationLock(conn)

        job_id: int | None = None
        results: list[TableResult] = []
        lock_error_msg: str | None = None

        try:
            lock.acquire()
        except Exception as exc:
            lock_error_msg = str(exc)
            logger.error("failed to acquire lock: %s", exc)
            raise

        try:
            # Create Job_Run record
            job_id = self._log.create_job_run(
                trigger_type=options.trigger,
                requested_by=options.requested_by,
                command_args=options.command_args,
            )
            logger.info("created job_id=%d", job_id)

            # Prune old log records
            try:
                self._log.clean_old_logs(self._app_config.rotation_days)
            except Exception as exc:
                logger.warning("log cleanup failed (non-fatal): %s", exc)

            # Process each table
            for table in tables:
                detail_id = self._log.create_detail(
                    job_id, table.name, table.refresh_type
                )
                logger.info(
                    "processing table=%s type=%s detail_id=%d",
                    table.name, table.refresh_type, detail_id,
                )
                if table.refresh_type == "full":
                    result = self._full_svc.run(table, job_id, detail_id)
                elif table.refresh_type == "incremental":
                    result = self._inc_svc.run(table, job_id, detail_id)
                else:
                    result = TableResult(
                        table_name=table.name,
                        refresh_type=table.refresh_type,
                        status="Skipped",
                        error_message=f"Unknown refresh_type '{table.refresh_type}'",
                    )
                    self._log.update_detail(detail_id, result)

                results.append(result)
                _log_result(result)

            summary = JobSummary.from_results(job_id, results)
            self._log.update_job_run(job_id, summary)
            logger.info("job complete:\n%s", summary.pretty_print())

            if summary.has_failures:
                failed_tables = [
                    r.table_name for r in results if r.status == "Failed"
                ]
                self._notifier.send_failure(job_id, summary, failed_tables)

            return summary

        except Exception as exc:
            err_msg = f"{type(exc).__name__}: {exc}"
            logger.error("job runner failed: %s\n%s", err_msg, traceback.format_exc())
            if job_id is not None:
                self._log.mark_job_run_failed(job_id, err_msg)
            if results:
                summary = JobSummary.from_results(job_id or 0, results)
            else:
                summary = JobSummary(job_id=job_id or 0, tables_failed=1)
            self._notifier.send_failure(
                job_id or 0,
                summary,
                [],
                fatal_error=err_msg,
            )
            raise

        finally:
            lock.release()


def _log_result(result: TableResult) -> None:
    if result.status == "Success":
        logger.info(
            "table=%s status=Success ins=%s upd=%s del=%s duration_ms=%s",
            result.table_name,
            result.rows_inserted,
            result.rows_updated,
            result.rows_deleted,
            result.duration_ms,
        )
    else:
        logger.error(
            "table=%s status=%s error=%s",
            result.table_name,
            result.status,
            result.error_message,
        )
