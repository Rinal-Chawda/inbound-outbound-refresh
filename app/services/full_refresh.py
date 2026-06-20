"""
Full Refresh Service — replaces the destination table entirely.

Algorithm:
  1. Count source rows
  2. Create staging on destination (clone of dest schema, TOP 0)
  3. Stream source rows into staging in batches
  4. Validate: staging row count >= source row count
  5. TRUNCATE dest + INSERT from staging in one transaction (atomic swap)
  6. DROP staging
"""
from __future__ import annotations

import logging
import time

from app.models import TableConfig, TableResult
from app.repositories.job_log_repo import JobLogRepository
from app.repositories.refresh_repo import RefreshRepository, staging_name

logger = logging.getLogger(__name__)


class FullRefreshService:
    def __init__(
        self,
        refresh_repo: RefreshRepository,
        log_repo: JobLogRepository,
        dry_run: bool = False,
    ) -> None:
        self._refresh = refresh_repo
        self._log = log_repo
        self.dry_run = dry_run

    def run(
        self,
        table: TableConfig,
        job_id: int,
        detail_id: int,
    ) -> TableResult:
        result = TableResult(table_name=table.name, refresh_type="full")
        t0 = time.monotonic()
        stage = staging_name(table.name)

        try:
            # 1. Count source
            source_count = self._refresh.count_source_rows(table)
            result.source_row_count = source_count
            logger.info(
                "full_refresh table=%s source_rows=%d dry_run=%s",
                table.name, source_count, self.dry_run,
            )

            if self.dry_run:
                result.status = "Success"
                result.rows_inserted = 0
                result.duration_ms = int((time.monotonic() - t0) * 1000)
                return result

            # 2. Create staging
            stage_cols = self._refresh.create_full_staging(table, stage)
            logger.debug("full_refresh table=%s staging=%s cols=%d", table.name, stage, len(stage_cols))

            # 3. Stream rows source → staging
            source_stream = self._refresh.stream_source_rows(table)
            inserted = self._refresh.bulk_insert_to_staging_streaming(
                table.destination_schema, stage, stage_cols, source_stream
            )
            logger.info("full_refresh table=%s staged=%d rows", table.name, inserted)

            # 4. Validate staging count
            staged_count = self._refresh.count_staging_rows(table.destination_schema, stage)
            if staged_count < source_count:
                raise RuntimeError(
                    f"Staging count {staged_count} < source count {source_count} "
                    f"— aborting swap for {table.name}"
                )

            # 5. Atomic swap
            rows_swapped = self._refresh.swap_full_staging_to_live(table, stage, stage_cols)
            logger.info(
                "full_refresh table=%s swapped=%d rows", table.name, rows_swapped
            )

            # 6. Count destination post-swap
            result.dest_row_count = self._refresh.count_dest_rows(table)
            result.rows_inserted = rows_swapped
            result.status = "Success"

        except Exception as exc:
            import traceback
            logger.error("full_refresh FAILED table=%s: %s", table.name, exc)
            result.status = "Failed"
            result.error_message = str(exc)
            result.error_stack_trace = traceback.format_exc()
            # Best-effort staging cleanup
            try:
                self._refresh.drop_staging_if_exists(table.destination_schema, stage)
            except Exception:
                pass

        finally:
            result.duration_ms = int((time.monotonic() - t0) * 1000)
            self._log.update_detail(detail_id, result)

        return result
