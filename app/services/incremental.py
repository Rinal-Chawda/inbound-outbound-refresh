"""
Incremental Refresh Service — syncs only changed rows since last watermark.

Algorithm:
  1. Read last watermark from dbo.Incremental_Watermark
  2. Fetch rows WHERE last_modified_col > last_watermark (full load if no watermark)
  3. If no rows → skip
  4. Create staging on dest (dest schema + soft_delete_col if not present)
  5. Bulk-insert changed rows into staging
  6. MERGE staging → live table:
       - src.is_deleted = 1  → DELETE from dest
       - src.is_deleted = 0  → UPDATE or INSERT
  7. Update watermark ONLY on success
"""
from __future__ import annotations

import logging
import time

from app.models import TableConfig, TableResult
from app.repositories.job_log_repo import JobLogRepository
from app.repositories.refresh_repo import RefreshRepository, staging_name

logger = logging.getLogger(__name__)


class IncrementalService:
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
        result = TableResult(table_name=table.name, refresh_type="incremental")
        t0 = time.monotonic()
        stage = staging_name(table.name)

        try:
            # 1. Load watermark
            last_watermark = self._log.get_watermark(table.name)
            result.watermark_from = last_watermark
            logger.info(
                "incremental table=%s watermark_from=%s dry_run=%s",
                table.name, last_watermark, self.dry_run,
            )

            # 2. Fetch changed rows from source
            source_cols, rows, new_watermark = self._refresh.fetch_changed_rows(
                table, last_watermark
            )
            result.source_row_count = len(rows)
            logger.info(
                "incremental table=%s changed_rows=%d new_watermark=%s",
                table.name, len(rows), new_watermark,
            )

            # 3. Nothing to do
            if not rows:
                result.status = "Success"
                result.rows_inserted = 0
                result.rows_updated = 0
                result.rows_deleted = 0
                result.duration_ms = int((time.monotonic() - t0) * 1000)
                self._log.update_detail(detail_id, result)
                logger.info("incremental table=%s no changes — skipped", table.name)
                return result

            if self.dry_run:
                result.status = "Success"
                result.rows_inserted = 0
                result.rows_updated = 0
                result.rows_deleted = 0
                result.watermark_to = new_watermark
                result.duration_ms = int((time.monotonic() - t0) * 1000)
                self._log.update_detail(detail_id, result)
                return result

            # 4. Create staging (dest schema + soft_delete_col)
            stage_cols = self._refresh.create_incremental_staging(table, stage)
            logger.debug(
                "incremental table=%s staging=%s cols=%s", table.name, stage, stage_cols
            )

            # 5. Bulk-insert into staging
            self._refresh.bulk_insert_to_staging(
                table.destination_schema, stage, stage_cols, source_cols, rows
            )
            logger.info(
                "incremental table=%s staged %d rows", table.name, len(rows)
            )

            # 6. MERGE staging → live
            merge_result = self._refresh.merge_incremental_staging_to_live(
                table, stage, stage_cols
            )
            logger.info(
                "incremental table=%s merge ins=%d upd=%d del=%d",
                table.name, merge_result.inserted, merge_result.updated, merge_result.deleted,
            )

            # 7. Update watermark on success
            if new_watermark is not None:
                self._log.update_watermark(table.name, new_watermark, job_id)

            result.dest_row_count = self._refresh.count_dest_rows(table)
            result.rows_inserted = merge_result.inserted
            result.rows_updated = merge_result.updated
            result.rows_deleted = merge_result.deleted
            result.watermark_to = new_watermark
            result.status = "Success"

        except Exception as exc:
            import traceback
            logger.error("incremental FAILED table=%s: %s", table.name, exc)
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
