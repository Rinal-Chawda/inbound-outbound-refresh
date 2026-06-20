"""
Refresh Repository — handles all data-movement SQL.

Design:
  - Full refresh   : stream source rows → staging on dest → TRUNCATE+INSERT swap
  - Incremental    : fetch changed rows → staging on dest (+ soft_delete_col) → MERGE
  - Staging names  : _stg_{table_name} (prefixed to avoid collision with real tables)
  - All identifiers are bracketed for SQL Server safety.
"""
from __future__ import annotations

import logging
from collections.abc import Iterator

from app.db.connection import SD, DbSessionManager
from app.models import MergeResult, TableConfig

logger = logging.getLogger(__name__)

_STAGING_PREFIX = "_stg_"


def staging_name(table_name: str) -> str:
    return f"{_STAGING_PREFIX}{table_name}"


class RefreshRepository:
    def __init__(self, dbsm: DbSessionManager, batch_size: int = 5000) -> None:
        self._dbsm = dbsm
        self.batch_size = batch_size

    # ------------------------------------------------------------------ #
    # Source (inbound) operations                                        #
    # ------------------------------------------------------------------ #

    def count_source_rows(self, table: TableConfig) -> int:
        sql = f"SELECT COUNT(*) FROM [{table.source_schema}].[{table.name}]"
        result = self._dbsm.exec_sql(SD.Src, sql).fetchone()
        return int(result[0]) if result else 0

    def stream_source_rows(
        self, table: TableConfig
    ) -> Iterator[tuple[list[str], list[tuple]]]:
        """Yields (col_names, batch_of_rows) without loading all into memory."""
        col_clause = (
            ", ".join(f"[{c}]" for c in table.columns) if table.columns else "*"
        )
        sql = f"SELECT {col_clause} FROM [{table.source_schema}].[{table.name}]"
        csr = self._dbsm.exec_sql(SD.Src, sql)
        col_names = [d[0] for d in csr.description] if csr.description else []

        while True:
            batch = csr.fetchmany(self.batch_size)
            if not batch:
                break
            yield col_names, list(batch)

    def fetch_changed_rows(
        self, table: TableConfig, last_watermark: str | None
    ) -> tuple[list[str], list[tuple], str | None]:
        """Fetches rows changed since last_watermark.

        Returns (col_names, rows, new_watermark).
        new_watermark is the MAX of last_modified_column in the result set.
        """
        col_clause = (
            ", ".join(f"[{c}]" for c in table.columns) if table.columns else "*"
        )
        lm_col = table.last_modified_column

        if last_watermark is None:
            sql = (
                f"SELECT {col_clause} "
                f"FROM [{table.source_schema}].[{table.name}] "
                f"ORDER BY [{lm_col}]"
            )
            csr = self._dbsm.exec_sql(SD.Src, sql)
        else:
            sql = (
                f"SELECT {col_clause} "
                f"FROM [{table.source_schema}].[{table.name}] "
                f"WHERE [{lm_col}] > ? "
                f"ORDER BY [{lm_col}]"
            )
            csr = self._dbsm.exec_sql(SD.Src, sql, last_watermark)

        col_names = [d[0] for d in csr.description] if csr.description else []
        rows = csr.fetchall()

        if not rows:
            return col_names, [], last_watermark

        # Compute new watermark from max value of the watermark column
        try:
            wm_idx = col_names.index(lm_col)
            new_watermark = str(max(row[wm_idx] for row in rows))
        except (ValueError, TypeError):
            logger.warning(
                "could not compute new watermark for %s col=%s", table.name, lm_col
            )
            new_watermark = last_watermark

        return col_names, list(rows), new_watermark

    # ------------------------------------------------------------------ #
    # Destination (outbound) — staging lifecycle                         #
    # ------------------------------------------------------------------ #

    def drop_staging_if_exists(self, dest_schema: str, stage: str) -> None:
        sql = (
            f"IF OBJECT_ID('{dest_schema}.{stage}', 'U') IS NOT NULL "
            f"DROP TABLE [{dest_schema}].[{stage}]"
        )
        self._dbsm.exec_sql(SD.Dst, sql)
        self._dbsm.commit(SD.Dst)

    def create_full_staging(self, table: TableConfig, stage: str) -> list[str]:
        """Creates staging from the columns selected for this refresh.

        A configured ``columns`` list intentionally supports copying a subset of
        a destination table.  Cloning with ``*`` would instead include
        destination-only columns and make the streaming insert require fields
        that were never selected from the source.
        """
        dest_schema = table.destination_schema
        self.drop_staging_if_exists(dest_schema, stage)
        col_clause = ", ".join(f"[{c}]" for c in table.columns) if table.columns else "*"
        self._dbsm.exec_sql(
            SD.Dst,
            f"SELECT TOP 0 {col_clause} INTO [{dest_schema}].[{stage}] "
            f"FROM [{dest_schema}].[{table.name}]",
        )
        self._dbsm.commit(SD.Dst)
        return self._dbsm.get_table_columns(SD.Dst, stage)

    def create_incremental_staging(self, table: TableConfig, stage: str) -> list[str]:
        """Creates staging on dest, adds soft_delete_col if dest table lacks it."""
        dest_schema = table.destination_schema
        self.drop_staging_if_exists(dest_schema, stage)
        self._dbsm.exec_sql(
            SD.Dst,
            f"SELECT TOP 0 * INTO [{dest_schema}].[{stage}] "
            f"FROM [{dest_schema}].[{table.name}]",
        )
        self._dbsm.commit(SD.Dst)

        # Add soft_delete column to staging if not already in dest schema
        if not self._dbsm.column_exists(SD.Dst, stage, table.soft_delete_column):
            self._dbsm.exec_sql(
                SD.Dst,
                f"ALTER TABLE [{dest_schema}].[{stage}] "
                f"ADD [{table.soft_delete_column}] BIT NOT NULL DEFAULT 0",
            )
            self._dbsm.commit(SD.Dst)

        return self._dbsm.get_table_columns(SD.Dst, stage)

    def bulk_insert_to_staging(
        self,
        dest_schema: str,
        stage: str,
        stage_cols: list[str],
        source_cols: list[str],
        rows: list[tuple],
    ) -> int:
        """Inserts rows into staging, remapping source column order to staging order.

        Returns total rows inserted.
        """
        # Build index mapping: for each staging col, find its position in source_cols
        try:
            col_indices = [source_cols.index(c) for c in stage_cols]
        except ValueError as exc:
            raise ValueError(
                f"Column mismatch between source and staging for {stage}: {exc}"
            ) from exc

        col_list = ", ".join(f"[{c}]" for c in stage_cols)
        placeholders = ", ".join(["?"] * len(stage_cols))
        sql = f"INSERT INTO [{dest_schema}].[{stage}] ({col_list}) VALUES ({placeholders})"

        total = 0
        for i in range(0, len(rows), self.batch_size):
            batch = rows[i : i + self.batch_size]
            reordered = [[row[idx] for idx in col_indices] for row in batch]
            self._dbsm.exec_sql(SD.Dst, sql, reordered)
            self._dbsm.commit(SD.Dst)
            total += len(batch)
            logger.debug("staging insert batch offset=%d n=%d", i, len(batch))

        return total

    def bulk_insert_to_staging_streaming(
        self,
        dest_schema: str,
        stage: str,
        stage_cols: list[str],
        source_stream: Iterator[tuple[list[str], list[tuple]]],
    ) -> int:
        """Inserts from a streaming source without loading all rows into memory."""
        col_list = ", ".join(f"[{c}]" for c in stage_cols)
        placeholders = ", ".join(["?"] * len(stage_cols))
        sql = f"INSERT INTO [{dest_schema}].[{stage}] ({col_list}) VALUES ({placeholders})"

        total = 0
        col_indices: list[int] | None = None

        for source_cols, batch in source_stream:
            if col_indices is None:
                try:
                    col_indices = [source_cols.index(c) for c in stage_cols]
                except ValueError as exc:
                    raise ValueError(
                        f"Column mismatch for {stage}: {exc}"
                    ) from exc

            reordered = [[row[idx] for idx in col_indices] for row in batch]
            self._dbsm.exec_sql(SD.Dst, sql, reordered)
            self._dbsm.commit(SD.Dst)
            total += len(batch)
            logger.debug("streaming insert total_so_far=%d", total)

        return total

    # ------------------------------------------------------------------ #
    # Destination — swap / merge operations                              #
    # ------------------------------------------------------------------ #

    def count_staging_rows(self, dest_schema: str, stage: str) -> int:
        sql = f"SELECT COUNT(*) FROM [{dest_schema}].[{stage}]"
        result = self._dbsm.exec_sql(SD.Dst, sql).fetchone()
        return int(result[0]) if result else 0

    def count_dest_rows(self, table: TableConfig) -> int:
        sql = f"SELECT COUNT(*) FROM [{table.destination_schema}].[{table.name}]"
        result = self._dbsm.exec_sql(SD.Dst, sql).fetchone()
        return int(result[0]) if result else 0

    def swap_full_staging_to_live(
        self,
        table: TableConfig,
        stage: str,
        stage_cols: list[str],
    ) -> int:
        """Atomically replaces dest table data with staging contents.

        Performs TRUNCATE + INSERT in a single transaction, then drops staging.
        Returns rows inserted.
        """
        dest_schema = table.destination_schema
        col_list = ", ".join(f"[{c}]" for c in stage_cols)

        self._dbsm.begin_tran(SD.Dst)
        try:
            self._dbsm.exec_sql(
                SD.Dst, f"TRUNCATE TABLE [{dest_schema}].[{table.name}]"
            )
            csr = self._dbsm.exec_sql(
                SD.Dst,
                f"INSERT INTO [{dest_schema}].[{table.name}] ({col_list}) "
                f"SELECT {col_list} FROM [{dest_schema}].[{stage}]",
            )
            row_count = csr.rowcount
            self._dbsm.commit(SD.Dst)
        except Exception:
            self._dbsm.rollback(SD.Dst)
            raise

        self._dbsm.exec_sql(
            SD.Dst, f"DROP TABLE [{dest_schema}].[{stage}]"
        )
        self._dbsm.commit(SD.Dst)
        return row_count

    def merge_incremental_staging_to_live(
        self,
        table: TableConfig,
        stage: str,
        stage_cols: list[str],
    ) -> MergeResult:
        """MERGEs staging into live table handling soft-deletes.

        Rows with soft_delete_col=1  → physical DELETE from dest
        Rows with soft_delete_col=0  → UPDATE matched rows
        New non-deleted rows         → INSERT
        Returns MergeResult with per-action counts.
        """
        dest_schema = table.destination_schema
        pk_cols = table.primary_key_columns
        soft_del = table.soft_delete_column

        on_clause = " AND ".join(
            f"tgt.[{pk}] = src.[{pk}]" for pk in pk_cols
        )
        # Non-PK, non-soft-delete columns to UPDATE
        update_cols = [
            c for c in stage_cols if c not in pk_cols and c != soft_del
        ]
        update_set = (
            ", ".join(f"tgt.[{c}] = src.[{c}]" for c in update_cols)
            if update_cols
            else "tgt.[{pk_cols[0]}] = tgt.[{pk_cols[0]}]"  # no-op fallback
        )
        col_list = ", ".join(f"[{c}]" for c in stage_cols if c != soft_del)
        src_col_list = ", ".join(f"src.[{c}]" for c in stage_cols if c != soft_del)

        merge_sql = f"""
            MERGE INTO [{dest_schema}].[{table.name}] AS tgt
            USING [{dest_schema}].[{stage}] AS src
                ON ({on_clause})
            WHEN MATCHED AND src.[{soft_del}] = 1
                THEN DELETE
            WHEN MATCHED AND COALESCE(src.[{soft_del}], 0) = 0
                THEN UPDATE SET {update_set}
            WHEN NOT MATCHED BY TARGET AND COALESCE(src.[{soft_del}], 0) = 0
                THEN INSERT ({col_list}) VALUES ({src_col_list})
            OUTPUT $action;
        """

        self._dbsm.begin_tran(SD.Dst)
        try:
            csr = self._dbsm.exec_sql(SD.Dst, merge_sql)
            actions = [row[0] for row in (csr.fetchall() or [])]
            self._dbsm.commit(SD.Dst)
        except Exception:
            self._dbsm.rollback(SD.Dst)
            raise

        self._dbsm.exec_sql(
            SD.Dst, f"DROP TABLE [{dest_schema}].[{stage}]"
        )
        self._dbsm.commit(SD.Dst)

        result = MergeResult()
        for action in actions:
            if action == "INSERT":
                result.inserted += 1
            elif action == "UPDATE":
                result.updated += 1
            elif action == "DELETE":
                result.deleted += 1

        return result
