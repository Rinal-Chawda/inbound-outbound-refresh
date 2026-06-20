from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class DatabaseConfig:
    server: str
    db: str


@dataclass
class AppConfig:
    name: str
    log_level: str
    rotation_days: int
    db_type: str
    inbound: DatabaseConfig
    outbound: DatabaseConfig
    tables: list[TableConfig]


@dataclass
class TableConfig:
    name: str
    source_schema: str
    destination_schema: str
    refresh_type: str          # 'full' | 'incremental'
    enabled: bool
    columns: list[str]         # empty = SELECT *
    primary_key_columns: list[str] = field(default_factory=list)
    last_modified_column: str = ""
    soft_delete_column: str = ""

    def validate_incremental(self) -> None:
        if self.refresh_type != "incremental":
            return
        errors: list[str] = []
        if not self.primary_key_columns:
            errors.append(f"  table '{self.name}': missing primary_key_columns")
        if not self.last_modified_column:
            errors.append(f"  table '{self.name}': missing last_modified_column")
        if not self.soft_delete_column:
            errors.append(f"  table '{self.name}': missing soft_delete_column")
        if errors:
            raise ValueError(
                "Incremental table config is incomplete:\n" + "\n".join(errors)
            )


@dataclass
class MergeResult:
    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def total(self) -> int:
        return self.inserted + self.updated + self.deleted


@dataclass
class TableResult:
    table_name: str
    refresh_type: str
    status: str = "Running"
    source_row_count: int = 0
    dest_row_count: int = 0
    rows_inserted: Optional[int] = None
    rows_updated: Optional[int] = None
    rows_deleted: Optional[int] = None
    watermark_from: Optional[str] = None
    watermark_to: Optional[str] = None
    error_message: Optional[str] = None
    error_stack_trace: Optional[str] = None
    duration_ms: Optional[int] = None


@dataclass
class JobSummary:
    job_id: int
    tables_total: int = 0
    tables_success: int = 0
    tables_failed: int = 0
    tables_skipped: int = 0
    rows_total: int = 0

    @property
    def has_failures(self) -> bool:
        return self.tables_failed > 0

    @classmethod
    def from_results(cls, job_id: int, results: list[TableResult]) -> "JobSummary":
        s = cls(job_id=job_id, tables_total=len(results))
        for r in results:
            if r.status == "Success":
                s.tables_success += 1
            elif r.status == "Failed":
                s.tables_failed += 1
            elif r.status == "Skipped":
                s.tables_skipped += 1
            s.rows_total += (r.rows_inserted or 0) + (r.rows_updated or 0)
        return s

    def pretty_print(self) -> str:
        status = "FAILED" if self.has_failures else "SUCCESS"
        return (
            f"Job #{self.job_id} — {status}\n"
            f"  Tables : {self.tables_total} total | "
            f"{self.tables_success} ok | {self.tables_failed} failed\n"
            f"  Rows   : {self.rows_total:,} moved"
        )


@dataclass
class RunOptions:
    all_tables: bool = False
    type_: Optional[str] = None
    single_table: Optional[str] = None
    table_list: Optional[str] = None
    trigger: str = "manual"
    requested_by: Optional[str] = None

    @property
    def command_args(self) -> str:
        parts: list[str] = []
        if self.all_tables:
            parts.append("--all")
        if self.type_:
            parts.append(f"--type {self.type_}")
        if self.single_table:
            parts.append(f"--table {self.single_table}")
        if self.table_list:
            parts.append(f"--tables {self.table_list}")
        parts.append(f"--trigger {self.trigger}")
        return " ".join(parts)

    def resolve_tables(self, all_tables: list[TableConfig]) -> list[TableConfig]:
        enabled = [t for t in all_tables if t.enabled]
        if self.all_tables:
            return enabled
        if self.type_:
            return [t for t in enabled if t.refresh_type == self.type_]
        if self.single_table:
            found = [t for t in enabled if t.name == self.single_table]
            if not found:
                raise ValueError(
                    f"Table '{self.single_table}' not found or not enabled"
                )
            return found
        if self.table_list:
            names = {n.strip() for n in self.table_list.split(",")}
            return [t for t in enabled if t.name in names]
        return enabled
