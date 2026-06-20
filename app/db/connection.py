"""
DB connection manager — adapted from DbSessionManager reference.

Key changes from reference:
  - SQL Authentication (UID/PWD) instead of Trusted_Connection=yes
  - ODBC Driver 18 instead of legacy {SQL Server}
  - Snake_case method names
  - Removed DBTYPE enum (not needed — only Src/Dst roles)
  - Added column_exists() for soft-delete column detection
"""
from __future__ import annotations

import logging
import time
from enum import StrEnum
from typing import Any

import pyodbc


class SD(StrEnum):
    """Source (inbound) or Destination (outbound) connection role."""
    Src = "Src"
    Dst = "Dst"


class DbSessionManager:
    def __init__(self, app_name: str, query_timeout: int = 600) -> None:
        # key: SD -> (conn, cursor, server, db)
        self._conns: dict[SD, tuple[pyodbc.Connection, pyodbc.Cursor, str, str]] = {}
        self.app_name = app_name
        self.query_timeout = query_timeout

    def __del__(self) -> None:
        self.disconnect_all()

    # ------------------------------------------------------------------ #
    # Connection management                                               #
    # ------------------------------------------------------------------ #

    def connect(
        self,
        role: SD,
        server: str,
        db: str,
        user: str,
        password: str,
    ) -> None:
        if role in self._conns:
            raise RuntimeError(f"Already connected to {role}")

        conn_str = (
            f"DRIVER={{ODBC Driver 18 for SQL Server}};"
            f"SERVER={server.upper()};"
            f"DATABASE={db};"
            f"UID={user};"
            f"PWD={password};"
            f"APP={self.app_name};"
            "TrustServerCertificate=yes;"
        )
        conn = pyodbc.connect(conn_str, timeout=self.query_timeout)
        conn.autocommit = False
        csr = conn.cursor()
        self._conns[role] = (conn, csr, server.upper(), db)
        logging.info("connected role=%s server=%s db=%s", role, server.upper(), db)

    def use_db(self, role: SD, db: str) -> None:
        self.exec_sql(role, f"USE [{db}]")
        conn, csr, server, _ = self._conns[role]
        self._conns[role] = (conn, csr, server, db)

    # ------------------------------------------------------------------ #
    # SQL execution                                                       #
    # ------------------------------------------------------------------ #

    def exec_sql(
        self,
        role: SD,
        sql: str,
        params: Any = None,
    ) -> pyodbc.Cursor:
        conn, csr, server, db = self._conns[role]
        try:
            if isinstance(params, list) and params and isinstance(params[0], (list, tuple)):
                # Batch mode: list of rows
                csr.fast_executemany = True
                csr.executemany(sql, params)
            elif params is not None:
                csr.execute(sql, params)
            else:
                csr.execute(sql)
            return csr
        except Exception as exc:
            logging.error(
                "sql_error role=%s server=%s db=%s sql=%s", role, server, db, sql[:120]
            )
            raise exc

    def exec_sql_with_retry(
        self,
        role: SD,
        sql: str,
        params: Any = None,
        retries: int = 3,
        interval: int = 30,
    ) -> pyodbc.Cursor:
        """Retries on transient errors (e.g. replication lag)."""
        for attempt in range(1, retries + 1):
            try:
                return self.exec_sql(role, sql, params)
            except Exception as exc:
                if attempt == retries:
                    raise
                logging.warning(
                    "retry attempt=%d/%d sleep=%ds error=%s", attempt, retries, interval, exc
                )
                time.sleep(interval)
        raise RuntimeError("unreachable")

    # ------------------------------------------------------------------ #
    # Transaction management                                              #
    # ------------------------------------------------------------------ #

    def begin_tran(self, role: SD) -> None:
        self.exec_sql(role, "BEGIN TRANSACTION")

    def commit(self, role: SD) -> None:
        conn, _, server, db = self._conns[role]
        conn.commit()

    def rollback(self, role: SD) -> None:
        if role in self._conns:
            conn, _, server, db = self._conns[role]
            logging.warning("rollback role=%s server=%s db=%s", role, server, db)
            conn.rollback()

    def set_isolation_level(self, role: SD, level: str) -> None:
        self.exec_sql(role, f"SET TRANSACTION ISOLATION LEVEL {level}")

    # ------------------------------------------------------------------ #
    # Schema introspection                                                #
    # ------------------------------------------------------------------ #

    def get_table_columns(self, role: SD, table_name: str) -> list[str]:
        sql = """
            SELECT COLUMN_NAME
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_NAME = ?
            ORDER BY ORDINAL_POSITION
        """
        rows = self.exec_sql(role, sql, [table_name]).fetchall()
        return [r[0] for r in rows]

    def get_pk_columns(self, role: SD, table_name: str) -> list[str]:
        sql = """
            SELECT kcu.COLUMN_NAME
            FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
            JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
              ON kcu.CONSTRAINT_NAME = tc.CONSTRAINT_NAME
            WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
              AND kcu.TABLE_NAME = ?
            ORDER BY kcu.ORDINAL_POSITION
        """
        rows = self.exec_sql(role, sql, [table_name]).fetchall()
        return [r[0] for r in rows]

    def column_exists(self, role: SD, table_name: str, column_name: str) -> bool:
        sql = """
            SELECT COUNT(*)
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_NAME = ? AND COLUMN_NAME = ?
        """
        result = self.exec_sql(role, sql, [table_name, column_name]).fetchone()
        return bool(result and result[0] > 0)

    def table_exists(self, role: SD, table_name: str) -> bool:
        sql = "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = ?"
        result = self.exec_sql(role, sql, [table_name]).fetchone()
        return bool(result and result[0] > 0)

    def compare_schemas(self, table_name: str) -> dict[str, list[str]]:
        """Returns columns missing in destination vs source."""
        src_cols = set(self.get_table_columns(SD.Src, table_name))
        dst_cols = set(self.get_table_columns(SD.Dst, table_name))
        return {
            "missing_in_dst": sorted(src_cols - dst_cols),
            "missing_in_src": sorted(dst_cols - src_cols),
        }

    # ------------------------------------------------------------------ #
    # Connection accessors                                                #
    # ------------------------------------------------------------------ #

    def get_connection(self, role: SD) -> pyodbc.Connection:
        return self._conns[role][0]

    def get_cursor(self, role: SD) -> pyodbc.Cursor:
        return self._conns[role][1]

    def get_server(self, role: SD) -> str:
        return self._conns[role][2]

    def get_db(self, role: SD) -> str:
        return self._conns[role][3]

    def test_connectivity(self, role: SD) -> bool:
        try:
            self.exec_sql(role, "SELECT 1").fetchone()
            return True
        except Exception:
            return False

    # ------------------------------------------------------------------ #
    # Cleanup                                                             #
    # ------------------------------------------------------------------ #

    def disconnect(self, role: SD) -> None:
        if role in self._conns:
            conn, csr, server, db = self._conns.pop(role)
            try:
                csr.close()
                conn.close()
                logging.info("disconnected role=%s server=%s db=%s", role, server, db)
            except Exception:
                pass

    def disconnect_all(self) -> None:
        for role in list(self._conns.keys()):
            self.disconnect(role)
