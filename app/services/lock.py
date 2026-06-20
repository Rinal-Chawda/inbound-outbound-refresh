"""
ConcurrencyLock — wraps SQL Server sp_getapplock so only one instance runs
at a time against a given outbound DB.

sp_getapplock return codes:
  0 or 1  → lock acquired
  -1      → timeout
  -2      → cancelled
  -3      → chosen as deadlock victim
  -999    → other error
"""
from __future__ import annotations

import logging

import pyodbc

logger = logging.getLogger(__name__)

_LOCK_RESOURCE = "InboundOutboundRefresh"


class ConcurrencyLockError(RuntimeError):
    pass


class SqlApplicationLock:
    def __init__(self, conn: pyodbc.Connection, resource: str = _LOCK_RESOURCE) -> None:
        self._conn = conn
        self._resource = resource
        self._acquired = False

    def acquire(self) -> None:
        csr = self._conn.cursor()
        # Wrap in a batch that captures the return value via SELECT
        csr.execute(
            """
            DECLARE @rc INT;
            EXEC @rc = sp_getapplock
                @Resource    = ?,
                @LockMode    = 'Exclusive',
                @LockOwner   = 'Session',
                @LockTimeout = 0;
            SELECT @rc;
            """,
            self._resource,
        )
        row = csr.fetchone()
        rc = int(row[0]) if row is not None else -999

        if rc < 0:
            msg = f"Another instance may be running — sp_getapplock rc={rc}"
            logger.error(msg)
            raise ConcurrencyLockError(msg)

        self._acquired = True
        logger.info("acquired app lock resource=%s rc=%d", self._resource, rc)

    def release(self) -> None:
        if not self._acquired:
            return
        try:
            csr = self._conn.cursor()
            csr.execute(
                "EXEC sp_releaseapplock @Resource = ?, @LockOwner = 'Session';",
                self._resource,
            )
            self._acquired = False
            logger.info("released app lock resource=%s", self._resource)
        except Exception as exc:
            logger.warning("could not release app lock: %s", exc)

    def __enter__(self) -> "SqlApplicationLock":
        self.acquire()
        return self

    def __exit__(self, *_args: object) -> None:
        self.release()
