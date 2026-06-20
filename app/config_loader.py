from __future__ import annotations

import json
from pathlib import Path

from app.models import AppConfig, DatabaseConfig, TableConfig


def load_app_config(config_file: str) -> AppConfig:
    path = Path(config_file)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path.resolve()}")

    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)

    app_s = data["app_settings"]
    db = data["database"]

    tables: list[TableConfig] = []
    for t in data.get("tables", []):
        cfg = TableConfig(
            name=t["name"],
            source_schema=t.get("source_schema", "dbo"),
            destination_schema=t.get("destination_schema", "dbo"),
            refresh_type=t["refresh_type"],
            enabled=t.get("enabled", True),
            columns=t.get("columns", []),
            primary_key_columns=t.get("primary_key_columns", []),
            last_modified_column=t.get("last_modified_column", ""),
            soft_delete_column=t.get("soft_delete_column", ""),
        )
        cfg.validate_incremental()  # fail fast on missing incremental fields
        tables.append(cfg)

    return AppConfig(
        name=app_s["name"],
        log_level=app_s.get("log_level", "INFO"),
        rotation_days=app_s.get("rotation_days", 30),
        db_type=db.get("type", "SQLServer"),
        inbound=DatabaseConfig(
            server=db["inbound"]["server"],
            db=db["inbound"]["db"],
        ),
        outbound=DatabaseConfig(
            server=db["outbound"]["server"],
            db=db["outbound"]["db"],
        ),
        tables=tables,
    )
