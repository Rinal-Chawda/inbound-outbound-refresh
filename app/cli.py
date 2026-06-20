"""
CLI — built with Typer.

Commands:
  run         Run refresh for selected tables
  validate    Validate config and DB connectivity without moving data
  show-config Print resolved config (no credentials)
  watermarks  Show current incremental watermarks
"""
from __future__ import annotations

import sys
from typing import Optional

import typer

from app.bootstrap import build_container
from app.config import Settings
from app.models import RunOptions

app = typer.Typer(
    name="inbound-outbound-refresh",
    help="Copies tables from inbound (S2) to outbound (S1) via Full or Incremental refresh.",
    add_completion=False,
)


def _get_settings() -> Settings:
    try:
        return Settings()
    except Exception as exc:
        typer.echo(f"ERROR: Failed to load settings — {exc}", err=True)
        typer.echo("  Check that .env exists and all required variables are set.", err=True)
        raise typer.Exit(code=1) from exc


@app.command("run")
def cmd_run(
    all_tables: bool = typer.Option(False, "--all", help="Run all enabled tables"),
    type_: Optional[str] = typer.Option(
        None, "--type", "-t",
        help="Run tables of a specific type: 'full' or 'incremental'",
    ),
    table: Optional[str] = typer.Option(
        None, "--table",
        help="Run a single table by name",
    ),
    tables: Optional[str] = typer.Option(
        None, "--tables",
        help="Comma-separated list of table names to run",
    ),
    trigger: str = typer.Option("manual", "--trigger", help="Trigger source label"),
    requested_by: Optional[str] = typer.Option(
        None, "--requested-by", help="User or scheduler that triggered this run"
    ),
) -> None:
    """Run the refresh for selected tables."""
    options = RunOptions(
        all_tables=all_tables,
        type_=type_,
        single_table=table,
        table_list=tables,
        trigger=trigger,
        requested_by=requested_by,
    )

    settings = _get_settings()
    try:
        container = build_container(settings)
    except Exception as exc:
        typer.echo(f"ERROR: Startup failed — {exc}", err=True)
        raise typer.Exit(code=1) from exc

    try:
        summary = container.job_runner.run(options)
    except Exception as exc:
        typer.echo(f"ERROR: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    finally:
        container.dbsm.disconnect_all()

    typer.echo(summary.pretty_print())
    if summary.has_failures:
        raise typer.Exit(code=1)


@app.command("validate")
def cmd_validate(
    check_tables: bool = typer.Option(
        True, "--check-tables/--no-check-tables",
        help="Verify each table exists in source and destination",
    ),
) -> None:
    """Validate config and DB connectivity without moving any data."""
    settings = _get_settings()
    typer.echo("Loading config ...")
    try:
        from app.config_loader import load_app_config
        cfg = load_app_config(settings.config_file)
        typer.echo(
            f"  Config OK — {len(cfg.tables)} tables "
            f"({sum(1 for t in cfg.tables if t.enabled)} enabled)"
        )
    except Exception as exc:
        typer.echo(f"  Config FAILED: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo("Connecting to databases ...")
    try:
        container = build_container(settings)
    except Exception as exc:
        typer.echo(f"  DB connection FAILED: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    try:
        from app.db.connection import SD
        src_ok = container.dbsm.test_connectivity(SD.Src)
        dst_ok = container.dbsm.test_connectivity(SD.Dst)
        typer.echo(f"  Inbound  (Src): {'OK' if src_ok else 'FAILED'}")
        typer.echo(f"  Outbound (Dst): {'OK' if dst_ok else 'FAILED'}")

        if check_tables:
            typer.echo("Checking tables ...")
            errors: list[str] = []
            for t in cfg.tables:
                if not t.enabled:
                    continue
                if not container.dbsm.table_exists(SD.Src, t.name):
                    errors.append(f"  source missing: {t.source_schema}.{t.name}")
                if not container.dbsm.table_exists(SD.Dst, t.name):
                    errors.append(f"  dest missing:   {t.destination_schema}.{t.name}")
            if errors:
                for e in errors:
                    typer.echo(e, err=True)
                raise typer.Exit(code=1)
            typer.echo(f"  All {sum(1 for t in cfg.tables if t.enabled)} tables found OK")

    finally:
        container.dbsm.disconnect_all()

    typer.echo("Validation PASSED")


@app.command("show-config")
def cmd_show_config() -> None:
    """Print resolved app config (no credentials shown)."""
    settings = _get_settings()
    try:
        from app.config_loader import load_app_config
        cfg = load_app_config(settings.config_file)
    except Exception as exc:
        typer.echo(f"ERROR: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(f"App name    : {cfg.name}")
    typer.echo(f"Log level   : {cfg.log_level}")
    typer.echo(f"Rotation    : {cfg.rotation_days} days")
    typer.echo(f"Inbound     : {cfg.inbound.server}/{cfg.inbound.db}")
    typer.echo(f"Outbound    : {cfg.outbound.server}/{cfg.outbound.db}")
    typer.echo(f"Dry run     : {settings.dry_run}")
    typer.echo(f"Batch size  : {settings.batch_size}")
    typer.echo(f"Retry count : {settings.retry_count}")
    typer.echo("")
    typer.echo(f"{'Table':<30} {'Type':<12} {'Enabled':<8} {'PKs'}")
    typer.echo("-" * 72)
    for t in cfg.tables:
        pks = ", ".join(t.primary_key_columns) if t.primary_key_columns else "-"
        typer.echo(
            f"{t.name:<30} {t.refresh_type:<12} {str(t.enabled):<8} {pks}"
        )


@app.command("watermarks")
def cmd_watermarks() -> None:
    """Show current incremental watermarks stored in outbound DB."""
    settings = _get_settings()
    try:
        container = build_container(settings)
    except Exception as exc:
        typer.echo(f"ERROR: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    try:
        inc_tables = [
            t for t in container.app_config.tables
            if t.refresh_type == "incremental" and t.enabled
        ]
        if not inc_tables:
            typer.echo("No incremental tables configured.")
            return

        typer.echo(f"{'Table':<30} {'Last watermark':<30} {'Column'}")
        typer.echo("-" * 72)
        for t in inc_tables:
            wm = container.log_repo.get_watermark(t.name)
            typer.echo(
                f"{t.name:<30} {(wm or 'n/a (first run)'):<30} {t.last_modified_column}"
            )
    finally:
        container.dbsm.disconnect_all()
