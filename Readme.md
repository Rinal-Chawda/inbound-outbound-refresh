# Structure

├── pyproject.toml              — PEP 517 package, deps, entry point
├── .env.example                — credentials + runtime override template
├── .gitignore
├── config/tables.json          — all 8 tables (4 full, 4 incremental)
├── sql/001_create_logging_tables.sql — DDL for Job_Run, Job_Run_Detail, App_Log, Incremental_Watermark
└── app/
    ├── models.py               — TableConfig, AppConfig, RunOptions, JobSummary, MergeResult
    ├── config.py               — pydantic-settings Settings (credentials from .env)
    ├── config_loader.py        — load_app_config() from tables.json; fail-fast validation
    ├── bootstrap.py            — build_container() wires all deps, logs startup env
    ├── main.py / cli.py        — Typer CLI: run / validate / show-config / watermarks
    ├── db/connection.py        — DbSessionManager adapted from reference (SQL Auth, SD enum)
    ├── repositories/
    │   ├── refresh_repo.py     — data-movement SQL (streaming, staging, swap, MERGE)
    │   └── job_log_repo.py     — audit SQL (Job_Run, watermarks, App_Log, cleanup)
    ├── services/
    │   ├── full_refresh.py     — streams source → staging → atomic TRUNCATE+INSERT swap
    │   ├── incremental.py      — changed rows → staging (+is_deleted) → MERGE
    │   ├── job_runner.py       — orchestrates tables, lock, cleanup, notifications
    │   ├── lock.py             — sp_getapplock concurrency guard
    │   └── notification.py     — smtplib failure email
    └── utils/
        ├── logging.py          — TimedRotatingFileHandler + console (from reference)
        └── retry.py            — with_retry() helper
		
		
# Usage

cp .env.example .env          # fill in credentials and server names in tables.json
pip install -e .

# DDL (run once on outbound DB)
sqlcmd -S OUTBOUND_ARCHIVE_02 -d OutboundReportingHub -i sql/001_create_logging_tables.sql

inbound-outbound-refresh validate          # test connectivity
inbound-outbound-refresh run --all         # run all enabled tables
inbound-outbound-refresh run --type full   # full-refresh tables only
inbound-outbound-refresh run --table LBLY  # single table
inbound-outbound-refresh watermarks        # inspect incremental watermarks		