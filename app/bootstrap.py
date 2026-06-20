"""
Dependency injection container — wires everything together.

Mirrors the InboundOutboundApp reference pattern:
  - Load JSON config once at startup
  - Set up logging
  - Connect to both DBs
  - Build all services
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

from app.config import Settings
from app.config_loader import load_app_config
from app.db.connection import DbSessionManager, SD
from app.models import AppConfig
from app.repositories.job_log_repo import JobLogRepository
from app.repositories.refresh_repo import RefreshRepository
from app.services.full_refresh import FullRefreshService
from app.services.incremental import IncrementalService
from app.services.job_runner import JobRunner
from app.services.notification import NotificationService
from app.utils.logging import log_environment, setup_logging

APP_VERSION = "1.0.0"
logger = logging.getLogger(__name__)


@dataclass
class Container:
    dbsm: DbSessionManager
    app_config: AppConfig
    refresh_repo: RefreshRepository
    log_repo: JobLogRepository
    full_svc: FullRefreshService
    inc_svc: IncrementalService
    notifier: NotificationService
    job_runner: JobRunner


def build_container(settings: Settings) -> Container:
    """Loads config, sets up logging, connects DBs, builds all services."""
    # 1. Load JSON config (fails fast on bad incremental config)
    app_config = load_app_config(settings.config_file)

    # 2. Set up logging (file + console)
    setup_logging(
        app_name=app_config.name,
        log_level=app_config.log_level,
        rotation_days=app_config.rotation_days,
    )
    log_environment(app_name=app_config.name, app_version=APP_VERSION)

    logger.info(
        "loaded config tables=%d (full=%d incremental=%d) dry_run=%s",
        len(app_config.tables),
        sum(1 for t in app_config.tables if t.refresh_type == "full" and t.enabled),
        sum(1 for t in app_config.tables if t.refresh_type == "incremental" and t.enabled),
        settings.dry_run,
    )

    # 3. Build connection manager
    dbsm = DbSessionManager(
        app_name=app_config.name,
        query_timeout=settings.query_timeout_seconds,
    )

    # 4. Connect inbound (source)
    dbsm.connect(
        role=SD.Src,
        server=app_config.inbound.server,
        db=app_config.inbound.db,
        user=settings.inbound_db_user,
        password=settings.inbound_db_password,
    )

    # 5. Connect outbound (destination + log)
    dbsm.connect(
        role=SD.Dst,
        server=app_config.outbound.server,
        db=app_config.outbound.db,
        user=settings.outbound_db_user,
        password=settings.outbound_db_password,
    )

    # 6. Build repositories
    refresh_repo = RefreshRepository(dbsm=dbsm, batch_size=settings.batch_size)
    log_repo = JobLogRepository(
        dbsm=dbsm, app_name=app_config.name, app_version=APP_VERSION
    )

    # 7. Build services
    notifier = NotificationService(settings=settings, app_name=app_config.name)
    full_svc = FullRefreshService(
        refresh_repo=refresh_repo, log_repo=log_repo, dry_run=settings.dry_run
    )
    inc_svc = IncrementalService(
        refresh_repo=refresh_repo, log_repo=log_repo, dry_run=settings.dry_run
    )
    job_runner = JobRunner(
        settings=settings,
        app_config=app_config,
        full_svc=full_svc,
        inc_svc=inc_svc,
        log_repo=log_repo,
        notifier=notifier,
    )

    return Container(
        dbsm=dbsm,
        app_config=app_config,
        refresh_repo=refresh_repo,
        log_repo=log_repo,
        full_svc=full_svc,
        inc_svc=inc_svc,
        notifier=notifier,
        job_runner=job_runner,
    )
