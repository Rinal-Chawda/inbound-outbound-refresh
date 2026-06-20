"""Email notification service — sends alerts on job failure."""
from __future__ import annotations

import logging
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from app.config import Settings
from app.models import JobSummary

logger = logging.getLogger(__name__)


class NotificationService:
    def __init__(self, settings: Settings, app_name: str) -> None:
        self._settings = settings
        self._app_name = app_name

    def send_failure(
        self,
        job_id: int,
        summary: JobSummary,
        failed_tables: list[str],
        fatal_error: str | None = None,
    ) -> None:
        if not self._settings.email_enabled:
            logger.debug("email disabled — skipping failure notification")
            return

        recipients = self._settings.email_recipients
        if not recipients:
            logger.warning("EMAIL_TO is empty — cannot send notification")
            return

        subject = f"[{self._app_name}] Job #{job_id} FAILED"
        body = self._build_body(job_id, summary, failed_tables, fatal_error)

        try:
            self._send(subject, body, recipients)
            logger.info(
                "failure notification sent job_id=%d to=%s", job_id, recipients
            )
        except Exception as exc:
            logger.error("failed to send notification email: %s", exc)

    def _build_body(
        self,
        job_id: int,
        summary: JobSummary,
        failed_tables: list[str],
        fatal_error: str | None,
    ) -> str:
        lines = [
            f"Job #{job_id} completed with failures.",
            "",
            summary.pretty_print(),
        ]
        if failed_tables:
            lines += ["", "Failed tables:"]
            lines += [f"  - {t}" for t in failed_tables]
        if fatal_error:
            lines += ["", "Fatal error:", f"  {fatal_error}"]
        lines += ["", "Check Job_Run_Detail for per-table details."]
        return "\n".join(lines)

    def _send(self, subject: str, body: str, recipients: list[str]) -> None:
        s = self._settings
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = s.email_from
        msg["To"] = ", ".join(recipients)
        msg.attach(MIMEText(body, "plain"))

        with smtplib.SMTP(s.smtp_host, s.smtp_port, timeout=30) as smtp:
            smtp.ehlo()
            if s.smtp_user:
                smtp.starttls()
                smtp.login(s.smtp_user, s.smtp_password)
            smtp.sendmail(s.email_from, recipients, msg.as_string())
