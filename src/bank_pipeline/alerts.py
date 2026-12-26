"""Failure alerts for Airflow tasks.

Every failure writes one structured log line. When ALERT_WEBHOOK_URL is set, it also
posts a Slack-compatible message. Uses only the standard library because this module
runs inside Airflow's own Python environment.
"""
from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request

log = logging.getLogger(__name__)


def build_alert(context: dict) -> dict:
    """Pulls the facts an on-call engineer needs out of the Airflow task context."""
    task_instance = context.get("task_instance") or context.get("ti")
    return {
        "alert": "pipeline_task_failed",
        "dag_id": getattr(task_instance, "dag_id", None),
        "task_id": getattr(task_instance, "task_id", None),
        "run_id": getattr(task_instance, "run_id", None),
        "try_number": getattr(task_instance, "try_number", None),
        "error": str(context.get("exception")),
    }


def _post(text: str) -> None:
    """Sends the message when a webhook is configured. It never raises."""
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if not url:
        return
    request = urllib.request.Request(
        url,
        data=json.dumps({"text": text}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10):
            pass
    except (urllib.error.URLError, TimeoutError) as exc:
        log.error("Could not deliver the alert: %s", exc)


def notify_failure(context: dict) -> None:
    """Airflow failure callback. An alert problem can never hide the real error."""
    alert = build_alert(context)
    log.error(json.dumps(alert))
    _post(f"Pipeline failure: {alert['dag_id']}.{alert['task_id']} (run {alert['run_id']}): {alert['error']}")


def notify_warning(message: str) -> None:
    """Reports a problem that needs attention but does not stop the pipeline."""
    log.warning(json.dumps({"alert": "pipeline_warning", "message": message}))
    _post(f"Pipeline warning: {message}")
