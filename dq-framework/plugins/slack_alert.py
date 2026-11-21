import logging
import os

import requests

log = logging.getLogger(__name__)


def slack_fail_alert(context):
    """on_failure_callback: posts to Slack, or just logs when no webhook is configured."""
    from airflow.models import Variable

    url = Variable.get("SLACK_WEBHOOK_URL", default_var=None) or os.getenv("SLACK_WEBHOOK_URL")
    ti = context["task_instance"]
    text = (
        f":x: *DQ Pipeline FAILED*\n"
        f"DAG: `{ti.dag_id}` | Task: `{ti.task_id}`\n"
        f"Error: {context.get('exception')}\n"
        f"<{ti.log_url}|View logs>"
    )
    if not url:
        log.warning("SLACK ALERT (no SLACK_WEBHOOK_URL set, not sent):\n%s", text)
        return
    requests.post(url, json={"text": text}, timeout=10).raise_for_status()
    log.info("Slack alert sent for %s.%s", ti.dag_id, ti.task_id)
