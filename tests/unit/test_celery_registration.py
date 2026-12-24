"""Regression test: a fresh process importing app.celery_app must register every task."""

import json
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

EXPECTED_TASKS = {
    "webhookforge.deliver_webhook",
    "webhookforge.dispatch_event",
    "webhookforge.sweep_undispatched_outbox",
}


def test_celery_app_registers_expected_tasks() -> None:
    """Ensure task registration works without relying on prior test imports."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import json; "
                "from app.celery_app import celery_app; "
                "celery_app.loader.import_default_modules(); "
                "print(json.dumps(sorted(celery_app.tasks.keys())))"
            ),
        ],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    registered_tasks = set(json.loads(result.stdout.strip().splitlines()[-1]))
    missing = EXPECTED_TASKS - registered_tasks
    assert not missing, f"Missing registered Celery tasks: {sorted(missing)}"
