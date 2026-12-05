"""CLI entry for the Phase 3 fault-injection evaluation.

Usage:
    uv run python eval/run_faults.py

Brings up the Compose broker (deploy/docker-compose.yml), waits for it to be
ready, runs every fault scenario 10 times against the real ``diagnose_group``
tool path, and prints a confusion matrix with Wilson intervals.
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka.admin import AdminClient

from eval.faults.runner import run_all
from eval.report import build_report

COMPOSE_FILE = Path("deploy/docker-compose.yml")
BOOTSTRAP = "localhost:9092"


def compose_up() -> None:
    subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_FILE), "up", "-d"],
        check=True,
    )


def wait_for_broker(retries: int = 60, delay: float = 1.0) -> bool:
    for _ in range(retries):
        try:
            admin = AdminClient(
                {"bootstrap.servers": BOOTSTRAP, "security.protocol": "PLAINTEXT"}
            )
            metadata = admin.list_topics(timeout=3)
            if metadata.brokers:
                return True
        except Exception:
            pass
        time.sleep(delay)
    return False


def main() -> int:
    compose_up()
    if not wait_for_broker():
        print("broker did not become ready on", BOOTSTRAP, file=sys.stderr)
        return 1

    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        results, scenarios = run_all(Path(tmp))
    print(build_report(results, scenarios))
    return 0


if __name__ == "__main__":
    sys.exit(main())
