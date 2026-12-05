"""Runner for Phase 3 fault scenarios.

Executes each injected scenario N times against a live Compose broker, calls
``diagnose_group`` (the real MCP tool path) while the fault is active, and
records the verdicts for reporting.
"""

from __future__ import annotations

import time
import uuid
from pathlib import Path

from kafkaops.audit import AuditLogger, NullAuditMirror
from kafkaops.config import load_policy
from kafkaops.kafka_adapter import ConfluentReadAdapter
from kafkaops.sampler import SampleStore
from kafkaops.tools import Services, diagnose_group

from eval.faults.injector import EVAL_TOPIC_PREFIX, FaultInjector, SCENARIOS

CLUSTER = "local"
WINDOW_SECONDS = 5
RUNS_PER_SCENARIO = 10
# Seconds the injector runs before ``diagnose_group`` is called: warmup plus
# enough fault time for lag to build up and become visible.
SETTLE_SECONDS = 7.0


def build_services(tmp_path: Path) -> Services:
    policy = load_policy(Path("deploy/policy.example.yaml"))
    store = SampleStore(tmp_path / "eval-samples.db")
    audit = AuditLogger(tmp_path / "eval-audit.jsonl")
    return Services(
        policy=policy,
        reader=ConfluentReadAdapter(policy),
        audit=audit,
        mirror=NullAuditMirror(),
        store=store,
    )


def run_once(services: Services, injector: FaultInjector, scenario, group: str, topic: str) -> str:
    injector.ensure_topic(topic)
    injector.start(scenario, group=group, topic=topic)
    try:
        time.sleep(SETTLE_SECONDS)
        payload = diagnose_group(
            services,
            cluster=CLUSTER,
            group=group,
            window_seconds=WINDOW_SECONDS,
        )
        return str(payload.get("verdict"))
    finally:
        injector.stop()
        time.sleep(0.4)


def run_all(tmp_path: Path, runs_per_scenario: int = RUNS_PER_SCENARIO):
    services = build_services(tmp_path)
    injector = FaultInjector(services.policy.clusters[CLUSTER].bootstrap_servers)
    results: list[tuple[str, str]] = []
    for scenario in SCENARIOS:
        for i in range(runs_per_scenario):
            suffix = uuid.uuid4().hex[:6]
            group = f"kafkaops-eval-{scenario.name}-run{i}-{suffix}"
            topic = f"{EVAL_TOPIC_PREFIX}-{scenario.name}-run{i}-{suffix}"
            verdict = run_once(services, injector, scenario, group, topic)
            results.append((scenario.name, verdict))
    injector.stop()
    return results, SCENARIOS
