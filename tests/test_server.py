import asyncio
import inspect
import json
from pathlib import Path

from kafkaops.audit import AuditLogger
from kafkaops.config import load_policy
from kafkaops.server import build_server
from kafkaops.tools import Services
from tests.fakes import MemoryReader, RecordingMirror
from tests.test_tools import _facts


def _unwrap(value):
    if inspect.iscoroutine(value):
        return asyncio.run(value)
    return value


def test_registered_tools_are_read_only(tmp_path: Path) -> None:
    services = Services(
        policy=load_policy(Path("deploy/policy.example.yaml")),
        reader=MemoryReader(facts=_facts()),
        audit=AuditLogger(tmp_path / "audit.jsonl"),
        mirror=RecordingMirror(),
    )
    server = build_server(services)
    tools = _unwrap(server.list_tools())
    names = sorted(tool.name for tool in tools)
    assert names == [
        "apply_plan",
        "cancel_plan",
        "cluster_overview",
        "diagnose_group",
        "get_plan",
        "groups_summary",
        "hot_partitions",
        "idle_topics",
        "inspect_dlq",
        "lag_trend",
        "propose_dlq_replay",
        "propose_offset_reset",
        "sample_messages",
        "server_info",
        "topic_health",
    ]
    write_tools = {"apply_plan", "cancel_plan", "propose_dlq_replay", "propose_offset_reset"}
    for tool in tools:
        hints = tool.annotations.model_dump(by_alias=True)
        if tool.name in write_tools:
            assert hints["readOnlyHint"] is False
            assert hints["destructiveHint"] is True
            assert hints["idempotentHint"] is False
        else:
            assert hints["readOnlyHint"] is True
            assert hints["destructiveHint"] is False
            assert hints["idempotentHint"] is True
        assert "ctx" not in tool.input_schema.get("properties", {})
        assert tool.output_schema
    overview = next(tool for tool in tools if tool.name == "cluster_overview")
    assert set(overview.input_schema["properties"]) == {"cluster", "limit", "cursor"}


def test_cluster_resource_matches_the_tool(tmp_path: Path) -> None:
    services = Services(
        policy=load_policy(Path("deploy/policy.example.yaml")),
        reader=MemoryReader(facts=_facts()),
        audit=AuditLogger(tmp_path / "audit.jsonl"),
        mirror=RecordingMirror(),
    )
    server = build_server(services)
    templates = _unwrap(server.list_resource_templates())
    uris = [template.uri_template for template in templates]
    assert "kafkaops://clusters/{name}/summary" in uris
    contents = _unwrap(server.read_resource("kafkaops://clusters/local/summary"))
    body = json.loads(contents[0].content)
    assert body["brokers"] == 1
    assert body["cluster"] == "local"
    assert "code" not in body
