from __future__ import annotations

import os
import sys

from mcp.server.mcpserver import Context, MCPServer
from mcp.types import GetPromptResult, PromptMessage, ToolAnnotations

from kafkaops.audit import AuditLogger, KafkaAuditMirror
from kafkaops.config import Policy, load_policy
from kafkaops.errors import ErrorCode
from kafkaops.kafka_adapter import ConfluentReadAdapter
from kafkaops.models import (
    ApplyPlanResult,
    CancelPlanResult,
    ClusterOverviewResult,
    DiagnoseGroupResult,
    ErrorBody,
    ErrorEnvelope,
    GetPlanResult,
    GroupsSummaryResult,
    HotPartitionsResult,
    IdleTopicsResult,
    InspectDlqResult,
    LagTrendResult,
    ProposeDlqReplayResult,
    ProposeOffsetResetResult,
    SampleMessagesResult,
    ServerInfoResult,
    TopicHealthResult,
)
from kafkaops.sampler import SampleStore
from kafkaops.tools import (
    Services,
    apply_plan,
    cancel_plan,
    cluster_overview,
    diagnose_group,
    get_plan,
    groups_summary,
    hot_partitions,
    idle_topics,
    inspect_dlq,
    lag_trend,
    propose_dlq_replay,
    propose_offset_reset,
    sample_messages,
    server_info,
    topic_health,
)

# The design names FastMCP. MCP Python SDK 2 renamed that class to MCPServer.
_READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True)
_READ_WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False)


def build_server(services: Services) -> MCPServer:
    server = MCPServer("kafkaops")

    @server.tool(name="server_info", annotations=_READ_ONLY, structured_output=True)
    def server_info_tool(ctx: Context | None = None) -> ServerInfoResult | ErrorBody:
        """Server name, MCP SDK version, and the clusters named in the policy."""
        return _as_model(server_info(services, client=_client_identity(ctx)), ServerInfoResult)

    @server.tool(name="cluster_overview", annotations=_READ_ONLY, structured_output=True)
    def cluster_overview_tool(
        cluster: str, limit: int = 10, cursor: str | None = None, ctx: Context | None = None
    ) -> ClusterOverviewResult | ErrorBody | ErrorEnvelope:
        """Broker, topic, and partition counts, plus under-replicated and offline partitions."""
        return _as_model(
            cluster_overview(
                services,
                cluster=cluster,
                limit=limit,
                cursor=cursor,
                client=_client_identity(ctx),
            ),
            ClusterOverviewResult,
        )

    @server.tool(name="groups_summary", annotations=_READ_ONLY, structured_output=True)
    def groups_summary_tool(
        cluster: str, limit: int = 10, cursor: str | None = None, ctx: Context | None = None
    ) -> GroupsSummaryResult | ErrorBody | ErrorEnvelope:
        """Allowlisted consumer groups ordered by lag, with state and member count."""
        return _as_model(
            groups_summary(
                services,
                cluster=cluster,
                limit=limit,
                cursor=cursor,
                client=_client_identity(ctx),
            ),
            GroupsSummaryResult,
        )

    @server.tool(name="diagnose_group", annotations=_READ_ONLY, structured_output=True)
    def diagnose_group_tool(
        cluster: str,
        group: str,
        window_seconds: int = 60,
        ctx: Context | None = None,
    ) -> DiagnoseGroupResult | ErrorBody | ErrorEnvelope:
        """Diagnose a consumer group's lag: verdict, evidence, and suggested next tools."""
        return _as_model(
            diagnose_group(
                services,
                cluster=cluster,
                group=group,
                window_seconds=window_seconds,
                client=_client_identity(ctx),
            ),
            DiagnoseGroupResult,
        )

    @server.tool(name="lag_trend", annotations=_READ_ONLY, structured_output=True)
    def lag_trend_tool(
        cluster: str,
        group: str,
        topic: str | None = None,
        window_seconds: int = 60,
        limit: int = 10,
        cursor: str | None = None,
        ctx: Context | None = None,
    ) -> LagTrendResult | ErrorBody | ErrorEnvelope:
        """Downsampled lag series per group or topic."""
        return _as_model(
            lag_trend(
                services,
                cluster=cluster,
                group=group,
                topic=topic,
                window_seconds=window_seconds,
                limit=limit,
                cursor=cursor,
                client=_client_identity(ctx),
            ),
            LagTrendResult,
        )

    @server.tool(name="hot_partitions", annotations=_READ_ONLY, structured_output=True)
    def hot_partitions_tool(
        cluster: str,
        limit: int = 10,
        cursor: str | None = None,
        ctx: Context | None = None,
    ) -> HotPartitionsResult | ErrorBody | ErrorEnvelope:
        """Partitions holding a disproportionate share of lag."""
        return _as_model(
            hot_partitions(
                services,
                cluster=cluster,
                limit=limit,
                cursor=cursor,
                client=_client_identity(ctx),
            ),
            HotPartitionsResult,
        )

    @server.tool(name="topic_health", annotations=_READ_ONLY, structured_output=True)
    def topic_health_tool(
        cluster: str,
        topic: str,
        ctx: Context | None = None,
    ) -> TopicHealthResult | ErrorBody | ErrorEnvelope:
        """ISR state, leader skew, retention and config anomalies for a topic."""
        return _as_model(
            topic_health(
                services,
                cluster=cluster,
                topic=topic,
                client=_client_identity(ctx),
            ),
            TopicHealthResult,
        )

    @server.tool(name="idle_topics", annotations=_READ_ONLY, structured_output=True)
    def idle_topics_tool(
        cluster: str,
        days: int = 7,
        limit: int = 10,
        cursor: str | None = None,
        ctx: Context | None = None,
    ) -> IdleTopicsResult | ErrorBody | ErrorEnvelope:
        """Topics with no new data for N days."""
        return _as_model(
            idle_topics(
                services,
                cluster=cluster,
                days=days,
                limit=limit,
                cursor=cursor,
                client=_client_identity(ctx),
            ),
            IdleTopicsResult,
        )

    @server.tool(name="inspect_dlq", annotations=_READ_ONLY, structured_output=True)
    def inspect_dlq_tool(
        cluster: str,
        topic: str,
        limit: int = 10,
        cursor: str | None = None,
        ctx: Context | None = None,
    ) -> InspectDlqResult | ErrorBody | ErrorEnvelope:
        """DLQ counts by error header and class; payloads only if policy allows."""
        return _as_model(
            inspect_dlq(
                services,
                cluster=cluster,
                topic=topic,
                limit=limit,
                cursor=cursor,
                client=_client_identity(ctx),
            ),
            InspectDlqResult,
        )

    @server.tool(name="sample_messages", annotations=_READ_ONLY, structured_output=True)
    def sample_messages_tool(
        cluster: str,
        topic: str,
        partition: int,
        offset: int,
        count: int = 10,
        ctx: Context | None = None,
    ) -> SampleMessagesResult | ErrorBody | ErrorEnvelope:
        """Redacted, size-capped messages from a partition and offset range."""
        return _as_model(
            sample_messages(
                services,
                cluster=cluster,
                topic=topic,
                partition=partition,
                offset=offset,
                count=count,
                client=_client_identity(ctx),
            ),
            SampleMessagesResult,
        )

    @server.tool(name="propose_offset_reset", annotations=_READ_WRITE, structured_output=True)
    def propose_offset_reset_tool(
        cluster: str,
        group: str,
        partitions: list[dict[str, object]],
        ctx: Context | None = None,
    ) -> ProposeOffsetResetResult | ErrorBody | ErrorEnvelope:
        """Dry-run per-partition offset reset diff; persists a proposed plan."""
        return _as_model(
            propose_offset_reset(
                services,
                cluster=cluster,
                group=group,
                partitions=partitions,
                client=_client_identity(ctx),
            ),
            ProposeOffsetResetResult,
        )

    @server.tool(name="propose_dlq_replay", annotations=_READ_WRITE, structured_output=True)
    def propose_dlq_replay_tool(
        cluster: str,
        topic: str,
        target_topic: str | None = None,
        ctx: Context | None = None,
    ) -> ProposeDlqReplayResult | ErrorBody | ErrorEnvelope:
        """Estimate DLQ messages eligible for replay; persists a proposed plan."""
        return _as_model(
            propose_dlq_replay(
                services,
                cluster=cluster,
                topic=topic,
                target_topic=target_topic,
                client=_client_identity(ctx),
            ),
            ProposeDlqReplayResult,
        )

    @server.tool(name="get_plan", annotations=_READ_ONLY, structured_output=True)
    def get_plan_tool(
        plan_id: str,
        ctx: Context | None = None,
    ) -> GetPlanResult | ErrorBody | ErrorEnvelope:
        """Return the current state and payload of a plan."""
        return _as_model(
            get_plan(services, plan_id=plan_id, client=_client_identity(ctx)),
            GetPlanResult,
        )

    @server.tool(name="cancel_plan", annotations=_READ_WRITE, structured_output=True)
    def cancel_plan_tool(
        plan_id: str,
        ctx: Context | None = None,
    ) -> CancelPlanResult | ErrorBody | ErrorEnvelope:
        """Cancel a proposed plan."""
        return _as_model(
            cancel_plan(services, plan_id=plan_id, client=_client_identity(ctx)),
            CancelPlanResult,
        )

    @server.tool(name="apply_plan", annotations=_READ_WRITE, structured_output=True)
    def apply_plan_tool(
        plan_id: str,
        ctx: Context | None = None,
    ) -> ApplyPlanResult | ErrorBody | ErrorEnvelope:
        """Apply a proposed plan after explicit human confirmation."""
        return _as_model(
            apply_plan(services, plan_id=plan_id, client=_client_identity(ctx)),
            ApplyPlanResult,
        )

    @server.resource(
        "kafkaops://clusters/{name}/summary",
        mime_type="application/json",
        name="cluster_summary",
    )
    def cluster_summary(name: str) -> str:
        """Same payload as cluster_overview for one allowlisted cluster."""
        import json

        payload = cluster_overview(services, cluster=name, limit=10, cursor=None, client="resource")
        return json.dumps(payload, sort_keys=True, separators=(",", ":"))

    @server.resource(
        "kafkaops://plans/{id}",
        mime_type="application/json",
        name="plan",
    )
    def plan_resource(id: str) -> str:
        """JSON payload of a plan, or an error envelope if not found."""
        import json

        store = services.store
        if store is None:
            return json.dumps(
                {
                    "code": ErrorCode.PLAN_EXPIRED.value,
                    "message": "sample store is not configured",
                    "hint": "configure the audit sample db path",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        record = store.read_plan(id)
        if record is None:
            return json.dumps(
                {
                    "code": ErrorCode.PLAN_EXPIRED.value,
                    "message": "plan not found or expired",
                    "hint": "use a valid plan id",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        payload = json.loads(record["payload_json"])
        return json.dumps(
            {
                "id": record["id"],
                "kind": record["kind"],
                "state": record["state"],
                "cluster": payload.get("cluster"),
                "group": payload.get("group"),
                "topic": payload.get("topic"),
                "created_at": record["created_at"],
                "expires_at": record["expires_at"],
                "payload": payload,
            },
            sort_keys=True,
            separators=(",", ":"),
        )

    @server.prompt(name="diagnose_lag")
    def diagnose_lag_prompt() -> GetPromptResult:
        """Walk an agent through the recommended tool order for diagnosing lag."""
        return GetPromptResult(
            description="Recommended tool order for diagnosing consumer-group lag.",
            messages=[
                PromptMessage(
                    role="user",
                    content="Start with groups_summary to find the lagging consumer groups.",
                ),
                PromptMessage(
                    role="user",
                    content="Run diagnose_group on a lagging group to get a verdict, evidence, and suggested next tools.",
                ),
                PromptMessage(
                    role="user",
                    content="Follow diagnose_group.next: run hot_partitions or sample_messages as indicated.",
                ),
            ],
        )

    return server


def _as_model(
    payload: dict[str, object],
    success: type[
        ServerInfoResult
        | ClusterOverviewResult
        | GroupsSummaryResult
        | DiagnoseGroupResult
        | LagTrendResult
        | HotPartitionsResult
        | TopicHealthResult
        | IdleTopicsResult
        | InspectDlqResult
        | SampleMessagesResult
        | ProposeOffsetResetResult
        | ProposeDlqReplayResult
        | GetPlanResult
        | CancelPlanResult
        | ApplyPlanResult
    ],
):
    if "error" in payload:
        return ErrorEnvelope.model_validate(payload)
    if "code" in payload:
        return ErrorBody.model_validate(payload)
    return success.model_validate(payload)


def policy_from_env() -> Policy:
    path = os.environ.get("KAFKAOPS_POLICY", "deploy/policy.example.yaml")
    try:
        return load_policy(path)
    except (OSError, ValueError) as exc:
        raise SystemExit(f"policy error: {exc}") from exc


def main() -> None:
    policy = policy_from_env()
    services = Services(
        policy=policy,
        reader=ConfluentReadAdapter(policy),
        audit=AuditLogger(policy.audit.jsonl_path),
        mirror=KafkaAuditMirror(policy),
        store=SampleStore(policy.audit.sample_db_path),
    )
    try:
        build_server(services).run(transport="stdio")
    except BrokenPipeError:
        raise SystemExit(0) from None


def _client_identity(ctx: Context | None) -> str:
    if ctx is None:
        return "unknown"
    try:
        session = ctx.session
    except Exception:
        return "unknown"
    params = getattr(session, "client_params", None)
    client = getattr(params, "clientInfo", None) or getattr(params, "client_info", None)
    if client is None:
        return "unknown"
    name = getattr(client, "name", None) or "unknown"
    version = getattr(client, "version", None)
    return f"{name}@{version}" if version else str(name)


if __name__ == "__main__":
    sys.exit(main())
