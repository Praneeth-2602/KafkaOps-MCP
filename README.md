# KafkaOps MCP

Local MCP server for bounded Kafka diagnosis. Read-only by default; consumer
offset resets and DLQ replays happen only through a reviewed, confirmation-gated
plan lifecycle (proposed → confirmed → applied/failed).

## Stack

- Python 3.12, `uv`
- pydantic v2, PyYAML
- MCP SDK 2 (`mcp>=2,<3`, `MCPServer` over stdio)
- confluent-kafka>=2.11,<3 (read path only)

## Install & run

```bash
uv sync --group dev          # install runtime + dev deps
uv run kafkaops              # stdio MCP server (reads KAFKAOPS_POLICY, default deploy/policy.example.yaml)
```

Configure the policy in `deploy/policy.example.yaml` (group/topic allowlists,
`writes_enabled`, thresholds, audit paths). Credentials are environment-variable
names only, never plaintext in the policy file.

## Plan engine (Phase 5)

`propose_offset_reset` and `propose_dlq_replay` are dry-run: they compute a
per-partition diff, estimate skipped/replayed messages, and persist a
``proposed`` plan to the SQLite sample store (10-minute expiry). `get_plan` and
`cancel_plan` inspect or cancel a proposed plan.

`apply_plan` is a write operation. Because this server's sync tools cannot do
live MCP elicitation, explicit confirmation is the fallback:

- `writes_enabled` must be true on the cluster, **or**
- `KAFKAOPS_APPLY_OVERRIDE` must be set to a comma-separated list that includes
  the cluster name (the override allowlist).

Without confirmation, nothing is written and the plan stays ``proposed``. With
confirmation, the engine re-reads committed offsets and aborts with
`PRECONDITION_FAILED` if they drifted since the proposal, then attempts offset
alteration through the reader. A second apply of the same plan id returns
`PLAN_EXPIRED`; expired plans return `PLAN_EXPIRED` as well. Audit failure blocks
apply (fail closed for writes); reads keep working.

### Known blocker: no live offset-alteration API

The pinned `confluent_kafka` client's `AdminClient` exposes no
`alter_consumer_offsets` method, and `OffsetSpec` (latest/earliest/for_timestamp/
max_timestamp) has no `offset()` mutation helper. There is therefore **no live
offset-write API** available against a real broker.

As a result, `apply_plan` against the real `ConfluentReadAdapter` fails closed:
it records the plan state as `failed`, raises `CLUSTER_UNREACHABLE` with the
message "offset alteration is not supported by the pinned confluent-kafka
client", and performs no Kafka write. The blocker is recorded in this README so
it is not mistaken for a missing feature.

The unit tests exercise the full `apply_plan` flow end to end using
`tests/fakes.MemoryReader`, which implements `alter_consumer_offsets` so the
fake can mutate committed offsets in place. Against Compose (`deploy/docker-compose.yml`)
there is no live offset write until a client with `alter_consumer_offsets` is
pinned or the blocker is otherwise resolved.

## Tests

```bash
uv run pytest -m "not integration"        # unit tests (no broker)
KAFKAOPS_INTEGRATION=1 uv run pytest tests/test_integration.py  # needs Compose broker
```

Ruff (line-length=110) is enforced in CI. The only remaining lint findings are
pre-existing and unrelated to the plan engine.

## Limitations

- Single-user, local server; read principal only until Phase 5's write principal.
- Rebalances are inferred without consumer generation ids; short rebalances can be missed.
- Explicit human confirmation is required for `apply_plan` (no live elicitation).
- Offsets cannot be altered against a real broker with the pinned client (see blocker above).
- v0.2 will add the event-schema contract guard.
