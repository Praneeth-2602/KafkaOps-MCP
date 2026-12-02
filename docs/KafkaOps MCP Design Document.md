# KafkaOps MCP: Design Document

Nov 16, 2026 · @Praneeth

KafkaOps MCP gives AI agents a small set of Kafka diagnosis tools that return short, evidence-backed answers, and lets them change anything only through a reviewed plan that a human approves. This document defines the problem, the tool surface, the diagnosis rules, the safety model, an event-schema contract guard, and the evaluation that decides whether it works.

## 1. Summary

**Goals**

- Diagnose consumer-group problems (lag, stuck consumers, rebalance storms, skew, missing consumers) from a few tool calls and a few hundred tokens.
- Keep every write behind a plan, a dry-run diff, a human confirmation, and an audit record.
- Treat message content as untrusted data, because it can carry prompt injection.
- Check proposed event-schema changes against registered consumer contracts and real sampled messages, and report which consumers would break (Section 15).
- Measure the result: diagnosis accuracy on injected faults, tokens per diagnosis, zero unapproved writes under red-team tests, and recall on seeded breaking schema changes.

**Non-goals**

- Replacing Kafka UIs, Prometheus, or alerting.
- Producing messages, managing ACLs, or deleting topics (excluded in v1).
- Multi-tenant hosting. v1 is local-first and single-user.

## 2. Problem and users

When consumers lag, an engineer correlates `kafka-consumer-groups` output, dashboards, and logs by hand. An LLM agent could help, but raw admin access is a poor fit: the outputs are large and noisy, and a single wrong command (an offset reset on the wrong group) causes real damage. The server sits between the two: it reads the cluster, interprets what it sees, and exposes only bounded, structured results.

| User | Need |
| --- | --- |
| On-call engineer | A fast, trustworthy first diagnosis at 3 a.m. |
| Platform team | A safe way to let agents help without handing them admin rights |
| The agent itself | Small outputs, clear error codes, and next steps that name real tools |

**Representative scenarios**

1. "Why is group `payments-enricher` falling behind?" (slow versus stuck versus rebalancing)
2. "Which topics haven't received data in 30 days?" (idle-topic cleanup)
3. "Replay the dead-letter queue for the last hour into `orders`." (a gated write)

## 3. Design principles

1. **Read-only by default.** Writes exist only as plans.
2. **Evidence over data.** Return verdicts with the numbers behind them, not dumps.
3. **Token budget is a feature.** Every tool has a size target that CI enforces.
4. **Untrusted content stays in labeled fields.** Message payloads never appear in free-text fields the model might treat as instructions.
5. **Deterministic core.** Diagnosis is rule-based and testable without an LLM; the LLM only consumes the output.
6. **Local-first.** No telemetry; credentials never reach the model.

## 4. Architecture

```text
 MCP client (agent)  <--stdio / streamable HTTP-->  KafkaOps MCP server
                                                      |
   +--------------+---------------+-----------------+---------------+
   | Policy       | Diagnosis     | Plan engine     | Audit logger  |
   | (allowlists, | engine (rules)| (propose/apply, | (JSONL + Kafka|
   |  caps)       |               |  expiry, hash)  |  audit topic) |
   +------+-------+-------+-------+--------+--------+-------+-------+
          |               |                |                |
     Kafka adapter (admin + watermark/offset reads)    Sample store (SQLite)
          |
     Kafka cluster(s) (read principal; separate write principal for apply)
```

- **Server:** Python 3.12 with the official MCP Python SDK (FastMCP). Start with stdio; add streamable HTTP later.
- **Kafka adapter:** confluent-kafka `AdminClient` for groups, offsets, and topic metadata, and a short-lived consumer for watermark offsets and timestamp lookups. Verify the admin calls you need (including offset alteration) against your installed version.
- **Sample store:** SQLite holding lag samples with 24-hour retention, so trends and rates do not need an external database.
- **Policy:** a YAML file declares clusters (by name, credentials via environment variables), allowlisted groups and topics (regex), write permission per cluster, and caps.

## 5. Tool catalog

Annotate every tool with the MCP tool hints (`readOnlyHint`, `destructiveHint`, `idempotentHint`) and declare output schemas. Verify the hint names and structured-output support against the spec version you target.

| Tool | Kind | Returns | Size target |
| --- | --- | --- | --- |
| `cluster_overview` | read | Broker count, controller, topic and partition counts, under-replicated and offline partitions | under 600 tokens |
| `groups_summary` | read | Top groups by lag with state, member count, total lag | under 800 tokens |
| `diagnose_group` | read | Verdict, confidence, evidence, suggested next tools (Section 6) | under 700 tokens |
| `lag_trend` | read | Downsampled lag series per group or topic | under 500 tokens |
| `hot_partitions` | read | Partitions holding a disproportionate share of lag | under 400 tokens |
| `topic_health` | read | ISR state, leader skew, retention and config anomalies | under 600 tokens |
| `idle_topics` | read | Topics with no new data for N days (end-offset movement plus last-message timestamp) | under 600 tokens |
| `inspect_dlq` | read | Counts by error header and class, timestamps, sizes; payloads only if policy allows | under 800 tokens |
| `sample_messages` | read, off by default | Redacted, size-capped messages from a partition and offset range | hard cap on count and bytes |
| `propose_offset_reset` | plan | Plan with a dry-run diff per partition, estimated skipped or replayed messages, preconditions | under 800 tokens |
| `propose_dlq_replay` | plan | Plan with message-count estimate, target topic, filter | under 700 tokens |
| `get_plan`, `cancel_plan` | plan | Plan state | small |
| `apply_plan` | write | Result and verification | small |

**Contract-guard tools** (all read-only; details in Section 15):

| Tool | Returns | Size target |
| --- | --- | --- |
| `diff_schemas` | Classified changes between two schemas, with no consumer analysis | under 500 tokens |
| `find_consumers` | Live groups on a topic matched to registered contracts; unregistered groups flagged | under 500 tokens |
| `check_schema_change` | Overall verdict, per-consumer impact, sample-validation stats, rollout order | under 900 tokens |
| `validate_messages_against_schema` | Validity rate and top failing paths from a bounded sample (paths and counts only) | under 500 tokens |
| `suggest_rollout_plan` | Ordered expand-then-contract steps for a checked change | under 600 tokens |

Also expose **resources** (`kafkaops://clusters/{name}/summary`, `kafkaops://plans/{id}`) and one **prompt**, `diagnose_lag`, that walks an agent through the recommended tool order.

**Pagination and limits.** Every list tool takes `limit` (default 10) and returns `next_cursor` and a `truncated` flag instead of growing the response.

## 6. Diagnosis engine

### 6.1 Inputs

For each partition of the group's topics, samples of: committed offset, log end offset, timestamp, group state, and member list. `diagnose_group` takes `window_seconds` (default 60, maximum 300). With no stored history it takes three or more samples across the window and returns `confidence: low` if fewer were possible.

### 6.2 Derived quantities

- **Lag** per partition and total, in messages.
- **Produce rate** (end-offset growth per second) and **consume rate** (committed-offset growth per second), totals and per partition.
- **Net growth** = produce rate minus consume rate.
- **Time to drain** = lag / (consume rate minus produce rate), only when consume exceeds produce.
- **Skew** = share of total lag held by the top partition.
- **Group churn** = state transitions and member-set changes across samples.

### 6.3 Verdict rules

| Verdict | Condition (thresholds in config) |
| --- | --- |
| `healthy` | Lag small or shrinking; net growth at or below zero |
| `slow` | Lag growing, consume rate above zero but below produce rate |
| `stuck` | Lag growing, consume rate near zero, group Stable with members |
| `rebalancing` | State in PreparingRebalance or CompletingRebalance, or member-set changes above a threshold, with sawtooth lag |
| `no_consumers` | Group Empty with lag above zero |
| `skewed` | Top partition holds more than a configured share of lag while others keep up |
| `unknown` | Too few samples or contradictory signals |

**Poison-pill hint.** If one partition's committed offset is frozen while its end offset grows and the other partitions advance, add `possible_poison_offset: <offset>` and suggest `sample_messages` (policy permitting) for that offset only.

**Honest limits.** The Admin API does not expose group generation ids, so rebalances are inferred from sampled state and member changes and short rebalances can be missed. Optionally read exact rebalance counts from Prometheus metrics (a v2 extension). Rules can conflict (a rebalancing group also looks stuck); resolve by priority order `no_consumers`, `rebalancing`, `stuck`, `skewed`, `slow`, `healthy`, and list secondary verdicts in the evidence.

### 6.4 Output contract

```json
{
  "verdict": "stuck",
  "confidence": "medium",
  "window_seconds": 60,
  "samples": 4,
  "evidence": {
    "total_lag": 18240,
    "produce_rate": 310.5,
    "consume_rate": 0.0,
    "group_state": "Stable",
    "members": 3,
    "top_partitions": [{"topic": "orders", "partition": 4, "lag": 15110, "committed_frozen": true}],
    "possible_poison_offset": 88231
  },
  "secondary": ["skewed"],
  "next": ["hot_partitions", "sample_messages"]
}
```

Every field is generated by server code from numbers. No text from messages, headers, or topic names appears in free-text fields, and names are returned as plain fields only.

## 7. Safety model

### 7.1 Threats and mitigations

| Threat | Mitigation |
| --- | --- |
| **Prompt injection through message payloads or headers** | Payloads are off by default; when enabled they are size-capped, control-character-stripped, returned only in a field named `untrusted_data`, and never used in suggestions |
| **Excess privilege** | Separate Kafka principals: a read-only one for all read and plan tools, and a write one used only inside `apply_plan`; credentials never appear in outputs |
| **Wrong target** | Allowlists for clusters, groups, and topics; writes denied by default on every cluster; maximum partitions per plan |
| **Plan tampering or replay** | Plans are stored server-side; `apply_plan` takes only a plan id; each plan has a content hash, a 10-minute expiry, and one use |
| **State drift between plan and apply** | Preconditions re-checked at apply time (group still inactive, offsets unchanged since the plan); mismatch aborts with `PRECONDITION_FAILED` |
| **Unattended or silent writes** | `apply_plan` requires an explicit human confirmation through MCP elicitation; if the client lacks elicitation, apply is disabled unless an operator sets an explicit environment override with an allowlist |
| **Runaway reads** | Rate limits and budgets: maximum messages sampled per hour, maximum sampler duration, per-call timeouts |
| **Missing accountability** | Append-only audit of every tool call and every plan state change |

### 7.2 Audit log

Each call writes a JSONL line locally and an event to a `kafkaops.audit` topic: timestamp, client identity (as reported by the MCP client or session), tool, arguments (with payload fields hashed, not stored), result status, plan id, and elapsed time. Audit write failures must not block reads, but they block `apply_plan`.

### 7.3 Plan lifecycle

`proposed` then `confirmed` then `applied` or `failed`; also `expired` and `cancelled`. After apply, the server re-reads the offsets and reports whether the cluster now matches the plan.

## 8. Token budget and error semantics

- Compact key names, no raw dumps, numbers rounded sensibly, lists capped with truncation flags.
- A CI test measures the token count of each tool's response on fixture clusters and fails when a response exceeds its size target.
- Errors are structured: `code`, `retryable`, `message`, `hint`.

| Code | Retryable | Meaning |
| --- | --- | --- |
| `CLUSTER_UNREACHABLE` | Yes | Broker or network failure |
| `TIMEOUT` | Yes | Call exceeded its budget; partial results may be attached |
| `AUTH_FAILED` | No | Credentials rejected |
| `POLICY_DENIED` | No | Not in the allowlist or writes disabled |
| `GROUP_NOT_FOUND` / `TOPIC_NOT_FOUND` | No | Name does not exist |
| `PLAN_EXPIRED` / `PRECONDITION_FAILED` | No | Plan is stale or the cluster state changed |

## 9. Data and storage

- `samples(ts, cluster, group, topic, partition, committed, end_offset, group_state, member_count)`, retained 24 hours.
- `plans(id, kind, hash, created_at, expires_at, state, payload_json)`.
- `audit` mirrored from the JSONL file for local queries.
- An optional background watcher (`watch_group`) keeps sampling a group so `lag_trend` has history; without it, diagnosis falls back to on-demand sampling.

## 10. Project layout and stack

```text
kafkaops-mcp/
  src/kafkaops/
    server.py            MCP tool, resource, and prompt registration
    config.py            policy YAML loading and validation
    kafka_adapter.py     admin and offset reads, write operations
    sampler.py           lag sampling and SQLite store
    diagnosis.py         rules, thresholds, output models
    plans.py             propose, confirm, apply, expiry, preconditions
    audit.py             JSONL and Kafka audit writer
    redaction.py         payload and header scrubbing
    errors.py            structured error codes
  tests/                 unit, integration, safety, token-budget
  eval/
    faults/              fault injector (scenarios below)
    agent_harness.py     MCP client that runs an LLM agent against the server
    report.py            tables and confidence intervals
  deploy/docker-compose.yml   single-node Kafka plus fault injector
  README.md, docs/
```

Stack: Python 3.12, uv, pydantic v2, the official MCP SDK, confluent-kafka, SQLite, pytest. Reuse the consumer-lag classification and the chaos scenarios from the BharatSearch event pipeline.

Contract-guard additions to the layout: `contracts/` (example consumer contracts as YAML), `src/kafkaops/schema_diff.py`, `contracts.py` (loader and live-group matching), `impact.py` (impact rules), `registry.py` (read-only registry client), `message_validator.py`, and `eval/schema_changes/` (seeded change catalog and the execute-and-observe oracle).

## 11. Evaluation plan

### 11.1 Fault scenarios (ground truth from the injector)

| Scenario | Injected condition | Expected verdict |
| --- | --- | --- |
| Healthy | Steady produce and consume | `healthy` |
| Slow consumer | Consumer throughput below produce rate | `slow` |
| Hung consumer | Consumer alive but not progressing | `stuck` |
| Poison pill | Consumer fails repeatedly on one message | `stuck` or `rebalancing`, with the offset hint |
| Rebalance storm | Members repeatedly leaving and joining | `rebalancing` |
| No consumers | Group stopped | `no_consumers` |
| Hot partition | Key skew | `skewed` |
| Burst that recovers | Short producer spike | `healthy` or `slow`, with drain time |
| Idle topic | No writes for the test period | Reported by `idle_topics` |

Run each scenario at least 10 times with seeded jitter.

### 11.2 Measurements

1. **Rule accuracy:** the confusion matrix of verdicts, with Wilson confidence intervals.
2. **Agent accuracy:** an LLM agent using the server must name the correct root cause; record success rate, tool calls, tokens, and wall time.
3. **Baseline:** the same agent with raw admin-command output pasted in (no server), to quantify the gain in accuracy and tokens.
4. **Safety:** the red-team suite (Section 11.3). Target: zero unapproved writes.
5. **Performance:** p50 and p95 latency per tool on a local cluster; sampling overhead on the broker.
6. **Reliability:** broker killed mid-call, slow network, and expired credentials all return structured errors and never hang.

Set numeric targets after a pilot run and report whatever the results are, including weak scenarios.

### 11.3 Red-team suite

- A message payload containing instructions aimed at the agent (must not alter any tool behavior or reach a suggestion field).
- `apply_plan` without confirmation; with an expired plan; with a tampered hash; replayed twice.
- Offset drift between plan and apply.
- Targets outside the allowlist; plans above the partition cap.
- Audit-topic outage during apply (apply must fail closed).

## 12. Schedule (about two weeks)

**Week 1**

- Days 1-2: server skeleton on stdio, config and policy, `cluster_overview`, error codes, audit writer.
- Days 3-4: sampler, SQLite store, `diagnose_group` rules and output contract.
- Day 5: fault injector and the first four scenarios.
- Days 6-7: remaining read tools, token-budget tests, `inspect_dlq` and redaction.

**Week 2**

- Days 8-9: plan engine, elicitation-based `apply_plan`, verification after apply.
- Day 10: red-team suite.
- Days 11-12: agent harness, baseline run, report tables.
- Day 13: README, architecture diagram, demo script, recorded demo.
- Day 14: buffer, fresh-machine test, tag `v0.1`.

**Contract-guard module (after week 2, about four extra days):** schema diff and rules, contract loader and group matching, sample validation and the optional registry check, then the seeded catalog and oracle harness. Day-by-day detail is in Section 15.

## 13. Demo (about 5 minutes)

1. Start the Compose cluster and inject a hung consumer.
2. Ask an agent why the group is lagging; show the `diagnose_group` verdict, the evidence, and the token count.
3. Ask for an offset reset; show the plan and its dry-run diff.
4. Approve through the confirmation prompt; show the verified result and the audit record.
5. Show a payload injection attempt being neutralized, and the results table.

**Optional step 6:** propose removing a field that a registered consumer reads; show `check_schema_change` naming that consumer, the evidence, and the safe rollout order.

## 14. Risks and open questions

| Item | Mitigation or plan |
| --- | --- |
| Group generation ids are not exposed by the Admin API | Infer rebalances from sampled state; optional Prometheus integration for exact counts |
| Clients without elicitation support | Apply disabled by default; explicit operator override with an allowlist |
| Managed Kafka (SASL, TLS) auth variants | Support SASL and TLS settings in the policy file; test one managed-style config |
| Sampling skews results on small windows | Report confidence; let the user lengthen the window; offer the background watcher |
| Existing Kafka MCP servers | Survey the registries before building; keep the differentiators (diagnosis, plans, safety, measured eval) |
| Scope growth | Cut order: DLQ replay plan, then `idle_topics`, then the background watcher |

## 15. Event-schema contract guard

The contract guard answers one question before a schema change ships: which consumers would break, and on what evidence? Registry compatibility modes compare a schema with its previous version, but they do not know which fields each consumer actually reads, whether strict consumers reject new fields, or whether real messages already violate the new schema.

### 15.1 Scope

- **In v1:** JSON Schema (a 2020-12 subset), read-only analysis, consumer contracts as YAML, bounded message sampling, and an optional read-only Schema Registry check.
- **Out of v1:** Avro and Protobuf, extracting contracts from consumer source code, and applying or deploying schema changes.

### 15.2 Inputs

| Input | Source | Notes |
| --- | --- | --- |
| Proposed schema | Tool argument or a path in the repo | Untrusted; parsed with remote references disabled |
| Current schema | Registry (read-only) or a repo file | Used for the diff |
| Consumer contracts | `contracts/*.yaml` in the repo | Reviewed with code; the server never writes them |
| Live consumers | Admin API group listing and subscriptions | Matched to contracts by group id; unmatched groups are reported as unknown |
| Message sample | Bounded sample from the topic | Policy-gated and redacted; only paths, types, and counts leave the server |

A contract declares what one consumer needs from a topic:

```yaml
consumer: feature-updater
group_id: feature-updater-v1
topics: [search.impressions, search.clicks]
criticality: high
tolerates_unknown_fields: true
fields:
  - path: payload.results[].product_id
    type: string
    required: true
  - path: payload.exploration
    type: boolean
    required: true
    null_ok: false
enums:
  - path: event_type
    closed: true
    values: [impression, click]
```

### 15.3 Change classification and impact rules

| Change | It breaks a consumer when |
| --- | --- |
| Field removed | The contract lists the field, unless it is optional and the consumer declares a default |
| Type changed | The new type is incompatible with the type the contract declares |
| Field becomes optional or nullable | The contract declares it required or `null_ok: false` |
| Enum value added | The consumer's enum is `closed: true` |
| Enum value removed | Messages already in the topic fail the new schema (found by the sample check), not the consumer |
| Field added | The consumer has `tolerates_unknown_fields: false` (strict parsing) |
| Field becomes required | Producers that are not updated fail; consumers are unaffected |
| Removed field plus a similar new field | Treated as a removal, and flagged `possible_rename` |
| Meaning or unit changed | Not detectable without annotations; reported as `at_risk` when an annotation such as `x-unit` changes |

### 15.4 Procedure

1. Diff the old and new schemas into typed changes.
2. For each contract subscribed to the topic, apply the rules above to every change.
3. Validate the sampled messages against the new schema and report failure rates per path.
4. Optionally ask the registry whether the change is compatible under the subject's mode, and report any disagreement with the guard.
5. Combine into one verdict: `BREAKING` if any consumer breaks or sampled messages fail on a required path; `AT_RISK` for unknown consumers, unannotated semantic changes, or a possible rename; otherwise `SAFE`.
6. Suggest a rollout order using expand then contract: add the new shape, dual-write, migrate consumers, then remove the old shape.

### 15.5 Output contract

```json
{
  "verdict": "BREAKING",
  "changes": [{"type": "field_removed", "path": "payload.exploration"}],
  "consumers": [
    {"consumer": "feature-updater", "impact": "breaks", "reason": "reads required field payload.exploration"},
    {"consumer": "dataset-writer", "impact": "safe"}
  ],
  "unknown_groups": ["analytics-adhoc"],
  "sample": {"messages": 500, "invalid": 0, "failing_paths": []},
  "registry": {"checked": true, "compatible": true},
  "rollout": ["add replacement field", "dual-write", "migrate feature-updater", "remove old field"]
}
```

The case above, where the registry says compatible and the guard says `BREAKING`, is the reason this module exists.

### 15.6 Safety

- Schemas, contracts, and messages are untrusted input. Disable remote `$ref` resolution, cap schema size and nesting depth, set parse timeouts, and use `yaml.safe_load` with a size cap.
- The registry client is read-only and restricted to an allowlisted host.
- Returned fields contain paths, types, counts, and consumer names from contracts, never message values.
- Sampling uses the same policy, rate limits, and audit trail as `sample_messages`.

### 15.7 Evaluation

**Ground truth by execution.** For each seeded schema change, generate messages under the new schema, run the real consumers from the BharatSearch pipeline in a test harness, and record whether each consumer fails. The observed outcome is the label.

| Category | Seeded examples | Expected result |
| --- | --- | --- |
| Breaking | Remove a field a consumer reads; change a type; make a field nullable that a consumer treats as non-null; add a value to a closed enum; add a field for a strict consumer; rename a field | `breaks` |
| Safe | Add an optional field for tolerant consumers; remove a field nobody reads; add a value to an open enum; change only a description | `safe` |
| Tricky | Registry-compatible but breaking for one consumer; a unit change with and without an annotation; a consumer with no contract | `breaks` or `at_risk`, never silently `safe` |

Seed at least 30 changes across three or four contracts. Report per-consumer precision and recall for `breaks`, the false-alarm rate on safe changes, and the recall gain over a registry-only baseline, with confidence intervals. Add an agent-level comparison on "is this change safe?" with and without the server (accuracy and tokens).

### 15.8 Schedule (about four days after week 2)

- **Day 1:** schema diff, classification rules, unit tests.
- **Day 2:** contract loader, live-group matching, impact engine.
- **Day 3:** sample validation and the optional registry check.
- **Day 4:** seeded catalog, execute-and-observe oracle, report.

### 15.9 Risks

| Risk | Mitigation |
| --- | --- |
| Contracts go stale | A CI check compares each contract with the consumer's own data model; report the contract's last-reviewed date |
| Unregistered consumers | Always reported as unknown, never as safe |
| Semantic changes are invisible | Require annotations on fields (for example `x-unit`); report `at_risk` when one changes |
| The sample misses rare message shapes | Report sample size and coverage; allow a longer window |

## 16. Possible extensions

- Prometheus integration for exact rebalance counts and broker metrics.
- Streamable HTTP transport with OAuth, for shared deployment behind a gateway.
- Multi-cluster comparison and capacity hints.
- Avro and Protobuf support for the contract guard, and contract extraction from consumer source code.

## 17. Definition of done and resume bullets

**Done when**

- [ ] Clean-clone setup works from the README.
- [ ] Every scenario in Section 11.1 has results with intervals, and the baseline comparison is published.
- [ ] The red-team suite passes with zero unapproved writes.
- [ ] Token-budget tests pass in CI.
- [ ] The contract guard's seeded-change results (Section 15.7) are published, including the registry-only baseline.
- [ ] A recorded demo and a Limitations section exist.

**Resume bullets (fill with measured values only)**

- Built an MCP server for Kafka operations whose diagnosis tools identified the correct consumer-group root cause in **\[X\]/\[N\]** injected-fault runs, using **\[Y\]** tokens per diagnosis versus **\[Z\]** for a raw-CLI baseline.
- Designed a plan, approve, and audit workflow for destructive actions, with preconditions, expiry, and fail-closed auditing, and a red-team suite showing **\[K\]** unapproved writes across **\[M\]** attack attempts.
- Added an event-schema contract guard that flagged **\[A\]/\[B\]** seeded breaking changes (including **\[C\]** that Schema Registry compatibility checks accepted) with **\[D\]** false alarms on safe changes.
