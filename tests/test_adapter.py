from confluent_kafka import KafkaError, KafkaException

from kafkaops.config import load_policy
from kafkaops.errors import ErrorCode, KafkaOpsError
from kafkaops.kafka_adapter import (
    ConfluentReadAdapter,
    map_kafka_exception,
    normalize_group_state,
    partition_lag,
)
from tests.fakes import Immediate, Obj


def _policy(tmp_path, text: str | None = None):
    path = tmp_path / "policy.yaml"
    path.write_text(
        text
        or (
            "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
            "    group_allowlist: ['payments-.*']\n    topic_allowlist: ['orders']\n"
        )
    )
    return load_policy(path)


def test_partition_lag_uses_end_minus_committed() -> None:
    assert partition_lag(10, 25, 0) == 15
    assert partition_lag(-1001, 25, 5) == 20
    assert partition_lag(30, 25, 0) == 0


def test_group_state_names() -> None:
    assert normalize_group_state(Obj(name="STABLE")) == "Stable"
    assert normalize_group_state(Obj(name="PREPARING_REBALANCE")) == "PreparingRebalance"
    assert normalize_group_state(Obj(name="EMPTY")) == "Empty"


def test_error_mapping_hides_the_broker_message() -> None:
    mapped = map_kafka_exception(KafkaException(KafkaError(KafkaError._ALL_BROKERS_DOWN, "down secret")))
    assert mapped.tool_error.code == ErrorCode.CLUSTER_UNREACHABLE
    assert "secret" not in mapped.tool_error.message
    auth = map_kafka_exception(KafkaException(KafkaError(KafkaError.SASL_AUTHENTICATION_FAILED)))
    assert auth.tool_error.code == ErrorCode.AUTH_FAILED
    timed = map_kafka_exception(KafkaException(KafkaError(KafkaError._TIMED_OUT)))
    assert timed.tool_error.code == ErrorCode.TIMEOUT


def test_overview_counts_allowlisted_topics_and_flags(tmp_path) -> None:
    metadata = Obj(
        brokers={1: Obj(id=1)},
        controller_id=1,
        topics={
            "orders": Obj(
                partitions={
                    0: Obj(id=0, leader=1, replicas=[1], isrs=[1]),
                    1: Obj(id=1, leader=-1, replicas=[1, 2], isrs=[1]),
                }
            ),
            "other": Obj(partitions={0: Obj(id=0, leader=1, replicas=[1], isrs=[1])}),
            "__consumer_offsets": Obj(partitions={0: Obj(id=0, leader=1, replicas=[1], isrs=[])}),
        },
    )

    class Admin:
        def list_topics(self, timeout: float = 0) -> Obj:
            return metadata

    policy = _policy(tmp_path)
    facts = ConfluentReadAdapter(policy, admin_factory=lambda _config: Admin()).read_cluster("local")
    assert facts.brokers == 1
    assert facts.controller == 1
    assert [item.topic for item in facts.partitions] == ["orders", "orders"]
    offline = [item for item in facts.partitions if item.offline]
    assert offline[0].partition == 1
    assert offline[0].under_replicated is True


def test_empty_broker_list_is_unreachable(tmp_path) -> None:
    class Admin:
        def list_topics(self, timeout: float = 0) -> Obj:
            return Obj(brokers={}, controller_id=-1, topics={})

    adapter = ConfluentReadAdapter(_policy(tmp_path), admin_factory=lambda _config: Admin())
    try:
        adapter.read_cluster("local")
    except KafkaOpsError as exc:
        assert exc.tool_error.code == ErrorCode.CLUSTER_UNREACHABLE
    else:
        raise AssertionError("expected CLUSTER_UNREACHABLE")


def test_group_lag_filters_allowlist_and_sums_partitions(tmp_path) -> None:
    class Admin:
        def list_consumer_groups(self, request_timeout: float = 0) -> Immediate:
            return Immediate(
                Obj(
                    valid=[
                        Obj(group_id="payments-enricher"),
                        Obj(group_id="other"),
                    ],
                    errors=[],
                )
            )

        def describe_consumer_groups(self, group_ids: list[str], request_timeout: float = 0) -> dict:
            assert group_ids == ["payments-enricher"]
            return {
                "payments-enricher": Immediate(
                    Obj(state=Obj(name="STABLE"), members=[Obj(), Obj(), Obj()])
                )
            }

        def list_consumer_group_offsets(self, request: list, request_timeout: float = 0) -> dict:
            return {
                "payments-enricher": Immediate(
                    Obj(
                        topic_partitions=[
                            Obj(topic="orders", partition=0, offset=10),
                            Obj(topic="orders", partition=1, offset=-1001),
                        ]
                    )
                )
            }

        def list_offsets(self, query: dict, request_timeout: float = 0) -> dict:
            from confluent_kafka.admin import OffsetSpec

            kind = "latest" if next(iter(query.values())) is OffsetSpec.latest() else "earliest"
            values = {"latest": 25, "earliest": 0}
            return {partition: Immediate(Obj(offset=values[kind])) for partition in query}

    groups = ConfluentReadAdapter(_policy(tmp_path), admin_factory=lambda _config: Admin()).read_groups(
        "local"
    )
    assert len(groups) == 1
    assert groups[0].group == "payments-enricher"
    assert groups[0].state == "Stable"
    assert groups[0].members == 3
    assert groups[0].lag == 15 + 25


def test_timeout_after_one_group_returns_partial(tmp_path) -> None:
    class Admin:
        def list_consumer_groups(self, request_timeout: float = 0) -> Immediate:
            return Immediate(Obj(valid=[Obj(group_id="payments-a"), Obj(group_id="payments-b")], errors=[]))

        def describe_consumer_groups(self, group_ids: list[str], request_timeout: float = 0) -> dict:
            return {
                "payments-a": Immediate(Obj(state=Obj(name="EMPTY"), members=[])),
                "payments-b": Immediate(error=KafkaException(KafkaError(KafkaError._TIMED_OUT))),
            }

        def list_consumer_group_offsets(self, request: list, request_timeout: float = 0) -> dict:
            return {request[0].group_id: Immediate(Obj(topic_partitions=[]))}

    text = (
        "clusters:\n  local:\n    bootstrap_servers: localhost:9092\n"
        "    group_allowlist: ['.*']\n    topic_allowlist: ['.*']\n"
    )
    adapter = ConfluentReadAdapter(_policy(tmp_path, text), admin_factory=lambda _config: Admin())
    try:
        adapter.read_groups("local")
    except KafkaOpsError as exc:
        assert exc.tool_error.code == ErrorCode.TIMEOUT
        assert exc.partial is not None
        assert exc.partial["groups"][0]["group"] == "payments-a"
    else:
        raise AssertionError("expected TIMEOUT")
