"""Fault injector for Phase 7 evaluation.

Starts a Kafka producer and consumer on a dedicated topic/group, applies one
injected fault, and exposes the running condition so the diagnosis engine can
be scored against real lag samples. This is a test harness, not an MCP tool.

Each run uses a unique topic so there is no accumulated backlog or cross-run
cross-talk between partitions.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

EVAL_TOPIC_PREFIX = "kafkaops-eval"
EVAL_PARTITIONS = 2

# Produce rate (messages/second) per partition as a function of elapsed seconds.
# Every scenario warms up for 3s at keep-pace rate so committed offsets are
# established before the fault is applied; rate 0 => the partition's end offset
# stops growing. The single consumer can only poll ~10 msg/s total
# (poll(0.1) returns one message at a time), so keep-pace scenarios use a single
# partition (0). Multi-partition scenarios (hot_partition, poison) intentionally
# overload the consumer so lag diverges between partitions.
_WARMUP = {0: 10}
_PRODUCE = {
    "healthy": lambda t: dict(_WARMUP),
    "slow": lambda t: dict(_WARMUP),
    "hung": lambda t: dict(_WARMUP),
    "poison": lambda t: {0: 20, 1: 5},
    "hot_partition": lambda t: {0: 20, 1: 2},
    "burst_that_recovers": lambda t: dict(_WARMUP) if t < 2.0 else {0: 0},
    "idle_topic": lambda t: dict(_WARMUP) if t < 3.0 else {0: 0},
    "no_consumers": lambda t: dict(_WARMUP),
    "rebalance_storm": lambda t: dict(_WARMUP),
}

# Consume rate (messages/second) per partition as a function of elapsed seconds.
# Every scenario warms up for 3s at keep-pace rate so committed offsets are
# established before the fault is applied; rate 0 => the partition's committed
# offset is frozen (never advanced).
_CONSUME = {
    "healthy": lambda t: dict(_WARMUP),
    "slow": lambda t: dict(_WARMUP) if t < 3.0 else {0: 8},
    "hung": lambda t: dict(_WARMUP) if t < 3.0 else {0: 0},
    # poison: establish p0's committed offset during the 3s warmup, then freeze
    # it (consumer repeatedly fails on p0) while p1 keeps advancing slowly.
    "poison": lambda t: {0: 0 if t >= 3.0 else 10, 1: 4},
    "hot_partition": lambda t: {0: 10, 1: 10},
    "burst_that_recovers": lambda t: dict(_WARMUP),
    "idle_topic": lambda t: dict(_WARMUP) if t < 3.0 else {0: 0},
    "no_consumers": lambda t: dict(_WARMUP) if t < 3.0 else {0: 0},
    "rebalance_storm": lambda t: dict(_WARMUP),
}

# Partition whose committed offset is frozen while its end offset grows.
_POISON_PARTITION = {"poison": 0}

# Seconds after start at which the consumer leaves the group (group becomes
# Empty with no members while the producer keeps writing). Only used by the
# no_consumers scenario.
_LEAVE_AFTER = {"no_consumers": 3.0}


@dataclass
class Scenario:
    name: str
    expected: set[str]
    produce: Callable[[float], dict[int, int]]
    consume: Callable[[float], dict[int, int]]
    poison_partition: int | None = None
    leave_after: float | None = None

    @property
    def group(self) -> str:
        return f"kafkaops-eval-{self.name}"


SCENARIOS = [
    Scenario("healthy", {"healthy"}, _PRODUCE["healthy"], _CONSUME["healthy"]),
    Scenario("slow", {"slow"}, _PRODUCE["slow"], _CONSUME["slow"]),
    Scenario("hung", {"stuck"}, _PRODUCE["hung"], _CONSUME["hung"]),
    Scenario(
        "poison",
        {"stuck", "rebalancing"},
        _PRODUCE["poison"],
        _CONSUME["poison"],
        poison_partition=_POISON_PARTITION["poison"],
    ),
    Scenario("hot_partition", {"skewed"}, _PRODUCE["hot_partition"], _CONSUME["hot_partition"]),
    Scenario(
        "burst_that_recovers",
        {"healthy"},
        _PRODUCE["burst_that_recovers"],
        _CONSUME["burst_that_recovers"],
    ),
    Scenario("idle_topic", {"healthy"}, _PRODUCE["idle_topic"], _CONSUME["idle_topic"]),
    Scenario(
        "no_consumers",
        {"no_consumers"},
        _PRODUCE["no_consumers"],
        _CONSUME["no_consumers"],
        leave_after=_LEAVE_AFTER["no_consumers"],
    ),
    Scenario("rebalance_storm", {"rebalancing"}, _PRODUCE["rebalance_storm"], _CONSUME["rebalance_storm"]),
]


def _kafka_conf(bootstrap_servers: str, extra: dict) -> dict:
    conf = {"bootstrap.servers": bootstrap_servers, "security.protocol": "PLAINTEXT"}
    conf.update(extra)
    return conf


def _produce(
    bootstrap_servers: str,
    stop: threading.Event,
    topic: str,
    rates_fn: Callable[[float], dict[int, int]],
    start_time: float,
    partition: int,
) -> None:
    """Produce to one partition at the configured rate until stopped.

    ``rates_fn(elapsed)`` returns the per-partition rate map; this thread only
    acts on its own partition. Rate 0 => no messages produced (end offset
    freezes).
    """
    producer = Producer(_kafka_conf(bootstrap_servers, {}))
    counter = 0
    next_due = time.monotonic()
    try:
        while not stop.is_set():
            now = time.monotonic()
            rate = rates_fn(now - start_time).get(partition, 0)
            if rate <= 0:
                # Nothing due; sleep briefly and re-check.
                time.sleep(0.05)
                next_due = now
                continue
            if now >= next_due:
                producer.produce(
                    topic,
                    partition=partition,
                    value=f"eval-{partition}-{counter}".encode(),
                )
                counter += 1
                next_due += 1.0 / rate
            producer.poll(0)
            sleep_for = max(0.0, next_due - time.monotonic())
            time.sleep(max(0.001, min(sleep_for, 0.05)))
    finally:
        producer.flush()


def _consume(
    bootstrap_servers: str,
    stop: threading.Event,
    group: str,
    topic: str,
    rates_fn: Callable[[float], dict[int, int]],
    poison_partition: int | None,
    start_time: float,
    leave_after: float | None = None,
) -> None:
    """Advance each partition's committed offset at exactly the target rate.

    The committed offset is advanced independently of how fast messages are
    polled, so ``produce > consume`` reliably creates committed lag. Commits
    are synchronous (persisted to ``__consumer_offsets``) so the diagnosis
    engine can read them. All non-poison partitions advance on their own tick;
    the poison partition is never committed after warmup, freezing its
    committed offset while the end offset keeps growing (yielding
    ``possible_poison_offset``).

    When ``leave_after`` is set, the consumer leaves the group (closes itself)
    once elapsed seconds reach that value, leaving the group Empty with the
    producer still writing.
    """
    consumer = Consumer(
        _kafka_conf(
            bootstrap_servers,
            {"group.id": group, "enable.auto.commit": False, "auto.offset.reset": "latest"},
        )
    )
    consumer.subscribe([topic])
    tick = 0.1  # pacing / commit tick (async commits are flushed on each poll)
    # position[p] = next offset to consume (max polled offset + 1).
    position: dict[int, int] = {p: -1 for p in range(EVAL_PARTITIONS)}
    committed: dict[int, int] = {p: -1 for p in range(EVAL_PARTITIONS)}  # last committed offset (next offset)
    accrued: dict[int, float] = {p: 0.0 for p in range(EVAL_PARTITIONS)}  # fractional offset credit
    next_commit = {p: time.monotonic() for p in range(EVAL_PARTITIONS)}
    try:
        while not stop.is_set():
            msg = consumer.poll(0.1)  # poll also delivers any pending async commits
            if msg is not None and not msg.error():
                part = msg.partition()
                off = msg.offset() + 1  # next-offset semantics
                if off > position[part]:
                    position[part] = off
                if committed[part] == -1:
                    committed[part] = off
                    accrued[part] = float(off)
            now = time.monotonic()
            elapsed = now - start_time

            # Leave the group so the group becomes Empty with no members while
            # the producer keeps writing (no_consumers scenario).
            if leave_after is not None and elapsed >= leave_after:
                break

            for p in range(EVAL_PARTITIONS):
                rate = rates_fn(elapsed).get(p, 0)
                if not rate or committed[p] == -1:
                    continue  # rate 0 => committed offset stays frozen
                if now < next_commit[p]:
                    continue
                accrued[p] += rate * tick
                target = int(min(position[p], accrued[p]))
                if target > committed[p]:
                    try:
                        consumer.commit(
                            offsets=[TopicPartition(topic, p, target)],
                            asynchronous=True,
                        )
                    except Exception:
                        pass  # retried on the next commit tick (poll flushes it)
                    committed[p] = target
                next_commit[p] = now + tick
            time.sleep(tick)
    finally:
        # Flush any pending async commits before closing.
        try:
            consumer.commit(asynchronous=False)
        except Exception:
            pass
        consumer.close()


class FaultInjector:
    def __init__(self, bootstrap_servers: str) -> None:
        self.bootstrap_servers = bootstrap_servers
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        # Per-consumer slots: [thread, stop_event] so the churn thread can
        # restart individual consumers without touching the others.
        self._consumer_slots: list[list] = []
        self.topic: str | None = None
        self._group: str | None = None

    def ensure_topic(self, topic: str, partitions: int = EVAL_PARTITIONS, timeout: float = 15.0) -> None:
        admin = AdminClient(
            _kafka_conf(self.bootstrap_servers, {})
        )
        # Create if missing; ignore "already exists" (unique topic per run so
        # this should normally be fresh, but be defensive).
        try:
            futures = admin.create_topics(
                [NewTopic(topic, num_partitions=partitions, replication_factor=1)],
                operation_timeout=timeout,
            )
            for _, future in futures.items():
                future.result()
        except Exception:
            pass
        # Wait until the topic is visible.
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            metadata = admin.list_topics(timeout=2)
            if topic in (metadata.topics or {}):
                return
            time.sleep(0.3)
        raise TimeoutError(f"topic {topic} not visible after {timeout}s")

    def _start_consumer(
        self,
        run_group: str,
        consume_fn: Callable[[float], dict[int, int]],
        poison_partition: int | None,
        start: float,
        leave_after: float | None,
    ) -> None:
        consumer_stop = threading.Event()
        slot: list = [None, consumer_stop]
        self._consumer_slots.append(slot)
        t = threading.Thread(
            target=_consume,
            args=(
                self.bootstrap_servers,
                consumer_stop,
                run_group,
                self.topic,
                consume_fn,
                poison_partition,
                start,
                leave_after,
            ),
            daemon=True,
            name=f"consumer-{len(self._consumer_slots)}",
        )
        slot[0] = t
        t.start()
        self._threads.append(t)

    def _churn_consumers(
        self,
        consume_fn: Callable[[float], dict[int, int]],
        start: float,
    ) -> None:
        """Periodically stop and restart consumers one at a time.

        Each stop/start triggers a group rebalance, briefly moving the group
        through PreparingRebalance/CompletingRebalance and changing the member
        count. The diagnosis engine flags this as REBALANCING either via
        group_state or via churn (3+ distinct member counts across samples).
        """
        while not self._stop.is_set():
            for slot in self._consumer_slots:
                if self._stop.is_set():
                    break
                # Stop this consumer (it leaves the group -> rebalance).
                slot[1].set()
                slot[0].join(timeout=5.0)
                time.sleep(0.25)
                if self._stop.is_set():
                    break
                # Restart it (it rejoins the group -> another rebalance).
                new_stop = threading.Event()
                slot[1] = new_stop
                self._start_consumer(
                    self._group, consume_fn, None, start, None
                )
                # Replace the slot's thread reference (slot[0] is stale).
                slot[0] = self._threads[-1]
                time.sleep(0.5)

    def start(self, scenario: Scenario, group: str | None = None, topic: str | None = None) -> None:
        self._stop.clear()
        self._threads = []
        self._consumer_slots = []
        self.topic = topic or f"{EVAL_TOPIC_PREFIX}-{scenario.name}"
        self._group = group or scenario.group
        run_group = self._group
        start = time.monotonic()

        def produce_fn(elapsed: float) -> dict[int, int]:
            return scenario.produce(elapsed)

        def consume_fn(elapsed: float) -> dict[int, int]:
            return scenario.consume(elapsed)

        for p in range(EVAL_PARTITIONS):
            t = threading.Thread(
                target=_produce,
                args=(self.bootstrap_servers, self._stop, self.topic, produce_fn, start, p),
                daemon=True,
                name=f"producer-p{p}",
            )
            t.start()
            self._threads.append(t)

        # rebalance_storm runs 3 consumers and churns them to force repeated
        # rebalances; every other scenario runs a single stable consumer.
        consumer_count = 3 if scenario.name == "rebalance_storm" else 1
        for _ in range(consumer_count):
            self._start_consumer(
                run_group, consume_fn, scenario.poison_partition, start, scenario.leave_after
            )

        if scenario.name == "rebalance_storm":
            t = threading.Thread(
                target=self._churn_consumers,
                args=(consume_fn, start),
                daemon=True,
                name="churn",
            )
            t.start()
            self._threads.append(t)

    def stop(self, timeout: float = 10.0) -> None:
        self._stop.set()
        for slot in self._consumer_slots:
            slot[1].set()
        for t in self._threads:
            t.join(timeout=timeout)
        self._threads = []
        self._consumer_slots = []
