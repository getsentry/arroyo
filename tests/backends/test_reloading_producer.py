import json
import logging
import os
import time
import uuid
from concurrent.futures import Future
from contextlib import ExitStack, closing
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

import pytest
from confluent_kafka import Consumer

from arroyo import _rust
from arroyo.backends.kafka import (
    FutureTrackingProducer,
    KafkaPayload,
    ReloadingKafkaProducer,
)
from arroyo.errors import TransportError
from arroyo.types import BrokerValue, Partition, Topic
from tests.backends.test_kafka import get_topic
from tests.metrics import Gauge, Increment, TestingMetricsBackend

BROKERS = os.environ.get("DEFAULT_BROKERS", "127.0.0.1:9092")


def write_values(
    path: Path,
    logical_topic: str,
    physical_topic: str,
    *,
    brokers: str = BROKERS,
    linger_ms: int = 0,
    producer_config: Optional[dict[str, str]] = None,
) -> None:
    """
    Writes a sentry-options values file like the one ops mounts into pods.
    """
    blob = {
        "clusters": {"default": {"config": {"bootstrap.servers": brokers}}},
        "topics": {
            logical_topic: {
                "physical_topics": [
                    {"cluster": "default", "topic_name_override": physical_topic}
                ],
                "producer_config": {
                    "linger.ms": str(linger_ms),
                    **(producer_config or {}),
                },
            }
        },
    }
    # Written in one step, so a poll never sees a partial file.
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"options": {"config_blob": blob}}))
    tmp.replace(path)


def wait_for(condition: Callable[[], bool], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


@pytest.fixture
def physical_topics() -> Iterator[tuple[Topic, Topic]]:
    with ExitStack() as stack:
        config = {"bootstrap.servers": BROKERS}
        yield (
            stack.enter_context(get_topic(config, 1)),
            stack.enter_context(get_topic(config, 1)),
        )


@pytest.fixture
def logical_topic() -> str:
    return f"logical-{uuid.uuid1().hex}"


@pytest.fixture
def config_path(tmp_path: Path) -> Path:
    return tmp_path / "values.json"


def make_producer(
    logical_topic: str, config_path: Path, **kwargs: Any
) -> ReloadingKafkaProducer:
    kwargs.setdefault("poll_interval", 0.05)
    kwargs.setdefault("probe_retry_interval", 0.05)
    return ReloadingKafkaProducer(logical_topic, "test", config_path, **kwargs)


def consume_one(topic: Topic) -> Any:
    consumer = Consumer(
        {
            "bootstrap.servers": BROKERS,
            "group.id": uuid.uuid1().hex,
            "auto.offset.reset": "earliest",
        }
    )
    with closing(consumer):
        consumer.subscribe([topic.name])
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is not None and message.error() is None:
                return message
    raise AssertionError("no message consumed")


def test_produce_goes_to_the_physical_topic(
    physical_topics: tuple[Topic, Topic], logical_topic: str, config_path: Path
) -> None:
    physical, _ = physical_topics
    write_values(config_path, logical_topic, physical.name)
    producer = make_producer(logical_topic, config_path)

    payload = KafkaPayload(b"key", b"value", [("header", b"header-value")])
    value = producer.produce(Topic(logical_topic), payload).result(timeout=15)

    assert isinstance(value, BrokerValue)
    assert value.payload is payload
    assert value.partition == Partition(physical, 0)
    assert value.offset == 0

    message = consume_one(physical)
    assert message.key() == b"key"
    assert message.value() == b"value"
    assert message.headers() == [("header", b"header-value")]

    producer.close().result(timeout=15)


def test_futures_resolve_across_a_reload(
    physical_topics: tuple[Topic, Topic], logical_topic: str, config_path: Path
) -> None:
    old, new = physical_topics
    # Keeps messages queued on the old client while the config changes.
    write_values(config_path, logical_topic, old.name, linger_ms=500)
    producer = make_producer(logical_topic, config_path)
    destination = Topic(logical_topic)

    futures: list[Future[BrokerValue[KafkaPayload]]] = []
    for i in range(10):
        futures.append(producer.produce(destination, KafkaPayload(None, b"old", [])))
    assert not any(future.done() for future in futures)

    write_values(config_path, logical_topic, new.name, linger_ms=500)
    while producer.generation == 0:
        try:
            futures.append(
                producer.produce(destination, KafkaPayload(None, b"during", []))
            )
        except BufferError:
            pass
        time.sleep(0.01)
    futures.append(producer.produce(destination, KafkaPayload(None, b"new", [])))

    values = [future.result(timeout=15) for future in futures]
    assert values[0].partition.topic == old
    assert values[-1].partition.topic == new
    assert {value.partition.topic for value in values} == {old, new}

    producer.close().result(timeout=15)


def test_bad_config_keeps_the_running_one(
    physical_topics: tuple[Topic, Topic],
    logical_topic: str,
    config_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    physical, _ = physical_topics
    write_values(config_path, logical_topic, physical.name)
    producer = make_producer(logical_topic, config_path)

    with caplog.at_level(logging.WARNING):
        config_path.write_text("{ not json")
        # The topic is missing from this one.
        write_values(config_path, "other-topic", physical.name)
        wait_for(
            lambda: any(
                "could not resolve the pushed config blob" in record.getMessage()
                for record in caplog.records
            )
        )

    assert producer.generation == 0
    value = producer.produce(
        Topic(logical_topic), KafkaPayload(None, b"value", [])
    ).result(timeout=15)
    assert value.partition.topic == physical

    producer.close().result(timeout=15)


def test_invalid_initial_config(logical_topic: str, config_path: Path) -> None:
    with pytest.raises(OSError):
        make_producer(logical_topic, config_path)

    config_path.write_text(json.dumps({"options": {}}))
    with pytest.raises(ValueError, match="config_blob"):
        make_producer(logical_topic, config_path)

    write_values(config_path, "other-topic", "other-topic")
    with pytest.raises(ValueError, match="invalid config blob"):
        make_producer(logical_topic, config_path)


def test_only_produces_to_its_logical_topic(
    logical_topic: str, config_path: Path
) -> None:
    write_values(config_path, logical_topic, "unused", brokers="127.0.0.1:1")
    producer = make_producer(logical_topic, config_path)
    payload = KafkaPayload(None, b"value", [])

    with pytest.raises(ValueError):
        producer.produce(Topic("other-topic"), payload)
    with pytest.raises(TypeError):
        producer.produce(Partition(Topic(logical_topic), 0), payload)

    producer.close(timeout=0).result(timeout=15)


def test_close_waits_for_pending_messages(
    physical_topics: tuple[Topic, Topic], logical_topic: str, config_path: Path
) -> None:
    physical, _ = physical_topics
    write_values(config_path, logical_topic, physical.name, linger_ms=500)
    producer = make_producer(logical_topic, config_path)

    future = producer.produce(Topic(logical_topic), KafkaPayload(None, b"value", []))
    closed = producer.close()
    assert producer.close() is closed
    closed.result(timeout=15)

    assert future.result(timeout=0).partition.topic == physical
    with pytest.raises(RuntimeError, match="closed"):
        producer.produce(Topic(logical_topic), KafkaPayload(None, b"value", []))


def test_close_timeout_fails_pending_messages(
    logical_topic: str, config_path: Path
) -> None:
    write_values(config_path, logical_topic, "unused", brokers="127.0.0.1:1")
    producer = make_producer(logical_topic, config_path)

    future = producer.produce(Topic(logical_topic), KafkaPayload(None, b"value", []))
    producer.close(timeout=0.5).result(timeout=15)

    assert isinstance(future.exception(timeout=15), TransportError)


def test_queue_full_raises_buffer_error(logical_topic: str, config_path: Path) -> None:
    write_values(
        config_path,
        logical_topic,
        "unused",
        brokers="127.0.0.1:1",
        producer_config={"queue.buffering.max.messages": "1"},
    )
    producer = make_producer(logical_topic, config_path)
    assert producer.get_config()["queue.buffering.max.messages"] == "1"

    producer.produce(Topic(logical_topic), KafkaPayload(None, b"value", []))
    with pytest.raises(BufferError):
        producer.produce(Topic(logical_topic), KafkaPayload(None, b"value", []))

    producer.close(timeout=0).result(timeout=15)


def test_metrics_go_to_the_python_backend(
    physical_topics: tuple[Topic, Topic], logical_topic: str, config_path: Path
) -> None:
    physical, _ = physical_topics
    write_values(config_path, logical_topic, physical.name)
    producer = make_producer(logical_topic, config_path)
    producer.produce(Topic(logical_topic), KafkaPayload(None, b"value", [])).result(
        timeout=15
    )
    _rust.flush_metrics()

    assert (
        Increment(
            "arroyo.producer.config_reload_loaded",
            1,
            {"topic": logical_topic, "producer_name": "test-default"},
        )
        in TestingMetricsBackend.calls
    )
    assert (
        Gauge(
            "arroyo.producer.config_reload_generation",
            0.0,
            {"topic": logical_topic, "producer_name": "test-default"},
        )
        in TestingMetricsBackend.calls
    )

    producer.close().result(timeout=15)


def test_cannot_be_used_after_fork(logical_topic: str, config_path: Path) -> None:
    write_values(config_path, logical_topic, "unused", brokers="127.0.0.1:1")
    producer = make_producer(logical_topic, config_path)

    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            producer.produce(Topic(logical_topic), KafkaPayload(None, b"", []))
        except RuntimeError:
            producer.close().result(timeout=5)
            status = 0
        finally:
            os._exit(status)

    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    producer.close(timeout=0).result(timeout=15)


def test_future_tracking_producer_on_top(
    physical_topics: tuple[Topic, Topic], logical_topic: str, config_path: Path
) -> None:
    physical, _ = physical_topics
    write_values(config_path, logical_topic, physical.name)
    producer = FutureTrackingProducer(
        f"reloading-{logical_topic}",
        lambda: make_producer(logical_topic, config_path),
        should_track_futures=True,
    )

    results: list[Optional[BaseException]] = []
    producer.produce(
        Topic(logical_topic),
        KafkaPayload(None, b"value", []),
        callbacks=[lambda future: results.append(future.exception())],
        asynchronous=False,
    )
    assert results == [None]
    futures = FutureTrackingProducer.collect_futures()[f"reloading-{logical_topic}"]
    assert len(futures) == 1
    producer._shutdown()
