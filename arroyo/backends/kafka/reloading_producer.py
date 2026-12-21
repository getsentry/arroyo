from __future__ import annotations

import os
import threading
import weakref
from concurrent.futures import Future
from datetime import datetime, timezone
from functools import partial
from typing import TYPE_CHECKING, Any, Optional, Union

from arroyo.backends.abstract import Producer
from arroyo.backends.kafka.consumer import KafkaPayload
from arroyo.errors import TransportError
from arroyo.types import BrokerValue, Partition, Topic

if TYPE_CHECKING:
    from arroyo import _rust


class ProduceError(Exception):
    """
    A message could not be handed to the producer, for a reason other than a
    full queue. A full queue raises ``BufferError``, like confluent-kafka.
    """


_live_producers: weakref.WeakSet[ReloadingKafkaProducer] = weakref.WeakSet()

# Rust producers inherited through fork(). Their threads only exist in the
# parent, so they must never be closed or dropped in the child: kept here
# until the process exits.
_inherited: list[_rust.ReloadingKafkaProducer] = []


def _after_fork_in_child() -> None:
    for producer in list(_live_producers):
        producer._forked()


os.register_at_fork(after_in_child=_after_fork_in_child)


class ReloadingKafkaProducer(Producer[KafkaPayload]):
    """
    A Kafka producer for one logical topic that follows the shared Kafka
    config blob at runtime.

    It reads the config blob from ``config_path`` (a sentry-options values
    file with the blob under ``options.config_blob``), and re-reads it every
    ``poll_interval`` seconds. When the config for its topic changes, it moves
    to a new Kafka client without losing messages. An invalid new config is
    ignored and the producer keeps the previous one.

    ``application`` selects the ``producer_config_overrides`` entry of the
    blob that applies.

    The reload logic is rust-arroyo's ``ReloadingKafkaProducer``, the same
    code Relay and Taskbroker use. See its documentation for the settings.

    Only the logical topic the producer was created for can be produced to,
    and only without an explicit partition. The ``BrokerValue`` of a
    delivered message carries the physical topic it was written to.

    The producer runs background threads, so it cannot be used across
    ``fork()``. Create it in the process that uses it.

    Metrics are forwarded to the metrics backend configured with
    ``arroyo.utils.metrics.configure_metrics``, and logs to Python's
    ``logging``.
    """

    def __init__(
        self,
        logical_topic: str,
        application: str,
        config_path: Union[str, os.PathLike[str]],
        *,
        poll_interval: float = 5.0,
        drain_timeout: float = 10.0,
        max_buffered_messages: int = 10_000,
        jitter: float = 0.0,
        probe_timeout: float = 5.0,
        probe_retry_interval: float = 5.0,
        ignore_key_ordering: bool = False,
    ) -> None:
        # Imported here so that Arroyo stays importable when the extension
        # is not built, e.g. when running from a source checkout.
        from arroyo import _rust

        self.__topic = Topic(logical_topic)
        self.__pid = os.getpid()
        self.__inner = _rust.ReloadingKafkaProducer(
            logical_topic,
            application,
            os.fspath(config_path),
            poll_interval=poll_interval,
            drain_timeout=drain_timeout,
            max_buffered_messages=max_buffered_messages,
            jitter=jitter,
            probe_timeout=probe_timeout,
            probe_retry_interval=probe_retry_interval,
            ignore_key_ordering=ignore_key_ordering,
        )
        self.__close_lock = threading.Lock()
        self.__closed: Optional[Future[None]] = None
        _live_producers.add(self)

    def _forked(self) -> None:
        _inherited.append(self.__inner)

    def __check_process(self) -> None:
        if os.getpid() != self.__pid:
            raise RuntimeError(
                f"ReloadingKafkaProducer was created in process {self.__pid} and "
                "cannot be used after fork(). Create it in the process that uses it."
            )

    @property
    def generation(self) -> int:
        """
        Number of configs that went live since the producer was created.
        """
        self.__check_process()
        return self.__inner.generation

    def produce(
        self, destination: Union[Topic, Partition], payload: KafkaPayload
    ) -> Future[BrokerValue[KafkaPayload]]:
        self.__check_process()

        if isinstance(destination, Partition):
            raise TypeError(
                "ReloadingKafkaProducer does not support producing to an explicit partition"
            )
        if destination != self.__topic:
            raise ValueError(
                f"this producer only produces to {self.__topic.name!r}, "
                f"not {destination.name!r}"
            )

        future: Future[BrokerValue[KafkaPayload]] = Future()
        future.set_running_or_notify_cancel()

        from arroyo import _rust

        try:
            self.__inner.produce(
                payload.key,
                payload.value,
                list(payload.headers),
                partial(_on_delivery, future, payload),
            )
        except _rust.ProduceError as error:
            raise ProduceError(str(error)) from None
        return future

    def close(self, timeout: Optional[float] = None) -> Future[None]:
        """
        Waits for pending messages and closes the producer.

        Waits at most ``timeout`` seconds, or until every message is delivered
        if it is ``None``. Messages still pending after the timeout are
        dropped, and their futures fail.
        """
        with self.__close_lock:
            if self.__closed is None:
                future: Future[None] = Future()
                future.set_running_or_notify_cancel()
                if os.getpid() != self.__pid:
                    # Nothing ever ran in this process.
                    future.set_result(None)
                else:
                    self.__inner.close(timeout, partial(future.set_result, None))
                self.__closed = future
            return self.__closed

    def get_config(self) -> dict[str, Any]:
        """
        Returns the librdkafka configuration of the live client. Changes when
        a new config goes live.
        """
        self.__check_process()
        return self.__inner.get_config()


def _on_delivery(
    future: Future[BrokerValue[KafkaPayload]],
    payload: KafkaPayload,
    topic: Optional[str],
    partition: Optional[int],
    offset: Optional[int],
    timestamp_ms: Optional[int],
    error: Optional[str],
) -> None:
    if error is not None:
        future.set_exception(TransportError(error))
        return

    assert topic is not None and partition is not None and offset is not None
    if timestamp_ms is None:
        future.set_exception(ValueError("timestamp not available"))
        return

    future.set_result(
        BrokerValue(
            payload,
            Partition(Topic(topic), partition),
            offset,
            datetime.fromtimestamp(timestamp_ms / 1000.0, timezone.utc).replace(
                tzinfo=None
            ),
        )
    )
