from typing import Callable, Optional

class ProduceError(Exception): ...

class ReloadingKafkaProducer:
    def __init__(
        self,
        logical_topic: str,
        application: str,
        config_path: str,
        *,
        poll_interval: float,
        drain_timeout: float,
        max_buffered_messages: int,
        jitter: float,
        probe_timeout: float,
        probe_retry_interval: float,
        ignore_key_ordering: bool,
    ) -> None: ...
    def produce(
        self,
        key: Optional[bytes],
        value: Optional[bytes],
        headers: list[tuple[str, bytes]],
        on_delivery: Callable[
            [
                Optional[str],
                Optional[int],
                Optional[int],
                Optional[int],
                Optional[str],
            ],
            None,
        ],
    ) -> None: ...
    def close(
        self, timeout: Optional[float], on_closed: Callable[[], None]
    ) -> None: ...
    def get_config(self) -> dict[str, str]: ...
    @property
    def generation(self) -> int: ...
    @property
    def in_flight_count(self) -> int: ...

def flush_metrics() -> None: ...
