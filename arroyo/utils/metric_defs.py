from typing import Literal

MetricName = Literal[
    # Time: Number of messages in a multiprocessing batch
    "arroyo.strategies.run_task_with_multiprocessing.batch.size.msg",
    # Time: Number of bytes in a multiprocessing batch
    "arroyo.strategies.run_task_with_multiprocessing.batch.size.bytes",
    # Time: How long it took to submit a batch to multiprocessing
    "arroyo.strategies.run_task_with_multiprocessing.batch.submit.time",
    # Time: Number of messages in a multiprocessing batch after the message transformation
    "arroyo.strategies.run_task_with_multiprocessing.output_batch.size.msg",
    # Time: Number of bytes in a multiprocessing batch after the message transformation
    "arroyo.strategies.run_task_with_multiprocessing.output_batch.size.bytes",
    # Counter: Number of times the consumer is spinning
    "arroyo.consumer.run.count",
    # Counter: Number of times the consumer encountered an invalid message.
    "arroyo.consumer.invalid_message.count",
    # Time: How long it took the Reduce step to fill up a batch
    "arroyo.strategies.reduce.batch_time",
    # Counter: Incremented when a strategy after multiprocessing applies
    # backpressure to multiprocessing. May be a reason why CPU cannot be
    # saturated.
    "arroyo.strategies.run_task_with_multiprocessing.batch.backpressure",
    # Counter: Incremented when multiprocessing cannot fill the input batch
    # because not enough memory was allocated. This results in batches smaller
    # than configured. Increase `input_block_size` to fix.
    "arroyo.strategies.run_task_with_multiprocessing.batch.input.overflow",
    # Counter: Incremented when multiprocessing cannot pull results in batches
    # equal to the input batch size, because not enough memory was allocated.
    # This can be devastating for throughput. Increase `output_block_size` to
    # fix.
    "arroyo.strategies.run_task_with_multiprocessing.batch.output.overflow",
    # Counter: Arroyo has decided to re-allocate a block in order to combat input
    # buffer overflow. This behavior can be disabled by explicitly setting
    # `input_block_size` to a not-None value in `RunTaskWithMultiprocessing`.
    "arroyo.strategies.run_task_with_multiprocessing.batch.input.resize",
    # Counter: Arroyo has decided to re-allocate a block in order to combat output
    # buffer overflow. This behavior can be disabled by explicitly setting
    # `output_block_size` to a not-None value in `RunTaskWithMultiprocessing`.
    "arroyo.strategies.run_task_with_multiprocessing.batch.output.resize",
    # Gauge: How many batches are being processed in parallel by multiprocessing.
    "arroyo.strategies.run_task_with_multiprocessing.batches_in_progress",
    # Gauge: Shows the total number of available processes in the pool.
    "arroyo.strategies.run_task_with_multiprocessing.processes",
    # Counter: A subprocess by multiprocessing unexpectedly died.
    "sigchld.detected",
    # Counter: Incremented when the multiprocessing pool is created (or re-created).
    "arroyo.strategies.run_task_with_multiprocessing.pool.create",
    # Time: (unitless) spent polling librdkafka for new messages.
    "arroyo.consumer.poll.time",
    # Time: (unitless) spent in strategies (blocking in strategy.submit or
    # strategy.poll)
    "arroyo.consumer.processing.time",
    # Time: (unitless) spent pausing the consumer due to backpressure (MessageRejected)
    "arroyo.consumer.backpressure.time",
    # Time: (unitless) spent in handling `InvalidMessage` exceptions and sending
    # messages to the the DLQ.
    "arroyo.consumer.dlq.time",
    # Time: (unitless) spent in waiting for the strategy to exit, such as during
    # shutdown or rebalancing.
    "arroyo.consumer.join.time",
    # Time: (unitless) spent in librdkafka callbacks. This metric's timings
    # overlap other timings, and might spike at the same time.
    "arroyo.consumer.callback.time",
    # Time: (unitless) spent in shutting down the consumer. This metric's
    # timings overlap other timings, and might spike at the same time.
    "arroyo.consumer.shutdown.time",
    # Time: A regular duration metric where each datapoint is measuring the time it
    # took to execute a single callback. This metric is distinct from the
    # arroyo.consumer.*.time metrics as it does not attempt to accumulate time
    # spent per second in an attempt to keep monitoring overhead low.
    #
    # The metric is tagged by the name of the internal callback function being
    # executed, as 'callback_name'. Possible values are on_partitions_assigned
    # and on_partitions_revoked.
    "arroyo.consumer.run.callback",
    # Time: Duration metric measuring the time it took to flush in-flight messages
    # and shut down the strategies.
    "arroyo.consumer.run.close_strategy",
    # Time: Duration metric measuring the time it took to create the processing strategy.
    "arroyo.consumer.run.create_strategy",
    # Counter: How many partitions have been revoked just now.
    "arroyo.consumer.partitions_revoked.count",
    # Counter: How many partitions have been assigned just now.
    "arroyo.consumer.partitions_assigned.count",
    # Time: Consumer latency in seconds. Recorded by the commit offsets strategy.
    "arroyo.consumer.latency",
    # Counter: Metric for when the underlying rdkafka consumer is being paused.
    #
    # This flushes internal prefetch buffers.
    "arroyo.consumer.pause",
    # Counter: Metric for when the underlying rdkafka consumer is being resumed.
    #
    # This might cause increased network usage as messages are being re-fetched.
    "arroyo.consumer.resume",
    # Counter: Incremented when the consumer main thread is stuck and not processing messages.
    "arroyo.consumer.stuck",
    # Gauge: Queue size of background queue that librdkafka uses to prefetch messages.
    "arroyo.consumer.librdkafka.total_queue_size",
    # Counter: Counter metric to measure how often the healthcheck file has been touched.
    "arroyo.processing.strategies.healthcheck.touch",
    # Counter: Number of messages dropped in the FilterStep strategy
    "arroyo.strategies.filter.dropped_messages",
    # Counter: how many messages are dropped due to errors producing to the dlq
    "arroyo.consumer.dlq.dropped_messages",
    # Counter: Number of times consumer commit succeeds or fails
    "arroyo.consumer.commit_status",
    # Gauge: Current length of the DLQ buffer deque
    "arroyo.consumer.dlq_buffer.len",
    # Counter: Number of times the DLQ buffer size has been exceeded, causing messages to be dropped
    "arroyo.consumer.dlq_buffer.exceeded",
    # Gauge: Number of partitions being tracked in the DLQ buffer
    "arroyo.consumer.dlq_buffer.assigned_partitions",
    # Time: Internal producer queue latency from librdkafka statistics.
    # Tagged by broker_id.
    "arroyo.producer.librdkafka.p99_int_latency_ms",
    # Time: Output buffer latency from librdkafka statistics.
    # Tagged by broker_id.
    "arroyo.producer.librdkafka.p99_outbuf_latency_ms",
    # Time: Round-trip time to brokers from librdkafka statistics.
    # Tagged by broker_id.
    "arroyo.producer.librdkafka.p99_rtt_ms",
    # Counter: Number of times the produce strategy succeeds or fails
    "arroyo.producer.produce_status",
    # Counter: Uncompressed bytes (key, value and headers) of messages the broker
    # accepted. Tagged by topic and producer_name
    "arroyo.producer.produced_bytes",
    # Gauge: Producer message count metric from librdkafka statistics
    # Tagged by producer_name
    "arroyo.producer.librdkafka.message_count",
    # Gauge: Total size of all messages in the librdkafka producer queue
    # Tagged by producer_name
    "arroyo.producer.librdkafka.message_size",
    # Time: Latency between when a message is produced, and when its delivery callback is called
    # Tagged by producer_name
    "arroyo.producer.callback_latency",
    # Gauge: Maximum producer message count from librdkafka statistics
    # Tagged by producer_name
    "arroyo.producer.librdkafka.message_count_max",
    # Gauge: maximum size of all messages in the librdkafka producer queue
    # Tagged by producer_name
    "arroyo.producer.librdkafka.message_size_max",
    # Gauge: Number of ops (callbacks, events, etc) waiting in librdkafka reply queue
    # Tagged by producer_name
    "arroyo.producer.librdkafka.reply_queue_size",
    # Gauge: Total number of messages transmitted to brokers
    "arroyo.producer.librdkafka.txmsgs",
    # Gauge: Broker state, represented by one gauge per known state
    # Tagged by state
    "arroyo.producer.librdkafka.broker_state",
    # Gauge: Number of requests awaiting transmission to the broker
    "arroyo.producer.librdkafka.broker_outbuf_requests",
    # Gauge: Number of messages awaiting transmission to the broker
    "arroyo.producer.librdkafka.broker_outbuf_messages",
    # Gauge: Number of requests awaiting a response from the broker
    "arroyo.producer.librdkafka.broker_waitresp_requests",
    # Gauge: Total number of broker connection attempts
    "arroyo.producer.librdkafka.broker_connects",
    # Gauge: Total number of broker disconnections
    "arroyo.producer.librdkafka.broker_disconnects",
    # Time: Milliseconds since the last socket send
    "arroyo.producer.librdkafka.broker_tx_idle",
    # Time: Milliseconds since the last socket receive
    "arroyo.producer.librdkafka.broker_rx_idle",
    # Gauge: Total number of broker requests that timed out
    "arroyo.producer.librdkafka.broker_request_timeouts",
    # Gauge: Total number of requests sent to the broker
    "arroyo.producer.librdkafka.broker_tx",
    # Gauge: Total number of bytes sent to the broker
    "arroyo.producer.librdkafka.broker_txbytes",
    # Gauge: Total number of transmission errors from librdkafka statistics
    # Tagged by broker_id, producer_name
    "arroyo.producer.librdkafka.broker_txerrs",
    # Gauge: Total number of request retries from librdkafka statistics
    # Tagged by broker_id, producer_name
    "arroyo.producer.librdkafka.broker_txretries",
    # Counter: Incremented when the KafkaProducer worker thread polls the
    # internal librdkafka producer.
    # Tagged by producer_name
    "arroyo.producer.worker.poll",
    # Counter: Incremented when backpressure is hit during join() in the
    # RunTask strategy (better_backpressure mode).
    "arroyo.strategies.run_task.join.backpressure",
    # Counter: Incremented when backpressure is hit during join() in the
    # Buffer strategy.
    "arroyo.strategies.buffer.join.backpressure",
    # The following metrics are emitted by ReloadingKafkaProducer, which is
    # implemented in Rust. All are tagged by topic and producer_name.
    #
    # Counter: A producer was created from a valid config.
    "arroyo.producer.config_reload_loaded",
    # Counter: A config was rejected and the running config kept.
    # Tagged by source (initial, push) and reason.
    "arroyo.producer.config_reload_rejected",
    # Counter: A changed config was handed to the reload worker.
    "arroyo.producer.config_reload_accepted",
    # Counter: A pushed config was the same as the running one.
    "arroyo.producer.config_reload_unchanged",
    # Counter: A new config went live.
    "arroyo.producer.config_reload_applied",
    # Counter: A pending config was replaced before it went live.
    "arroyo.producer.config_reload_superseded",
    # Counter: The new client could not reach a broker. Retried until it can.
    "arroyo.producer.config_reload_probe_failed",
    # Counter: A message was rejected because the reload buffer was full.
    "arroyo.producer.config_reload_buffer_full",
    # Counter: A buffered message could not be handed to the new client.
    "arroyo.producer.config_reload_replay_failed",
    # Counter: The old client did not drain within drain_timeout.
    "arroyo.producer.config_reload_drain_timeout",
    # Counter: Messages dropped with the old client after a drain timeout.
    "arroyo.producer.config_reload_purged_messages",
    # Gauge: Number of configs that went live so far.
    "arroyo.producer.config_reload_generation",
    # Gauge: 1 while a config is waiting to go live, 0 otherwise.
    "arroyo.producer.config_reload_pending",
    # Time: How long a config took from being pushed to going live.
    "arroyo.producer.config_reload_latency_ms",
    # Time: How long the new client took to reach a broker.
    "arroyo.producer.config_reload_probe_ms",
    # Time: Probe attempts until the new client reached a broker.
    "arroyo.producer.config_reload_probe_attempts",
    # Time: How long it took to drain the old client.
    "arroyo.producer.config_reload_drain_ms",
    # Time: Messages buffered while the old client drained.
    "arroyo.producer.config_reload_buffered_messages",
]
