//! A producer that swaps its Kafka client when config changes.
//!
//! # Ordering across a swap
//!
//! A keyed message sent through the new client could overtake an older message
//! queued on the old client. During a swap, produce calls therefore append to a
//! buffer while the old client drains. The new client is then installed and
//! the buffer is replayed under the write lock. Produce does not wait for the
//! drain.
//!
//! Unkeyed messages also buffer. Sending them to the old client would prevent
//! its queue from emptying, while sending them to the new client would bypass
//! the buffered keyed messages.
//!
//! [`ReloadConfig::ignore_key_ordering`] skips the buffer, installs the new
//! client immediately, and drains the old client in the background.
//!
//! The buffer is capped by [`ReloadConfig::max_buffered_messages`]. A timed-out
//! drain drops messages left on the old client because rdkafka purges them when
//! the client is dropped.
//!
//! # Waiting for delivery
//!
//! Through [`AsyncProducer`](crate::backends::AsyncProducer), produce returns
//! a future that resolves once the broker acknowledged the message, or with the reason
//! it was not delivered. A message that was buffered during a swap resolves
//! once it went out on the new client, and a message that was purged with the
//! old client resolves with the purge error. Hosts that must not lose messages
//! can rely on that instead of on the produce call returning `Ok`.

use std::error::Error;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, RwLock};
use rdkafka::client::{ClientContext, OAuthToken};
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::ToBytes;
use rdkafka::producer::{BaseRecord, DeliveryResult, ProducerContext as RdkafkaProducerContext};
use tokio::sync::oneshot;

use super::config::KafkaConfig;
use super::config_blob::{ConfigBlob, ProducerSelector, ResolvedClientConfig};
use super::producer::{producer_name_of, KafkaProducer, NoopProducerContext, UNNAMED_PRODUCER};
use super::reload::{
    blob_error_reason, config_eq, superseded, ReloadConfig, ReloadError, ReloadOutcome, ReloadState,
};
use super::types::{Headers, KafkaPayload};
use crate::backends::{Producer as ArroyoProducer, ProducerError, ProducerFuture};
use crate::metrics;
use crate::types::{Partition, Topic, TopicOrPartition};

/// Receives the delivery report of one message.
type DeliverySender = oneshot::Sender<Result<(), ProducerError>>;

/// Keeps a message counted through buffering, delivery, or rejection, even
/// after the client that accepted it has been replaced.
struct PendingDelivery {
    sender: Option<DeliverySender>,
    _pending: Arc<()>,
}

impl PendingDelivery {
    fn new(sender: Option<DeliverySender>, pending: &Arc<()>) -> Box<Self> {
        Box::new(Self {
            sender,
            _pending: Arc::clone(pending),
        })
    }
}

/// Boxed because rdkafka carries it through C as a pointer.
type Delivery = Box<PendingDelivery>;

/// Reports an error to whoever waits for this message's delivery.
fn fail_delivery(delivery: Option<DeliverySender>, error: ProducerError) {
    if let Some(sender) = delivery {
        // The receiver may be gone already; nobody is waiting then.
        let _ = sender.send(Err(error));
    }
}

/// Wraps the host's context so a delivery report can also resolve the future
/// returned through [`AsyncProducer`](crate::backends::AsyncProducer).
///
/// Everything else is passed through to the host's context unchanged.
#[derive(Clone)]
struct DeliveryContext<C> {
    inner: C,
}

impl<C: ClientContext> ClientContext for DeliveryContext<C> {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = C::ENABLE_REFRESH_OAUTH_TOKEN;

    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        self.inner.log(level, fac, log_message);
    }

    // `stats` is not forwarded: rdkafka only calls `stats_raw`, and the
    // inner context's `stats_raw` calls its own `stats`.
    fn stats_raw(&self, statistics: &[u8]) {
        self.inner.stats_raw(statistics);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        self.inner.error(error, reason);
    }

    fn generate_oauth_token(
        &self,
        oauthbearer_config: Option<&str>,
    ) -> Result<OAuthToken, Box<dyn Error>> {
        self.inner.generate_oauth_token(oauthbearer_config)
    }
}

impl<C> RdkafkaProducerContext for DeliveryContext<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()>,
{
    type DeliveryOpaque = Delivery;

    fn delivery(&self, delivery_result: &DeliveryResult<'_>, mut delivery: Delivery) {
        self.inner.delivery(delivery_result, ());

        if let Some(sender) = delivery.sender.take() {
            let result = match delivery_result {
                Ok(_) => Ok(()),
                Err((error, _)) => Err(error.clone().into()),
            };
            // The receiver may be gone already; nobody is waiting then.
            let _ = sender.send(result);
        }
    }
}

/// The rdkafka client a reloading producer runs on at any one time.
type Client<C> = KafkaProducer<DeliveryContext<C>>;

/// A message parked while the old client drains.
struct Buffered {
    destination: TopicOrPartition,
    payload: KafkaPayload,
    delivery: Delivery,
}

struct Current<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + 'static,
{
    producer: Arc<Client<C>>,
    config: ResolvedClientConfig,
    /// Set while `producer` is draining for a swap. Produce calls append here
    /// instead of enqueueing on a client that is on its way out.
    ///
    /// The worker changes this only under the write lock, so a produce call
    /// sees either a usable client or the buffer.
    buffer: Option<Mutex<Vec<Buffered>>>,
}

/// A producer whose configuration can be replaced while it is running.
///
/// Cheap to clone; clones share one underlying client and all see a reload.
///
/// One slice of a [`ReloadingKafkaProducer`].
struct ReloadingSliceProducer<C = NoopProducerContext>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    inner: Arc<Inner<C>>,
    /// Its final `Drop` stops the worker, which holds only a weak reference.
    _shutdown: Arc<ShutdownOnDrop<C>>,
}

// Derived `Clone` would demand `C: Clone` on the handle itself, which is not
// needed: the context lives behind the `Arc` and is never cloned by this.
impl<C> Clone for ReloadingSliceProducer<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            _shutdown: Arc::clone(&self._shutdown),
        }
    }
}

/// Stops the reload worker once every user-facing handle is dropped.
struct ShutdownOnDrop<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    inner: Arc<Inner<C>>,
}

impl<C> Drop for ShutdownOnDrop<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    fn drop(&mut self) {
        self.inner.reload.lock().shutdown = true;
        self.inner.reload_wake.notify_all();
    }
}

struct Inner<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    /// Read on every produce, taken for writing only to start buffering and
    /// to install.
    current: RwLock<Current<C>>,
    /// Shared by every accepted message, including buffered messages and
    /// those still owned by retired clients. Only `PendingDelivery` clones
    /// this token, so its strong count is one plus the pending message count.
    pending: Arc<()>,
    /// Cloned into every client this producer builds, so delivery callbacks
    /// and statistics survive a swap.
    context: C,
    /// Serializes reloads and holds the state a swap needs.
    reload: Mutex<ReloadState>,
    /// Signalled when `reload.desired` or `reload.shutdown` changes.
    reload_wake: Condvar,
    selector: ProducerSelector,
    settings: ReloadConfig,
    generation: AtomicU64,
    /// `client.id`, for metric tags. Resolved once: the selector this producer
    /// serves is fixed, so the name is too.
    producer_name: String,
    /// Test-only queue depth when the old client was swapped out.
    #[cfg(test)]
    queue_depth_at_swap: std::sync::atomic::AtomicI32,
    /// Test-only messages purged when the retired client was dropped.
    #[cfg(test)]
    purged_at_drop: AtomicU64,
    /// Test-only calls to `drain`.
    #[cfg(test)]
    drains: AtomicU64,
    /// Test-only gate that holds the worker inside `probe`.
    #[cfg(test)]
    probe_gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    /// Test-only probe attempt count.
    #[cfg(test)]
    probe_attempts: AtomicU64,
    /// Test-only gate immediately before `install`.
    ///
    /// This must sit after the drain and before `install` takes `reload`.
    /// Moving it earlier lets `swap` catch the push and weakens the test into a
    /// duplicate of `test_revert_cancels_an_in_flight_rollout`.
    #[cfg(test)]
    swap_gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    /// Test-only completed rollout count.
    #[cfg(test)]
    rollouts_finished: AtomicU64,
}

impl<C> ReloadingSliceProducer<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    fn from_resolved(
        config: ResolvedClientConfig,
        selector: ProducerSelector,
        settings: ReloadConfig,
        context: C,
    ) -> Result<Self, ReloadError> {
        let producer_name = producer_name_of(&config.config);
        let producer = Arc::new(KafkaProducer::new_with_context(
            config.config.clone(),
            DeliveryContext {
                inner: context.clone(),
            },
        )?);
        tracing::info!(
            topic = %selector.topic(),
            physical_topic = %config.physical_topic,
            app = %selector.app(),
            producer_name = %producer_name,
            "loaded initial producer config"
        );

        metrics::counter!(
            "arroyo.producer.config_reload_loaded",
            "topic" => selector.topic().to_owned(),
            "producer_name" => producer_name.clone(),
        )
        .increment(1);

        // Report the gauges up front, so producers that never reload still
        // show up rather than leaving them empty.
        metrics::gauge!(
            "arroyo.producer.config_reload_generation",
            "topic" => selector.topic().to_owned(),
            "producer_name" => producer_name.clone(),
        )
        .set(0.0);
        metrics::gauge!(
            "arroyo.producer.config_reload_pending",
            "topic" => selector.topic().to_owned(),
            "producer_name" => producer_name.clone(),
        )
        .set(0.0);

        let inner = Arc::new(Inner {
            current: RwLock::new(Current {
                producer,
                config,
                buffer: None,
            }),
            pending: Arc::new(()),
            context,
            reload: Mutex::new(ReloadState {
                desired: None,
                desired_since: None,
                shutdown: false,
            }),
            reload_wake: Condvar::new(),
            selector,
            settings,
            generation: AtomicU64::new(0),
            producer_name,
            #[cfg(test)]
            queue_depth_at_swap: std::sync::atomic::AtomicI32::new(0),
            #[cfg(test)]
            purged_at_drop: AtomicU64::new(0),
            #[cfg(test)]
            drains: AtomicU64::new(0),
            #[cfg(test)]
            probe_gate: Mutex::new(None),
            #[cfg(test)]
            probe_attempts: AtomicU64::new(0),
            #[cfg(test)]
            swap_gate: Mutex::new(None),
            #[cfg(test)]
            rollouts_finished: AtomicU64::new(0),
        });

        // A weak reference lets the worker exit after the last handle drops.
        let weak = Arc::downgrade(&inner);
        std::thread::Builder::new()
            .name("arroyo-producer-reload".to_owned())
            .spawn(move || {
                // If every handle was dropped before the worker started, there
                // is nothing to do.
                let Some(inner) = weak.upgrade() else { return };
                inner.run_worker();
            })
            .map_err(ReloadError::WorkerSpawn)?;

        Ok(Self {
            inner: inner.clone(),
            _shutdown: Arc::new(ShutdownOnDrop { inner }),
        })
    }

    /// Number of swaps so far. Useful as a metric tag to tell which config a
    /// message was produced under.
    fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::SeqCst)
    }

    /// The context handed to the constructor.
    ///
    /// This is the one the live client was built from a clone of, so reading
    /// state off it is valid across a reload.
    fn context(&self) -> &C {
        &self.inner.context
    }

    /// Enqueues a record on whichever client is live.
    ///
    /// The fast path hands the record straight to the running client and
    /// copies nothing. Only while a reload drains the old client does this
    /// copy, to park the message in the buffer until the new client is in.
    ///
    /// # Timestamps are not preserved across a reload
    ///
    /// A record carrying an explicit `timestamp` loses it if it lands in the
    /// buffer: [`KafkaPayload`] has nowhere to put one. The broker then stamps
    /// it on replay. Only callers that set timestamps are affected, and only
    /// for the messages produced during a swap.
    ///
    /// # Logical and physical topics
    ///
    /// A record for the selector's logical topic goes to whichever physical
    /// topic the live config maps it to. Records for any other topic are sent
    /// as-is. An explicit partition is kept across the mapping, so it has to
    /// exist on the physical topic too.
    fn produce_record<K, P>(&self, record: BaseRecord<'_, K, P>) -> Result<(), ProducerError>
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        self.enqueue(record, PendingDelivery::new(None, &self.inner.pending))
    }

    /// Enqueues a record like [`ReloadingSliceProducer::produce_record`], and
    /// returns a future that resolves once the broker acknowledged it.
    ///
    /// The record is enqueued right away, not when the future is first
    /// polled. The future resolves with an error if the record could not be
    /// enqueued, if delivery failed, or if the record was purged because a
    /// reload dropped the old client before it was delivered.
    fn produce_record_with_delivery<K, P>(&self, record: BaseRecord<'_, K, P>) -> ProducerFuture
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        let (sender, receiver) = oneshot::channel();
        let enqueued = self.enqueue(
            record,
            PendingDelivery::new(Some(sender), &self.inner.pending),
        );

        Box::pin(async move {
            enqueued?;
            receiver.await.unwrap_or_else(|_| {
                Err(ProducerError::ProducerFailure {
                    error: "message was dropped without a delivery report".to_owned(),
                })
            })
        })
    }

    fn enqueue<K, P>(
        &self,
        record: BaseRecord<'_, K, P>,
        delivery: Delivery,
    ) -> Result<(), ProducerError>
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        // The read guard is the whole of the coordination with a reload: the
        // swap takes the write lock to start buffering and again to install
        // and replay, so this either enqueues on a client that is still live
        // or lands in the buffer, never in between.
        let current = self.inner.current.read();

        let Some(buffer) = &current.buffer else {
            let mut record = with_delivery(record, delivery);
            if record.topic == self.inner.selector.topic() {
                record.topic = current.config.physical_topic.as_str();
            }
            // On an immediate error the caller gets it from here, and the
            // dropped sender is never read.
            return current.producer.produce_record(record);
        };

        // Buffer under the logical topic and map it on replay: the config the
        // buffer is replayed under may point somewhere else.
        //
        // Keep an explicit partition: dropping it would send the message to a
        // partition chosen by the key on replay, not the one asked for.
        let topic = Topic::new(record.topic);
        let destination = match record.partition {
            Some(index) => TopicOrPartition::Partition(Partition::new(
                topic,
                index
                    .try_into()
                    .map_err(|_| ProducerError::ProducerFailure {
                        error: format!("partition {index} is out of range"),
                    })?,
            )),
            None => TopicOrPartition::Topic(topic),
        };

        let payload = KafkaPayload::new(
            record.key.map(|key| key.to_bytes().to_vec()),
            record.headers.map(Headers::from),
            record.payload.map(|payload| payload.to_bytes().to_vec()),
        );

        self.inner.buffer_or_reject(
            buffer,
            Buffered {
                destination,
                payload,
                delivery,
            },
        )
    }

    /// Checks a topic against the broker using whichever client is live.
    ///
    /// The logical topic is checked as the physical topic it maps to.
    ///
    /// Only meaningful at startup: a later reload can point the producer at a
    /// cluster where the topic is missing, and nothing re-checks it.
    fn validate_topic(&self, topic: Topic, timeout: Duration) -> Result<(), KafkaError> {
        let current = self.inner.current.read();
        let topic = if topic.as_str() == self.inner.selector.topic() {
            current.config.physical_topic
        } else {
            topic
        };
        current.producer.validate_topic(topic, timeout)
    }

    /// Messages awaiting delivery reports, including buffered messages and
    /// messages on clients retired by a reload.
    fn in_flight_count(&self) -> i32 {
        (Arc::strong_count(&self.inner.pending) - 1)
            .try_into()
            .unwrap_or(i32::MAX)
    }

    /// Blocks until no messages await delivery reports, including messages
    /// buffered during a reload and those on retired clients.
    ///
    /// Usage of `flush_for` is intended for shutdown.
    /// Flushing the live client can delay a reload until the flush completes, which
    /// in turn delays concurrent produce calls. Inversely, concurrent produce calls can
    /// delay the flush.
    ///
    /// Returns [`KafkaError::Flush`] with [`RDKafkaErrorCode::OperationTimedOut`]
    /// if messages are still pending when the timeout expires. This does not
    /// purge them; reloads still follow their configured drain timeout.
    fn flush_for(&self, timeout: Duration) -> Result<(), KafkaError> {
        let deadline = Instant::now() + timeout;

        while self.in_flight_count() > 0 {
            if Instant::now() >= deadline {
                return Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut));
            }

            let Some(read_lock) = self.inner.current.try_read_until(deadline) else {
                return match self.in_flight_count() {
                    0 => Ok(()),
                    _ => Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)),
                };
            };

            // Acquiring the lock may have taken some time, compute the remaining time:
            let remaining = deadline.saturating_duration_since(Instant::now());

            // Only flush if there is no buffer installed. A buffer means that there is an order-sensitive swap in progress,
            // in which case we wait for the swap to finish.
            if read_lock.buffer.is_none() {
                // Delegate to the current producer.
                // NOTE: This delays reloads for the time of the flush because we are still holding the read lock.
                read_lock.producer.flush_for(remaining)?;

                // Only return if there are no pending deliveries, including those on retired clients.
                if self.in_flight_count() == 0 {
                    return Ok(());
                };
            }

            // Release the read guard so the worker can install and replay.
            drop(read_lock);

            // Give the reload worker and delivery callbacks time to progress.
            let remaining = deadline.saturating_duration_since(Instant::now());
            let sleep = Duration::from_millis(100).min(remaining);
            std::thread::sleep(sleep);
        }

        Ok(())
    }
}

impl<C> Inner<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    /// Resolves a pushed blob, reporting a rejection under the running client.
    fn resolve_pushed(&self, blob: &[u8]) -> Result<Vec<ResolvedClientConfig>, ReloadError> {
        let parsed = ConfigBlob::parse(blob).and_then(|blob| blob.producer_config(&self.selector));

        parsed.map_err(|error| {
            metrics::counter!(
                "arroyo.producer.config_reload_rejected",
                "topic" => self.selector.topic().to_owned(),
                "producer_name" => self.producer_name.clone(),
                "source" => "push",
                "reason" => blob_error_reason(&error),
            )
            .increment(1);
            tracing::error!(
                topic = %self.selector.topic(),
                %error,
                "could not resolve the pushed config blob, staying on the running config"
            );
            error.into()
        })
    }

    /// Parks a message in the reload buffer, or rejects it when the buffer is
    /// full. Called with the read guard on `current` still held.
    fn buffer_or_reject(
        &self,
        buffer: &Mutex<Vec<Buffered>>,
        message: Buffered,
    ) -> Result<(), ProducerError> {
        let mut buffer = buffer.lock();

        if buffer.len() >= self.settings.max_buffered_messages {
            metrics::counter!(
                "arroyo.producer.config_reload_buffer_full",
                "topic" => self.selector.topic().to_owned(),
                "producer_name" => self.producer_name.clone(),
            )
            .increment(1);
            // The same error as a full rdkafka queue: callers already back off
            // and retry on it, and the buffer empties when the swap finishes.
            return Err(KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull).into());
        }

        buffer.push(message);

        Ok(())
    }

    /// Records whether a rollout is pending. Call under `reload` after each
    /// change to `desired` so the gauge cannot drift.
    fn record_pending(&self, reload: &ReloadState) {
        metrics::gauge!(
            "arroyo.producer.config_reload_pending",
            "topic" => self.selector.topic().to_owned(),
            "producer_name" => self.producer_name.clone(),
        )
        .set(u8::from(reload.desired.is_some()));
    }

    /// Records the config the host wants running and wakes the worker.
    fn set_desired(self: &Arc<Self>, config: ResolvedClientConfig) -> ReloadOutcome {
        let mut reload = self.reload.lock();

        // Lock order is `reload` then `current`, matching `swap`.
        if config_eq(&config, &self.current.read().config) {
            // Clearing `desired` cancels any rollout back to this current config.
            reload.desired = None;
            reload.desired_since = None;
            self.reload_wake.notify_all();
            self.record_pending(&reload);
            metrics::counter!(
                "arroyo.producer.config_reload_unchanged",
                "topic" => self.selector.topic().to_owned(),
                "producer_name" => self.producer_name.clone(),
            )
            .increment(1);
            return ReloadOutcome::Unchanged;
        }

        // Overwrite so only the newest config remains.
        reload.desired = Some(config);
        reload.desired_since = Some(Instant::now());
        self.reload_wake.notify_all();
        self.record_pending(&reload);

        metrics::counter!(
            "arroyo.producer.config_reload_accepted",
            "topic" => self.selector.topic().to_owned(),
            "producer_name" => self.producer_name.clone(),
        )
        .increment(1);

        ReloadOutcome::Accepted
    }

    /// Runs broker probes and swaps until every handle is dropped.
    fn run_worker(self: &Arc<Self>) {
        loop {
            let config = {
                let mut reload = self.reload.lock();

                loop {
                    if reload.shutdown {
                        return;
                    }

                    // Clone rather than take: a newer push or revert can change
                    // `desired` and supersede this rollout.
                    match reload.desired.clone() {
                        Some(config) => break config,
                        None => self.reload_wake.wait(&mut reload),
                    }
                }
            };

            self.reload_to(&config);

            #[cfg(test)]
            self.rollouts_finished.fetch_add(1, Ordering::SeqCst);

            // Clear the handled config, but preserve a newer one.
            //
            // Known gap: the lock is released between abandoning a rollout and
            // getting here, and a config re-pushed inside that window is
            // indistinguishable from the one just handled, so it gets cleared
            // and never rolls out despite `push_config` returning `Accepted`.
            // Needs a sequence number on `desired` to fix properly.
            let mut reload = self.reload.lock();
            if reload
                .desired
                .as_ref()
                .is_some_and(|desired| config_eq(desired, &config))
            {
                reload.desired = None;
                reload.desired_since = None;
            }
            self.record_pending(&reload);
        }
    }

    /// Probes a config and swaps to it, retrying until it is healthy or the
    /// host stops wanting it.
    fn reload_to(self: &Arc<Self>, config: &ResolvedClientConfig) {
        // Build once; rebuilding would spawn rdkafka threads on every retry.
        // The context is cloned so the new client reports through the same
        // callbacks as the one it replaces.
        let context = DeliveryContext {
            inner: self.context.clone(),
        };
        let candidate = match KafkaProducer::new_with_context(config.config.clone(), context) {
            Ok(producer) => Arc::new(producer),
            Err(error) => {
                metrics::counter!(
                    "arroyo.producer.config_reload_rejected",
                    "topic" => self.selector.topic().to_owned(),
                    "producer_name" => self.producer_name.clone(),
                    "source" => "push",
                    "reason" => "client_build",
                )
                .increment(1);
                tracing::error!(
                    topic = %self.selector.topic(),
                    %error,
                    "kafka rejected the new config, staying on the running one"
                );
                return;
            }
        };

        let mut attempts = 0u64;

        loop {
            attempts += 1;

            // Probe the topic the new config produces to, which may have moved.
            match self.probe(&candidate, config.physical_topic) {
                Ok(()) => {
                    metrics::histogram!(
                        "arroyo.producer.config_reload_probe_attempts",
                        "topic" => self.selector.topic().to_owned(),
                        "producer_name" => self.producer_name.clone(),
                    )
                    .record(attempts as f64);

                    // `swap` re-checks that the config is still wanted itself,
                    // atomically with installing the client.
                    self.swap(candidate.clone(), config);
                    return;
                }
                Err(error) => {
                    metrics::counter!(
                        "arroyo.producer.config_reload_probe_failed",
                        "topic" => self.selector.topic().to_owned(),
                        "producer_name" => self.producer_name.clone(),
                    )
                    .increment(1);
                    tracing::warn!(
                        topic = %self.selector.topic(),
                        %error,
                        attempts,
                        "new config cannot reach a broker, staying on the running one"
                    );
                }
            }

            let mut reload = self.reload.lock();
            let interval = self.settings.probe_retry_interval;

            // Check before waiting too: a push that arrived while we were
            // blocked in the probe has already been notified, so waiting the
            // full interval first would just add latency.
            if superseded(&reload, config) {
                return;
            }

            self.reload_wake.wait_for(&mut reload, interval);

            if superseded(&reload, config) {
                return;
            }
        }
    }

    /// Checks that a newly built client can actually reach a broker.
    ///
    /// Client construction does no I/O; this prevents swapping in an
    /// unreachable producer.
    fn probe(&self, candidate: &Client<C>, topic: Topic) -> Result<(), KafkaError> {
        #[cfg(test)]
        self.probe_attempts.fetch_add(1, Ordering::Relaxed);

        // Test-only: wait until the test releases the gate, so the rollout is
        // observably in flight while the test pushes a new config.
        #[cfg(test)]
        {
            let gate = self.probe_gate.lock().take();
            if let Some(gate) = gate {
                let _ = gate.recv();
            }
        }

        let started = Instant::now();
        // Topic metadata probes the broker without producing a message.
        let result = candidate.validate_topic(topic, self.settings.probe_timeout);

        metrics::histogram!(
            "arroyo.producer.config_reload_probe_ms",
            "topic" => self.selector.topic().to_owned(),
            "producer_name" => self.producer_name.clone(),
        )
        .record(started.elapsed().as_millis() as f64);

        result
    }

    /// Drains the old client and installs an already-probed one in its place.
    fn swap(self: &Arc<Self>, new_producer: Arc<Client<C>>, config: &ResolvedClientConfig) {
        // Spread swaps across instances.
        if !self.settings.jitter.is_zero() {
            let jitter = rand::random::<f64>() * self.settings.jitter.as_secs_f64();
            std::thread::sleep(Duration::from_secs_f64(jitter));
        }

        // Bail out before doing any work if the host already wants something
        // else. `install` checks again, atomically with the install itself;
        // this one just avoids buffering and draining for nothing.
        if superseded(&self.reload.lock(), config) {
            self.record_superseded(0);
            return;
        }

        // Start buffering, so the old client stops receiving messages and its
        // queue can actually reach zero. Produce calls append to the buffer
        // from here until `install` takes it away again.
        //
        // Skipped when ordering does not matter: the new client then goes in
        // straight away and the old one drains behind it.
        if !self.settings.ignore_key_ordering {
            let mut current = self.current.write();
            current.buffer = Some(Mutex::new(Vec::new()));
            let draining = current.producer.clone();
            drop(current);

            // Nothing feeds this client now, so the flush can converge.
            self.drain(&draining, self.settings.drain_timeout);
        }

        // Test-only: park here, with the buffer live and the old client
        // drained, so a test can land a push in the window that the atomic
        // re-check inside `install` guards.
        #[cfg(test)]
        {
            let gate = self.swap_gate.lock().take();
            if let Some(gate) = gate {
                let _ = gate.recv();
            }
        }

        let Some(old) = self.install(new_producer, config) else {
            return;
        };

        // Only the unordered path still has a client to drain. On the ordered
        // path it was drained before the install, and anything the drain did
        // not get to has to be purged rather than delivered: the buffer has
        // just gone out on the new client, so delivering older same-key
        // messages now is the reorder this whole design exists to prevent.
        if self.settings.ignore_key_ordering {
            self.drain(&old, self.settings.drain_timeout);
        }

        let purged = old.in_flight_count().max(0) as u64;

        #[cfg(test)]
        self.purged_at_drop.store(purged, Ordering::SeqCst);

        if purged > 0 {
            metrics::counter!(
                "arroyo.producer.config_reload_purged_messages",
                "topic" => self.selector.topic().to_owned(),
                "producer_name" => self.producer_name.clone(),
            )
            .increment(purged);
            tracing::error!(
                topic = %self.selector.topic(),
                purged,
                "dropping the old client with messages still queued, they are lost"
            );
        }

        drop(old);
    }

    /// Installs a drained client and returns the one it replaced, or `None` if
    /// the config went stale, in which case the buffer goes back to the client
    /// that stays.
    fn install(
        self: &Arc<Self>,
        new_producer: Arc<Client<C>>,
        config: &ResolvedClientConfig,
    ) -> Option<Arc<Client<C>>> {
        // Hold `reload` across the superseded check and the install; otherwise
        // a push between them could install an unwanted client. Lock order is
        // `reload` then `current`, matching `set_desired`; never reverse it.
        let reload = self.reload.lock();
        let superseded = superseded(&reload, config);
        let waited_for = reload.desired_since.map(|since| since.elapsed());

        let (old, buffered) = {
            let mut current = self.current.write();

            // Taking and replaying the buffer under the same guard as the
            // install is what keeps the order intact: nothing can enqueue in
            // between, so the buffer goes out ahead of anything produced after.
            let buffer = current.buffer.take();

            let old = (!superseded).then(|| {
                #[cfg(test)]
                self.queue_depth_at_swap
                    .store(current.producer.in_flight_count(), Ordering::SeqCst);

                current.config = config.clone();
                std::mem::replace(&mut current.producer, new_producer)
            });

            // Replayed under whichever config stays, so the buffer follows the
            // topic mapping of the client it actually goes out on.
            let buffered = match buffer {
                Some(buffer) => self.replay(buffer.into_inner(), &current),
                None => 0,
            };

            (old, buffered)
        };

        drop(reload);

        let Some(old) = old else {
            self.record_superseded(buffered);
            return None;
        };

        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        metrics::counter!(
            "arroyo.producer.config_reload_applied",
            "topic" => self.selector.topic().to_owned(),
            "producer_name" => self.producer_name.clone(),
        )
        .increment(1);

        metrics::gauge!(
            "arroyo.producer.config_reload_generation",
            "topic" => self.selector.topic().to_owned(),
            "producer_name" => self.producer_name.clone(),
        )
        .set(generation as f64);

        if let Some(waited_for) = waited_for {
            metrics::histogram!(
                "arroyo.producer.config_reload_latency_ms",
                "topic" => self.selector.topic().to_owned(),
                "producer_name" => self.producer_name.clone(),
            )
            .record(waited_for.as_millis() as f64);
        }

        tracing::info!(
            topic = %self.selector.topic(),
            physical_topic = %config.physical_topic,
            producer_name = %self.producer_name,
            generation,
            latency_ms = waited_for.map(|waited| waited.as_millis() as u64),
            buffered,
            "config reload applied"
        );

        Some(old)
    }

    fn record_superseded(&self, buffered: usize) {
        metrics::counter!(
            "arroyo.producer.config_reload_superseded",
            "topic" => self.selector.topic().to_owned(),
            "producer_name" => self.producer_name.clone(),
        )
        .increment(1);
        tracing::info!(
            topic = %self.selector.topic(),
            buffered,
            "config superseded before it went live, not swapping to it"
        );
    }

    /// Hands buffered messages to the live client, in the order they were
    /// produced, mapping the logical topic onto the live physical topic.
    /// Returns how many there were.
    fn replay(&self, buffer: Vec<Buffered>, current: &Current<C>) -> usize {
        let buffered = buffer.len();

        metrics::histogram!(
            "arroyo.producer.config_reload_buffered_messages",
            "topic" => self.selector.topic().to_owned(),
            "producer_name" => self.producer_name.clone(),
        )
        .record(buffered as f64);

        for message in buffer {
            let destination = to_physical(
                message.destination,
                self.selector.topic(),
                current.config.physical_topic,
            );
            let record = with_delivery(
                message.payload.to_base_record(&destination),
                message.delivery,
            );

            // The produce call that buffered this already returned Ok, so
            // only a caller waiting for delivery can still be told.
            if let Err((error, mut record)) = current.producer.try_produce_record(record) {
                let error = ProducerError::from(error);
                metrics::counter!(
                    "arroyo.producer.config_reload_replay_failed",
                    "topic" => self.selector.topic().to_owned(),
                    "producer_name" => self.producer_name.clone(),
                )
                .increment(1);
                tracing::error!(
                    topic = %self.selector.topic(),
                    %error,
                    "could not replay a buffered message onto the new client"
                );
                fail_delivery(record.delivery_opaque.sender.take(), error);
            }
        }

        buffered
    }

    /// Flushes a client that no longer accepts messages.
    fn drain(&self, producer: &Client<C>, timeout: Duration) {
        #[cfg(test)]
        self.drains.fetch_add(1, Ordering::SeqCst);

        let started = Instant::now();
        let result = producer.flush_for(timeout);
        let elapsed = started.elapsed();

        metrics::histogram!(
            "arroyo.producer.config_reload_drain_ms",
            "topic" => self.selector.topic().to_owned(),
            "producer_name" => self.producer_name.clone(),
        )
        .record(elapsed.as_millis() as f64);

        match result {
            Ok(()) => tracing::info!(
                topic = %self.selector.topic(),
                producer_name = %self.producer_name,
                drain_ms = elapsed.as_millis() as u64,
                "drained old producer for config reload"
            ),
            Err(error) => {
                metrics::counter!(
                    "arroyo.producer.config_reload_drain_timeout",
                    "topic" => self.selector.topic().to_owned(),
                    "producer_name" => self.producer_name.clone(),
                )
                .increment(1);
                tracing::error!(
                    topic = %self.selector.topic(),
                    producer_name = %self.producer_name,
                    %error,
                    queued = producer.in_flight_count(),
                    "old producer did not drain in time, its queued messages will be dropped"
                );
            }
        }
    }
}

impl<C> ArroyoProducer<KafkaPayload> for ReloadingSliceProducer<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    fn produce(
        &self,
        destination: &TopicOrPartition,
        payload: KafkaPayload,
    ) -> Result<(), ProducerError> {
        // `produce_record` maps the logical topic onto the physical one.
        self.produce_record(payload.to_base_record(destination))
    }
}

/// The same interface as [`super::producer::AsyncKafkaProducer`], so hosts can
/// switch over without changing how they produce.
///
/// The message is enqueued right away, not when the future is first polled.
/// The future resolves once the broker acknowledged the message, or with an
/// error if it could not be enqueued, if delivery failed, or if it was purged
/// because a reload dropped the old client before it was delivered.
//
// Named by path: importing it would make `.produce()` ambiguous wherever this
// module's imports are glob-imported, such as the tests below.
impl<C> crate::backends::AsyncProducer<KafkaPayload> for ReloadingSliceProducer<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    fn produce(&self, destination: &TopicOrPartition, payload: KafkaPayload) -> ProducerFuture {
        self.produce_record_with_delivery(payload.to_base_record(destination))
    }
}

/// Attaches a delivery report target to a record built without one.
fn with_delivery<'a, K, P>(
    record: BaseRecord<'a, K, P>,
    delivery: Delivery,
) -> BaseRecord<'a, K, P, Delivery>
where
    K: ToBytes + ?Sized,
    P: ToBytes + ?Sized,
{
    BaseRecord {
        topic: record.topic,
        partition: record.partition,
        payload: record.payload,
        key: record.key,
        timestamp: record.timestamp,
        headers: record.headers,
        delivery_opaque: delivery,
    }
}

/// A reloading producer for one logical topic, which may be sliced into
/// several physical topics.
///
/// Keyed messages go to slice `key % slices`, unkeyed messages are produced round-robin.
/// Each slice has its own client and reload worker.
///
/// `C` is the rdkafka context, which is what receives delivery callbacks and
/// client statistics. Every client this producer builds, including the ones it
/// swaps in later, gets a clone of the context handed to the constructor, so
/// callbacks keep firing across a reload.
///
/// Cheap to clone since clones share the same slices.
#[derive(Clone)]
pub struct ReloadingKafkaProducer<C = NoopProducerContext>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    /// Contains a list of 1 - N reloading producers, where N is the number
    /// of underlying physical topics for the logical topic.
    slices: Arc<[ReloadingSliceProducer<C>]>,
    /// Counter incremented each time the producer produces a message with no key.
    /// Used to ensure round-robin production to downstream slice producers.
    next_unkeyed: Arc<AtomicUsize>,
}

impl ReloadingKafkaProducer {
    /// Builds a producer from an initial config blob, without a custom
    /// context.
    ///
    /// Pass the opaque config bytes through. `selector` chooses the topic and
    /// application config.
    pub fn new(
        blob: &[u8],
        selector: ProducerSelector,
        settings: ReloadConfig,
    ) -> Result<Self, ReloadError> {
        Self::new_with_context(blob, selector, settings, NoopProducerContext)
    }

    /// Builds an unsliced producer from an already-resolved config, without a
    /// custom context.
    ///
    /// For applications not yet on the central configmap that still want
    /// reloading. Once a blob is pushed in, it takes over.
    pub fn from_config(
        config: KafkaConfig,
        selector: ProducerSelector,
        settings: ReloadConfig,
    ) -> Result<Self, ReloadError> {
        Self::from_config_with_context(config, selector, settings, NoopProducerContext)
    }

    /// Resolves the initial slice configs out of a blob, reporting a rejection.
    fn resolve_initial(
        blob: &[u8],
        selector: &ProducerSelector,
    ) -> Result<Vec<ResolvedClientConfig>, ReloadError> {
        ConfigBlob::parse(blob)
            .and_then(|blob| blob.producer_config(selector))
            .map_err(|error| {
                // Tagged `initial` because a blob that is bad at startup and one
                // that goes bad later are different problems: the first fails a
                // deploy, the second leaves a pod running stale config.
                metrics::counter!(
                    "arroyo.producer.config_reload_rejected",
                    "topic" => selector.topic().to_owned(),
                    "producer_name" => UNNAMED_PRODUCER,
                    "source" => "initial",
                    "reason" => blob_error_reason(&error),
                )
                .increment(1);
                error.into()
            })
    }
}

impl<C> ReloadingKafkaProducer<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    /// Builds a producer from an initial config blob, with a custom context.
    ///
    /// The context is cloned into every client, including the ones installed
    /// by later reloads, so delivery callbacks and statistics do not stop at a
    /// swap.
    pub fn new_with_context(
        blob: &[u8],
        selector: ProducerSelector,
        settings: ReloadConfig,
        context: C,
    ) -> Result<Self, ReloadError> {
        let configs = ReloadingKafkaProducer::resolve_initial(blob, &selector)?;
        Self::from_resolved(configs, selector, settings, context)
    }

    /// Builds an unsliced producer from an already-resolved config, with a
    /// custom context. See [`ReloadingKafkaProducer::new_with_context`].
    ///
    /// Produces to the selector's topic as-is, since there is no blob to map
    /// it to a physical topic until one is pushed in.
    pub fn from_config_with_context(
        config: KafkaConfig,
        selector: ProducerSelector,
        settings: ReloadConfig,
        context: C,
    ) -> Result<Self, ReloadError> {
        let config = ResolvedClientConfig {
            config,
            physical_topic: Topic::new(selector.topic()),
        };
        Self::from_resolved(vec![config], selector, settings, context)
    }

    fn from_resolved(
        configs: Vec<ResolvedClientConfig>,
        selector: ProducerSelector,
        settings: ReloadConfig,
        context: C,
    ) -> Result<Self, ReloadError> {
        let slices = configs
            .into_iter()
            .map(|config| {
                ReloadingSliceProducer::from_resolved(
                    config,
                    selector.clone(),
                    settings.clone(),
                    context.clone(),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Self {
            slices: slices.into(),
            next_unkeyed: Arc::default(),
        })
    }

    /// Hands a new config blob to every slice.
    ///
    /// The blob is resolved once, so an invalid blob leaves every slice
    /// untouched. [`ReloadOutcome::Accepted`] does not mean the config is
    /// live; watch [`ReloadingKafkaProducer::generation`].
    pub fn push_config(&self, blob: &[u8]) -> Result<ReloadOutcome, ReloadError> {
        let inner = &self.slices[0].inner;
        let configs = inner.resolve_pushed(blob)?;

        // TODO: Allow for increasing the number of slices in a sliced topic.
        if configs.len() != self.slices.len() {
            metrics::counter!(
                "arroyo.producer.config_reload_rejected",
                "topic" => inner.selector.topic().to_owned(),
                "producer_name" => inner.producer_name.clone(),
                "source" => "push",
                "reason" => "slice_count_changed",
            )
            .increment(1);
            let err = ReloadError::SliceCountChanged {
                running: self.slices.len(),
                pushed: configs.len(),
            };
            tracing::error!(
                topic = %inner.selector.topic(),
                producer_name = %inner.producer_name,
                %err,
                "logical topic's slice count changed, but slices can't be updated in-place (try restarting the deployment)"
            );
            return Err(err);
        }

        let mut outcome = ReloadOutcome::Unchanged;
        for (slice, config) in self.slices.iter().zip(configs) {
            if slice.inner.set_desired(config) == ReloadOutcome::Accepted {
                outcome = ReloadOutcome::Accepted;
            }
        }
        Ok(outcome)
    }

    /// Number of swaps so far, summed over all slices.
    pub fn generation(&self) -> u64 {
        self.slices.iter().map(|slice| slice.generation()).sum()
    }

    /// The context handed to the constructor. Every slice's clients use a
    /// clone of it.
    pub fn context(&self) -> &C {
        self.slices[0].context()
    }

    /// Enqueues a record on the slice its key routes to.
    ///
    /// See the [`ReloadingSliceProducer`] notes on buffering during a reload: timestamps are
    /// not preserved for records that land in the reload buffer.
    pub fn produce_record<K, P>(&self, record: BaseRecord<'_, K, P>) -> Result<(), ProducerError>
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        self.slice_for(&record)?.produce_record(record)
    }

    fn produce_record_with_delivery<K, P>(&self, record: BaseRecord<'_, K, P>) -> ProducerFuture
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        match self.slice_for(&record) {
            Ok(slice) => slice.produce_record_with_delivery(record),
            Err(error) => Box::pin(async move { Err(error) }),
        }
    }

    /// Checks a topic against the broker on every slice. The logical topic
    /// is checked as each slice's physical topic.
    pub fn validate_topic(&self, topic: Topic, timeout: Duration) -> Result<(), KafkaError> {
        self.slices
            .iter()
            .try_for_each(|slice| slice.validate_topic(topic, timeout))
    }

    /// Messages awaiting delivery reports across all slices.
    pub fn in_flight_count(&self) -> i32 {
        self.slices
            .iter()
            .map(|slice| slice.in_flight_count())
            .fold(0, i32::saturating_add)
    }

    /// Blocks until no slice has messages awaiting delivery reports. Intended
    /// for shutdown - see the notes on `ReloadingSliceProducer::flush_for`.
    pub fn flush_for(&self, timeout: Duration) -> Result<(), KafkaError> {
        let deadline = Instant::now() + timeout;
        self.slices.iter().try_for_each(|slice| {
            slice.flush_for(deadline.saturating_duration_since(Instant::now()))
        })
    }

    /// Given a message record, return the [`ReloadingSliceProducer`] that the message should be produced by.
    /// Used to support sliced topics.
    /// If the message is keyed, base the returned producer on `hash(key) % num_slices`.
    /// If not, pick the producer in a round-robin fashion.
    fn slice_for<K, P>(
        &self,
        record: &BaseRecord<'_, K, P>,
    ) -> Result<&ReloadingSliceProducer<C>, ProducerError>
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        let slices = self.slices.len();
        // Other topics pass through unmapped, so slicing does not apply to them.
        if slices == 1 || record.topic != self.slices[0].inner.selector.topic() {
            return Ok(&self.slices[0]);
        }
        // TODO: Allow producing to specific partitions of a sliced topic.
        // This is needed to support the `clock-pulse` task in Sentry.
        if record.partition.is_some() {
            return Err(ProducerError::ProducerFailure {
                error: "cannot produce to an explicit partition of a sliced topic".to_owned(),
            });
        }
        let index = match record.key {
            Some(key) => slice_index(key.to_bytes(), slices),
            None => self.next_unkeyed.fetch_add(1, Ordering::Relaxed) % slices,
        };
        Ok(&self.slices[index])
    }
}

fn slice_index(key: &[u8], slices: usize) -> usize {
    // Theoretically, this hash could change between rust releases - if this becomes
    // a concern we can just implement our own here
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() % slices as u64) as usize
}

impl<C> ArroyoProducer<KafkaPayload> for ReloadingKafkaProducer<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    fn produce(
        &self,
        destination: &TopicOrPartition,
        payload: KafkaPayload,
    ) -> Result<(), ProducerError> {
        self.produce_record(payload.to_base_record(destination))
    }
}

/// The same interface as [`super::producer::AsyncKafkaProducer`], so hosts can
/// switch over without changing how they produce.
impl<C> crate::backends::AsyncProducer<KafkaPayload> for ReloadingKafkaProducer<C>
where
    C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static,
{
    fn produce(&self, destination: &TopicOrPartition, payload: KafkaPayload) -> ProducerFuture {
        self.produce_record_with_delivery(payload.to_base_record(destination))
    }
}

/// Points a destination on the logical topic at its physical topic. Any other
/// topic passes through: the mapping covers only the topic this producer serves.
fn to_physical(destination: TopicOrPartition, logical: &str, physical: Topic) -> TopicOrPartition {
    match destination {
        TopicOrPartition::Topic(topic) if topic.as_str() == logical => {
            TopicOrPartition::Topic(physical)
        }
        TopicOrPartition::Partition(partition) if partition.topic.as_str() == logical => {
            TopicOrPartition::Partition(Partition::new(physical, partition.index))
        }
        destination => destination,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The slice producer is only built by `ReloadingKafkaProducer` outside tests.
    impl ReloadingSliceProducer {
        fn new(
            blob: &[u8],
            selector: ProducerSelector,
            settings: ReloadConfig,
        ) -> Result<Self, ReloadError> {
            Self::new_with_context(blob, selector, settings, NoopProducerContext)
        }

        fn from_config(
            config: KafkaConfig,
            selector: ProducerSelector,
            settings: ReloadConfig,
        ) -> Result<Self, ReloadError> {
            let physical_topic = Topic::new(selector.topic());
            Self::from_resolved(
                ResolvedClientConfig {
                    config,
                    physical_topic,
                },
                selector,
                settings,
                NoopProducerContext,
            )
        }
    }

    impl<C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone + 'static> ReloadingSliceProducer<C> {
        fn new_with_context(
            blob: &[u8],
            selector: ProducerSelector,
            settings: ReloadConfig,
            context: C,
        ) -> Result<Self, ReloadError> {
            let config = ReloadingKafkaProducer::resolve_initial(blob, &selector)?.swap_remove(0);
            Self::from_resolved(config, selector, settings, context)
        }

        fn push_config(&self, blob: &[u8]) -> Result<ReloadOutcome, ReloadError> {
            let config = self.inner.resolve_pushed(blob)?.swap_remove(0);
            Ok(self.inner.set_desired(config))
        }
    }
    use rdkafka::message::{Header, OwnedHeaders};
    use rdkafka::mocking::MockCluster;
    use rdkafka::{ClientContext, Message};
    use std::sync::mpsc;

    #[test]
    fn test_flush_for_empty_producer_with_zero_timeout() {
        let producer = producer("127.0.0.1:1");

        assert_eq!(producer.flush_for(Duration::ZERO), Ok(()));
    }

    #[test]
    fn test_flush_for_waits_for_delivery_reports() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = ReloadingSliceProducer::new_with_context(
            &lingering_blob(&cluster.bootstrap_servers(), "all"),
            selector(),
            settings(),
            CountingContext::default(),
        )
        .unwrap();
        producer
            .validate_topic(Topic::new("ingest-events"), Duration::from_secs(5))
            .unwrap();

        producer.produce_record(delivery_record()).unwrap();
        let delivery = producer.produce_record_with_delivery(delivery_record());

        producer.flush_for(Duration::from_secs(15)).unwrap();

        assert_eq!(producer.in_flight_count(), 0);
        assert_eq!(producer.context().delivered.load(Ordering::SeqCst), 2);
        assert!(matches!(
            futures::FutureExt::now_or_never(delivery),
            Some(Ok(()))
        ));
    }

    #[test]
    fn test_flush_for_timeout_keeps_messages_queued() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.broker_down(-1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());
        let delivery = producer.produce_record_with_delivery(delivery_record());

        assert_eq!(
            producer.flush_for(Duration::ZERO),
            Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut))
        );
        let timeout = Duration::from_millis(50);
        let started = Instant::now();
        assert_eq!(
            producer.flush_for(timeout),
            Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut))
        );
        assert!(started.elapsed() >= timeout);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(producer.in_flight_count(), 1);

        cluster.broker_up(-1).unwrap();
        producer.flush_for(Duration::from_secs(15)).unwrap();
        assert!(matches!(
            futures::FutureExt::now_or_never(delivery),
            Some(Ok(()))
        ));
    }

    #[test]
    fn test_flush_for_waits_for_buffer_replay() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);
        let (release, gate) = mpsc::channel();
        *producer.inner.swap_gate.lock() = Some(gate);
        producer.push_config(&blob(&servers, "1")).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while producer.inner.swap_gate.lock().is_some() {
            assert!(Instant::now() < deadline, "worker never reached the swap");
            std::thread::sleep(Duration::from_millis(5));
        }
        let delivery = producer.produce_record_with_delivery(delivery_record());
        assert_eq!(producer.inner.current.read().producer.in_flight_count(), 0);
        assert_eq!(
            producer.flush_for(Duration::from_millis(50)),
            Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut))
        );
        assert_eq!(producer.in_flight_count(), 1);

        let (finished, result) = mpsc::channel();
        let flushing = producer.clone();
        let flush = std::thread::spawn(move || {
            finished
                .send(flushing.flush_for(Duration::from_secs(10)))
                .unwrap();
        });
        assert!(matches!(
            result.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        release.send(()).unwrap();
        result
            .recv_timeout(Duration::from_secs(15))
            .unwrap()
            .unwrap();
        flush.join().unwrap();

        await_generation(&producer, 1);
        assert_eq!(producer.in_flight_count(), 0);
        assert!(matches!(
            futures::FutureExt::now_or_never(delivery),
            Some(Ok(()))
        ));
    }

    #[test]
    fn test_flush_for_waits_for_retired_client() {
        let old_cluster = MockCluster::new(1).unwrap();
        old_cluster.broker_down(-1).unwrap();
        let new_cluster = MockCluster::new(1).unwrap();
        let producer = ReloadingSliceProducer::new(
            &blob(&old_cluster.bootstrap_servers(), "all"),
            selector(),
            ReloadConfig {
                ignore_key_ordering: true,
                drain_timeout: Duration::from_secs(15),
                ..settings()
            },
        )
        .unwrap();
        let delivery = producer.produce_record_with_delivery(delivery_record());
        producer
            .push_config(&blob(&new_cluster.bootstrap_servers(), "all"))
            .unwrap();
        await_generation(&producer, 1);

        assert_eq!(producer.inner.current.read().producer.in_flight_count(), 0);
        assert_eq!(
            producer.flush_for(Duration::from_millis(50)),
            Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut))
        );
        assert_eq!(producer.in_flight_count(), 1);

        old_cluster.broker_up(-1).unwrap();
        producer.flush_for(Duration::from_secs(15)).unwrap();
        assert!(matches!(
            futures::FutureExt::now_or_never(delivery),
            Some(Ok(()))
        ));
    }

    #[test]
    fn test_flush_for_timeout_includes_waiting_for_current_lock() {
        let producer = producer("127.0.0.1:1");
        start_buffering(&producer);
        producer.produce_record(delivery_record()).unwrap();
        let _current = producer.inner.current.write();

        let started = Instant::now();
        assert_eq!(
            producer.flush_for(Duration::from_millis(50)),
            Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut))
        );
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(producer.in_flight_count(), 1);
    }

    #[test]
    fn test_rejected_messages_do_not_increase_the_count() {
        let small = String::from_utf8(blob("127.0.0.1:1", "all"))
            .unwrap()
            .replace(
                "\"acks\": \"all\"",
                "\"acks\": \"all\", \"message.max.bytes\": \"1000\"",
            );
        let producer = ReloadingSliceProducer::new(
            small.as_bytes(),
            selector(),
            ReloadConfig {
                max_buffered_messages: 1,
                ..settings()
            },
        )
        .unwrap();
        let large = vec![0u8; 5000];
        assert!(producer
            .produce_record(delivery_record().payload(large.as_slice()))
            .is_err());
        assert_eq!(producer.in_flight_count(), 0);

        start_buffering(&producer);
        producer.produce_record(delivery_record()).unwrap();
        assert!(producer.produce_record(delivery_record()).is_err());
        assert_eq!(producer.in_flight_count(), 1);
    }

    #[test]
    fn test_in_flight_count_includes_the_retired_client() {
        let old_cluster = MockCluster::new(1).unwrap();
        old_cluster.broker_down(-1).unwrap();
        let new_cluster = MockCluster::new(1).unwrap();
        let producer = ReloadingSliceProducer::new_with_context(
            &blob(&old_cluster.bootstrap_servers(), "all"),
            selector(),
            ReloadConfig {
                ignore_key_ordering: true,
                drain_timeout: Duration::from_secs(15),
                ..settings()
            },
            CountingContext::default(),
        )
        .unwrap();
        producer.produce_record(delivery_record()).unwrap();
        assert_eq!(producer.in_flight_count(), 1);

        producer
            .push_config(&blob(&new_cluster.bootstrap_servers(), "all"))
            .unwrap();
        await_generation(&producer, 1);
        assert_eq!(producer.in_flight_count(), 1);

        old_cluster.broker_up(-1).unwrap();
        await_rollout(&producer, 1);
        assert_eq!(producer.in_flight_count(), 0);
        assert_eq!(producer.context().delivered.load(Ordering::SeqCst), 1);
        assert_eq!(producer.inner.purged_at_drop.load(Ordering::SeqCst), 0);
    }

    fn blob(servers: &str, acks: &str) -> Vec<u8> {
        format!(
            r#"{{
                "clusters": {{"events": {{"config": {{"bootstrap.servers": "{servers}"}}}}}},
                "topics": {{
                    "ingest-events": {{
                        "physical_topics": [{{"cluster": "events"}}],
                        "producer_config": {{"acks": "{acks}"}}
                    }}
                }}
            }}"#
        )
        .into_bytes()
    }

    /// Builds a config whose queue does not drain by itself during tests.
    fn lingering_blob(servers: &str, acks: &str) -> Vec<u8> {
        format!(
            r#"{{
                "clusters": {{"events": {{"config": {{"bootstrap.servers": "{servers}"}}}}}},
                "topics": {{
                    "ingest-events": {{
                        "physical_topics": [{{"cluster": "events"}}],
                        "producer_config": {{"acks": "{acks}", "linger.ms": "1000"}}
                    }}
                }}
            }}"#
        )
        .into_bytes()
    }

    fn settings() -> ReloadConfig {
        ReloadConfig {
            drain_timeout: Duration::from_secs(5),
            max_buffered_messages: 10_000,
            jitter: Duration::ZERO,
            probe_timeout: Duration::from_secs(5),
            probe_retry_interval: Duration::from_millis(50),
            ignore_key_ordering: false,
        }
    }

    #[track_caller]
    fn await_generation<C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone>(
        producer: &ReloadingSliceProducer<C>,
        generation: u64,
    ) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while producer.generation() < generation {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for generation {generation}, at {}",
                producer.generation()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits for post-install drain and drop work to finish.
    #[track_caller]
    fn await_rollout<C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone>(
        producer: &ReloadingSliceProducer<C>,
        rollouts: u64,
    ) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while producer.inner.rollouts_finished.load(Ordering::SeqCst) < rollouts {
            assert!(Instant::now() < deadline, "timed out waiting for a rollout");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[track_caller]
    fn wait_until_probing<C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone>(
        producer: &ReloadingSliceProducer<C>,
    ) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while producer.inner.probe_gate.lock().is_some() {
            assert!(Instant::now() < deadline, "worker never reached the probe");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[track_caller]
    fn assert_stays_at_generation<C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone>(
        producer: &ReloadingSliceProducer<C>,
        generation: u64,
    ) {
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(producer.generation(), generation);
    }

    fn selector() -> ProducerSelector {
        ProducerSelector::new("ingest-events", "relay")
    }

    fn producer(servers: &str) -> ReloadingSliceProducer {
        ReloadingSliceProducer::new(&blob(servers, "all"), selector(), settings()).unwrap()
    }

    #[test]
    fn test_producer_is_named_after_app_and_cluster() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());
        assert_eq!(producer.inner.producer_name, "relay-events");
    }

    #[test]
    fn test_reload_replaces_the_client() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());
        assert_eq!(producer.generation(), 0);

        let outcome = producer
            .push_config(&blob(&cluster.bootstrap_servers(), "1"))
            .unwrap();

        // The swap is handed to the worker, not done inline.
        assert_eq!(outcome, ReloadOutcome::Accepted);
        await_generation(&producer, 1);
    }

    #[test]
    fn test_identical_config_does_not_swap() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        let outcome = producer.push_config(&blob(&servers, "all")).unwrap();

        assert_eq!(outcome, ReloadOutcome::Unchanged);
        assert_stays_at_generation(&producer, 0);
    }

    #[test]
    fn test_invalid_blob_keeps_the_running_client() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());

        assert!(producer.push_config(b"{not json").is_err());
        assert!(producer.push_config(br#"{"topics": {}}"#).is_err());

        assert_stays_at_generation(&producer, 0);
        producer
            .produce(
                &TopicOrPartition::Topic(crate::types::Topic::new("ingest-events")),
                KafkaPayload::new(None, None, Some(b"payload".to_vec())),
            )
            .unwrap();
    }

    #[test]
    fn test_config_rejected_by_rdkafka_keeps_the_running_client() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        let bad = String::from_utf8(blob(&servers, "all")).unwrap().replace(
            r#""acks": "all""#,
            r#""message.timeout.ms": "not-a-number""#,
        );

        // The blob is well-formed, so it is accepted; rdkafka rejects it when
        // the worker builds the client, and no swap happens.
        assert_eq!(
            producer.push_config(bad.as_bytes()).unwrap(),
            ReloadOutcome::Accepted
        );
        assert_stays_at_generation(&producer, 0);

        producer
            .produce(
                &TopicOrPartition::Topic(crate::types::Topic::new("ingest-events")),
                KafkaPayload::new(None, None, Some(b"payload".to_vec())),
            )
            .unwrap();
    }

    /// A failing probe retries until a reachable config supersedes it.
    #[test]
    fn test_failed_probe_is_superseded_by_a_good_config() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = ReloadingSliceProducer::new(
            &blob(&servers, "all"),
            selector(),
            ReloadConfig {
                probe_timeout: Duration::from_millis(300),
                probe_retry_interval: Duration::from_millis(50),
                ..settings()
            },
        )
        .unwrap();

        producer.push_config(&blob("127.0.0.1:1", "all")).unwrap();
        assert_stays_at_generation(&producer, 0);

        producer.push_config(&blob(&servers, "1")).unwrap();
        await_generation(&producer, 1);
        assert_eq!(
            producer
                .inner
                .current
                .read()
                .config
                .config
                .get_config_value("acks"),
            Some(&"1".to_string())
        );
    }

    /// A burst of pushes must cost one swap, not one per push.
    ///
    /// There is no debounce timer: `desired` is a single slot, so pushes that
    /// arrive while the worker is busy overwrite each other and only the
    /// newest is ever taken. The probe gate holds the worker busy for the
    /// duration of the burst, making this deterministic.
    #[test]
    fn test_burst_collapses_to_one_swap() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        // Hold the worker inside the probe so the whole burst lands while it
        // is busy.
        let (release, gate) = mpsc::channel();
        *producer.inner.probe_gate.lock() = Some(gate);

        producer.push_config(&blob(&servers, "1")).unwrap();
        wait_until_probing(&producer);

        for acks in ["0", "2", "3"] {
            assert_eq!(
                producer.push_config(&blob(&servers, acks)).unwrap(),
                ReloadOutcome::Accepted
            );
        }

        release.send(()).unwrap();

        // The first config was superseded and the burst collapsed, so exactly
        // one swap happens and it carries the newest config.
        await_generation(&producer, 1);
        assert_stays_at_generation(&producer, 1);
        assert_eq!(
            producer
                .inner
                .current
                .read()
                .config
                .config
                .get_config_value("acks"),
            Some(&"3".to_string())
        );
    }

    /// A pending config replaced before the worker reaches it is dropped, and
    /// re-pushing the config already rolling out does not disturb it.
    #[test]
    fn test_pending_config_replaced_before_pickup_is_dropped() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        let (release, gate) = mpsc::channel();
        *producer.inner.probe_gate.lock() = Some(gate);

        producer.push_config(&blob(&servers, "1")).unwrap();
        wait_until_probing(&producer);

        producer.push_config(&blob(&servers, "0")).unwrap();
        producer.push_config(&blob(&servers, "1")).unwrap();

        release.send(()).unwrap();
        await_generation(&producer, 1);

        assert_stays_at_generation(&producer, 1);
        assert_eq!(
            producer
                .inner
                .current
                .read()
                .config
                .config
                .get_config_value("acks"),
            Some(&"1".to_string())
        );
    }

    #[test]
    fn test_produce_works_across_a_reload() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);
        let destination = TopicOrPartition::Topic(crate::types::Topic::new("ingest-events"));

        for i in 0..5 {
            let keyed = i % 2 == 0;
            producer
                .produce(
                    &destination,
                    KafkaPayload::new(
                        keyed.then(|| b"key".to_vec()),
                        None,
                        Some(format!("msg-{i}").into_bytes()),
                    ),
                )
                .unwrap();

            if i == 2 {
                producer.push_config(&blob(&servers, "1")).unwrap();
            }
        }

        await_generation(&producer, 1);
    }

    /// The old queue must be empty at the swap or a same-key message on the
    /// new client can overtake it. The lingering config makes draining the only
    /// way to empty the queue.
    #[test]
    fn test_old_queue_is_empty_when_the_swap_happens() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer =
            ReloadingSliceProducer::new(&lingering_blob(&servers, "all"), selector(), settings())
                .unwrap();
        let destination = TopicOrPartition::Topic(crate::types::Topic::new("ingest-events"));

        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let producer = producer.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    producer
                        .produce(
                            &destination,
                            KafkaPayload::new(Some(b"key".to_vec()), None, Some(b"keyed".to_vec())),
                        )
                        .unwrap();
                    std::thread::sleep(Duration::from_millis(1));
                }
            })
        };

        producer
            .push_config(&lingering_blob(&servers, "1"))
            .unwrap();
        await_generation(&producer, 1);

        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().unwrap();

        assert_eq!(
            producer.inner.queue_depth_at_swap.load(Ordering::SeqCst),
            0,
            "swapped out a client that still had messages queued"
        );
    }

    /// Produce must not stall during a drain. An unreachable broker forces
    /// this drain to run for the full timeout.
    #[test]
    fn test_produce_does_not_wait_for_a_drain_that_never_finishes() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();

        let producer = ReloadingSliceProducer::new(
            &blob("127.0.0.1:1", "all"),
            selector(),
            ReloadConfig {
                drain_timeout: Duration::from_secs(30),
                ..settings()
            },
        )
        .unwrap();
        let destination = TopicOrPartition::Topic(crate::types::Topic::new("ingest-events"));

        producer
            .produce(
                &destination,
                KafkaPayload::new(Some(b"key".to_vec()), None, Some(b"stuck".to_vec())),
            )
            .unwrap();

        producer.push_config(&blob(&servers, "1")).unwrap();

        // Wait for buffering to come on, so the count below is not polluted by
        // produce calls that legitimately went straight to the old client while
        // the worker was still probing.
        let deadline = Instant::now() + Duration::from_secs(5);
        while producer.inner.current.read().buffer.is_none() {
            assert!(
                Instant::now() < deadline,
                "worker never turned buffering on"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut worst = Duration::ZERO;
        let mut produced = 0;

        while Instant::now() < deadline {
            let started = Instant::now();
            producer
                .produce(
                    &destination,
                    KafkaPayload::new(Some(b"key".to_vec()), None, Some(b"keyed".to_vec())),
                )
                .unwrap();
            worst = worst.max(started.elapsed());
            produced += 1;
            std::thread::sleep(Duration::from_millis(1));
        }

        assert!(
            worst < Duration::from_millis(500),
            "produce blocked for {worst:?} while a drain was in progress"
        );

        // Not blocking is only half of it: those messages must have gone into
        // the buffer, not onto the client that is being retired. Without this
        // the test passes against an implementation that never buffers at all.
        let current = producer.inner.current.read();
        assert_eq!(
            current
                .buffer
                .as_ref()
                .expect("buffering went away")
                .lock()
                .len(),
            produced
        );
        assert_eq!(
            current.producer.in_flight_count(),
            1,
            "produce reached the draining client instead of the buffer"
        );

        assert_eq!(producer.generation(), 0);
    }

    /// Dropping every handle must stop the reload worker, otherwise each
    /// producer leaks a thread for the life of the process.
    #[test]
    fn test_worker_exits_when_handles_are_dropped() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();

        let weak = {
            let producer = producer(&servers);
            let clone = producer.clone();
            producer.push_config(&blob(&servers, "1")).unwrap();
            await_generation(&producer, 1);
            drop(clone);
            Arc::downgrade(&producer.inner)
        };

        // The worker holds only a weak reference, so once it observes the
        // shutdown flag and exits, `Inner` is freed.
        let deadline = Instant::now() + Duration::from_secs(10);
        while weak.upgrade().is_some() {
            assert!(
                Instant::now() < deadline,
                "reload worker still holds the producer alive"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Reverting to the running config must cancel an in-flight rollout. The
    /// probe gate makes the timing deterministic.
    #[test]
    fn test_revert_cancels_an_in_flight_rollout() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        // Arm the gate before pushing, so the worker cannot get past the probe
        // before the revert lands.
        let (release, gate) = mpsc::channel();
        *producer.inner.probe_gate.lock() = Some(gate);

        producer.push_config(&blob(&servers, "9")).unwrap();

        wait_until_probing(&producer);

        assert_eq!(
            producer.push_config(&blob(&servers, "all")).unwrap(),
            ReloadOutcome::Unchanged
        );

        release.send(()).unwrap();

        assert_stays_at_generation(&producer, 0);
        assert_eq!(
            producer
                .inner
                .current
                .read()
                .config
                .config
                .get_config_value("acks"),
            Some(&"all".to_string())
        );
    }

    /// A revert that lands after the probe passed but before the install must
    /// cancel the swap, and the messages buffered in the meantime must go to
    /// the client that stays rather than be dropped with the abandoned one.
    ///
    /// The superseded check and the install must be atomic, or a revert in
    /// between is lost. The worker is parked at the gate after the drain, which
    /// is the window that check guards, so the revert cannot lose a wall-clock
    /// race.
    #[test]
    fn test_revert_between_probe_and_install_cancels_the_swap() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);
        let destination = TopicOrPartition::Topic(crate::types::Topic::new("ingest-events"));

        // Arm before pushing, so the worker cannot get past the gate first.
        let (release, gate) = mpsc::channel();
        *producer.inner.swap_gate.lock() = Some(gate);

        producer.push_config(&blob(&servers, "9")).unwrap();

        // Worker parked: probe passed and the old client is drained, but the
        // install has not run.
        let deadline = Instant::now() + Duration::from_secs(5);
        while producer.inner.swap_gate.lock().is_some() {
            assert!(Instant::now() < deadline, "worker never reached the swap");
            std::thread::sleep(Duration::from_millis(5));
        }

        // Buffering is on, so these land in the buffer rather than on a client.
        for i in 0..4 {
            producer
                .produce(
                    &destination,
                    KafkaPayload::new(
                        Some(b"key".to_vec()),
                        None,
                        Some(format!("msg-{i}").into_bytes()),
                    ),
                )
                .unwrap();
        }
        assert_eq!(
            producer
                .inner
                .current
                .read()
                .buffer
                .as_ref()
                .expect("worker did not turn buffering on")
                .lock()
                .len(),
            4
        );

        // The revert lands inside the window. `Unchanged` is guaranteed here,
        // not raced for: the worker is parked before the install.
        assert_eq!(
            producer.push_config(&blob(&servers, "all")).unwrap(),
            ReloadOutcome::Unchanged
        );

        release.send(()).unwrap();

        // Wait until the rollout ended one way or the other, then check which.
        // Both a correct and a broken implementation reach this point, so the
        // assertions below are what tell them apart.
        let deadline = Instant::now() + Duration::from_secs(5);
        while producer.inner.rollouts_finished.load(Ordering::SeqCst) == 0 {
            assert!(
                Instant::now() < deadline,
                "worker never finished the rollout"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        assert_eq!(
            producer.generation(),
            0,
            "a config reverted before install was swapped in anyway"
        );

        let current = producer.inner.current.read();
        assert_eq!(
            current.config.config.get_config_value("acks"),
            Some(&"all".into())
        );
        assert!(
            current.buffer.is_none(),
            "buffering was left on after the rollout was abandoned"
        );
    }

    /// After a revert, the worker must stop retrying the old config or it
    /// could go live if its broker later recovers.
    #[test]
    fn test_revert_stops_the_probe_retry_loop() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = ReloadingSliceProducer::new(
            &blob(&servers, "all"),
            selector(),
            ReloadConfig {
                probe_timeout: Duration::from_millis(50),
                probe_retry_interval: Duration::from_millis(20),
                ..settings()
            },
        )
        .unwrap();

        producer.push_config(&blob("127.0.0.1:1", "9")).unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        while producer.inner.probe_attempts.load(Ordering::Relaxed) < 2 {
            assert!(Instant::now() < deadline, "worker never retried the probe");
            std::thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(
            producer.push_config(&blob(&servers, "all")).unwrap(),
            ReloadOutcome::Unchanged
        );
        let after_revert = producer.inner.probe_attempts.load(Ordering::Relaxed);

        // At most one more probe may be in flight when the revert lands; after
        // that the worker must be idle rather than still retrying.
        std::thread::sleep(Duration::from_millis(400));
        let settled = producer.inner.probe_attempts.load(Ordering::Relaxed);
        assert!(
            settled <= after_revert + 1,
            "worker kept retrying a reverted config: {after_revert} -> {settled} probes"
        );
        assert_eq!(producer.generation(), 0);
    }

    /// Pushing the same config twice while the first is rolling out must not
    /// cost a second drain and swap.
    #[test]
    fn test_duplicate_push_does_not_swap_twice() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        // Hold the worker in the probe for the first rollout, then push the
        // same config again. The duplicate is queued behind a rollout that is
        // about to make it a no-op, which is the case the dedup check in
        // `run_worker` exists for: without it the worker takes the duplicate
        // after the swap and pays for a second build, probe, swap and drain.
        let (release, gate) = mpsc::channel();
        *producer.inner.probe_gate.lock() = Some(gate);

        producer.push_config(&blob(&servers, "1")).unwrap();
        wait_until_probing(&producer);
        producer.push_config(&blob(&servers, "1")).unwrap();

        release.send(()).unwrap();
        await_generation(&producer, 1);

        // The duplicate resolved to the config now running, so it was dropped
        // rather than triggering another swap.
        assert_stays_at_generation(&producer, 1);
    }

    #[test]
    fn test_clones_share_one_client() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);
        let clone = producer.clone();

        clone.push_config(&blob(&servers, "1")).unwrap();

        // The reload is visible through the original handle.
        await_generation(&producer, 1);
    }

    fn start_buffering<C: RdkafkaProducerContext<DeliveryOpaque = ()> + Clone>(
        producer: &ReloadingSliceProducer<C>,
    ) {
        producer.inner.current.write().buffer = Some(Mutex::new(Vec::new()));
    }

    /// Produce during a drain must return at once and use the buffer.
    #[test]
    fn test_produce_buffers_while_the_old_client_drains() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());
        let destination = TopicOrPartition::Topic(crate::types::Topic::new("ingest-events"));

        start_buffering(&producer);

        let started = Instant::now();
        for i in 0..3 {
            producer
                .produce(
                    &destination,
                    KafkaPayload::new(
                        Some(b"key".to_vec()),
                        None,
                        Some(format!("msg-{i}").into_bytes()),
                    ),
                )
                .unwrap();
        }
        assert!(started.elapsed() < Duration::from_millis(100));

        let current = producer.inner.current.read();
        let buffer = current.buffer.as_ref().expect("buffer went away");
        assert_eq!(buffer.lock().len(), 3);
        assert_eq!(
            current.producer.in_flight_count(),
            0,
            "messages reached the draining client instead of the buffer"
        );
    }

    /// A full buffer must return an error instead of growing without bound,
    /// and it must be `QueueFull` so callers' existing back-off retries it.
    #[test]
    fn test_buffer_full_is_reported_to_the_caller() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = ReloadingSliceProducer::new(
            &blob(&servers, "all"),
            selector(),
            ReloadConfig {
                max_buffered_messages: 2,
                ..settings()
            },
        )
        .unwrap();
        let destination = TopicOrPartition::Topic(crate::types::Topic::new("ingest-events"));

        start_buffering(&producer);

        let produce = || {
            producer.produce(
                &destination,
                KafkaPayload::new(Some(b"key".to_vec()), None, Some(b"keyed".to_vec())),
            )
        };

        assert!(produce().is_ok());
        assert!(produce().is_ok());
        let result = produce();
        assert!(
            matches!(
                result,
                Err(ProducerError::Kafka(KafkaError::MessageProduction(
                    RDKafkaErrorCode::QueueFull
                )))
            ),
            "{result:?}"
        );
    }
    /// A swap must drain the client it retires exactly once, before the
    /// install.
    ///
    /// Draining it again afterwards would give whatever the first drain could
    /// not deliver a second chance, by which point the buffer has already gone
    /// out on the new client. Older same-key messages would then land behind
    /// newer ones, which is the reorder the buffer exists to prevent; they have
    /// to be purged instead.
    #[test]
    fn test_retired_client_is_drained_exactly_once() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        producer.push_config(&blob(&servers, "1")).unwrap();
        await_rollout(&producer, 1);

        assert_eq!(producer.inner.drains.load(Ordering::SeqCst), 1);
    }

    /// `ignore_key_ordering` skips the buffer but must still drain the retired
    /// client. The lingering config keeps a message queued until that drain.
    #[test]
    fn test_ignoring_ordering_still_drains_the_retired_client() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = ReloadingSliceProducer::new(
            &lingering_blob(&servers, "all"),
            selector(),
            ReloadConfig {
                ignore_key_ordering: true,
                ..settings()
            },
        )
        .unwrap();
        let destination = TopicOrPartition::Topic(crate::types::Topic::new("ingest-events"));

        producer
            .produce(
                &destination,
                KafkaPayload::new(Some(b"key".to_vec()), None, Some(b"keyed".to_vec())),
            )
            .unwrap();

        producer
            .push_config(&lingering_blob(&servers, "1"))
            .unwrap();

        // The drain and the drop happen after the install, so waiting for the
        // generation alone would read the counter before it is written.
        await_rollout(&producer, 1);

        assert_eq!(
            producer.inner.purged_at_drop.load(Ordering::SeqCst),
            0,
            "retired the old client without draining it, its queued messages were purged"
        );

        producer
            .produce(
                &destination,
                KafkaPayload::new(Some(b"key".to_vec()), None, Some(b"keyed".to_vec())),
            )
            .unwrap();
    }

    /// Counts delivery callbacks, to prove a custom context stays wired up,
    /// and records the topic each message landed on.
    #[derive(Clone, Default)]
    struct CountingContext {
        delivered: Arc<AtomicU64>,
        topics: Arc<Mutex<Vec<String>>>,
    }

    impl ClientContext for CountingContext {}

    impl RdkafkaProducerContext for CountingContext {
        type DeliveryOpaque = ();

        fn delivery(
            &self,
            result: &rdkafka::producer::DeliveryResult<'_>,
            _: Self::DeliveryOpaque,
        ) {
            if let Ok(message) = result {
                // Pushed before the count, so a waiter on the count sees it.
                self.topics.lock().push(message.topic().to_owned());
                self.delivered.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[track_caller]
    fn await_delivered(delivered: &AtomicU64, count: u64) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while delivered.load(Ordering::SeqCst) < count {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {count} deliveries, saw {}",
                delivered.load(Ordering::SeqCst)
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A custom context must keep receiving delivery callbacks after a swap.
    ///
    /// The new client is built by the worker, not the caller, so it is the one
    /// place the context could silently be dropped. Relay's produce metrics
    /// all hang off these callbacks.
    #[test]
    fn test_custom_context_survives_a_reload() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let delivered = Arc::new(AtomicU64::new(0));
        let producer = ReloadingSliceProducer::new_with_context(
            &blob(&servers, "all"),
            selector(),
            settings(),
            CountingContext {
                delivered: Arc::clone(&delivered),
                ..Default::default()
            },
        )
        .unwrap();

        let record = || {
            BaseRecord::<'_, [u8], [u8]>::to("ingest-events")
                .key(b"key".as_slice())
                .payload(b"payload".as_slice())
        };

        producer.produce_record(record()).unwrap();
        await_delivered(&delivered, 1);

        producer.push_config(&blob(&servers, "1")).unwrap();
        await_generation(&producer, 1);

        // Same context, new client underneath.
        producer.produce_record(record()).unwrap();
        await_delivered(&delivered, 2);

        assert_eq!(producer.context().delivered.load(Ordering::SeqCst), 2);
    }

    /// While a reload buffers, `produce_record` must park the message rather
    /// than hand it to the client on its way out.
    #[test]
    fn test_produce_record_buffers_during_a_reload() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());

        start_buffering(&producer);

        producer
            .produce_record(
                BaseRecord::<'_, [u8], [u8]>::to("ingest-events")
                    .key(b"key".as_slice())
                    .payload(b"payload".as_slice())
                    .headers(OwnedHeaders::new().insert(Header {
                        key: "header",
                        value: Some(b"value".as_slice()),
                    })),
            )
            .unwrap();

        let current = producer.inner.current.read();
        let buffer = current.buffer.as_ref().expect("buffer went away");
        let buffered = buffer.lock();
        assert_eq!(buffered.len(), 1);
        assert_eq!(
            current.producer.in_flight_count(),
            0,
            "the record reached the draining client instead of the buffer"
        );

        // The copy into the buffer has to keep the whole record, since this is
        // what gets replayed onto the new client.
        let payload = &buffered.first().unwrap().payload;
        assert_eq!(payload.key().unwrap().as_slice(), b"key");
        assert_eq!(payload.payload().unwrap().as_slice(), b"payload");
        assert_eq!(
            payload.headers().unwrap().get("header"),
            Some(b"value".as_slice())
        );
    }

    /// An explicit partition has to survive the buffer.
    ///
    /// Dropping it would let the key pick a partition on replay, quietly
    /// sending the message somewhere other than where the caller asked.
    #[test]
    fn test_produce_record_buffers_keep_the_partition() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());

        start_buffering(&producer);

        producer
            .produce_record(
                BaseRecord::<'_, [u8], [u8]>::to("ingest-events")
                    .key(b"key".as_slice())
                    .payload(b"payload".as_slice())
                    .partition(7),
            )
            .unwrap();

        let current = producer.inner.current.read();
        let buffer = current.buffer.as_ref().expect("buffer went away");
        let buffered = buffer.lock();

        let destination = &buffered.first().unwrap().destination;
        assert_eq!(
            *destination,
            TopicOrPartition::Partition(Partition::new(Topic::new("ingest-events"), 7))
        );
    }

    /// Producing a `KafkaPayload` to a partition must route the same way, now
    /// that `produce` goes through `produce_record`.
    #[test]
    fn test_produce_to_a_partition_keeps_the_partition() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());
        let destination =
            TopicOrPartition::Partition(Partition::new(Topic::new("ingest-events"), 3));

        start_buffering(&producer);

        producer
            .produce(
                &destination,
                KafkaPayload::new(Some(b"key".to_vec()), None, Some(b"payload".to_vec())),
            )
            .unwrap();

        let current = producer.inner.current.read();
        let buffer = current.buffer.as_ref().expect("buffer went away");
        let buffered = buffer.lock();

        assert_eq!(buffered.first().unwrap().destination, destination);
    }

    /// `BaseRecord` carries an `i32` partition while `Partition` holds a
    /// `u16`, so a value that does not fit has to be reported rather than
    /// wrapped into a different partition.
    #[test]
    fn test_out_of_range_partition_is_rejected() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());

        start_buffering(&producer);

        let result = producer.produce_record(
            BaseRecord::<'_, [u8], [u8]>::to("ingest-events")
                .payload(b"payload".as_slice())
                .partition(i32::MAX),
        );

        assert!(result.is_err());
        // A wrapping cast would have buffered this for some unrelated partition.
        let current = producer.inner.current.read();
        assert!(current.buffer.as_ref().unwrap().lock().is_empty());
    }

    /// A blob that only moves the logical topic to another physical topic
    /// must still reload, and produce calls must follow it.
    #[test]
    fn test_topic_only_change_reloads() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let context = CountingContext::default();
        let producer = ReloadingSliceProducer::new_with_context(
            &blob(&servers, "all"),
            selector(),
            settings(),
            context.clone(),
        )
        .unwrap();
        let record = || {
            BaseRecord::<'_, [u8], [u8]>::to("ingest-events")
                .key(b"key".as_slice())
                .payload(b"payload".as_slice())
        };

        producer.produce_record(record()).unwrap();
        await_delivered(&context.delivered, 1);

        let moved = format!(
            r#"{{
                "clusters": {{"events": {{"config": {{"bootstrap.servers": "{servers}"}}}}}},
                "topics": {{
                    "ingest-events": {{
                        "physical_topics": [{{"cluster": "events", "topic_name_override": "ingest-events-v2"}}],
                        "producer_config": {{"acks": "all"}}
                    }}
                }}
            }}"#
        );
        let outcome = producer.push_config(moved.as_bytes()).unwrap();

        assert_eq!(outcome, ReloadOutcome::Accepted);
        await_generation(&producer, 1);

        // Same logical topic from the caller, new physical topic on the wire.
        producer.produce_record(record()).unwrap();
        await_delivered(&context.delivered, 2);
        assert_eq!(
            *context.topics.lock(),
            vec!["ingest-events", "ingest-events-v2"]
        );
    }

    /// Only the logical topic is mapped, and an explicit partition is kept.
    #[test]
    fn test_to_physical_maps_only_the_logical_topic() {
        let physical = Topic::new("ingest-events-v2");
        let map = |destination| to_physical(destination, "ingest-events", physical);

        assert_eq!(
            map(TopicOrPartition::Topic(Topic::new("ingest-events"))),
            TopicOrPartition::Topic(physical)
        );
        assert_eq!(
            map(TopicOrPartition::Partition(Partition::new(
                Topic::new("ingest-events"),
                3
            ))),
            TopicOrPartition::Partition(Partition::new(physical, 3))
        );
        assert_eq!(
            map(TopicOrPartition::Topic(Topic::new("other"))),
            TopicOrPartition::Topic(Topic::new("other"))
        );
    }

    fn delivery_record() -> BaseRecord<'static, [u8], [u8]> {
        BaseRecord::<'_, [u8], [u8]>::to("ingest-events").payload(b"payload".as_slice())
    }

    /// The future resolves once the broker has the message, and the host's
    /// own context still sees the delivery.
    #[test]
    fn test_delivery_future_resolves_on_delivery() {
        let cluster = MockCluster::new(1).unwrap();
        let context = CountingContext::default();
        let producer = ReloadingSliceProducer::new_with_context(
            &blob(&cluster.bootstrap_servers(), "all"),
            selector(),
            settings(),
            context.clone(),
        )
        .unwrap();

        futures::executor::block_on(producer.produce_record_with_delivery(delivery_record()))
            .unwrap();

        assert_eq!(context.delivered.load(Ordering::SeqCst), 1);
    }

    /// Hosts moving off `AsyncKafkaProducer` produce through the same trait.
    #[test]
    fn test_async_producer_waits_for_delivery() {
        let cluster = MockCluster::new(1).unwrap();
        let context = CountingContext::default();
        let producer = ReloadingSliceProducer::new_with_context(
            &blob(&cluster.bootstrap_servers(), "all"),
            selector(),
            settings(),
            context.clone(),
        )
        .unwrap();

        let delivery = crate::backends::AsyncProducer::produce(
            &producer,
            &TopicOrPartition::Topic(Topic::new("ingest-events")),
            KafkaPayload::new(None, None, Some(b"payload".to_vec())),
        );
        futures::executor::block_on(delivery).unwrap();

        assert_eq!(context.delivered.load(Ordering::SeqCst), 1);
    }

    /// A message that cannot be delivered must resolve the future with an
    /// error instead of hanging or reporting success.
    #[test]
    fn test_delivery_future_reports_a_failed_delivery() {
        let config = KafkaConfig::new_producer_config(
            vec!["127.0.0.1:1".to_owned()],
            Some(
                [("message.timeout.ms".to_owned(), "100".to_owned())]
                    .into_iter()
                    .collect(),
            ),
        );
        let producer = ReloadingSliceProducer::from_config(config, selector(), settings()).unwrap();

        let result =
            futures::executor::block_on(producer.produce_record_with_delivery(delivery_record()));

        assert!(
            matches!(
                result,
                Err(ProducerError::Kafka(KafkaError::MessageProduction(_)))
            ),
            "{result:?}"
        );
    }

    /// A message parked in the buffer during a swap resolves once it went out
    /// on the new client.
    #[test]
    fn test_delivery_future_resolves_after_a_replay() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        let (release, gate) = mpsc::channel();
        *producer.inner.swap_gate.lock() = Some(gate);

        producer.push_config(&blob(&servers, "1")).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while producer.inner.swap_gate.lock().is_some() {
            assert!(Instant::now() < deadline, "worker never reached the swap");
            std::thread::sleep(Duration::from_millis(5));
        }

        let delivery = producer.produce_record_with_delivery(delivery_record());
        assert_eq!(
            producer
                .inner
                .current
                .read()
                .buffer
                .as_ref()
                .expect("worker did not turn buffering on")
                .lock()
                .len(),
            1
        );

        release.send(()).unwrap();

        futures::executor::block_on(delivery).unwrap();
        assert_eq!(producer.generation(), 1);
    }

    /// A buffered message the new client refuses must resolve the future with
    /// the actual error, not a generic one.
    #[test]
    fn test_delivery_future_reports_a_failed_replay() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = producer(&servers);

        let (release, gate) = mpsc::channel();
        *producer.inner.swap_gate.lock() = Some(gate);

        let small = String::from_utf8(blob(&servers, "1")).unwrap().replace(
            r#""acks": "1""#,
            r#""acks": "1", "message.max.bytes": "1000""#,
        );
        producer.push_config(small.as_bytes()).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while producer.inner.swap_gate.lock().is_some() {
            assert!(Instant::now() < deadline, "worker never reached the swap");
            std::thread::sleep(Duration::from_millis(5));
        }

        // Fits the old client, so it is buffered, but not the new one.
        let large = vec![0u8; 5000];
        let delivery = producer.produce_record_with_delivery(
            BaseRecord::<'_, [u8], [u8]>::to("ingest-events").payload(large.as_slice()),
        );

        release.send(()).unwrap();

        let result = futures::executor::block_on(delivery);
        assert!(
            matches!(
                result,
                Err(ProducerError::Kafka(KafkaError::MessageProduction(
                    rdkafka::types::RDKafkaErrorCode::MessageSizeTooLarge
                )))
            ),
            "{result:?}"
        );

        await_rollout(&producer, 1);
        assert_eq!(producer.in_flight_count(), 0);
    }

    /// A message still queued on the old client when a timed-out drain drops
    /// it is lost, and the future has to say so.
    #[test]
    fn test_delivery_future_reports_a_purged_message() {
        let cluster = MockCluster::new(1).unwrap();
        let servers = cluster.bootstrap_servers();
        let producer = ReloadingSliceProducer::new(
            &blob("127.0.0.1:1", "all"),
            selector(),
            ReloadConfig {
                drain_timeout: Duration::from_millis(100),
                ..settings()
            },
        )
        .unwrap();

        let stuck = producer.produce_record_with_delivery(delivery_record());

        producer.push_config(&blob(&servers, "1")).unwrap();
        await_rollout(&producer, 1);

        let result = futures::executor::block_on(stuck);
        assert!(result.is_err(), "{result:?}");
        assert_eq!(producer.generation(), 1);
        assert_eq!(producer.in_flight_count(), 0);

        // The new client delivers.
        futures::executor::block_on(producer.produce_record_with_delivery(delivery_record()))
            .unwrap();
    }

    /// An error raised before rdkafka takes the message resolves the future
    /// right away.
    #[test]
    fn test_delivery_future_reports_an_enqueue_error() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = producer(&cluster.bootstrap_servers());

        start_buffering(&producer);

        let result = futures::executor::block_on(
            producer.produce_record_with_delivery(delivery_record().partition(i32::MAX)),
        );

        assert!(
            matches!(result, Err(ProducerError::ProducerFailure { .. })),
            "{result:?}"
        );
    }

    fn sliced_blob(servers: &str, linger_ms: u32, slices: usize) -> Vec<u8> {
        let topics: Vec<_> = (0..slices)
            .map(|i| format!(r#"{{"cluster": "events", "topic_name_override": "ingest-events-{i}", "slice_id": {i}}}"#))
            .collect();
        format!(
            r#"{{
                "clusters": {{"events": {{"config": {{"bootstrap.servers": "{servers}", "linger.ms": "{linger_ms}"}}}}}},
                "topics": {{"ingest-events": {{"physical_topics": [{}]}}}}
            }}"#,
            topics.join(",")
        )
        .into_bytes()
    }

    fn sliced_producer() -> (
        MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        ReloadingKafkaProducer,
    ) {
        let cluster = MockCluster::new(1).unwrap();
        for topic in ["ingest-events-0", "ingest-events-1"] {
            cluster.create_topic(topic, 1, 1).unwrap();
        }
        let blob = sliced_blob(&cluster.bootstrap_servers(), 60_000, 2);
        let producer = ReloadingKafkaProducer::new(&blob, selector(), settings()).unwrap();
        (cluster, producer)
    }

    #[test]
    fn test_slice_index_is_stable_and_spreads_keys() {
        assert_eq!(slice_index(b"key", 8), slice_index(b"key", 8));
        let used: std::collections::HashSet<_> = (0..100)
            .map(|i| slice_index(i.to_string().as_bytes(), 8))
            .collect();
        assert_eq!(used.len(), 8);
    }

    #[test]
    fn test_sliced_producer_routes_by_key_and_round_robins_unkeyed() {
        let (_cluster, producer) = sliced_producer();
        let topic = TopicOrPartition::Topic(Topic::new("ingest-events"));
        let slice_1_key = (0..)
            .map(|i: u32| i.to_string().into_bytes())
            .find(|key| slice_index(key, 2) == 1)
            .unwrap();
        for key in [Some(&slice_1_key), Some(&slice_1_key), None, None] {
            let key = key.cloned();
            producer
                .produce(&topic, KafkaPayload::new(key, None, Some(b"x".to_vec())))
                .unwrap();
        }

        let in_flight: Vec<_> = producer
            .slices
            .iter()
            .map(|slice| slice.in_flight_count())
            .collect();
        assert_eq!(in_flight, [1, 3]);
    }

    #[test]
    fn test_sliced_producer_rejects_an_explicit_partition() {
        let (_cluster, producer) = sliced_producer();
        let partition = TopicOrPartition::Partition(Partition::new(Topic::new("ingest-events"), 0));
        assert!(producer
            .produce(&partition, KafkaPayload::new(None, None, None))
            .is_err());
        let delivery = crate::backends::AsyncProducer::produce(
            &producer,
            &partition,
            KafkaPayload::new(None, None, None),
        );
        assert!(matches!(
            futures::FutureExt::now_or_never(delivery),
            Some(Err(_))
        ));
    }

    #[test]
    fn test_sliced_producer_passes_other_topics_through_slice_0() {
        let (_cluster, producer) = sliced_producer();
        let other = TopicOrPartition::Partition(Partition::new(Topic::new("other-topic"), 0));
        producer
            .produce(&other, KafkaPayload::new(None, None, Some(b"x".to_vec())))
            .unwrap();
        assert_eq!(producer.slices[0].in_flight_count(), 1);
    }

    #[test]
    fn test_unsliced_producer_keeps_explicit_partitions() {
        let cluster = MockCluster::new(1).unwrap();
        let producer = ReloadingKafkaProducer::new(
            &blob(&cluster.bootstrap_servers(), "all"),
            selector(),
            settings(),
        )
        .unwrap();
        let partition = TopicOrPartition::Partition(Partition::new(Topic::new("ingest-events"), 0));
        producer
            .produce(
                &partition,
                KafkaPayload::new(None, None, Some(b"x".to_vec())),
            )
            .unwrap();
        producer.flush_for(Duration::from_secs(15)).unwrap();
    }

    #[test]
    fn test_push_reaches_every_slice_and_keeps_the_slice_count() {
        let (cluster, producer) = sliced_producer();
        let servers = cluster.bootstrap_servers();

        assert!(matches!(
            producer.push_config(&sliced_blob(&servers, 60_000, 1)),
            Err(ReloadError::SliceCountChanged {
                running: 2,
                pushed: 1
            })
        ));
        assert_eq!(
            producer
                .push_config(&sliced_blob(&servers, 60_000, 2))
                .unwrap(),
            ReloadOutcome::Unchanged
        );
        assert_eq!(
            producer.push_config(&sliced_blob(&servers, 5, 2)).unwrap(),
            ReloadOutcome::Accepted
        );

        let deadline = Instant::now() + Duration::from_secs(15);
        while producer.generation() < 2 {
            assert!(Instant::now() < deadline, "both slices should swap");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
