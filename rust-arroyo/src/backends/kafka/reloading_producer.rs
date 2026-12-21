//! A producer that wraps 1 - N [`ReloadingSliceProducer`] objects.
//! See the `slices` child module description for more details on the
//! underlying producers and their live-reload mechanism.
//!
//! # Reloading
//! Applications can reload the configuration of the underlying producers by
//! calling [`ReloadingKafkaProducer::push_config`], which pushes the config
//! to each underlying [`ReloadingSliceProducer`].
//!
//! # Slicing
//!
//! A 'sliced' topic is a logical topic (which clients reason in terms of)
//! which is backed by multiple physical topics (which are actual Kafka topics on brokers).
//! [`ReloadingKafkaProducer`] abstracts the number of underlying physical topics
//! away from applications by delegating each produced message to one of the underlying
//! slice producers via [`ReloadingKafkaProducer::slice_for`].

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rdkafka::error::KafkaError;
use rdkafka::message::ToBytes;
use rdkafka::producer::{BaseRecord, ProducerContext as RdkafkaProducerContext};

use super::config::KafkaConfig;
use super::config_blob::{ConfigBlob, ProducerSelector, ResolvedClientConfig};
use super::producer::{NoopProducerContext, UNNAMED_PRODUCER};
use super::reload::{blob_error_reason, ReloadConfig, ReloadError, ReloadOutcome};
use super::types::KafkaPayload;
use crate::backends::{Producer as ArroyoProducer, ProducerError, ProducerFuture};
use crate::metrics;
use crate::types::{Topic, TopicOrPartition};

mod slice;
use slice::ReloadingSliceProducer;

/// Where and when the broker stored a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryReport {
    /// The physical topic the message was written to.
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    /// Message timestamp in milliseconds since the epoch, if the broker
    /// reported one.
    pub timestamp_ms: Option<i64>,
}

/// Receives the delivery report of one message.
type DeliveryCallback = Box<dyn FnOnce(Result<DeliveryReport, ProducerError>) + Send + Sync>;

/// A reloading producer for one logical topic, which may be sliced into
/// several physical topics.
///
/// Keyed messages go to slice `hash(key) % slices`, unkeyed messages are produced round-robin.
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

    /// Enqueues a message and calls `on_delivery` with its delivery report.
    ///
    /// `on_delivery` is called exactly once if this returns `Ok`, and never if
    /// it returns `Err`. It runs on an rdkafka or reload worker thread, so it
    /// must return quickly and must not block on this producer.
    ///
    /// It receives an error if delivery failed, or if the message was purged
    /// because a reload or shutdown dropped its client before it was delivered.
    pub fn produce_with_callback<F>(
        &self,
        destination: &TopicOrPartition,
        payload: KafkaPayload,
        on_delivery: F,
    ) -> Result<(), ProducerError>
    where
        F: FnOnce(Result<DeliveryReport, ProducerError>) + Send + Sync + 'static,
    {
        let record = payload.to_base_record(destination);
        self.slice_for(&record)?
            .produce_record_with_callback(record, Box::new(on_delivery))
    }

    /// The client config the live client of the first slice was built with.
    ///
    /// Changes when a reload swaps the client.
    pub fn client_config(&self) -> HashMap<String, String> {
        self.slices[0].client_config()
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Partition;
    use rdkafka::mocking::MockCluster;

    fn selector() -> ProducerSelector {
        ProducerSelector::new("ingest-events", "relay")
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
        let producer =
            ReloadingKafkaProducer::new(&blob, selector(), ReloadConfig::default()).unwrap();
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
            &sliced_blob(&cluster.bootstrap_servers(), 0, 1),
            selector(),
            ReloadConfig::default(),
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
    fn test_callback_reports_the_physical_topic() {
        let cluster = MockCluster::new(1).unwrap();
        for topic in ["ingest-events-0", "ingest-events-1"] {
            cluster.create_topic(topic, 1, 1).unwrap();
        }
        let producer = ReloadingKafkaProducer::new(
            &sliced_blob(&cluster.bootstrap_servers(), 0, 2),
            selector(),
            ReloadConfig::default(),
        )
        .unwrap();
        let slice_1_key = (0..)
            .map(|i: u32| i.to_string().into_bytes())
            .find(|key| slice_index(key, 2) == 1)
            .unwrap();

        let (sender, receiver) = std::sync::mpsc::channel();
        for _ in 0..2 {
            let sender = sender.clone();
            producer
                .produce_with_callback(
                    &TopicOrPartition::Topic(Topic::new("ingest-events")),
                    KafkaPayload::new(Some(slice_1_key.clone()), None, Some(b"x".to_vec())),
                    move |result| sender.send(result).unwrap(),
                )
                .unwrap();
        }

        let mut reports: Vec<_> = (0..2)
            .map(|_| {
                receiver
                    .recv_timeout(Duration::from_secs(15))
                    .unwrap()
                    .unwrap()
            })
            .collect();
        reports.sort_by_key(|report| report.offset);
        assert_eq!(
            reports
                .iter()
                .map(|report| (report.topic.as_str(), report.partition, report.offset))
                .collect::<Vec<_>>(),
            [("ingest-events-1", 0, 0), ("ingest-events-1", 0, 1)]
        );
        assert!(reports.iter().all(|report| report.timestamp_ms.is_some()));
    }

    #[test]
    fn test_callback_is_not_called_when_produce_fails() {
        let (_cluster, producer) = sliced_producer();
        let partition = TopicOrPartition::Partition(Partition::new(Topic::new("ingest-events"), 0));
        let (sender, receiver) = std::sync::mpsc::channel();
        assert!(producer
            .produce_with_callback(&partition, KafkaPayload::new(None, None, None), move |r| {
                sender.send(r).unwrap()
            })
            .is_err());
        assert!(matches!(
            receiver.recv_timeout(Duration::from_secs(1)),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
        ));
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
