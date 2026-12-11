//! Parsing of the central Kafka configmap blob.
//!
//! The host passes bytes from options-automator at startup and on changes;
//! Arroyo never reads the blob from disk. Arroyo owns this Sentry-specific
//! schema so hosts can treat it as opaque.

use std::collections::HashMap;

use serde::Deserialize;
use thiserror::Error;

use super::config::KafkaConfig;

use crate::types::Topic;

/// Failure to resolve a config blob. Rejection leaves the current config intact.
#[non_exhaustive]
#[derive(Error, Debug)]
pub enum ConfigBlobError {
    #[error("config blob is not valid JSON")]
    Malformed(#[from] serde_json::Error),

    #[error("config blob has no entry for topic {topic:?}")]
    UnknownTopic { topic: String },

    #[error("consumer selector requested configs for sliced topic {topic:?}, but did not provide a valid slice_id")]
    UnknownTopicSlice { topic: String },

    #[error("topic {topic:?} refers to undefined cluster {cluster:?}")]
    UnknownCluster { topic: String, cluster: String },

    #[error("environment variable {variable:?} for config key {key:?} is not set")]
    MissingEnvVar { key: String, variable: String },

    #[error("topic {topic:?} is a sliced topic with missing or invalid slice_ids")]
    InvalidSlicedTopic { topic: String },

    #[error("topic {topic:?} has no physical topics")]
    NoPhysicalTopics { topic: String },
}

/// The whole configmap, covering every cluster and topic in a region.
#[derive(Debug, Clone, Deserialize)]
pub struct ConfigBlob {
    #[serde(default)]
    clusters: HashMap<String, ClusterEntry>,
    #[serde(default)]
    topics: HashMap<String, LogicalTopicEntry>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct ClusterEntry {
    /// Config applied to producers and consumers alike.
    #[serde(default)]
    config: HashMap<String, String>,
    /// Config mapping keys to environment variables, keeping secrets out of the blob.
    #[serde(default)]
    env_config: HashMap<String, String>,
    #[serde(default)]
    producer_config: HashMap<String, String>,
    #[serde(default)]
    producer_env_config: HashMap<String, String>,
    #[serde(default)]
    consumer_config: HashMap<String, String>,
    #[serde(default)]
    consumer_env_config: HashMap<String, String>,
}

/// Represents a logical topic, which maps to 1 physical topic.
/// Physical topics are abstracted entirely away from clients, so clients
/// only have to reason about producing to/consuming from logical topics.
#[derive(Debug, Clone, Default, Deserialize)]
struct LogicalTopicEntry {
    #[serde(default)]
    producer_config: HashMap<String, String>,
    /// Per-application overrides, keyed by application name such as `relay`.
    #[serde(default)]
    producer_config_overrides: HashMap<String, HashMap<String, String>>,
    #[serde(default)]
    consumer_config: HashMap<String, String>,
    /// Per-application overrides, keyed by application name such as `taskbroker`.
    #[serde(default)]
    consumer_config_overrides: HashMap<String, HashMap<String, String>>,
    /// The physical topic which this logical topic maps to.
    #[serde(default)]
    physical_topics: Vec<PhysicalTopicEntry>,
    /// Optional override for the physical topic backend used by producers.
    /// Can be used to cut over producers to a new physical topic backend,
    /// while still having consumers connect to the old physical topic backend.
    /// This helps preserve message ordering.
    #[serde(default)]
    producer_physical_topic_override: Option<Vec<PhysicalTopicEntry>>,
}

/// Represents an actual Kafka topic on a broker (aka a physical topic).
/// Logical topics (which clients work in terms of) map to one physical topic, but will
/// be updated to support 1:n logical-to-physical topic mappings in the future.
#[derive(Debug, Clone, Default, Deserialize)]
struct PhysicalTopicEntry {
    /// Which cluster this physical topic lives on.
    #[serde(default)]
    cluster: String,
    /// Optional topic name override. By default the logical topic name will be used.
    #[serde(default)]
    topic_name_override: Option<String>,
    /// Optional slice ID. Only set on sliced topics.
    #[serde(default)]
    slice_id: Option<usize>,
}

/// The same as `KafkaConfig`, but includes the physical topic name that the client
/// who uses this config should produce to/consume from.
#[derive(Debug, Clone)]
pub struct ResolvedClientConfig {
    pub config: KafkaConfig,
    pub physical_topic: Topic,
}

/// Where to read environment variables from when resolving `env_config`.
///
/// Exists so tests can resolve a blob without touching process state.
pub trait EnvSource {
    fn get(&self, key: &str) -> Option<String>;
}

/// Reads from the real process environment.
pub struct ProcessEnv;

impl EnvSource for ProcessEnv {
    fn get(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }
}

impl EnvSource for HashMap<String, String> {
    fn get(&self, key: &str) -> Option<String> {
        HashMap::get(self, key).cloned()
    }
}

/// Identifies which producer config to pull out of a blob.
#[derive(Debug, Clone)]
pub struct ProducerSelector {
    topic: String,
    app: String,
}

impl ProducerSelector {
    /// Selects the producer config for a logical topic, as seen by `app`.
    ///
    /// `app` decides which `producer_config_overrides` entry applies.
    pub fn new(topic: impl Into<String>, app: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            app: app.into(),
        }
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn app(&self) -> &str {
        &self.app
    }
}

/// Identifies which consumer config to pull out of a blob.
#[derive(Debug, Clone)]
pub struct ConsumerSelector {
    topic: String,
    app: String,
    group_id: String,
    slice_id: Option<usize>,
}

impl ConsumerSelector {
    /// Selects the consumer config for a logical topic, as seen by `app`.
    ///
    /// `app` decides which `consumer_config_overrides` entry applies. `group_id`
    /// always wins over the blob, so a pushed config cannot move the consumer to
    /// another group.
    pub fn new(
        topic: impl Into<String>,
        app: impl Into<String>,
        group_id: impl Into<String>,
        slice_id: impl Into<Option<usize>>,
    ) -> Self {
        Self {
            topic: topic.into(),
            app: app.into(),
            group_id: group_id.into(),
            slice_id: slice_id.into(),
        }
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn app(&self) -> &str {
        &self.app
    }

    pub fn group_id(&self) -> &str {
        &self.group_id
    }

    pub fn slice_id(&self) -> Option<usize> {
        self.slice_id
    }
}

/// Helper function for validating that all physical topics in a sliced topic
/// have valid slice_ids, meaning:
/// - A slice_id is present on all physical topics
/// - All slice_ids are sequential ints starting at 0
/// Also sorts the physical topics by slice_id.
fn sort_and_validate_slice_ids(
    topics: &mut Vec<PhysicalTopicEntry>,
    logical_topic_name: &String,
) -> Result<(), ConfigBlobError> {
    topics.sort_by_key(|pt| pt.slice_id);
    if topics
        .iter()
        .enumerate()
        .any(|(i, pt)| pt.slice_id != Some(i))
    {
        return Err(ConfigBlobError::InvalidSlicedTopic {
            topic: logical_topic_name.clone(),
        });
    }
    Ok(())
}

impl ConfigBlob {
    /// Parses a blob. The bytes come from the host application verbatim.
    pub fn parse(blob: &[u8]) -> Result<Self, ConfigBlobError> {
        Ok(serde_json::from_slice(blob)?)
    }

    /// Resolves the producer config for one logical topic, reading secrets from the
    /// process environment.
    pub fn producer_config(
        &self,
        selector: &ProducerSelector,
    ) -> Result<Vec<ResolvedClientConfig>, ConfigBlobError> {
        self.producer_config_with_env(selector, &ProcessEnv)
    }

    /// Same as [`ConfigBlob::producer_config`], with an explicit environment.
    pub fn producer_config_with_env(
        &self,
        selector: &ProducerSelector,
        env: &impl EnvSource,
    ) -> Result<Vec<ResolvedClientConfig>, ConfigBlobError> {
        let topic_name = &selector.topic;
        let topic = self
            .topics
            .get(topic_name)
            .ok_or_else(|| ConfigBlobError::UnknownTopic {
                topic: topic_name.clone(),
            })?;
        // Uses the producer backend override if one exists,
        // otherwise the standard physical topic backends
        let mut physical_topics = topic
            .producer_physical_topic_override
            .as_ref()
            .unwrap_or(&topic.physical_topics)
            .clone();

        // Callers index the result, so an empty list must never resolve.
        if physical_topics.is_empty() {
            return Err(ConfigBlobError::NoPhysicalTopics {
                topic: topic_name.clone(),
            });
        }
        if physical_topics.len() > 1 {
            sort_and_validate_slice_ids(&mut physical_topics, topic_name)?;
        }

        let sliced = physical_topics.len() > 1;
        let mut resolved_conf = Vec::new();
        for (slice, pt) in physical_topics.into_iter().enumerate() {
            // Later sources win: cluster-wide settings first, then producer
            // settings, then the topic's own, then the per-app override.
            let mut params = HashMap::new();
            let cluster_name = &pt.cluster;
            let cluster =
                self.clusters
                    .get(cluster_name)
                    .ok_or_else(|| ConfigBlobError::UnknownCluster {
                        topic: topic_name.clone(),
                        cluster: cluster_name.clone(),
                    })?;

            params.extend(cluster.config.clone());
            resolve_env_into(&mut params, &cluster.env_config, env)?;
            params.extend(cluster.producer_config.clone());
            resolve_env_into(&mut params, &cluster.producer_env_config, env)?;
            params.extend(topic.producer_config.clone());
            if let Some(overrides) = topic.producer_config_overrides.get(&selector.app) {
                params.extend(overrides.clone());
            }

            // Without a `client.id`, librdkafka falls back to `rdkafka` and every
            // producer looks the same on the broker and in Arroyo's metrics.
            let client_id = params
                .entry("client.id".to_owned())
                .or_insert_with(|| format!("{}-{}", selector.app, cluster_name));

            if sliced {
                client_id.push_str(&format!("-slice{slice}"));
            }

            resolved_conf.push(ResolvedClientConfig {
                // `bootstrap.servers` is just another key in the blob, so hand the
                // whole map over as overrides rather than splitting it out.
                config: KafkaConfig::new_producer_config(Vec::new(), Some(params)),
                physical_topic: Topic::new(pt.topic_name_override.as_deref().unwrap_or(topic_name)),
            });
        }
        Ok(resolved_conf)
    }

    /// Resolves the consumer config for one logical topic, reading secrets from the
    /// process environment.
    pub fn consumer_config(
        &self,
        selector: &ConsumerSelector,
    ) -> Result<ResolvedClientConfig, ConfigBlobError> {
        self.consumer_config_with_env(selector, &ProcessEnv)
    }

    /// Same as [`ConfigBlob::consumer_config`], with an explicit environment.
    pub fn consumer_config_with_env(
        &self,
        selector: &ConsumerSelector,
        env: &impl EnvSource,
    ) -> Result<ResolvedClientConfig, ConfigBlobError> {
        let topic_name = &selector.topic;
        let topic = self
            .topics
            .get(topic_name)
            .ok_or_else(|| ConfigBlobError::UnknownTopic {
                topic: topic_name.clone(),
            })?;
        let mut physical_topics = topic.physical_topics.clone();
        if physical_topics.is_empty() {
            return Err(ConfigBlobError::NoPhysicalTopics {
                topic: topic_name.clone(),
            });
        }
        // Ignores `producer_physical_topic_override`, so producers can move to a
        // new backend while consumers drain the old one.
        let physical_topic = match selector.slice_id() {
            Some(id) => {
                sort_and_validate_slice_ids(&mut physical_topics, topic_name)?;
                // Since the topics are sorted by slice_id we can just get that idx
                physical_topics
                    .get(id)
                    .ok_or_else(|| ConfigBlobError::UnknownTopicSlice {
                        topic: topic_name.clone(),
                    })?
            }
            None => match topic.physical_topics.as_slice() {
                [pt] => pt,
                _ => {
                    return Err(ConfigBlobError::UnknownTopicSlice {
                        topic: topic_name.clone(),
                    })
                }
            },
        };

        // Same layering as producers, with the consumer sections.
        let mut params = HashMap::new();
        let cluster_name = &physical_topic.cluster;
        let cluster =
            self.clusters
                .get(cluster_name)
                .ok_or_else(|| ConfigBlobError::UnknownCluster {
                    topic: topic_name.clone(),
                    cluster: cluster_name.clone(),
                })?;

        params.extend(cluster.config.clone());
        resolve_env_into(&mut params, &cluster.env_config, env)?;
        params.extend(cluster.consumer_config.clone());
        resolve_env_into(&mut params, &cluster.consumer_env_config, env)?;
        params.extend(topic.consumer_config.clone());
        if let Some(overrides) = topic.consumer_config_overrides.get(&selector.app) {
            params.extend(overrides.clone());
        }

        // A different group has no committed offsets, so the blob must not change it.
        params.insert("group.id".to_owned(), selector.group_id.clone());
        params
            .entry("client.id".to_owned())
            .or_insert_with(|| format!("{}-{}", selector.app, cluster_name));

        Ok(ResolvedClientConfig {
            config: KafkaConfig::new_config(Vec::new(), Some(params)),
            physical_topic: Topic::new(
                physical_topic
                    .topic_name_override
                    .as_deref()
                    .unwrap_or(topic_name),
            ),
        })
    }
}

fn resolve_env_into(
    params: &mut HashMap<String, String>,
    env_config: &HashMap<String, String>,
    env: &impl EnvSource,
) -> Result<(), ConfigBlobError> {
    for (key, variable) in env_config {
        // An unset variable is an error, not an empty value that builds a broken client.
        let value = env
            .get(variable)
            .ok_or_else(|| ConfigBlobError::MissingEnvVar {
                key: key.clone(),
                variable: variable.clone(),
            })?;
        params.insert(key.clone(), value);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLOB: &[u8] = br#"{
        "clusters": {
            "events": {
                "config": {"bootstrap.servers": "broker-1:9092"},
                "env_config": {"sasl.username": "KAFKA_USERNAME"},
                "producer_config": {"acks": "all"},
                "consumer_config": {"session.timeout.ms": "45000"},
                "consumer_env_config": {"sasl.password": "KAFKA_CONSUMER_PASSWORD"}
            },
            "events-2": {
                "config": {"bootstrap.servers": "broker-2:9092"},
                "env_config": {"sasl.username": "KAFKA_USERNAME"},
                "producer_config": {"acks": "all"}
            }
        },
        "topics": {
            "ingest-events": {
                "physical_topics": [{"cluster": "events"}],
                "producer_config": {"compression.type": "lz4"},
                "producer_config_overrides": {"relay": {"acks": "1"}},
                "consumer_config": {"fetch.min.bytes": "1000"},
                "consumer_config_overrides": {
                    "taskbroker": {"session.timeout.ms": "30000", "group.id": "from-blob"}
                }
            },
            "ingest-moving": {
                "physical_topics": [{"cluster": "events"}],
                "producer_physical_topic_override": [{"cluster": "events-2", "topic_name_override": "ingest-moving-v2"}]
            },
            "ingest-spans": {
                "physical_topics": [{"cluster": "events", "topic_name_override": "ingest-spans-v2"}]
            },
            "ingest-sliced": {
                "physical_topics": [
                    {"cluster": "events-2", "topic_name_override": "ingest-sliced-1", "slice_id": 1},
                    {"cluster": "events", "topic_name_override": "ingest-sliced-0", "slice_id": 0}
                ]
            },
            "ingest-sliced-gap": {
                "physical_topics": [
                    {"cluster": "events", "slice_id": 0},
                    {"cluster": "events-2", "slice_id": 2}
                ]
            },
            "ingest-sliced-missing-id": {
                "physical_topics": [
                    {"cluster": "events", "slice_id": 0},
                    {"cluster": "events-2"}
                ]
            },
            "no-physical-topics": {},
            "empty-producer-override": {
                "physical_topics": [{"cluster": "events"}],
                "producer_physical_topic_override": []
            },
            "orphan-topic": {"physical_topics": [{"cluster": "does-not-exist"}]}
        }
    }"#;

    fn env() -> HashMap<String, String> {
        HashMap::from([
            ("KAFKA_USERNAME".to_string(), "ingest".to_string()),
            ("KAFKA_CONSUMER_PASSWORD".to_string(), "secret".to_string()),
        ])
    }

    fn resolve_consumer(topic: &str, app: &str) -> Result<ResolvedClientConfig, ConfigBlobError> {
        ConfigBlob::parse(BLOB).unwrap().consumer_config_with_env(
            &ConsumerSelector::new(topic, app, "taskworker", None),
            &env(),
        )
    }

    fn resolve(topic: &str, app: &str) -> Result<KafkaConfig, ConfigBlobError> {
        resolve_full(topic, app).map(|resolved| resolved.get(0).unwrap().clone().config)
    }

    fn resolve_with_slice(
        topic: &str,
        app: &str,
        slice: usize,
    ) -> Result<KafkaConfig, ConfigBlobError> {
        resolve_full(topic, app).map(|resolved| resolved.get(slice).unwrap().clone().config)
    }

    fn resolve_full(topic: &str, app: &str) -> Result<Vec<ResolvedClientConfig>, ConfigBlobError> {
        ConfigBlob::parse(BLOB)
            .unwrap()
            .producer_config_with_env(&ProducerSelector::new(topic, app), &env())
    }

    #[test]
    fn test_physical_topic_defaults_to_logical_name() {
        let resolved = resolve_full("ingest-events", "relay").unwrap();
        assert_eq!(resolved[0].physical_topic, Topic::new("ingest-events"));
    }

    #[test]
    fn test_physical_topic_override_stays_out_of_kafka_config() {
        let resolved = resolve_full("ingest-spans", "relay").unwrap();
        assert_eq!(resolved[0].physical_topic, Topic::new("ingest-spans-v2"));
        assert!(!resolved[0]
            .config
            .config_map()
            .values()
            .any(|value| value == "ingest-spans-v2"));
    }

    #[test]
    fn test_layers_cluster_topic_and_app_config() {
        let config = resolve("ingest-events", "relay").unwrap();

        assert_eq!(
            config.get_config_value("bootstrap.servers"),
            Some(&"broker-1:9092".to_string())
        );
        assert_eq!(
            config.get_config_value("compression.type"),
            Some(&"lz4".to_string())
        );
        // The per-app override beats the cluster-wide value.
        assert_eq!(config.get_config_value("acks"), Some(&"1".to_string()));
    }

    #[test]
    fn test_app_without_override_keeps_cluster_value() {
        let config = resolve("ingest-events", "snuba").unwrap();
        assert_eq!(config.get_config_value("acks"), Some(&"all".to_string()));
    }

    #[test]
    fn test_env_config_is_resolved_from_environment() {
        let config = resolve("ingest-events", "relay").unwrap();
        assert_eq!(
            config.get_config_value("sasl.username"),
            Some(&"ingest".to_string())
        );
    }

    #[test]
    fn test_missing_env_var_is_rejected() {
        let result = ConfigBlob::parse(BLOB).unwrap().producer_config_with_env(
            &ProducerSelector::new("ingest-events", "relay"),
            &HashMap::new(),
        );
        assert!(matches!(
            result,
            Err(ConfigBlobError::MissingEnvVar { variable, .. }) if variable == "KAFKA_USERNAME"
        ));
    }

    #[test]
    fn test_unknown_topic_is_rejected() {
        assert!(matches!(
            resolve("no-such-topic", "relay"),
            Err(ConfigBlobError::UnknownTopic { .. })
        ));
    }

    #[test]
    fn test_unknown_cluster_is_rejected() {
        assert!(matches!(
            resolve("orphan-topic", "relay"),
            Err(ConfigBlobError::UnknownCluster { .. })
        ));
    }

    #[test]
    fn test_malformed_blob_is_rejected() {
        assert!(matches!(
            ConfigBlob::parse(b"not json"),
            Err(ConfigBlobError::Malformed(..))
        ));
    }

    #[test]
    fn test_unknown_fields_are_tolerated() {
        // Consumer keys and future additions must not break producers.
        let blob = br#"{
            "clusters": {"foo": {}},
            "topics": {"t": {"physical_topics": [{"cluster": "foo"}], "consumer_config": {"max.poll.interval.ms": "1"}, "future": 1}},
            "unrelated": {}
        }"#;
        assert!(ConfigBlob::parse(blob)
            .unwrap()
            .producer_config_with_env(&ProducerSelector::new("t", "relay"), &env())
            .is_ok());
    }

    #[test]
    fn test_client_id_defaults_to_app_and_cluster() {
        let config = resolve("ingest-events", "relay").unwrap();
        assert_eq!(
            config.get_config_value("client.id"),
            Some(&"relay-events".to_string())
        );

        let config = resolve("ingest-events", "snuba").unwrap();
        assert_eq!(
            config.get_config_value("client.id"),
            Some(&"snuba-events".to_string())
        );
    }

    #[test]
    fn test_explicit_client_id_wins() {
        let blob = br#"{
            "clusters": {"events": {"config": {"client.id": "from-cluster"}}},
            "topics": {
                "t": {
                    "physical_topics": [{"cluster": "events"}],
                    "producer_config_overrides": {"relay": {"client.id": "from-override"}}
                }
            }
        }"#;
        let blob = ConfigBlob::parse(blob).unwrap();
        let client_id = |app: &str| {
            blob.producer_config_with_env(&ProducerSelector::new("t", app), &env())
                .unwrap()[0]
                .config
                .get_config_value("client.id")
                .cloned()
        };

        assert_eq!(client_id("relay"), Some("from-override".to_string()));
        assert_eq!(client_id("snuba"), Some("from-cluster".to_string()));
    }

    #[test]
    fn test_consumer_layers_cluster_topic_and_app_config() {
        let config = resolve_consumer("ingest-events", "taskbroker")
            .unwrap()
            .config;
        let value = |key: &str| config.get_config_value(key).cloned();

        assert_eq!(
            value("bootstrap.servers"),
            Some("broker-1:9092".to_string())
        );
        assert_eq!(value("sasl.username"), Some("ingest".to_string()));
        assert_eq!(value("sasl.password"), Some("secret".to_string()));
        assert_eq!(value("fetch.min.bytes"), Some("1000".to_string()));
        // The per-app override beats the cluster's consumer config.
        assert_eq!(value("session.timeout.ms"), Some("30000".to_string()));
        // Producer sections never reach a consumer.
        assert_eq!(value("acks"), None);
        assert_eq!(value("compression.type"), None);
    }

    #[test]
    fn test_consumer_app_without_override_keeps_cluster_value() {
        let config = resolve_consumer("ingest-events", "snuba").unwrap().config;
        assert_eq!(
            config.get_config_value("session.timeout.ms"),
            Some(&"45000".to_string())
        );
    }

    #[test]
    fn test_producer_ignores_consumer_sections() {
        let config = resolve("ingest-events", "relay").unwrap();
        assert_eq!(config.get_config_value("sasl.password"), None);
        assert_eq!(config.get_config_value("fetch.min.bytes"), None);
        assert_eq!(config.get_config_value("group.id"), None);
    }

    #[test]
    fn test_consumer_group_id_comes_from_the_selector() {
        // The taskbroker override sets `group.id` too, and must lose.
        let config = resolve_consumer("ingest-events", "taskbroker")
            .unwrap()
            .config;
        assert_eq!(
            config.get_config_value("group.id"),
            Some(&"taskworker".to_string())
        );
    }

    #[test]
    fn test_consumer_ignores_producer_topic_override() {
        let consumer = resolve_consumer("ingest-moving", "taskbroker").unwrap();
        assert_eq!(consumer.physical_topic, Topic::new("ingest-moving"));
        assert_eq!(
            consumer.config.get_config_value("bootstrap.servers"),
            Some(&"broker-1:9092".to_string())
        );

        let producer = resolve_full("ingest-moving", "relay").unwrap();
        assert_eq!(producer[0].physical_topic, Topic::new("ingest-moving-v2"));
        assert_eq!(
            producer[0].config.get_config_value("bootstrap.servers"),
            Some(&"broker-2:9092".to_string())
        );
    }

    #[test]
    fn test_consumer_uses_topic_name_override() {
        let consumer = resolve_consumer("ingest-spans", "taskbroker").unwrap();
        assert_eq!(consumer.physical_topic, Topic::new("ingest-spans-v2"));
    }

    #[test]
    fn test_consumer_client_id_defaults_to_app_and_cluster() {
        let config = resolve_consumer("ingest-events", "taskbroker")
            .unwrap()
            .config;
        assert_eq!(
            config.get_config_value("client.id"),
            Some(&"taskbroker-events".to_string())
        );
    }

    #[test]
    fn test_consumer_missing_env_var_is_rejected() {
        let env = HashMap::from([("KAFKA_USERNAME".to_string(), "ingest".to_string())]);
        let result = ConfigBlob::parse(BLOB).unwrap().consumer_config_with_env(
            &ConsumerSelector::new("ingest-events", "taskbroker", "taskworker", None),
            &env,
        );
        assert!(matches!(
            result,
            Err(ConfigBlobError::MissingEnvVar { variable, .. }) if variable == "KAFKA_CONSUMER_PASSWORD"
        ));
    }

    #[test]
    fn test_consumer_lookup_errors() {
        assert!(matches!(
            resolve_consumer("no-such-topic", "taskbroker"),
            Err(ConfigBlobError::UnknownTopic { .. })
        ));
        assert!(matches!(
            resolve_consumer("orphan-topic", "taskbroker"),
            Err(ConfigBlobError::UnknownCluster { .. })
        ));
    }

    #[test]
    fn test_sliced_topic_resolves_slices_in_slice_id_order() {
        let slice0 = resolve_with_slice("ingest-sliced", "relay", 0).unwrap();
        let slice1 = resolve_with_slice("ingest-sliced", "relay", 1).unwrap();
        assert_eq!(
            slice0.get_config_value("bootstrap.servers"),
            Some(&"broker-1:9092".to_string())
        );
        assert_eq!(
            slice1.get_config_value("bootstrap.servers"),
            Some(&"broker-2:9092".to_string())
        );

        let resolved = resolve_full("ingest-sliced", "relay").unwrap();
        let topics: Vec<_> = resolved.iter().map(|r| r.physical_topic).collect();
        assert_eq!(
            topics,
            vec![Topic::new("ingest-sliced-0"), Topic::new("ingest-sliced-1")]
        );
    }

    #[test]
    fn test_sliced_topic_with_invalid_slice_ids_is_rejected() {
        for topic in ["ingest-sliced-gap", "ingest-sliced-missing-id"] {
            assert!(
                matches!(
                    resolve_full(topic, "relay"),
                    Err(ConfigBlobError::InvalidSlicedTopic { .. })
                ),
                "{topic} should be rejected"
            );
        }
    }

    #[test]
    fn test_consumer_resolves_its_slice() {
        let consume = |slice: Option<usize>| {
            ConfigBlob::parse(BLOB).unwrap().consumer_config_with_env(
                &ConsumerSelector::new("ingest-sliced", "taskbroker", "taskworker", slice),
                &env(),
            )
        };

        let slice1 = consume(Some(1)).unwrap();
        assert_eq!(slice1.physical_topic, Topic::new("ingest-sliced-1"));
        assert_eq!(
            slice1.config.get_config_value("bootstrap.servers"),
            Some(&"broker-2:9092".to_string())
        );

        assert!(matches!(
            consume(None),
            Err(ConfigBlobError::UnknownTopicSlice { .. })
        ));
        assert!(matches!(
            consume(Some(2)),
            Err(ConfigBlobError::UnknownTopicSlice { .. })
        ));
    }

    #[test]
    fn test_empty_physical_topics_are_rejected() {
        // Resolution must fail rather than return an empty list that callers index into.
        for topic in ["no-physical-topics", "empty-producer-override"] {
            assert!(
                matches!(
                    resolve_full(topic, "relay"),
                    Err(ConfigBlobError::NoPhysicalTopics { .. })
                ),
                "{topic} should be rejected for producers"
            );
        }
        for slice in [None, Some(0)] {
            let result = ConfigBlob::parse(BLOB).unwrap().consumer_config_with_env(
                &ConsumerSelector::new("no-physical-topics", "taskbroker", "taskworker", slice),
                &env(),
            );
            assert!(matches!(
                result,
                Err(ConfigBlobError::NoPhysicalTopics { .. })
            ));
        }
    }

    #[test]
    fn test_sliced_client_id_includes_slice() {
        let client_id = |slice| {
            resolve_with_slice("ingest-sliced", "relay", slice)
                .unwrap()
                .get_config_value("client.id")
                .cloned()
        };
        assert_eq!(client_id(0), Some("relay-events-slice0".to_string()));
        assert_eq!(client_id(1), Some("relay-events-2-slice1".to_string()));
    }
}
