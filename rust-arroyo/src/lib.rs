pub mod backends;
pub mod metrics;
pub mod processing;
pub mod testutils;
pub mod types;
pub mod utils;

/// Re-export of the `rdkafka` crate used by the Kafka backend.
///
/// Use this to name `rdkafka` types in arroyo's public API without a direct
/// dependency that has to match arroyo's version.
pub use rdkafka;
