use std::path::PathBuf;
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use pyo3::exceptions::{PyBufferError, PyOSError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::PyDict;
use sentry_arroyo::backends::kafka::config_blob::ProducerSelector;
use sentry_arroyo::backends::kafka::reload::ReloadConfig;
use sentry_arroyo::backends::kafka::reloading_producer::ReloadingKafkaProducer;
use sentry_arroyo::backends::kafka::types::{Headers, KafkaPayload};
use sentry_arroyo::backends::ProducerError;
use sentry_arroyo::rdkafka::error::{KafkaError, RDKafkaErrorCode};
use sentry_arroyo::types::{Topic, TopicOrPartition};

use crate::bridge::{self, Job};
use crate::config_file::{read_blob, ReadError, Watcher};

pyo3::create_exception!(
    arroyo._rust,
    ProduceError,
    pyo3::exceptions::PyException,
    "A message could not be handed to the producer."
);

/// The Rust side of `arroyo.backends.kafka.ReloadingKafkaProducer`. Use that
/// class instead, it turns delivery reports into futures.
#[pyclass(frozen, module = "arroyo._rust", name = "ReloadingKafkaProducer")]
pub(crate) struct PyReloadingKafkaProducer {
    /// `None` once closed.
    producer: RwLock<Option<ReloadingKafkaProducer>>,
    watcher: Mutex<Option<Watcher>>,
    destination: TopicOrPartition,
}

enum CreateError {
    Read(ReadError),
    Producer(String),
    Spawn(std::io::Error),
}

impl From<CreateError> for PyErr {
    fn from(error: CreateError) -> Self {
        match error {
            CreateError::Read(error @ ReadError::Io(..)) => PyOSError::new_err(error.to_string()),
            CreateError::Read(error @ ReadError::Invalid(..)) => {
                PyValueError::new_err(error.to_string())
            }
            CreateError::Producer(error) => PyValueError::new_err(error),
            CreateError::Spawn(error) => PyOSError::new_err(error.to_string()),
        }
    }
}

fn seconds(name: &str, value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value)
        .map_err(|_| PyValueError::new_err(format!("{name} must be a non-negative number")))
}

/// An error with all of its sources, since the outermost error alone is often
/// just "invalid config blob".
fn describe(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(error) = source {
        message.push_str(": ");
        message.push_str(&error.to_string());
        source = error.source();
    }
    message
}

fn describe_producer_error(error: &ProducerError) -> String {
    match error {
        ProducerError::ProducerFailure { error } => error.clone(),
        error => describe(error),
    }
}

#[pymethods]
impl PyReloadingKafkaProducer {
    #[new]
    #[pyo3(signature = (
        logical_topic,
        application,
        config_path,
        *,
        poll_interval,
        drain_timeout,
        max_buffered_messages,
        jitter,
        probe_timeout,
        probe_retry_interval,
        ignore_key_ordering,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        logical_topic: String,
        application: String,
        config_path: PathBuf,
        poll_interval: f64,
        drain_timeout: f64,
        max_buffered_messages: usize,
        jitter: f64,
        probe_timeout: f64,
        probe_retry_interval: f64,
        ignore_key_ordering: bool,
    ) -> PyResult<Self> {
        let poll_interval = seconds("poll_interval", poll_interval)?;
        let settings = ReloadConfig {
            drain_timeout: seconds("drain_timeout", drain_timeout)?,
            max_buffered_messages,
            jitter: seconds("jitter", jitter)?,
            probe_timeout: seconds("probe_timeout", probe_timeout)?,
            probe_retry_interval: seconds("probe_retry_interval", probe_retry_interval)?,
            ignore_key_ordering,
        };
        let destination = TopicOrPartition::Topic(Topic::new(&logical_topic));

        let (producer, watcher) = py.detach(move || {
            let blob = read_blob(&config_path).map_err(CreateError::Read)?;
            let producer = ReloadingKafkaProducer::new(
                &blob,
                ProducerSelector::new(logical_topic, application),
                settings,
            )
            .map_err(|error| CreateError::Producer(describe(&error)))?;
            let watcher = Watcher::spawn(config_path, blob, poll_interval, producer.clone())
                .map_err(CreateError::Spawn)?;
            Ok::<_, CreateError>((producer, watcher))
        })?;

        Ok(Self {
            producer: RwLock::new(Some(producer)),
            watcher: Mutex::new(Some(watcher)),
            destination,
        })
    }

    /// Enqueues a message for the logical topic.
    ///
    /// `on_delivery(topic, partition, offset, timestamp_ms, error)` is called
    /// once from a background thread if this returns without raising. On
    /// success `error` is `None`, otherwise everything else is.
    ///
    /// Raises `BufferError` when the queue is full, like confluent-kafka.
    fn produce(
        &self,
        py: Python<'_>,
        key: Option<PyBackedBytes>,
        value: Option<PyBackedBytes>,
        headers: Vec<(String, Option<PyBackedBytes>)>,
        on_delivery: Py<PyAny>,
    ) -> PyResult<()> {
        let headers = (!headers.is_empty()).then(|| {
            headers
                .into_iter()
                .fold(Headers::new(), |headers, (key, value)| {
                    headers.insert(&key, value.map(|value| value.to_vec()))
                })
        });
        let payload = KafkaPayload::new(
            key.map(|key| key.to_vec()),
            headers,
            value.map(|value| value.to_vec()),
        );

        let result = py.detach(|| {
            let producer = self.producer.read();
            let Some(producer) = producer.as_ref() else {
                return Ok(Err(()));
            };
            producer
                .produce_with_callback(&self.destination, payload, move |result| {
                    bridge::submit(Job::Delivery {
                        callback: on_delivery,
                        result: result.map_err(|error| describe_producer_error(&error)),
                    })
                })
                .map(Ok)
        });

        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(())) => Err(PyRuntimeError::new_err("producer has been closed")),
            Err(ProducerError::Kafka(KafkaError::MessageProduction(
                RDKafkaErrorCode::QueueFull,
            ))) => Err(PyBufferError::new_err("Local: Queue full")),
            Err(error) => Err(ProduceError::new_err(describe_producer_error(&error))),
        }
    }

    /// Stops reloading, waits up to `timeout` seconds (forever if `None`) for
    /// pending messages, then calls `on_closed()` from a background thread.
    ///
    /// Messages still pending after the timeout are dropped, and their
    /// delivery callbacks receive an error.
    #[pyo3(signature = (timeout, on_closed))]
    fn close(&self, py: Python<'_>, timeout: Option<f64>, on_closed: Py<PyAny>) -> PyResult<()> {
        let timeout = timeout
            .map(|timeout| seconds("timeout", timeout))
            .transpose()?;
        let (producer, watcher) =
            py.detach(|| (self.producer.write().take(), self.watcher.lock().take()));

        std::thread::Builder::new()
            .name("arroyo-producer-close".to_owned())
            .spawn(move || {
                // The watcher holds a handle, which would keep the clients
                // alive past the flush.
                drop(watcher);
                if let Some(producer) = producer {
                    flush(&producer, timeout);
                }
                bridge::submit(Job::Call {
                    callback: on_closed,
                });
            })
            .map_err(|error| PyOSError::new_err(error.to_string()))?;
        Ok(())
    }

    /// The librdkafka config of the live client. Changes on reload.
    fn get_config<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let config = py.detach(|| {
            self.producer
                .read()
                .as_ref()
                .map(|producer| producer.client_config())
        });
        let config = config.ok_or_else(|| PyRuntimeError::new_err("producer has been closed"))?;
        let dict = PyDict::new(py);
        for (key, value) in config {
            dict.set_item(key, value)?;
        }
        Ok(dict)
    }

    /// Number of config swaps so far, summed over all slices.
    #[getter]
    fn generation(&self) -> u64 {
        self.producer
            .read()
            .as_ref()
            .map_or(0, |producer| producer.generation())
    }

    /// Messages awaiting a delivery report.
    #[getter]
    fn in_flight_count(&self) -> i32 {
        self.producer
            .read()
            .as_ref()
            .map_or(0, |producer| producer.in_flight_count())
    }
}

fn flush(producer: &ReloadingKafkaProducer, timeout: Option<Duration>) {
    match timeout {
        Some(timeout) => {
            if let Err(error) = producer.flush_for(timeout) {
                tracing::error!(
                    %error,
                    in_flight = producer.in_flight_count(),
                    "producer did not flush before the close timeout, dropping pending messages"
                );
            }
        }
        None => while producer.flush_for(Duration::from_secs(60)).is_err() {},
    }
}
