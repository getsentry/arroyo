//! Reads the Kafka config blob from the file ops mounts into the pod, and
//! hands changes to a producer.
//!
//! The file is a sentry-options values file (the `sentry-options-ops-kafka`
//! ConfigMap), with the blob under `options.config_blob`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};
use sentry_arroyo::backends::kafka::reloading_producer::ReloadingKafkaProducer;

#[derive(Debug)]
pub(crate) enum ReadError {
    Io(PathBuf, std::io::Error),
    Invalid(PathBuf, String),
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::Io(path, error) => write!(f, "could not read {}: {error}", path.display()),
            ReadError::Invalid(path, error) => write!(f, "{}: {error}", path.display()),
        }
    }
}

/// Returns the config blob stored in a sentry-options values file.
pub(crate) fn read_blob(path: &Path) -> Result<Vec<u8>, ReadError> {
    let invalid = |error: String| ReadError::Invalid(path.to_owned(), error);

    let values = std::fs::read(path).map_err(|error| ReadError::Io(path.to_owned(), error))?;
    let values: serde_json::Value = serde_json::from_slice(&values)
        .map_err(|error| invalid(format!("not valid JSON: {error}")))?;
    let blob = values
        .pointer("/options/config_blob")
        .ok_or_else(|| invalid("has no options.config_blob".to_owned()))?;
    serde_json::to_vec(blob).map_err(|error| invalid(error.to_string()))
}

/// Polls the values file and pushes every change to the producer.
pub(crate) struct Watcher {
    stop: Arc<(Mutex<bool>, Condvar)>,
    thread: Option<JoinHandle<()>>,
}

impl Watcher {
    pub(crate) fn spawn(
        path: PathBuf,
        mut current: Vec<u8>,
        interval: Duration,
        producer: ReloadingKafkaProducer,
    ) -> std::io::Result<Self> {
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let thread_stop = Arc::clone(&stop);

        let thread = std::thread::Builder::new()
            .name("arroyo-config-watcher".to_owned())
            .spawn(move || {
                let (stopped, wake) = &*thread_stop;
                loop {
                    {
                        let mut stopped = stopped.lock();
                        if !*stopped {
                            wake.wait_for(&mut stopped, interval);
                        }
                        if *stopped {
                            return;
                        }
                    }

                    match read_blob(&path) {
                        Ok(blob) if blob != current => {
                            // Arroyo reports a blob it rejects and keeps the
                            // running config, so the result needs no handling.
                            let _ = producer.push_config(&blob);
                            current = blob;
                        }
                        Ok(_) => {}
                        Err(error) => {
                            tracing::warn!(%error, "could not reload the Kafka config blob")
                        }
                    }
                }
            })?;

        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }

    /// Stops polling and waits until the thread released its producer.
    pub(crate) fn stop(&mut self) {
        let (stopped, wake) = &*self.stop;
        *stopped.lock() = true;
        wake.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.stop();
    }
}
