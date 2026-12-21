//! Runs Python code on behalf of Rust threads.
//!
//! Delivery reports, metrics and log records come from rdkafka and reload
//! worker threads, which must not wait for the GIL: a stalled delivery thread
//! delays every other report and the drain during a reload. They hand their
//! work to one bridge thread per process instead, which takes the GIL once per
//! batch.

use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use pyo3::prelude::*;
use sentry_arroyo::backends::kafka::reloading_producer::DeliveryReport;

use crate::{logs, metrics};

/// How often buffered metrics are handed to Python.
const METRICS_INTERVAL: Duration = Duration::from_secs(1);

/// Upper bound on jobs run under one GIL acquisition, so a backlog does not
/// starve Python threads.
const MAX_BATCH: usize = 1000;

pub(crate) enum Job {
    /// Calls `callback(topic, partition, offset, timestamp_ms, error)`.
    Delivery {
        callback: Py<PyAny>,
        result: Result<DeliveryReport, String>,
    },
    /// Flushes metrics, then calls `callback()`.
    Call { callback: Py<PyAny> },
    /// Emits a record through Python's `logging`.
    Log(logs::Record),
}

impl Job {
    fn run(self, py: Python<'_>) {
        let (callback, result) = match self {
            Job::Delivery { callback, result } => {
                let result = match result {
                    Ok(report) => callback.call1(
                        py,
                        (
                            report.topic,
                            report.partition,
                            report.offset,
                            report.timestamp_ms,
                            None::<String>,
                        ),
                    ),
                    Err(error) => callback.call1(
                        py,
                        (None::<String>, None::<i32>, None::<i64>, None::<i64>, error),
                    ),
                };
                (callback, result)
            }
            Job::Call { callback } => {
                metrics::forward(py);
                let result = callback.call0(py);
                (callback, result)
            }
            Job::Log(record) => {
                record.emit(py);
                return;
            }
        };

        if let Err(error) = result {
            error.write_unraisable(py, Some(callback.bind(py)));
        }
    }
}

struct Bridge {
    pid: u32,
    sender: Sender<Job>,
}

static BRIDGE: Mutex<Option<Bridge>> = Mutex::new(None);

/// Queues a job for the bridge thread, starting it if needed.
///
/// A forked child inherits the parent's bridge handle but not its thread, so
/// the bridge is restarted when the process id changes.
pub(crate) fn submit(job: Job) {
    let pid = std::process::id();
    let mut bridge = BRIDGE.lock();

    if bridge.as_ref().is_some_and(|bridge| bridge.pid != pid) {
        // Belongs to the parent process. Its channel may be in any state, so
        // leak it rather than run its destructor.
        std::mem::forget(bridge.take());
    }

    let bridge = bridge.get_or_insert_with(|| spawn(pid));
    if let Err(mpsc::SendError(job)) = bridge.sender.send(job) {
        // The bridge thread only exits once the interpreter shuts down. Leak
        // the job: dropping Python objects is not possible anymore.
        std::mem::forget(job);
    }
}

fn spawn(pid: u32) -> Bridge {
    let (sender, receiver) = mpsc::channel();
    std::thread::Builder::new()
        .name("arroyo-python-bridge".to_owned())
        .spawn(move || run(receiver))
        .expect("could not spawn the arroyo python bridge thread");
    Bridge { pid, sender }
}

fn run(receiver: Receiver<Job>) {
    let mut last_metrics = Instant::now();

    loop {
        let wait = METRICS_INTERVAL.saturating_sub(last_metrics.elapsed());
        let mut batch = Vec::new();
        match receiver.recv_timeout(wait) {
            Ok(job) => batch.push(job),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
        batch.extend(receiver.try_iter().take(MAX_BATCH - batch.len()));

        let flush_metrics = last_metrics.elapsed() >= METRICS_INTERVAL;
        if batch.is_empty() && !(flush_metrics && metrics::has_pending()) {
            if flush_metrics {
                last_metrics = Instant::now();
            }
            continue;
        }

        let mut jobs = batch.into_iter();
        let attached = Python::try_attach(|py| {
            for job in jobs.by_ref() {
                job.run(py);
            }
            if flush_metrics {
                metrics::forward(py);
            }
        });

        if attached.is_none() {
            // The interpreter is shutting down. Python objects can no longer
            // be released, so leak whatever is left.
            jobs.for_each(std::mem::forget);
            return;
        }

        if flush_metrics {
            last_metrics = Instant::now();
        }
    }
}
