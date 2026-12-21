//! Forwards metrics emitted by Rust Arroyo to the Python metrics backend.
//!
//! Rust Arroyo reports through the `metrics` crate. The recorder installed
//! here aggregates in memory, and the bridge thread hands the result to
//! `arroyo.utils.metrics.get_metrics()` about once a second. That way the
//! metrics go wherever the application configured Arroyo's Python metrics,
//! with no second statsd client, and per-message counters cost one Python call
//! per interval rather than one per message.

use std::collections::HashMap;
use std::sync::Arc;

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};
use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::PyDict;

/// Cap on timing samples held between two flushes. Beyond that, samples are
/// dropped rather than letting memory grow while the GIL is unavailable.
const MAX_TIMINGS: usize = 10_000;

#[derive(Default)]
struct Pending {
    counters: HashMap<Key, u64>,
    /// Current value, and whether it changed since the last flush.
    gauges: HashMap<Key, (f64, bool)>,
    timings: Vec<(Key, f64)>,
}

static PENDING: Mutex<Option<Pending>> = Mutex::new(None);

fn with_pending<R>(f: impl FnOnce(&mut Pending) -> R) -> R {
    f(PENDING.lock().get_or_insert_with(Pending::default))
}

pub(crate) fn has_pending() -> bool {
    with_pending(|pending| {
        !pending.counters.is_empty()
            || !pending.timings.is_empty()
            || pending.gauges.values().any(|(_, dirty)| *dirty)
    })
}

/// Hands everything recorded since the last call to Python.
pub(crate) fn forward(py: Python<'_>) {
    let (counters, gauges, timings) = with_pending(|pending| {
        let gauges: Vec<_> = pending
            .gauges
            .iter_mut()
            .filter(|(_, (_, dirty))| *dirty)
            .map(|(key, (value, dirty))| {
                *dirty = false;
                (key.clone(), *value)
            })
            .collect();
        (
            std::mem::take(&mut pending.counters),
            gauges,
            std::mem::take(&mut pending.timings),
        )
    });

    if counters.is_empty() && gauges.is_empty() && timings.is_empty() {
        return;
    }

    if let Err(error) = send(py, counters, gauges, timings) {
        error.write_unraisable(py, None);
    }
}

fn send(
    py: Python<'_>,
    counters: HashMap<Key, u64>,
    gauges: Vec<(Key, f64)>,
    timings: Vec<(Key, f64)>,
) -> PyResult<()> {
    let backend = py
        .import("arroyo.utils.metrics")?
        .call_method0("get_metrics")?;

    for (key, value) in counters {
        backend.call_method1("increment", (key.name(), value, tags(py, &key)?))?;
    }
    for (key, value) in gauges {
        backend.call_method1("gauge", (key.name(), value, tags(py, &key)?))?;
    }
    for (key, value) in timings {
        backend.call_method1("timing", (key.name(), value, tags(py, &key)?))?;
    }
    Ok(())
}

fn tags<'py>(py: Python<'py>, key: &Key) -> PyResult<Bound<'py, PyDict>> {
    let tags = PyDict::new(py);
    for label in key.labels() {
        tags.set_item(label.key(), label.value())?;
    }
    Ok(tags)
}

struct Handle(Key);

impl CounterFn for Handle {
    fn increment(&self, value: u64) {
        with_pending(|pending| *pending.counters.entry(self.0.clone()).or_default() += value);
    }

    fn absolute(&self, _value: u64) {
        // Statsd-style backends have no absolute counters, and Rust Arroyo
        // does not use them.
    }
}

impl Handle {
    fn update_gauge(&self, f: impl FnOnce(f64) -> f64) {
        with_pending(|pending| {
            let gauge = pending.gauges.entry(self.0.clone()).or_insert((0.0, false));
            *gauge = (f(gauge.0), true);
        });
    }
}

impl GaugeFn for Handle {
    fn increment(&self, value: f64) {
        self.update_gauge(|current| current + value);
    }

    fn decrement(&self, value: f64) {
        self.update_gauge(|current| current - value);
    }

    fn set(&self, value: f64) {
        self.update_gauge(|_| value);
    }
}

impl HistogramFn for Handle {
    fn record(&self, value: f64) {
        with_pending(|pending| {
            if pending.timings.len() < MAX_TIMINGS {
                pending.timings.push((self.0.clone(), value));
            }
        });
    }
}

struct PythonRecorder;

impl Recorder for PythonRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(Arc::new(Handle(key.clone())))
    }

    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(Arc::new(Handle(key.clone())))
    }

    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(Arc::new(Handle(key.clone())))
    }
}

pub(crate) fn install() {
    // Only fails if a recorder is already installed, which only this module
    // does: the extension has its own copy of the `metrics` crate.
    let _ = metrics::set_global_recorder(PythonRecorder);
}
