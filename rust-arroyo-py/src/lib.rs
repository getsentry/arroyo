//! Python bindings for the Rust parts of Arroyo, imported as `arroyo._rust`.

use pyo3::prelude::*;

mod bridge;
mod config_file;
mod logs;
mod metrics;
mod producer;

/// Hands metrics recorded by Rust to the Python metrics backend right away,
/// instead of on the next periodic flush.
#[pyfunction]
fn flush_metrics(py: Python<'_>) {
    metrics::forward(py);
}

#[pymodule]
fn _rust(m: &Bound<'_, PyModule>) -> PyResult<()> {
    metrics::install();
    logs::install();

    m.add_class::<producer::PyReloadingKafkaProducer>()?;
    m.add("ProduceError", m.py().get_type::<producer::ProduceError>())?;
    m.add_function(wrap_pyfunction!(flush_metrics, m)?)?;
    Ok(())
}
