//! Forwards Rust Arroyo's `tracing` events to Python's `logging`.
//!
//! Reload decisions (a rejected blob, a failed probe, a drain that timed out)
//! are logged by Rust. Without this they would be lost in a Python process.

use std::fmt::Write;

use pyo3::prelude::*;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::registry::Registry;

use crate::bridge::{self, Job};

pub(crate) struct Record {
    level: Level,
    target: String,
    message: String,
}

impl Record {
    pub(crate) fn emit(self, py: Python<'_>) {
        let result = (|| -> PyResult<()> {
            let logging = py.import("logging")?;
            // Same logger hierarchy as the Rust module path, e.g.
            // `sentry_arroyo.backends.kafka.reloading_producer.slice`.
            let logger = logging.call_method1("getLogger", (self.target.replace("::", "."),))?;
            let level = match self.level {
                Level::ERROR => 40,
                Level::WARN => 30,
                Level::INFO => 20,
                Level::DEBUG => 10,
                Level::TRACE => 5,
            };
            logger.call_method1("log", (level, "%s", self.message))?;
            Ok(())
        })();

        if let Err(error) = result {
            error.write_unraisable(py, None);
        }
    }
}

#[derive(Default)]
struct Message {
    message: String,
    fields: String,
}

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            let _ = write!(self.fields, " {}={value:?}", field.name());
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            let _ = write!(self.fields, " {}={value}", field.name());
        }
    }
}

struct PythonLogLayer;

impl<S: Subscriber> Layer<S> for PythonLogLayer {
    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, S>) -> bool {
        // Debug output from rdkafka and the reload worker is too chatty to
        // pay a GIL acquisition for.
        *metadata.level() <= Level::INFO
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut message = Message::default();
        event.record(&mut message);
        bridge::submit(Job::Log(Record {
            level: *event.metadata().level(),
            target: event.metadata().target().to_owned(),
            message: message.message + &message.fields,
        }));
    }
}

pub(crate) fn install() {
    // Only fails if a subscriber is already installed, which only this
    // module does: the extension has its own copy of the `tracing` crate.
    let _ = tracing::subscriber::set_global_default(Registry::default().with(PythonLogLayer));
}
