//! Test-only: the log records a piece of code emits, captured on the calling thread.
//!
//! The capture is the thread's default subscriber while its guard lives, so it sees what a
//! synchronous call logs, and what the tasks of a current-thread runtime log.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};

use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::span::{Attributes, Id, Record as SpanRecord};
use tracing::subscriber::{DefaultGuard, Interest, NoSubscriber};
use tracing::{Dispatch, Event, Level, Metadata, Subscriber};

/// One log record: its level, message and fields (each field as it would print).
#[derive(Debug, Clone)]
pub struct Record {
    pub level: Level,
    pub message: String,
    pub fields: BTreeMap<String, String>,
}

impl Record {
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }

    pub fn kind(&self) -> Option<&str> {
        self.field("kind")
    }
}

/// The records captured so far.
#[derive(Clone)]
pub struct Capture {
    records: Arc<Mutex<Vec<Record>>>,
}

impl Capture {
    pub fn records(&self) -> Vec<Record> {
        self.records.lock().unwrap().clone()
    }

    pub fn of_kind(&self, kind: &str) -> Vec<Record> {
        self.records()
            .into_iter()
            .filter(|r| r.kind() == Some(kind))
            .collect()
    }

    pub fn at(&self, level: Level) -> Vec<Record> {
        self.records()
            .into_iter()
            .filter(|r| r.level == level)
            .collect()
    }
}

/// Capture this thread's log records until the guard drops.
pub fn capture() -> (Capture, DefaultGuard) {
    capture_with(|_| {})
}

/// [`capture`], running `probe` on each record as it is emitted — on the emitting thread, inside
/// the logging call, so it sees the state the code logged under.
pub fn capture_with(probe: impl Fn(&Record) + Send + Sync + 'static) -> (Capture, DefaultGuard) {
    // tracing-core decides a callsite's interest from the CURRENT thread's subscriber alone while
    // a single dispatcher is registered (`Dispatchers::has_just_one`), so a callsite another
    // test's thread hits first, with no subscriber, would be cached as never — and this capture
    // would miss it. A second registered dispatcher, for the life of the process, makes it ask
    // every registered subscriber, this capture's included.
    static ASK_EVERY_SUBSCRIBER: OnceLock<Dispatch> = OnceLock::new();
    ASK_EVERY_SUBSCRIBER.get_or_init(|| Dispatch::new(NoSubscriber::default()));
    let records = Arc::new(Mutex::new(Vec::new()));
    let collector = Collector {
        records: records.clone(),
        probe: Box::new(probe),
    };
    let guard = tracing::subscriber::set_default(collector);
    (Capture { records }, guard)
}

type Probe = Box<dyn Fn(&Record) + Send + Sync>;

struct Collector {
    records: Arc<Mutex<Vec<Record>>>,
    probe: Probe,
}

impl Subscriber for Collector {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        // Asked per event: another test's thread may have no capture.
        Interest::sometimes()
    }

    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::TRACE)
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &SpanRecord<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let record = Record {
            level: *event.metadata().level(),
            message: fields.message,
            fields: fields.fields,
        };
        (self.probe)(&record);
        self.records.lock().unwrap().push(record);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

#[derive(Default)]
struct Fields {
    message: String,
    fields: BTreeMap<String, String>,
}

impl Fields {
    fn put(&mut self, field: &Field, value: String) {
        if field.name() == "message" {
            self.message = value;
        } else {
            self.fields.insert(field.name().to_string(), value);
        }
    }
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, value.to_string());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.put(field, format!("{value:?}"));
    }
}
