//! Keeps the raw URL of a request out of exported spans, exported log
//! records and console logs.
//!
//! The path and the query of a request hold reset, invite and calendar
//! tokens, OAuth codes and search text. Whatever instrumentation recorded
//! them, every field of [`URL_FIELDS`] is dropped; a span that also carries
//! its `http.route` template gets it back as its `url.path`.

use opentelemetry::{KeyValue, Value};

mod console;
mod logs;
mod spans;

pub use console::ConsoleFields;
pub use logs::RedactingLogProcessor;
pub use spans::RedactingProcessor;

const PATH: &str = "url.path";
const QUERY: &str = "url.query";
const ROUTE: &str = "http.route";

/// The fields that hold a raw URL, or a part of one that may carry a secret:
/// neither the export nor the console log carries them.
pub const URL_FIELDS: [&str; 8] = [
    PATH,
    QUERY,
    "url.full",
    "url.original",
    "url.fragment",
    "http.target",
    "http.url",
    "uri",
];

fn is_url_field(key: &str) -> bool {
    URL_FIELDS.contains(&key)
}

/// The value of the attribute `key` among `attributes`.
pub(crate) fn value_of(attributes: &[KeyValue], key: &str) -> Option<Value> {
    attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.clone())
}

#[cfg(test)]
#[path = "tests/redact_tests.rs"]
mod tests;
