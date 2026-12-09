//! The console side of the redaction.

use std::fmt::{self, Debug};

use tracing::field::{Field, Visit};
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::FormatFields;

use super::is_url_field;

/// A console field formatter, `name=value` pairs like the default one, that
/// leaves the [`URL_FIELDS`](super::URL_FIELDS) out of the log lines.
#[derive(Debug, Clone, Copy, Default)]
pub struct ConsoleFields;

struct FieldWriter<'writer> {
    writer: Writer<'writer>,
    result: fmt::Result,
    first: bool,
}

impl FieldWriter<'_> {
    fn separate(&mut self) {
        if !self.first {
            self.result = self.result.and_then(|()| self.writer.write_char(' '));
        }
        self.first = false;
    }
}

impl Visit for FieldWriter<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if is_url_field(field.name()) {
            return;
        }
        self.separate();
        let result = if field.name() == "message" {
            write!(self.writer, "{value:?}")
        } else {
            write!(self.writer, "{}={value:?}", field.name())
        };
        self.result = self.result.and(result);
    }
}

impl<'writer> FormatFields<'writer> for ConsoleFields {
    fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
        let mut visitor = FieldWriter {
            writer,
            result: Ok(()),
            first: true,
        };
        fields.record(&mut visitor);
        visitor.result
    }
}
