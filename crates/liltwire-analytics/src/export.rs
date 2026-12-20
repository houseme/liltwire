use super::*;
use std::io;
/// Synchronous sink for sanitized records.
pub trait Exporter {
    /// Flush one batch or report failure to the worker.
    fn export(&mut self, batch: &[AnalyticsEvent]) -> io::Result<()>;
}
/// Write one JSON object per line and flush once per batch.
pub struct JsonLines<W>(pub W);
impl<W: io::Write> Exporter for JsonLines<W> {
    fn export(&mut self, batch: &[AnalyticsEvent]) -> io::Result<()> {
        for record in batch {
            serde_json::to_writer(&mut self.0, record)?;
            self.0.write_all(b"\n")?;
        }
        self.0.flush()
    }
}
