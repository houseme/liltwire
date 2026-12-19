//! Bounded tracing output. One worker owns rotation, archival cleanup and I/O.
//! Drop or explicitly shut down the guard only after all producers stop.
mod files;

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use jiff::{Timestamp, tz::Offset};
use std::{
    fs::{self, OpenOptions},
    io::{self, ErrorKind, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tracing_subscriber::fmt::MakeWriter;

/// Limits apply to a single directory and prefix. File count includes the live segment.
#[derive(Clone, Debug)]
pub struct Settings {
    /// Trusted parent for the segments and the persistent writer lock.
    pub directory: PathBuf,
    /// Filename stem shared by one service's segments. Use a distinct stem per writer.
    pub prefix: String,
    /// Maximum pending records across all clones, from 1 to 1,048,576.
    pub queue_capacity: usize,
    /// Combined encoded bytes waiting in the channel. The active write is excluded.
    pub queue_bytes: usize,
    /// Rotate before the next record would exceed this limit. Larger records are dropped.
    pub max_file_bytes: u64,
    /// Total segment count retained for this prefix after rotation, including the new file.
    pub max_files: usize,
    /// UTC calendar days to keep, including today. Pruning runs on rotation.
    pub retention_days: u32,
    /// Maximum scheduled interval between buffer flushes, including under sustained load.
    pub flush_interval: Duration,
    /// Write accepted records to stdout on the same worker that writes the files.
    pub mirror_stdout: bool,
}

impl Settings {
    /// Use a trusted directory and a short ASCII service name.
    pub fn new(directory: impl Into<PathBuf>, prefix: impl Into<String>) -> Self {
        Self {
            directory: directory.into(),
            prefix: prefix.into(),
            queue_capacity: 8192,
            queue_bytes: 8 * 1024 * 1024,
            max_file_bytes: 64 * 1024 * 1024,
            max_files: 64,
            retention_days: 7,
            flush_interval: Duration::from_secs(1),
            mirror_stdout: false,
        }
    }

    fn validate(&self) -> io::Result<()> {
        if self.directory.as_os_str().is_empty()
            || self.prefix.is_empty()
            || self.prefix.len() > 128
            || !self
                .prefix
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
            || self.prefix.starts_with('.')
            || !(1..=1_048_576).contains(&self.queue_capacity)
            || self.queue_bytes == 0
            || self.max_file_bytes == 0
            || self.max_files == 0
            || self.retention_days == 0
            || self.flush_interval.is_zero()
            || Instant::now().checked_add(self.flush_interval).is_none()
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid log path, prefix or limits",
            ));
        }
        Ok(())
    }
}

/// Independently sampled gauges and lifetime counters for one writer and all its clones.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogStats {
    /// Records rejected on overload, oversize or after shutdown.
    pub dropped: u64,
    /// Errors writing, flushing, opening new segments or pruning old files.
    pub io_errors: u64,
    /// Bytes reserved for pending records, released as the worker receives each record.
    pub queued_bytes: usize,
}

#[derive(Default)]
struct Counters {
    dropped: AtomicU64,
    io_errors: AtomicU64,
    bytes: AtomicUsize,
}

struct Queue {
    // The worker never holds this lock. Taking the last sender seals admission
    // even when a global tracing subscriber retains a clone of LogWriter.
    sender: Mutex<Option<Sender<Box<[u8]>>>>,
    counters: Arc<Counters>,
    byte_limit: usize,
    record_limit: usize,
}

/// Nonblocking with respect to disk I/O. Clones share all limits and counters.
#[derive(Clone)]
pub struct LogWriter(Arc<Queue>);

impl LogWriter {
    /// Inspect pressure and I/O failures without waiting for the file worker.
    pub fn stats(&self) -> LogStats {
        let c = &self.0.counters;
        LogStats {
            dropped: c.dropped.load(Relaxed),
            io_errors: c.io_errors.load(Relaxed),
            queued_bytes: c.bytes.load(Relaxed),
        }
    }

    /// Admit one complete record, returning false if dropped. Include the newline.
    pub fn try_write(&self, bytes: &[u8]) -> bool {
        if bytes.len() > self.0.record_limit {
            self.0.counters.dropped.fetch_add(1, Relaxed);
            return false;
        }
        self.enqueue(bytes.into())
    }

    fn enqueue(&self, bytes: Box<[u8]>) -> bool {
        let len = bytes.len();
        let queue = &self.0;
        let sender = queue.sender.lock().expect("log queue poisoned");
        // Only producers increase the reservation, and this lock serializes them.
        // Reserve before publishing so a fast receiver cannot subtract from zero.
        if let Some(tx) = sender.as_ref()
            && len <= queue.byte_limit - queue.counters.bytes.load(Relaxed)
        {
            queue.counters.bytes.fetch_add(len, Relaxed);
            if tx.try_send(bytes).is_ok() {
                return true;
            }
            queue.counters.bytes.fetch_sub(len, Relaxed);
        }
        queue.counters.dropped.fetch_add(1, Relaxed);
        false
    }
}

/// Collect all writes made by a formatter into one indivisible queue entry.
pub struct Record<'a> {
    writer: &'a LogWriter,
    buffer: Option<Vec<u8>>,
}

impl<'a> MakeWriter<'a> for LogWriter {
    type Writer = Record<'a>;
    fn make_writer(&'a self) -> Record<'a> {
        Record {
            writer: self,
            buffer: Some(Vec::new()),
        }
    }
}

impl Write for Record<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Some(buffer) = &mut self.buffer {
            if bytes.len() > self.writer.0.record_limit - buffer.len() {
                self.buffer = None;
                self.writer.0.counters.dropped.fetch_add(1, Relaxed);
            } else {
                buffer.extend_from_slice(bytes);
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for Record<'_> {
    fn drop(&mut self) {
        if let Some(buffer) = self.buffer.take()
            && !buffer.is_empty()
        {
            self.writer.enqueue(buffer.into_boxed_slice());
        }
    }
}

/// Owns the writer thread. Shutdown waits for disk and optional stdout I/O.
#[must_use = "the guard must outlive all logging producers"]
pub struct LogGuard {
    queue: Arc<Queue>,
    worker: Option<JoinHandle<io::Result<()>>>,
}

impl LogGuard {
    /// Close admission, drain accepted records and flush. Run on a blocking thread.
    /// Returns an error for a failed worker or I/O failures during its lifetime.
    pub fn shutdown(mut self) -> io::Result<()> {
        self.finish()
    }

    fn finish(&mut self) -> io::Result<()> {
        let Some(worker) = self.worker.take() else {
            return Ok(());
        };
        self.queue.sender.lock().expect("log queue poisoned").take();
        worker
            .join()
            .map_err(|_| io::Error::other("log worker panicked"))?
    }
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

/// Start one writer. The persistent lock file is reusable after the worker exits.
///
/// # Examples
///
/// ```
/// # fn main() -> std::io::Result<()> {
/// use liltwire_logging::{Settings, start};
/// let dir = tempfile::tempdir()?;
/// let (writer, guard) = start(Settings::new(dir.path(), "simulation"))?;
/// assert!(writer.try_write(b"round complete\n"));
/// guard.shutdown()?;
/// assert_eq!(writer.stats().queued_bytes, 0);
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Invalid settings, an occupied prefix or a directory/worker error fail startup.
/// The first segment is created lazily. Check [LogWriter::stats] and the
/// shutdown result for failures that occur after successful initialization.
pub fn start(settings: Settings) -> io::Result<(LogWriter, LogGuard)> {
    settings.validate()?;
    fs::create_dir_all(&settings.directory)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(
            settings
                .directory
                .join(format!(".{}.lock", settings.prefix)),
        )?;
    lock.try_lock()?;
    let (tx, rx) = bounded(settings.queue_capacity);
    let counters = Arc::new(Counters::default());
    let queue = Arc::new(Queue {
        sender: Mutex::new(Some(tx)),
        counters: counters.clone(),
        byte_limit: settings.queue_bytes,
        record_limit: settings
            .queue_bytes
            .min(usize::try_from(settings.max_file_bytes).unwrap_or(usize::MAX)),
    });
    let worker = thread::Builder::new()
        .name(format!("log-{}", settings.prefix))
        .spawn(move || {
            let result = run(settings, rx, &counters);
            // A concurrent process spawn may temporarily hold a duplicate
            // descriptor. Release the prefix after flushing, before joining,
            // even when the final write failed.
            result.and(lock.unlock())
        })?;
    Ok((
        LogWriter(queue.clone()),
        LogGuard {
            queue,
            worker: Some(worker),
        },
    ))
}

fn run(settings: Settings, rx: Receiver<Box<[u8]>>, counters: &Counters) -> io::Result<()> {
    let mut files = files::Segments::new(&settings);
    let mut failure = None;
    let mut check = |result: io::Result<()>| {
        if let Err(e) = result {
            counters.io_errors.fetch_add(1, Relaxed);
            failure.get_or_insert(e);
        }
    };
    let flush = || Instant::now() + settings.flush_interval;
    let mut deadline = flush();
    loop {
        match rx.recv_deadline(deadline) {
            Ok(bytes) => {
                counters.bytes.fetch_sub(bytes.len(), Relaxed);
                check(files.write(Offset::UTC.to_datetime(Timestamp::now()).date(), &bytes));
                if settings.mirror_stdout {
                    check(io::stdout().lock().write_all(&bytes));
                }
            }
            Err(RecvTimeoutError::Timeout) => (),
            Err(RecvTimeoutError::Disconnected) => break,
        }
        if Instant::now() >= deadline {
            check(files.flush());
            if settings.mirror_stdout {
                check(io::stdout().flush());
            }
            deadline = flush();
        }
    }
    check(files.flush());
    if settings.mirror_stdout {
        check(io::stdout().flush());
    }
    failure.map_or(Ok(()), Err)
}
