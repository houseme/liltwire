//! Single-worker file ownership, inclusive rotation limits and UTC retention.
use crate::Settings;
use jiff::civil::Date;
use std::{
    fs::{self, File},
    io::{self, BufWriter, Write},
};

struct Active {
    date: Date,
    size: u64,
    file: BufWriter<File>,
}

pub(super) struct Segments<'a> {
    settings: &'a Settings,
    active: Option<Active>,
}

impl<'a> Segments<'a> {
    pub(super) fn new(settings: &'a Settings) -> Self {
        Self {
            settings,
            active: None,
        }
    }

    pub(super) fn flush(&mut self) -> io::Result<()> {
        if let Some(active) = &mut self.active {
            active.file.flush()?;
        }
        Ok(())
    }

    pub(super) fn write(&mut self, date: Date, bytes: &[u8]) -> io::Result<()> {
        // The queue already rejected oversize records. A record that fills
        // the segment exactly still belongs here, even across multiple writes.
        if let Some(active) = &mut self.active
            && active.date == date
            && self.settings.max_file_bytes - active.size >= bytes.len() as u64
        {
            active.file.write_all(bytes)?;
            active.size += bytes.len() as u64;
            return Ok(());
        }
        self.flush()?;
        self.rotate(date, bytes)
    }

    fn rotate(&mut self, today: Date, first: &[u8]) -> io::Result<()> {
        let s = self.settings;
        let mut archives = Vec::new();
        let mut next = 0;
        for entry in fs::read_dir(&s.directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some((date, seq)) = name.to_str().and_then(|n| parse(&s.prefix, n)) else {
                continue;
            };
            if !entry.file_type()?.is_file() {
                continue;
            }
            if date == today {
                next = next.max(seq + 1);
            }
            archives.push((date, seq, entry.path()));
        }
        // A restart never truncates a previous segment or follows a symlink.
        let name = format!("{}.{today}.{next:010}.log", s.prefix);
        let mut file = BufWriter::new(File::create_new(s.directory.join(name))?);
        file.write_all(first)?;
        self.active = Some(Active {
            date: today,
            size: first.len() as u64,
            file,
        });
        archives.sort_unstable();
        // The new file already occupies one slot. Both retention policies
        // remove prefixes of this list, so stop at the first surviving file.
        let excess = archives.len().saturating_sub(s.max_files - 1);
        let mut cleanup = Ok(());
        for (i, (date, _, path)) in archives.into_iter().enumerate() {
            if i >= excess
                && today.duration_since(date).as_secs() / 86_400 < i64::from(s.retention_days)
            {
                break;
            }
            cleanup = cleanup.and(fs::remove_file(path));
        }
        // Failure to remove an old archive must not discard the new record.
        cleanup
    }
}

// Only exact, canonical segment names are eligible for deletion.
fn parse(prefix: &str, name: &str) -> Option<(Date, u64)> {
    let name = name
        .strip_prefix(prefix)?
        .strip_prefix('.')?
        .strip_suffix(".log")?;
    let (day, sequence) = name.split_once('.')?;
    if day.len() != 10 || sequence.len() != 10 || !sequence.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let date = Date::strptime("%Y-%m-%d", day).ok()?;
    if date.to_string() != day {
        return None;
    }
    Some((date, sequence.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    #[test]
    fn rotation_respects_an_exact_byte_boundary_without_splitting_utf8() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut config = Settings::new(dir.path(), "match");
        config.max_file_bytes = 6;
        let day = date(2026, 2, 28);
        let mut files = Segments::new(&config);
        files.write(day, "é\n".as_bytes())?;
        files.write(day, b"ab\n")?;
        files.write(day, b"c\n")?;
        files.flush()?;
        assert_eq!(
            fs::read_to_string(dir.path().join("match.2026-02-28.0000000000.log"))?,
            "é\nab\n"
        );
        assert_eq!(
            fs::read(dir.path().join("match.2026-02-28.0000000001.log"))?,
            b"c\n"
        );
        Ok(())
    }

    #[test]
    fn utc_midnight_restart_and_cleanup_only_affect_owned_segments() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut config = Settings::new(dir.path(), "world");
        config.retention_days = 2;
        for name in [
            "world.2026-01-01.0000000001.log",
            "world.2026-01-01.notes.log",
            "world.2026-02-31.0000000000.log",
            "world-2.2026-01-01.0000000000.log",
        ] {
            fs::write(dir.path().join(name), b"old")?;
        }
        let mut files = Segments::new(&config);
        files.write(date(2026, 1, 2), b"first")?;
        files.write(date(2026, 1, 3), b"second")?;
        drop(files);
        let mut files = Segments::new(&config);
        files.write(date(2026, 1, 3), b"third")?;
        files.flush()?;
        assert!(!dir.path().join("world.2026-01-01.0000000001.log").exists());
        for name in [
            "world.2026-01-01.notes.log",
            "world.2026-02-31.0000000000.log",
            "world-2.2026-01-01.0000000000.log",
        ] {
            assert_eq!(fs::read(dir.path().join(name))?, b"old");
        }
        for (name, body) in [
            ("02.0000000000", "first"),
            ("03.0000000000", "second"),
            ("03.0000000001", "third"),
        ] {
            assert_eq!(
                fs::read(dir.path().join(format!("world.2026-01-{name}.log")))?,
                body.as_bytes()
            );
        }
        Ok(())
    }
}
