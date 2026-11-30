//! The synchronous, single-writer log behind [`CommitLog`](crate::CommitLog).

use crate::record::{Op, Record};
use crate::{CommitOptions, KeyStatus, Recovery};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy)]
struct Entry {
    done: bool,
    at_ms: u64,
}

/// Outcome of [`Store::begin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Begin {
    /// Recorded done within the retention window: skip the side effect.
    AlreadyDone,
    /// Another attempt in this process is running right now.
    InFlight,
    /// First attempt: a pending record was written.
    Fresh,
    /// A previous attempt started but never finished (crash, cancellation,
    /// or a failed done-write): the side effect may already have happened.
    Resumed,
}

pub(crate) struct Store {
    path: PathBuf,
    file: File,
    options: CommitOptions,
    now_ms: fn() -> u64,
    entries: HashMap<String, Entry>,
    /// Keys with an attempt running in this process, and its token.
    in_flight: HashMap<String, u64>,
    /// Records in the file, live or superseded, to decide when to compact.
    records: usize,
}

fn sync_parent(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

impl Store {
    pub(crate) fn open(
        path: &Path,
        options: CommitOptions,
        now_ms: fn() -> u64,
    ) -> io::Result<(Self, Recovery)> {
        let mut text = String::new();
        match File::open(path) {
            Ok(mut file) => {
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                // Records are ASCII; anything else is corruption, kept out of
                // the parse by lossy decoding (it fails its checksum).
                text = String::from_utf8_lossy(&bytes).into_owned();
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }

        let mut recovery = Recovery::default();
        let mut entries: HashMap<String, Entry> = HashMap::new();
        let mut records = 0usize;
        let mut valid_len = 0usize;
        let mut rest = text.as_str();
        while !rest.is_empty() {
            let Some(end) = rest.find('\n') else {
                // No newline: a write torn by a crash. Drop it.
                recovery.torn_tail = true;
                break;
            };
            let line = &rest[..end];
            match Record::decode(line) {
                Some(record) => {
                    records += 1;
                    match record.op {
                        Op::Pending => {
                            entries.insert(
                                record.key,
                                Entry {
                                    done: false,
                                    at_ms: record.at_ms,
                                },
                            );
                        }
                        Op::Done => {
                            entries.insert(
                                record.key,
                                Entry {
                                    done: true,
                                    at_ms: record.at_ms,
                                },
                            );
                        }
                        Op::Aborted => {
                            entries.remove(&record.key);
                        }
                    }
                }
                None => recovery.corrupt_lines += 1,
            }
            valid_len += end + 1;
            rest = &rest[end + 1..];
        }

        let now = now_ms();
        let retention = u64::try_from(options.retention.as_millis()).unwrap_or(u64::MAX);
        entries.retain(|_, entry| !entry.done || now.saturating_sub(entry.at_ms) <= retention);
        recovery.pending = entries
            .iter()
            .filter(|(_, entry)| !entry.done)
            .map(|(key, _)| key.clone())
            .collect();
        recovery.pending.sort();
        recovery.done = entries.values().filter(|entry| entry.done).count();

        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        if recovery.torn_tail {
            file.set_len(valid_len as u64)?;
            file.sync_all()?;
        }
        let mut store = Self {
            path: path.to_owned(),
            file,
            options,
            now_ms,
            entries,
            in_flight: HashMap::new(),
            records,
        };
        if store.should_compact() {
            store.compact()?;
        }
        Ok((store, recovery))
    }

    fn append(&mut self, op: Op, key: &str) -> io::Result<u64> {
        let at_ms = (self.now_ms)();
        let line = Record {
            op,
            at_ms,
            key: key.to_owned(),
        }
        .encode();
        self.file.write_all(line.as_bytes())?;
        if self.options.sync {
            self.file.sync_data()?;
        }
        self.records += 1;
        Ok(at_ms)
    }

    fn retention_ms(&self) -> u64 {
        u64::try_from(self.options.retention.as_millis()).unwrap_or(u64::MAX)
    }

    fn live(&self, key: &str) -> Option<Entry> {
        let entry = *self.entries.get(key)?;
        let expired =
            entry.done && (self.now_ms)().saturating_sub(entry.at_ms) > self.retention_ms();
        (!expired).then_some(entry)
    }

    pub(crate) fn status(&self, key: &str) -> KeyStatus {
        if self.in_flight.contains_key(key) {
            return KeyStatus::InFlight;
        }
        match self.live(key) {
            None => KeyStatus::Unknown,
            Some(Entry { done: true, .. }) => KeyStatus::Done,
            Some(Entry { done: false, .. }) => KeyStatus::Pending,
        }
    }

    pub(crate) fn begin(&mut self, key: &str, token: u64) -> io::Result<Begin> {
        if self.in_flight.contains_key(key) {
            return Ok(Begin::InFlight);
        }
        let begin = match self.live(key) {
            Some(Entry { done: true, .. }) => return Ok(Begin::AlreadyDone),
            Some(Entry { done: false, .. }) => Begin::Resumed,
            None => {
                let at_ms = self.append(Op::Pending, key)?;
                self.entries
                    .insert(key.to_owned(), Entry { done: false, at_ms });
                Begin::Fresh
            }
        };
        self.in_flight.insert(key.to_owned(), token);
        Ok(begin)
    }

    /// Record the outcome of an attempt started by [`begin`](Self::begin).
    pub(crate) fn finish(&mut self, key: &str, token: u64, done: bool) -> io::Result<()> {
        self.release(key, token);
        if done {
            let at_ms = self.append(Op::Done, key)?;
            self.entries
                .insert(key.to_owned(), Entry { done: true, at_ms });
        } else {
            self.append(Op::Aborted, key)?;
            self.entries.remove(key);
        }
        if self.should_compact() {
            self.compact()?;
        }
        Ok(())
    }

    /// Forget an attempt that was cancelled before reporting: the key stays
    /// pending on disk, so the next attempt is [`Begin::Resumed`].
    pub(crate) fn release(&mut self, key: &str, token: u64) {
        if self.in_flight.get(key) == Some(&token) {
            self.in_flight.remove(key);
        }
    }

    fn should_compact(&self) -> bool {
        let size = self.file.metadata().map_or(0, |m| m.len());
        size > self.options.compact_above_bytes && self.records > 2 * self.entries.len() + 16
    }

    /// Rewrite the log with one record per live key, atomically.
    pub(crate) fn compact(&mut self) -> io::Result<()> {
        let now = (self.now_ms)();
        let retention = self.retention_ms();
        self.entries
            .retain(|_, entry| !entry.done || now.saturating_sub(entry.at_ms) <= retention);
        let mut tmp_name = self.path.clone().into_os_string();
        tmp_name.push(".compact");
        let tmp = PathBuf::from(tmp_name);
        {
            let mut out = File::create(&tmp)?;
            let mut keys: Vec<_> = self.entries.iter().collect();
            keys.sort_by(|a, b| a.0.cmp(b.0));
            for (key, entry) in keys {
                let op = if entry.done { Op::Done } else { Op::Pending };
                let line = Record {
                    op,
                    at_ms: entry.at_ms,
                    key: key.clone(),
                }
                .encode();
                out.write_all(line.as_bytes())?;
            }
            out.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        sync_parent(&self.path)?;
        self.file = OpenOptions::new().append(true).open(&self.path)?;
        self.records = self.entries.len();
        Ok(())
    }

    pub(crate) fn pending(&self) -> Vec<String> {
        let mut keys: Vec<_> = self
            .entries
            .iter()
            .filter(|(key, entry)| !entry.done && !self.in_flight.contains_key(*key))
            .map(|(key, _)| key.clone())
            .collect();
        keys.sort();
        keys
    }
}
