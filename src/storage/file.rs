use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::Mutex;

use super::Storage;
use crate::event::BaseEvent;

/// Client-profile storage: events persist to a JSON-lines file so they
/// survive app restarts while offline. The in-memory queue is the source of
/// truth; file writes are best-effort (failures are logged, tracking
/// continues in memory).
///
/// Events already handed to the flusher are removed from the file; if the
/// app dies mid-upload those are lost, matching the official mobile SDKs.
pub struct FileStorage {
    inner: Mutex<Inner>,
    capacity: usize,
}

struct Inner {
    queue: VecDeque<BaseEvent>,
    path: PathBuf,
}

impl FileStorage {
    /// Loads pending events from `path` (created if missing). Corrupt lines
    /// are skipped; events beyond `capacity` are dropped oldest-first.
    pub fn new(path: impl Into<PathBuf>, capacity: usize) -> std::io::Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut queue = VecDeque::new();
        if path.exists() {
            for line in BufReader::new(fs::File::open(&path)?).lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<BaseEvent>(&line) {
                    Ok(event) => queue.push_back(event),
                    Err(error) => {
                        tracing::warn!("skipping corrupt stored amplitude event: {error}");
                    }
                }
            }
            while queue.len() > capacity {
                queue.pop_front();
            }
        }
        Ok(Self {
            inner: Mutex::new(Inner { queue, path }),
            capacity,
        })
    }
}

impl Inner {
    fn append_line(&self, event: &BaseEvent) {
        let result = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .and_then(|mut file| {
                let line = serde_json::to_string(event).map_err(std::io::Error::other)?;
                writeln!(file, "{line}")
            });
        if let Err(error) = result {
            tracing::warn!("failed to append amplitude event to disk: {error}");
        }
    }

    /// Rewrites the whole file from the queue via a temp file + rename.
    fn persist_all(&self) {
        let temp_path = self.path.with_extension("jsonl.tmp");
        let result = (|| -> std::io::Result<()> {
            let mut file = fs::File::create(&temp_path)?;
            for event in &self.queue {
                let line = serde_json::to_string(event).map_err(std::io::Error::other)?;
                writeln!(file, "{line}")?;
            }
            file.flush()?;
            fs::rename(&temp_path, &self.path)
        })();
        if let Err(error) = result {
            tracing::warn!("failed to persist amplitude events to disk: {error}");
        }
    }
}

impl Storage for FileStorage {
    fn push(&self, event: BaseEvent) {
        let mut inner = self.inner.lock().expect("amplitude storage lock poisoned");
        if inner.queue.len() >= self.capacity {
            inner.queue.pop_front();
            tracing::warn!(
                "amplitude storage full ({}), evicting oldest event",
                self.capacity
            );
            inner.queue.push_back(event);
            inner.persist_all();
        } else {
            inner.append_line(&event);
            inner.queue.push_back(event);
        }
    }

    fn pull(&self, max: usize) -> Vec<BaseEvent> {
        let mut inner = self.inner.lock().expect("amplitude storage lock poisoned");
        let count = max.min(inner.queue.len());
        if count == 0 {
            return Vec::new();
        }
        let pulled: Vec<BaseEvent> = inner.queue.drain(..count).collect();
        inner.persist_all();
        pulled
    }

    fn len(&self) -> usize {
        self.inner
            .lock()
            .expect("amplitude storage lock poisoned")
            .queue
            .len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_file() -> PathBuf {
        std::env::temp_dir().join(format!("amplitude-test-{}.jsonl", uuid::Uuid::new_v4()))
    }

    fn event(name: &str) -> BaseEvent {
        BaseEvent::new(name).device_id("device-12345")
    }

    #[test]
    fn events_survive_reload() {
        let path = temp_file();
        {
            let storage = FileStorage::new(&path, 100).unwrap();
            storage.push(event("first"));
            storage.push(event("second"));
        }
        let reloaded = FileStorage::new(&path, 100).unwrap();
        assert_eq!(reloaded.len(), 2);
        let pulled = reloaded.pull(10);
        assert_eq!(pulled[0].event_type, "first");
        assert_eq!(pulled[1].event_type, "second");
        fs::remove_file(&path).ok();
    }

    #[test]
    fn pulled_events_are_removed_from_disk() {
        let path = temp_file();
        let storage = FileStorage::new(&path, 100).unwrap();
        storage.push(event("first"));
        storage.push(event("second"));
        storage.pull(1);

        let reloaded = FileStorage::new(&path, 100).unwrap();
        assert_eq!(reloaded.len(), 1);
        assert_eq!(reloaded.pull(10)[0].event_type, "second");
        fs::remove_file(&path).ok();
    }

    #[test]
    fn corrupt_lines_are_skipped_on_load() {
        let path = temp_file();
        {
            let storage = FileStorage::new(&path, 100).unwrap();
            storage.push(event("valid"));
        }
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(file, "not valid json").unwrap();
        drop(file);

        let reloaded = FileStorage::new(&path, 100).unwrap();
        assert_eq!(reloaded.len(), 1);
        fs::remove_file(&path).ok();
    }

    #[test]
    fn capacity_evicts_oldest() {
        let path = temp_file();
        let storage = FileStorage::new(&path, 2).unwrap();
        storage.push(event("first"));
        storage.push(event("second"));
        storage.push(event("third"));

        let pulled = storage.pull(10);
        assert_eq!(pulled.len(), 2);
        assert_eq!(pulled[0].event_type, "second");
        fs::remove_file(&path).ok();
    }
}
