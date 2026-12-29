//! Durable outbox primitives. Keep one writer per account. Persist the ordered
//! entries with the optimistic snapshot before dispatch and after acknowledgement.
//! Send one request at a time, using the same operation key on every attempt.
//! The server must record that key atomically with its mutation. On version
//! conflict, block the entry until the app resolves it against fresh data.
//! Wake on network recovery and periodically while pending (reachability is a hint).
use std::{
    collections::{HashMap, HashSet},
    hash::Hash,
    time::Duration,
};

/// An application-owned record, so existing on-disk formats need no migration.
pub trait Operation {
    type Key: Eq;
    type Entity: Eq + Hash;
    fn key(&self) -> Self::Key;
    fn entity(&self) -> Self::Entity;
    /// A terminal operation may replace all earlier changes for its entity.
    fn supersedes(&self) -> bool {
        false
    }
}

/// Enqueue once. Keep the operation key stable across retries and restarts.
pub fn enqueue<T: Operation>(entries: &mut Vec<T>, item: T) -> bool {
    if entries.iter().any(|e| e.key() == item.key()) {
        return false;
    }
    entries.push(item);
    true
}

/// FIFO within each entity. A delayed or conflicted head blocks only its own
/// entity. Superseded entries stay on disk until acknowledgement, allowing undo.
pub fn ready<T: Operation>(entries: &[T], eligible: impl Fn(&T) -> bool) -> Option<&T> {
    let terminal: HashMap<_, _> = entries
        .iter()
        .enumerate()
        .filter(|(_, e)| e.supersedes())
        .map(|(i, e)| (e.entity(), i))
        .collect();
    let mut seen = HashSet::new();
    entries.iter().enumerate().find_map(|(i, e)| {
        let entity = e.entity();
        if terminal.get(&entity).is_some_and(|index| *index != i) {
            return None;
        }
        (seen.insert(entity) && eligible(e)).then_some(e)
    })
}

/// Exponential retry delay, capped at one minute. Reset after a successful write.
#[derive(Default, Clone, Debug)]
pub struct Backoff(u8);
impl Backoff {
    pub fn failed(&mut self) -> Duration {
        let delay = (1_u64 << self.0).min(60);
        self.0 = (self.0 + 1).min(6);
        Duration::from_secs(delay)
    }
    pub fn reset(&mut self) {
        self.0 = 0;
    }
}

/// Atomically replace a native journal. Caller owns encoding, schema and
/// account isolation. Use a dedicated path and serialize all writers.
#[cfg(not(target_arch = "wasm32"))]
pub fn persist(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::{fs, io::Write};
    let directory = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    fs::create_dir_all(directory)?;
    let mut name = path.as_os_str().to_owned();
    name.push(".tmp");
    let tmp = std::path::PathBuf::from(name);
    let mut options = fs::File::options();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, path)?;
    #[cfg(unix)]
    fs::File::open(directory)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
#[path = "offline_tests.rs"]
mod tests;
