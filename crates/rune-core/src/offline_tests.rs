use super::*;
#[derive(Debug, PartialEq)]
struct Entry(u8, u8, bool);
impl Operation for Entry {
    type Key = u8;
    type Entity = u8;
    fn key(&self) -> u8 {
        self.0
    }
    fn entity(&self) -> u8 {
        self.1
    }
    fn supersedes(&self) -> bool {
        self.2
    }
}
#[test]
fn blocked_head_and_undo_do_not_reorder_dependent_writes() {
    let mut entries = vec![Entry(1, 1, false), Entry(2, 1, false), Entry(3, 2, false)];
    assert!(!enqueue(&mut entries, Entry(1, 1, false)));
    assert_eq!(ready(&entries, |e| e.0 != 1), Some(&entries[2]));
    assert!(enqueue(&mut entries, Entry(4, 1, true)));
    assert_eq!(ready(&entries, |e| e.0 != 4), Some(&entries[2]));
    entries.pop();
    assert_eq!(ready(&entries, |_| true), Some(&entries[0]));
}
#[test]
fn retry_caps_and_resets() {
    let mut retry = Backoff::default();
    assert_eq!(
        [(); 8].map(|()| retry.failed().as_secs()),
        [1, 2, 4, 8, 16, 32, 60, 60]
    );
    retry.reset();
    assert_eq!(retry.failed().as_secs(), 1);
}
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn replaces_a_saved_journal() {
    let path = std::env::temp_dir().join(format!("rune-offline-{}", std::process::id()));
    persist(&path, b"pending").unwrap();
    persist(&path, b"ack").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"ack");
    std::fs::remove_file(path).unwrap();
}
