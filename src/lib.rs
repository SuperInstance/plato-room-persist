//! # plato-room-persist
//!
//! A key-value store for PLATO rooms, held in memory, with a change log and up
//! to ten snapshots. [`RoomPersist::save`] writes all of it to a file and
//! [`RoomPersist::load`] reads it back. Nothing is written until you call
//! `save`, so changes since the last save are lost if the process stops.

use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::collections::HashMap;
use std::io::{self, Write};
use std::path::Path;

/// FNV-1a 64-bit offset basis.
const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
/// FNV-1a 64-bit prime.
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// A persisted record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Record {
    pub id: String,
    pub key: String,
    pub value: String,
    pub timestamp: f64,
    pub room: String,
    pub operation: Operation,
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum Operation {
    Set,
    Delete,
    Snapshot,
}

/// A WAL (Write-Ahead Log) entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct WalEntry {
    sequence: u64,
    record: Record,
    checksum: u64,
}

impl WalEntry {
    /// Build an entry, computing the checksum of its record.
    fn new(sequence: u64, record: Record) -> Self {
        let checksum = checksum_of(&record);
        Self {
            sequence,
            record,
            checksum,
        }
    }
}

/// Storage configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistConfig {
    pub max_wal_size: usize,      // entries before compaction
    pub snapshot_interval: usize, // entries between snapshots
    pub compression: bool,
}

impl Default for PersistConfig {
    fn default() -> Self {
        Self {
            max_wal_size: 10000,
            snapshot_interval: 1000,
            compression: false,
        }
    }
}

/// A point-in-time capture of the store state.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Snapshot {
    data: HashMap<String, Record>,
    deleted_keys: HashMap<String, f64>,
}

/// First word of a saved file.
const MAGIC: &str = "plato-room-persist-1";

/// Everything that `save` writes.
#[derive(Serialize, Deserialize)]
struct Image {
    data: HashMap<String, Record>,
    wal: Vec<WalEntry>,
    snapshots: Vec<Snapshot>,
    sequence: u64,
    total_writes: u64,
    total_reads: u64,
    deleted_keys: HashMap<String, f64>,
}

/// The storage engine.
pub struct RoomPersist {
    config: PersistConfig,
    data: HashMap<String, Record>, // key → latest record
    wal: Vec<WalEntry>,
    snapshots: Vec<Snapshot>,
    sequence: u64,
    total_writes: u64,
    total_reads: Cell<u64>,
    deleted_keys: HashMap<String, f64>, // key → delete timestamp
    compacted_len: usize,
}

impl RoomPersist {
    pub fn new(config: PersistConfig) -> Self {
        Self {
            config,
            data: HashMap::new(),
            wal: Vec::new(),
            snapshots: Vec::new(),
            sequence: 0,
            total_writes: 0,
            total_reads: Cell::new(0),
            deleted_keys: HashMap::new(),
            compacted_len: 0,
        }
    }

    /// Write the whole store to `path`. The file is replaced in one step, so a
    /// failed save leaves the previous file as it was.
    pub fn save(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let path = path.as_ref();
        let records = self.data.values().chain(self.wal.iter().map(|e| &e.record));
        let snapshot_records = self.snapshots.iter().flat_map(|s| s.data.values());
        let times = self
            .deleted_keys
            .values()
            .chain(self.snapshots.iter().flat_map(|s| s.deleted_keys.values()));
        if records
            .chain(snapshot_records)
            .map(|r| &r.timestamp)
            .chain(times)
            .any(|t| !t.is_finite())
        {
            return Err(invalid("a timestamp is not finite"));
        }
        let body = serde_json::to_string(&Image {
            data: self.data.clone(),
            wal: self.wal.clone(),
            snapshots: self.snapshots.clone(),
            sequence: self.sequence,
            total_writes: self.total_writes,
            total_reads: self.total_reads.get(),
            deleted_keys: self.deleted_keys.clone(),
        })?;
        let mut name = path.as_os_str().to_owned();
        name.push(format!(".tmp-{}", std::process::id()));
        let temp = std::path::PathBuf::from(name);
        let written = (|| {
            let mut file = std::fs::File::create(&temp)?;
            writeln!(file, "{MAGIC} {:016x}", fnv(body.as_bytes()))?;
            file.write_all(body.as_bytes())?;
            file.sync_all()?;
            std::fs::rename(&temp, path)
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        written
    }

    /// Read a store written by [`save`](Self::save). A missing, cut off or
    /// changed file is an error.
    pub fn load(path: impl AsRef<Path>, config: PersistConfig) -> io::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let (header, body) = text
            .split_once('\n')
            .ok_or_else(|| invalid("not a saved store"))?;
        if header != format!("{MAGIC} {:016x}", fnv(body.as_bytes())) {
            return Err(invalid("not a saved store, or it was damaged"));
        }
        let image: Image = serde_json::from_str(body)?;
        Ok(Self {
            config,
            data: image.data,
            wal: image.wal,
            snapshots: image.snapshots,
            sequence: image.sequence,
            total_writes: image.total_writes,
            total_reads: Cell::new(image.total_reads),
            deleted_keys: image.deleted_keys,
            compacted_len: 0,
        })
    }

    /// Append a record to the log.
    fn log(&mut self, record: Record) {
        self.sequence = self.sequence.saturating_add(1);
        self.wal.push(WalEntry::new(self.sequence, record));
    }

    /// Replace the records, logging each change so a replay gives this state.
    fn replace(&mut self, data: HashMap<String, Record>) {
        let old = std::mem::replace(&mut self.data, data);
        let gone: Vec<&String> = old.keys().filter(|k| !self.data.contains_key(*k)).collect();
        for key in gone {
            let record = tombstone(key);
            self.deleted_keys.insert(key.clone(), record.timestamp);
            self.log(record);
        }
        let changed: Vec<Record> = self
            .data
            .iter()
            .filter(|(key, record)| old.get(*key) != Some(record))
            .map(|(key, record)| Record {
                key: key.clone(),
                operation: Operation::Set,
                ..record.clone()
            })
            .collect();
        for record in changed {
            self.deleted_keys.remove(&record.key);
            self.log(record);
        }
    }

    /// Write a record (append to WAL).
    pub fn put(
        &mut self,
        id: &str,
        key: &str,
        value: &str,
        room: &str,
        metadata: HashMap<String, String>,
    ) -> u64 {
        self.sequence = self.sequence.saturating_add(1);
        let record = Record {
            id: id.to_string(),
            key: key.to_string(),
            value: value.to_string(),
            timestamp: now(),
            room: room.to_string(),
            operation: Operation::Set,
            metadata,
        };
        self.data.insert(key.to_string(), record.clone());
        self.deleted_keys.remove(key);
        let sequence = self.sequence;
        self.wal.push(WalEntry::new(sequence, record));
        self.total_writes += 1;
        self.maybe_compact();
        sequence
    }

    /// Delete a key (tombstone in WAL).
    pub fn delete(&mut self, key: &str) -> bool {
        if self.data.contains_key(key) {
            let record = tombstone(key);
            self.data.remove(key);
            self.deleted_keys.insert(key.to_string(), record.timestamp);
            self.log(record);
            self.total_writes += 1;
            self.maybe_compact();
            return true;
        }
        false
    }

    /// Get a record by key.
    pub fn get(&self, key: &str) -> Option<&Record> {
        self.total_reads.set(self.total_reads.get() + 1);
        self.data.get(key)
    }

    /// Get multiple records.
    pub fn get_batch(&self, keys: &[String]) -> Vec<&Record> {
        self.total_reads
            .set(self.total_reads.get() + keys.len() as u64);
        keys.iter().filter_map(|k| self.data.get(k)).collect()
    }

    /// List all keys in a room.
    pub fn keys(&self, room: &str) -> Vec<String> {
        self.data
            .values()
            .filter(|r| r.room == room)
            .map(|r| r.key.clone())
            .collect()
    }

    /// List all keys matching a prefix.
    pub fn keys_by_prefix(&self, prefix: &str) -> Vec<String> {
        self.data
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect()
    }

    /// Create a snapshot of current state.
    pub fn snapshot(&mut self) {
        let snap = Snapshot {
            data: self.data.clone(),
            deleted_keys: self.deleted_keys.clone(),
        };
        self.snapshots.push(snap);
        if self.snapshots.len() > 10 {
            self.snapshots.remove(0);
        }
        self.sequence = self.sequence.saturating_add(1);
        let record = Record {
            id: format!("snap-{}", self.sequence),
            key: String::new(),
            value: String::new(),
            timestamp: now(),
            room: String::new(),
            operation: Operation::Snapshot,
            metadata: HashMap::new(),
        };
        self.wal.push(WalEntry::new(self.sequence, record));
    }

    /// Restore from a snapshot; 0 is the oldest one kept. The changes are
    /// added to the log.
    ///
    /// The tombstone set is restored together with the records so the store is
    /// fully consistent with the snapshot it was taken from.
    pub fn restore(&mut self, snapshot_idx: usize) -> bool {
        if let Some(snapshot) = self.snapshots.get(snapshot_idx).cloned() {
            self.replace(snapshot.data);
            self.deleted_keys = snapshot.deleted_keys;
            return true;
        }
        false
    }

    /// Verify the integrity of every WAL entry.
    ///
    /// Returns true when each entry's checksum still matches its record.
    pub fn verify_wal(&self) -> bool {
        self.wal
            .iter()
            .all(|entry| entry.checksum == checksum_of(&entry.record))
    }

    /// Replay WAL entries from a given sequence number.
    pub fn replay_from(&mut self, from_seq: u64) -> Vec<Record> {
        self.wal
            .iter()
            .filter(|e| e.sequence >= from_seq)
            .map(|e| e.record.clone())
            .collect()
    }

    /// Compact: trim WAL, keep only latest state.
    pub fn compact(&mut self) -> CompactionResult {
        let before = self.wal.len();
        // Keep only the latest entry per key + snapshots
        let old_wal = std::mem::take(&mut self.wal);
        let mut latest: HashMap<String, WalEntry> = HashMap::new();
        let mut markers = 0;
        for entry in old_wal.into_iter().rev() {
            if entry.record.operation == Operation::Snapshot {
                if markers < 10 {
                    markers += 1;
                    self.wal.push(entry);
                }
            } else {
                latest.entry(entry.record.key.clone()).or_insert(entry);
            }
        }
        self.wal.extend(latest.into_values());
        self.wal.sort_by_key(|e| e.sequence);
        let after = self.wal.len();
        self.compacted_len = after;
        CompactionResult {
            entries_removed: before - after,
            entries_kept: after,
            freed_bytes: (before - after) * 120,
        } // approximate
    }

    /// Count records by room.
    pub fn count_by_room(&self) -> HashMap<String, usize> {
        let mut counts = HashMap::new();
        for record in self.data.values() {
            *counts.entry(record.room.clone()).or_insert(0) += 1;
        }
        counts
    }

    /// Scan records matching a predicate.
    pub fn scan<F>(&self, predicate: F) -> Vec<&Record>
    where
        F: Fn(&Record) -> bool,
    {
        self.data.values().filter(|r| predicate(r)).collect()
    }

    fn maybe_compact(&mut self) {
        // A limit of zero disables the behaviour; it must not mean "always
        // compact" / "always snapshot", and it must never divide by zero.
        // Waiting for the log to double avoids compacting on every write when
        // there are more keys than the limit.
        if self.config.max_wal_size > 0
            && self.wal.len() >= self.config.max_wal_size
            && self.wal.len() / 2 >= self.compacted_len / 2 + self.compacted_len / 4
        {
            self.compact();
        }
        let snapshot_interval = self.config.snapshot_interval as u64;
        if snapshot_interval > 0 && self.total_writes.is_multiple_of(snapshot_interval) {
            self.snapshot();
        }
    }

    /// Export all data as JSON-serializable structure.
    pub fn export(&self) -> ExportData {
        ExportData {
            data: self.data.clone(),
            wal_entries: self.wal.len(),
            snapshots: self.snapshots.len(),
            sequence: self.sequence,
        }
    }

    /// Replace the records with those of an export, logging the changes.
    pub fn import(&mut self, export: &ExportData) {
        self.sequence = self.sequence.max(export.sequence);
        self.replace(export.data.clone());
    }

    pub fn stats(&self) -> PersistStats {
        PersistStats {
            records: self.data.len(),
            wal_entries: self.wal.len(),
            snapshots: self.snapshots.len(),
            deleted_keys: self.deleted_keys.len(),
            total_writes: self.total_writes,
            total_reads: self.total_reads.get(),
            rooms: self.count_by_room(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionResult {
    pub entries_removed: usize,
    pub entries_kept: usize,
    pub freed_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportData {
    pub data: HashMap<String, Record>,
    pub wal_entries: usize,
    pub snapshots: usize,
    pub sequence: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistStats {
    pub records: usize,
    pub wal_entries: usize,
    pub snapshots: usize,
    pub deleted_keys: usize,
    pub total_writes: u64,
    pub total_reads: u64,
    pub rooms: HashMap<String, usize>,
}

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

fn tombstone(key: &str) -> Record {
    Record {
        id: String::new(),
        key: key.to_string(),
        value: String::new(),
        timestamp: now(),
        room: String::new(),
        operation: Operation::Delete,
        metadata: HashMap::new(),
    }
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(FNV_OFFSET_BASIS, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME)
    })
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Stable discriminant for an operation.
fn operation_code(operation: &Operation) -> u8 {
    match operation {
        Operation::Set => 0,
        Operation::Delete => 1,
        Operation::Snapshot => 2,
    }
}

/// Compute a checksum for a record.
///
/// The encoding is canonical (metadata is sorted by key), so the same logical
/// record always produces the same checksum regardless of hash map iteration
/// order.
fn checksum_of(record: &Record) -> u64 {
    fn write(hash: &mut u64, bytes: &[u8]) {
        for byte in bytes {
            *hash ^= u64::from(*byte);
            *hash = hash.wrapping_mul(FNV_PRIME);
        }
    }

    let mut hash = FNV_OFFSET_BASIS;
    write(&mut hash, record.id.as_bytes());
    write(&mut hash, b"\x1f");
    write(&mut hash, record.key.as_bytes());
    write(&mut hash, b"\x1f");
    write(&mut hash, record.value.as_bytes());
    write(&mut hash, b"\x1f");
    write(&mut hash, record.room.as_bytes());
    write(&mut hash, b"\x1f");
    write(&mut hash, &[operation_code(&record.operation)]);
    write(&mut hash, &record.timestamp.to_bits().to_be_bytes());
    let mut metadata: Vec<(&String, &String)> = record.metadata.iter().collect();
    metadata.sort();
    for (key, value) in metadata {
        write(&mut hash, key.as_bytes());
        write(&mut hash, b"\x1f");
        write(&mut hash, value.as_bytes());
        write(&mut hash, b"\x1e");
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_put_get() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "key1", "value1", "room-a", HashMap::new());
        let record = store.get("key1").unwrap();
        assert_eq!(record.value, "value1");
    }

    #[test]
    fn test_delete() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "key1", "value1", "room-a", HashMap::new());
        assert!(store.delete("key1"));
        assert!(store.get("key1").is_none());
    }

    #[test]
    fn test_snapshot_restore() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "key1", "v1", "room-a", HashMap::new());
        store.snapshot();
        store.put("2", "key1", "v2", "room-a", HashMap::new());
        assert_eq!(store.get("key1").unwrap().value, "v2");
        store.restore(0);
        assert_eq!(store.get("key1").unwrap().value, "v1");
    }

    #[test]
    fn test_compaction() {
        let mut store = RoomPersist::new(PersistConfig::default());
        for i in 0..100 {
            store.put(
                &format!("{}", i),
                "shared-key",
                &format!("val-{}", i),
                "room",
                HashMap::new(),
            );
        }
        let result = store.compact();
        assert!(result.entries_removed > 0);
    }

    #[test]
    fn test_scan() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "k1", "hello world", "room-a", HashMap::new());
        store.put("2", "k2", "goodbye", "room-a", HashMap::new());
        let results = store.scan(|r| r.value.contains("hello"));
        assert_eq!(results.len(), 1);
    }

    #[test]
    fn test_export_import() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "key1", "value1", "room-a", HashMap::new());
        let export = store.export();
        let mut store2 = RoomPersist::new(PersistConfig::default());
        store2.import(&export);
        assert_eq!(store2.get("key1").unwrap().value, "value1");
    }

    #[test]
    fn test_zero_limits_disable_compaction_and_snapshotting() {
        // A zero interval used to divide by zero and panic; a zero WAL size
        // used to compact on every single write.
        let config = PersistConfig {
            max_wal_size: 0,
            snapshot_interval: 0,
            ..PersistConfig::default()
        };
        let mut store = RoomPersist::new(config);
        for i in 0..5 {
            store.put(&format!("{i}"), "key", "value", "room", HashMap::new());
        }
        assert_eq!(store.stats().wal_entries, 5);
        assert_eq!(store.stats().snapshots, 0);
    }

    #[test]
    fn test_restore_restores_tombstones() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "key1", "v1", "room-a", HashMap::new());
        store.snapshot();
        store.delete("key1");
        assert_eq!(store.stats().deleted_keys, 1);
        assert!(store.restore(0));
        // The snapshot predates the delete, so the tombstone must go too.
        assert_eq!(store.stats().deleted_keys, 0);
        assert_eq!(store.get("key1").unwrap().value, "v1");
    }

    #[test]
    fn test_delete_tombstone_uses_the_record_timestamp() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "key1", "v1", "room-a", HashMap::new());
        assert!(store.delete("key1"));
        let tombstone = store.deleted_keys.get("key1").copied().unwrap();
        let wal_record = store
            .wal
            .iter()
            .rev()
            .find(|entry| entry.record.operation == Operation::Delete)
            .unwrap();
        assert_eq!(tombstone, wal_record.record.timestamp);
    }

    #[test]
    fn test_wal_checksums_are_valid() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "key1", "v1", "room-a", HashMap::new());
        store.delete("key1");
        store.snapshot();
        assert!(store.verify_wal());
    }

    #[test]
    fn test_wal_checksum_detects_tampering() {
        let mut store = RoomPersist::new(PersistConfig::default());
        store.put("1", "key1", "v1", "room-a", HashMap::new());
        assert!(store.verify_wal());
        store.wal[0].record.value = "tampered".to_string();
        assert!(!store.verify_wal());
    }

    #[test]
    fn test_compaction_preserves_wal_integrity() {
        let mut store = RoomPersist::new(PersistConfig::default());
        for i in 0..10 {
            store.put(
                &format!("{i}"),
                "shared-key",
                &format!("val-{i}"),
                "room",
                HashMap::new(),
            );
        }
        store.compact();
        assert!(store.verify_wal());
    }

    #[test]
    fn test_checksum_ignores_metadata_order() {
        let mut first = HashMap::new();
        first.insert("a".to_string(), "1".to_string());
        first.insert("b".to_string(), "2".to_string());
        let mut second = HashMap::new();
        second.insert("b".to_string(), "2".to_string());
        second.insert("a".to_string(), "1".to_string());
        let record = Record {
            id: "1".to_string(),
            key: "key".to_string(),
            value: "value".to_string(),
            timestamp: 1.5,
            room: "room".to_string(),
            operation: Operation::Set,
            metadata: first,
        };
        let reordered = Record {
            metadata: second,
            ..record.clone()
        };
        assert_eq!(checksum_of(&record), checksum_of(&reordered));

        let mut different = record.clone();
        different.value = "other".to_string();
        assert_ne!(checksum_of(&record), checksum_of(&different));
    }
}

#[cfg(test)]
mod disk_tests {
    use super::*;

    fn state(s: &RoomPersist) -> String {
        let sorted = |m: &HashMap<String, Record>| {
            let mut v: Vec<_> = m
                .values()
                .map(|r| (r.key.clone(), checksum_of(r)))
                .collect();
            v.sort();
            v
        };
        let log: Vec<_> = s.wal.iter().map(|e| (e.sequence, e.checksum)).collect();
        let snaps: Vec<_> = s.snapshots.iter().map(|x| sorted(&x.data)).collect();
        format!("{:?}{log:?}{snaps:?}{}", sorted(&s.data), s.sequence)
    }

    /// Random operations against a plain map; then save and load.
    #[test]
    fn matches_a_map_and_survives_the_disk() {
        let path = std::env::temp_dir().join(format!("plato-persist-{}", std::process::id()));
        let mut seed = 11u64;
        let mut next = |n: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) % n
        };
        for _ in 0..60 {
            let config = PersistConfig {
                max_wal_size: next(8) as usize,
                snapshot_interval: next(5) as usize,
                compression: false,
            };
            let mut s = RoomPersist::new(config.clone());
            let mut model: HashMap<String, String> = HashMap::new();
            for step in 0..80 {
                let key = format!("k{}\n\"é", next(6));
                match next(6) {
                    0..=2 => {
                        let value = format!("v{step}\0😀");
                        let meta = HashMap::from([(key.clone(), value.clone())]);
                        s.put("i", &key, &value, "r", meta);
                        model.insert(key, value);
                    }
                    3 => assert_eq!(s.delete(&key), model.remove(&key).is_some()),
                    4 => s.snapshot(),
                    _ => {
                        if s.restore(next(3) as usize) {
                            model = s
                                .data
                                .iter()
                                .map(|(k, r)| (k.clone(), r.value.clone()))
                                .collect();
                        }
                    }
                }
                let mut replayed = HashMap::new();
                for r in s.replay_from(0) {
                    match r.operation {
                        Operation::Set => drop(replayed.insert(r.key, r.value)),
                        Operation::Delete => drop(replayed.remove(&r.key)),
                        Operation::Snapshot => {}
                    }
                }
                assert_eq!(replayed, model);
            }
            s.save(&path).unwrap();
            let loaded = RoomPersist::load(&path, config).unwrap();
            assert_eq!(state(&loaded), state(&s));
            assert!(loaded.verify_wal());
        }
        let text = std::fs::read_to_string(&path).unwrap();
        for bad in [
            &text[..text.len() - 1],
            "",
            "junk\n{}",
            &text.replace('r', "q"),
        ] {
            std::fs::write(&path, bad).unwrap();
            assert!(RoomPersist::load(&path, PersistConfig::default()).is_err());
        }
        std::fs::remove_file(&path).unwrap();
        assert!(RoomPersist::load(&path, PersistConfig::default()).is_err());
    }
}

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

#[cfg(test)]
mod replay_tests {
    use super::*;

    #[test]
    fn replaying_the_log_gives_the_current_state() {
        let mut s = RoomPersist::new(PersistConfig::default());
        s.put("1", "a", "old", "r", HashMap::new());
        s.snapshot();
        s.put("2", "a", "new", "r", HashMap::new());
        s.put("3", "b", "x", "r", HashMap::new());
        assert!(s.restore(0));
        let mut state = HashMap::new();
        for r in s.replay_from(0) {
            match r.operation {
                Operation::Set => drop(state.insert(r.key, r.value)),
                Operation::Delete => drop(state.remove(&r.key)),
                Operation::Snapshot => {}
            }
        }
        assert_eq!(state, HashMap::from([("a".to_string(), "old".to_string())]));
    }
}

#[cfg(test)]
mod review_tests {
    use super::*;

    #[test]
    fn put_returns_its_own_sequence_when_a_snapshot_follows() {
        let mut store = RoomPersist::new(PersistConfig {
            snapshot_interval: 1,
            ..Default::default()
        });
        let seq = store.put("1", "k", "v", "r", Default::default());
        assert!(store.replay_from(seq).iter().any(|r| r.key == "k"));
    }

    #[test]
    fn a_huge_imported_sequence_does_not_panic() {
        let mut store = RoomPersist::new(PersistConfig::default());
        let mut export = store.export();
        export.sequence = u64::MAX;
        store.import(&export);
        store.put("1", "k", "v", "r", Default::default());
        store.delete("k");
        store.snapshot();
    }
}
