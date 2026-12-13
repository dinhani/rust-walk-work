use std::hash::BuildHasher;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use hashbrown::DefaultHashBuilder;
use hashbrown::HashTable;
use hashbrown::hash_table::Entry;

use crate::Work;
use crate::walk::Walk;
use crate::walk::WalkCoverage;

/// Records an earlier run saved for a root, found by the path `Work::record_path` gives, relative to the root, marked by the walk when found unchanged or replaced.
pub(crate) struct Tracking<W: Work> {
    files: HashTable<Tracked<W::Record>>,
    hasher: DefaultHashBuilder,
    overwrite: bool,
}

impl<W: Work> Tracking<W> {
    /// Creates the tracking of the records, keyed by the path each record holds; with overwrite, every file found counts as replaced.
    pub fn from_records(records: Vec<W::Record>, overwrite: bool) -> Self {
        let hasher = DefaultHashBuilder::default();
        let mut files = HashTable::with_capacity(records.len());
        for record in records {
            let relative = W::record_path(&record);
            let hash = hasher.hash_one(relative);
            let tracked = Tracked { size: W::record_size(&record), record, seen: AtomicBool::new(false), replaced: AtomicBool::new(false) };
            match files.entry(hash, |other: &Tracked<W::Record>| W::record_path(&other.record) == W::record_path(&tracked.record), |other| hasher.hash_one(W::record_path(&other.record))) {
                Entry::Occupied(occupied) => *occupied.into_mut() = tracked,
                Entry::Vacant(vacant) => {
                    vacant.insert(tracked);
                }
            }
        }
        Tracking { files, hasher, overwrite }
    }

    /// Marks a file the walk found as seen when it has a record of the same size and no overwrite, and tells whether it has.
    pub fn mark_unchanged(&self, relative: &str, size: u64) -> bool {
        let Some(tracked) = self.find(relative) else {
            return false;
        };
        if tracked.size != size || self.overwrite {
            return false;
        }
        tracked.seen.store(true, Ordering::Relaxed);
        true
    }

    /// Marks a file submitted to the workers as replaced, so its record is not kept.
    pub fn mark_replaced(&self, relative: &str) {
        if let Some(tracked) = self.find(relative) {
            tracked.replaced.store(true, Ordering::Relaxed);
        }
    }

    /// Sums up the walk into the records to keep: the missing files are removed when it listed every file and kept otherwise, along with the files seen unchanged.
    pub fn into_walk(self, queued: usize, coverage: WalkCoverage) -> Walk<W::Record> {
        // removed
        let removed = if coverage.partial() { 0 } else { self.files.iter().filter(|tracked| tracked.is_missing()).count() };

        // kept
        let kept = self.files.into_iter().filter(|tracked| tracked.seen.load(Ordering::Relaxed) || (coverage.partial() && tracked.is_missing())).map(|tracked| tracked.record).collect();
        Walk { kept, removed, queued }
    }

    /// Finds the record of a file by its path relative to the root.
    fn find(&self, relative: &str) -> Option<&Tracked<W::Record>> {
        self.files.find(self.hasher.hash_one(relative), |tracked| W::record_path(&tracked.record) == relative)
    }
}

/// Record with the size of its file, marked by the walk.
struct Tracked<R> {
    size: u64,
    record: R,
    seen: AtomicBool,
    replaced: AtomicBool,
}

impl<R> Tracked<R> {
    /// Tells whether the walk did not find the file.
    fn is_missing(&self) -> bool {
        !self.seen.load(Ordering::Relaxed) && !self.replaced.load(Ordering::Relaxed)
    }
}
