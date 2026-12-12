use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use hashbrown::HashMap;

use crate::Work;
use crate::walk::Walk;
use crate::walk::WalkCoverage;

/// Records an earlier run saved for a root, by path relative to the root, marked by the walk when found unchanged or replaced.
pub(crate) struct Tracking<R> {
    files: HashMap<String, Tracked<R>>,
    overwrite: bool,
}

impl<R> Tracking<R> {
    /// Creates the tracking of the records; with overwrite, every file found counts as replaced.
    pub fn from_records<W: Work<Record = R>>(records: Vec<R>, overwrite: bool) -> Self {
        let mut files = HashMap::with_capacity(records.len());
        for record in records {
            let relative = W::record_path(&record).to_owned();
            let size = W::record_size(&record);
            files.insert(relative, Tracked { size, record, seen: AtomicBool::new(false), replaced: AtomicBool::new(false) });
        }
        Tracking { files, overwrite }
    }

    /// Marks a file the walk found as seen when it has a record of the same size and no overwrite, and tells whether it has.
    pub fn mark_unchanged(&self, relative: &str, size: u64) -> bool {
        let Some(tracked) = self.files.get(relative) else {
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
        if let Some(tracked) = self.files.get(relative) {
            tracked.replaced.store(true, Ordering::Relaxed);
        }
    }

    /// Sums up the walk into the records to keep: the missing files are removed when it listed every file and kept otherwise, along with the files seen unchanged.
    pub fn into_walk(self, queued: usize, coverage: WalkCoverage) -> Walk<R> {
        // removed
        let removed = if coverage.partial() { 0 } else { self.files.values().filter(|tracked| tracked.is_missing()).count() };

        // kept
        let kept = self.files.into_values().filter(|tracked| tracked.seen.load(Ordering::Relaxed) || (coverage.partial() && tracked.is_missing())).map(|tracked| tracked.record).collect();
        Walk { kept, removed, queued }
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
