use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use hashbrown::HashMap;

use crate::Saved;
use crate::SavedFile;
use crate::walk::WalkCoverage;

/// Files an earlier run saved for a root, by path relative to the root, marked by the walk when found unchanged or replaced.
pub(crate) struct Tracking<S> {
    files: HashMap<String, Tracked<S>>,
    overwrite: bool,
}

impl<S> Tracking<S> {
    /// Creates the tracking of the saved files; with overwrite, every file found counts as replaced.
    pub fn from_saved(saved: Saved<S>, overwrite: bool) -> Self {
        let mut files = HashMap::with_capacity(saved.files.len());
        for SavedFile { relative, size, data } in saved.files {
            files.insert(relative, Tracked { size, data, seen: AtomicBool::new(false), replaced: AtomicBool::new(false) });
        }
        Tracking { files, overwrite }
    }

    /// Marks a file the walk found, as seen when its size is unchanged or as replaced when it changed, and tells whether it is unchanged.
    pub fn mark_found(&self, relative: &str, size: u64) -> bool {
        let Some(tracked) = self.files.get(relative) else {
            return false;
        };
        if tracked.size == size && !self.overwrite {
            tracked.seen.store(true, Ordering::Relaxed);
            return true;
        }
        tracked.replaced.store(true, Ordering::Relaxed);
        false
    }

    /// Sums up the walk into the saved files to keep: the missing files are removed when it listed every file and kept otherwise, along with the files seen unchanged.
    pub fn into_saved(self, queued: usize, coverage: WalkCoverage) -> Saved<S> {
        // missing
        let missing = self.files.values().filter(|tracked| tracked.is_missing()).count();
        let (removed, kept_missing) = if coverage.partial() { (0, missing) } else { (missing, 0) };

        // kept
        let kept = self
            .files
            .into_iter()
            .filter(|(_, tracked)| tracked.seen.load(Ordering::Relaxed) || (coverage.partial() && tracked.is_missing()))
            .map(|(relative, tracked)| SavedFile { relative, size: tracked.size, data: tracked.data })
            .collect();
        Saved { files: kept, queued, removed, kept_missing }
    }
}

/// Saved file with its size and data, marked by the walk.
struct Tracked<S> {
    size: u64,
    data: S,
    seen: AtomicBool,
    replaced: AtomicBool,
}

impl<S> Tracked<S> {
    /// Tells whether the walk did not find the file.
    fn is_missing(&self) -> bool {
        !self.seen.load(Ordering::Relaxed) && !self.replaced.load(Ordering::Relaxed)
    }
}
