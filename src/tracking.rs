use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use hashbrown::HashMap;

use crate::WalkCoverage;

/// Files already known for a root, by path relative to the root, marked by the walk when found unchanged or replaced.
pub struct Tracking<T> {
    files: HashMap<Box<str>, Tracked<T>>,
    overwrite: bool,
}

impl<T> Tracking<T> {
    /// Creates an empty tracking with room for the known files; with overwrite, every file found counts as replaced.
    pub fn with_capacity(capacity: usize, overwrite: bool) -> Self {
        Tracking { files: HashMap::with_capacity(capacity), overwrite }
    }

    /// Adds a known file, replacing an earlier one with the same path.
    pub fn insert(&mut self, relative: &str, size: u64, value: T) {
        self.files.insert(relative.into(), Tracked { size, value, seen: AtomicBool::new(false), replaced: AtomicBool::new(false) });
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

    /// Counts the known files the walk did not find.
    pub fn missing(&self) -> usize {
        self.files.values().filter(|tracked| tracked.is_missing()).count()
    }

    /// Counts the known files to remove: the missing ones, or none when the walk did not list every file.
    pub fn removed(&self, coverage: WalkCoverage) -> usize {
        if coverage.partial() { 0 } else { self.missing() }
    }

    /// Takes the files to keep: the ones seen unchanged, and the missing ones when the walk did not list every file.
    pub fn into_kept(self, coverage: WalkCoverage) -> impl Iterator<Item = (Box<str>, u64, T)> {
        self.files
            .into_iter()
            .filter(move |(_, tracked)| tracked.seen.load(Ordering::Relaxed) || (coverage.partial() && tracked.is_missing()))
            .map(|(relative, tracked)| (relative, tracked.size, tracked.value))
    }
}

/// Known file with its size and value, marked by the walk.
struct Tracked<T> {
    size: u64,
    value: T,
    seen: AtomicBool,
    replaced: AtomicBool,
}

impl<T> Tracked<T> {
    /// Tells whether the walk did not find the file.
    fn is_missing(&self) -> bool {
        !self.seen.load(Ordering::Relaxed) && !self.replaced.load(Ordering::Relaxed)
    }
}
