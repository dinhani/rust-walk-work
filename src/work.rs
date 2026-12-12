use std::ffi::OsStr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use crate::Error;

/// Work done on the files of some roots: what an earlier run saved for each root, which files to take, and how to process one.
pub trait Work: Sync {
    /// Root to walk, such as a platform.
    type Root: Sync;
    /// What an earlier run saved for a file, handed back for the files the walk keeps.
    type Saved: Send + Sync;
    /// Result of processing one file.
    type Output: Send;

    /// Folder of a root.
    fn folder(&self, root: &Self::Root) -> PathBuf;

    /// Loads the files an earlier run saved for a root: path relative to the root, size, and saved data.
    fn load(&self, root: &Self::Root) -> Result<Vec<(String, u64, Self::Saved)>, Error>;

    /// Tells whether to take a file by its name.
    fn accept(&self, file_name: &OsStr) -> bool;

    /// Processes one file on a worker thread.
    fn process(&self, task: &Task) -> Result<Self::Output, Error>;
}

/// File found by a walk: handed to the workers, or skipped when an earlier run saved it with the same size.
#[derive(Clone)]
pub struct Task {
    /// Path relative to the root folder, with `/` separators.
    pub relative: String,
    /// Path of the file on disk.
    pub path: PathBuf,
    /// Size of the file in bytes.
    pub size: u64,
    /// Last modified time of the file.
    pub modified: SystemTime,
    pub(crate) queue: Arc<Queue>,
}

impl Task {
    /// Tells whether no other file waits for a worker.
    pub fn queue_is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

/// Files submitted to the workers and not yet taken by one.
#[derive(Default)]
pub(crate) struct Queue {
    waiting: AtomicUsize,
}

impl Queue {
    /// Counts a file submitted to the workers.
    pub fn push(&self) {
        self.waiting.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a file taken by a worker, or a submission that failed.
    pub fn pop(&self) {
        self.waiting.fetch_sub(1, Ordering::Relaxed);
    }

    /// Tells whether no file waits for a worker.
    pub fn is_empty(&self) -> bool {
        self.waiting.load(Ordering::Relaxed) == 0
    }
}
