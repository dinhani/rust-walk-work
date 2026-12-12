use std::ffi::OsStr;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use crate::Entry;
use crate::Error;

/// Work done on the files of some root folders: what to load per root, which files to take, and how to process one.
pub trait Work: Sync {
    /// Root to walk, such as a platform.
    type Root: Sync;
    /// What `open` loads for a root, handed back in `Event::Walked` when its walk ends.
    type Known: Send + Sync;
    /// What `accept` reads from a file name, carried by the task.
    type Kind: Send;
    /// State each worker thread keeps between tasks.
    type Worker;
    /// Result of processing one task.
    type Output: Send;

    /// Folder of a root.
    fn folder(&self, root: &Self::Root) -> PathBuf;

    /// Loads what is already known about a root, before its walk.
    fn open(&self, root: &Self::Root) -> Result<Self::Known, Error>;

    /// Tells whether to take a file by its name, and what kind of file it is.
    fn accept(&self, file_name: &OsStr) -> Option<Self::Kind>;

    /// Tells whether a file needs no work; runs on the walker threads.
    fn is_done(&self, known: &Self::Known, entry: &Entry) -> bool;

    /// Creates the state of one worker thread.
    fn create_worker(&self) -> Result<Self::Worker, Error>;

    /// Processes one task on a worker thread.
    fn process(&self, worker: &mut Self::Worker, task: &Task<Self::Kind>, queue: &Queue) -> Result<Self::Output, Error>;
}

/// File handed to the workers, with the kind `accept` read from its name.
pub struct Task<K> {
    /// File found by the walk.
    pub entry: Entry,
    /// What `accept` read from the file name.
    pub kind: K,
}

/// Tasks submitted and not yet taken by a worker.
#[derive(Default)]
pub struct Queue {
    waiting: AtomicUsize,
}

impl Queue {
    /// Counts a task submitted to the workers.
    pub(crate) fn push(&self) {
        self.waiting.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a task taken by a worker, or a submission that failed.
    pub(crate) fn pop(&self) {
        self.waiting.fetch_sub(1, Ordering::Relaxed);
    }

    /// Number of tasks waiting for a worker.
    pub fn len(&self) -> usize {
        self.waiting.load(Ordering::Relaxed)
    }

    /// Tells whether no task waits for a worker.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
