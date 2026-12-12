use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use crate::WalkWork;
use crate::WalkWorkArgs;

/// Work done on the files of some roots: the records an earlier run saved for each root, how to process one file, and what to do as the walk goes.
pub trait Work: Sync + Sized {
    /// Root to walk, such as a platform, with the path of its folder.
    type Root: Sync + AsRef<Path>;
    /// What a run saves for one file: loaded for the files done before, and returned by `work`.
    type Record: Send + Sync;

    /// Path of the file of a record, relative to the root folder, with `/` separators.
    fn record_path(record: &Self::Record) -> &str;

    /// Size in bytes of the file of a record when it was saved.
    fn record_size(record: &Self::Record) -> u64;

    /// Creates a run of the work over the roots inside the selected root folders, with the walk and work threads, limit and overwrite of the arguments.
    fn walk<'env>(&'env self, roots: &'env [&'env Self::Root], args: &'env WalkWorkArgs) -> WalkWork<'env, Self> {
        WalkWork::new(self, roots, args)
    }

    /// Loads on a walk thread the records an earlier run saved for a root.
    fn load(&self, root: &Self::Root) -> anyhow::Result<Vec<Self::Record>>;

    /// Processes on a worker thread one file into its record.
    fn work(&self, task: &Task) -> anyhow::Result<Self::Record>;

    /// Called on a walk thread when a file has a record of the same size; does nothing by default.
    fn file_skipped(&self, _task: &Task) {}

    /// Called on a worker thread when a file failed to process.
    fn file_failed(&self, task: &Task, error: anyhow::Error);

    /// Called on a walk thread when `load` failed, so the root is not walked, or an entry could not be read, so the records of the files not found are kept.
    fn root_failed(&self, root: &Self::Root, error: anyhow::Error);

    /// Called on the calling thread at each checkpoint with the records of a root processed since the last one; does nothing by default.
    fn root_checkpointed(&self, _root: &Self::Root, _records: &[Self::Record]) {}

    /// Called on the calling thread once the walk of a root ended and every file came back, with the records kept and processed, and whether any file was processed or removed.
    fn root_finished(&self, root: &Self::Root, records: Vec<Self::Record>, changed: bool);
}

/// File found by a walk: handed to the workers, or skipped when a record of it with the same size was loaded.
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
    /// Number of files waiting for a worker, not counting the ones being processed.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }
}

/// Files submitted to the workers and not yet taken by one.
#[derive(Default)]
pub(crate) struct Queue {
    files: AtomicUsize,
}

impl Queue {
    /// Counts a file submitted to the workers.
    pub fn push(&self) {
        self.files.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a file taken by a worker, or a submission that failed.
    pub fn pop(&self) {
        self.files.fetch_sub(1, Ordering::Relaxed);
    }

    /// Number of files waiting for a worker.
    pub fn len(&self) -> usize {
        self.files.load(Ordering::Relaxed)
    }
}
