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
    /// What a run saves for one file: loaded for the files done before, and returned by `process`.
    type Record: Send + Sync;

    /// Loads the records an earlier run saved for a root.
    fn load(&self, root: &Self::Root) -> anyhow::Result<Vec<Self::Record>>;

    /// Path of the file of a record, relative to the root folder, with `/` separators.
    fn record_path(record: &Self::Record) -> &str;

    /// Size in bytes of the file of a record when it was saved.
    fn record_size(record: &Self::Record) -> u64;

    /// Processes one file on a worker thread into its record.
    fn process(&self, task: &Task) -> anyhow::Result<Self::Record>;

    /// Called on a walk thread for a file with a record of the same size; does nothing by default.
    fn skipped(&self, _task: &Task) {}

    /// Called on a worker thread when a file failed to process.
    fn file_failed(&self, task: &Task, error: anyhow::Error);

    /// Called on a walk thread when `load` failed, so the root is not walked, or an entry could not be read, so the records of the files not found are kept.
    fn walk_failed(&self, root: &Self::Root, error: anyhow::Error);

    /// Called on the calling thread every `checkpoint_every` interval with the records of a root processed since the last call; does nothing by default.
    fn checkpoint(&self, _root: &Self::Root, _records: &[Self::Record]) {}

    /// Called on the calling thread once the walk of a root ended and every file came back, with the records kept and processed, and whether any file was processed or removed.
    fn finished(&self, root: &Self::Root, records: Vec<Self::Record>, changed: bool);

    /// Creates a run of the work over the roots inside the selected root folders, with the walk and work threads, limit and overwrite of the arguments.
    fn walk<'env>(&'env self, roots: &'env [&'env Self::Root], args: &'env WalkWorkArgs) -> WalkWork<'env, Self> {
        WalkWork::new(self, roots, args)
    }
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
    pub(crate) pending: Arc<Pending>,
}

impl Task {
    /// Tells whether no other file is waiting for a worker or being processed.
    pub fn is_alone(&self) -> bool {
        self.pending.is_alone()
    }
}

/// Files submitted to the workers and not processed yet: waiting for a worker or being processed.
#[derive(Default)]
pub(crate) struct Pending {
    files: AtomicUsize,
}

impl Pending {
    /// Counts a file submitted to the workers.
    pub fn add(&self) {
        self.files.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a file processed, or a submission that failed.
    pub fn remove(&self) {
        self.files.fetch_sub(1, Ordering::Relaxed);
    }

    /// Tells whether at most one file is pending: the one being processed.
    pub fn is_alone(&self) -> bool {
        self.files.load(Ordering::Relaxed) <= 1
    }
}
