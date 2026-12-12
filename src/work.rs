use std::any::Any;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use crate::WalkWork;
use crate::WalkWorkArgs;

/// Work done on the files of some roots: the records an earlier run saved for each root, how to process one file, and what to do as the walk goes.
pub trait Work: Sync + Sized {
    /// Root to walk, such as a platform.
    type Root: Sync;
    /// What a run saves for one file: loaded for the files done before, and returned by `process`.
    type Record: Send + Sync;

    /// Folder of a root.
    fn folder(&self, root: &Self::Root) -> PathBuf;

    /// Loads the records an earlier run saved for a root.
    fn load(&self, root: &Self::Root) -> anyhow::Result<Vec<Self::Record>>;

    /// Path of the file of a record, relative to the root folder, with `/` separators.
    fn record_path(record: &Self::Record) -> &str;

    /// Size in bytes of the file of a record when it was saved.
    fn record_size(record: &Self::Record) -> u64;

    /// Processes one file on a worker thread into its record.
    fn process(&self, task: &Task) -> anyhow::Result<Self::Record>;

    /// Called on the walker thread for a file with a record of the same size; does nothing by default.
    fn skipped(&self, _task: &Task) {}

    /// Called on a worker thread when a file failed to process or panicked.
    fn file_failed(&self, task: &Task, error: anyhow::Error);

    /// Called on the walker thread when `load` failed, so the root is not walked, or an entry could not be read, so the records of the files not found are kept.
    fn walk_failed(&self, root: &Self::Root, error: anyhow::Error);

    /// Called on the calling thread every `checkpoint_every` interval with the records of a root processed since the last call; does nothing by default.
    fn checkpoint(&self, _root: &Self::Root, _records: &[Self::Record]) {}

    /// Called on the calling thread once the walk of a root ended and every file came back, with the records kept and processed, and whether any file was processed or removed.
    fn finished(&self, root: &Self::Root, records: Vec<Self::Record>, changed: bool);

    /// Creates a run of the work over the roots inside the selected root folders, with the workers, limit and overwrite of the arguments.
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

/// Turns the payload of a panic into an error with its message.
pub(crate) fn error_from_panic(payload: Box<dyn Any + Send>) -> anyhow::Error {
    let message = match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => payload.downcast_ref::<&str>().map_or("unknown cause", |message| message).to_owned(),
    };
    anyhow::anyhow!("panicked: {message}")
}
