use std::any::Any;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use crate::Error;
use crate::WalkWork;
use crate::WalkWorkArgs;

/// Work done on the files of some roots: what an earlier run saved for each root, and how to process one file.
pub trait Work: Sync + Sized {
    /// Root to walk, such as a platform.
    type Root: Sync;
    /// What an earlier run saved for a file, handed back for the files the walk keeps.
    type Saved: Send + Sync;
    /// Result of processing one file.
    type Output: Send;

    /// Folder of a root.
    fn folder(&self, root: &Self::Root) -> PathBuf;

    /// Loads the files an earlier run saved for a root.
    fn load(&self, root: &Self::Root) -> Result<Vec<SavedFile<Self::Saved>>, Error>;

    /// Processes one file on a worker thread.
    fn process(&self, task: &Task) -> Result<Self::Output, Error>;

    /// Creates a run of the work over the roots inside the selected root folders, with the workers, limit and overwrite of the arguments.
    fn walk<'env>(&'env self, roots: &'env [&'env Self::Root], args: &'env WalkWorkArgs) -> WalkWork<'env, Self> {
        WalkWork::new(self, roots, args)
    }
}

/// File an earlier run saved for a root.
pub struct SavedFile<S> {
    /// Path relative to the root folder, with `/` separators.
    pub relative: String,
    /// Size of the file in bytes when it was saved.
    pub size: u64,
    /// What the earlier run saved for the file.
    pub data: S,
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

/// Turns the payload of a panic into an error with its message.
pub(crate) fn error_from_panic(payload: Box<dyn Any + Send>) -> Error {
    let message = match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => payload.downcast_ref::<&str>().map_or("unknown cause", |message| message).to_owned(),
    };
    format!("panicked: {message}").into()
}
