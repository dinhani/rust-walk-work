use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use crate::WalkWork;
use crate::WalkWorkArgs;

/// Work the run does on the files of each root.
pub trait Work: Sync + Sized {
    /// Root to walk.
    type Root: AsRef<Path> + Sync;
    /// Return of `load`.
    type Loaded: Send;
    /// Return of `read`.
    type Content: Send;
    /// Return of `work`.
    type Output: Send;

    /// Creates a run over the roots.
    fn walk<'env>(&'env self, roots: &'env [&'env Self::Root], args: &'env WalkWorkArgs) -> WalkWork<'env, Self> {
        WalkWork::new(self, roots, args)
    }

    /// Loads the state of a root. Not called with overwrite.
    fn load(&self, root: &Self::Root) -> anyhow::Result<Self::Loaded>;

    /// Returns whether a file is already processed. Not called with overwrite.
    fn is_processed(&self, loaded: &mut Self::Loaded, task: &Task) -> anyhow::Result<bool>;

    /// Reads a file.
    fn read(&self, task: &Task) -> anyhow::Result<Self::Content>;

    /// Processes a file.
    fn work(&self, task: &Task, content: Self::Content) -> anyhow::Result<Self::Output>;

    /// Called when `is_processed` skips a file.
    fn file_skipped(&self, _task: &Task) {}

    /// Called when `is_processed`, `read` or `work` fails for a file.
    fn file_failed(&self, _task: &Task, _error: anyhow::Error) {}

    /// Called when the walk of a root starts.
    fn root_started(&self, _root: &Self::Root) {}

    /// Called when the walk of a root ends, with the number of files queued.
    fn root_walked(&self, _root: &Self::Root, _queued: usize) {}

    /// Called when `load` fails or the walk hits an error.
    fn root_failed(&self, _root: &Self::Root, _error: anyhow::Error) {}

    /// Called at each checkpoint with the outputs of a root since the last one.
    fn root_checkpointed(&self, _root: &Self::Root, _outputs: &[Self::Output]) {}

    /// Called when all files of a root are done.
    fn root_finished(&self, _root: &Self::Root, _loaded: Option<Self::Loaded>, _outputs: Vec<Self::Output>, _complete: bool) {}
}

/// File found by the walk.
#[derive(Clone)]
pub struct Task {
    /// Path from the root, with `/`.
    pub relative: String,
    /// Full path.
    pub path: PathBuf,
    /// Size in bytes.
    pub size: u64,
    /// Last modified time.
    pub modified: SystemTime,
    pub(crate) queues: Arc<Queues>,
}

impl Task {
    /// Reads the file.
    pub fn read(&self) -> anyhow::Result<Vec<u8>> {
        Ok(fs_err::read(&self.path)?)
    }

    /// Reads up to `len` bytes from `offset`.
    pub fn read_range(&self, offset: u64, len: usize) -> anyhow::Result<Vec<u8>> {
        let mut content = Vec::with_capacity(len.min(self.size.saturating_sub(offset) as usize));
        let mut file = fs_err::File::open(&self.path)?;
        file.seek(SeekFrom::Start(offset))?;
        file.take(len as u64).read_to_end(&mut content)?;
        Ok(content)
    }

    /// Files waiting to be read.
    pub fn read_queued(&self) -> usize {
        self.queues.read.len()
    }

    /// Read files waiting to be processed.
    pub fn work_queued(&self) -> usize {
        self.queues.work.len()
    }
}

/// Read and work queue sizes.
#[derive(Default)]
pub(crate) struct Queues {
    pub read: Queue,
    pub work: Queue,
}

/// Queue size of a stage.
#[derive(Default)]
pub(crate) struct Queue {
    files: AtomicUsize,
}

impl Queue {
    /// Adds a file.
    pub fn push(&self) {
        self.files.fetch_add(1, Ordering::Relaxed);
    }

    /// Removes a file.
    pub fn pop(&self) {
        self.files.fetch_sub(1, Ordering::Relaxed);
    }

    /// Files in the queue.
    pub fn len(&self) -> usize {
        self.files.load(Ordering::Relaxed)
    }
}
