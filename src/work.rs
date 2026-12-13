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

/// Work done on the files of some roots: what a client loads for each root, how to tell a file already processed, how to read and process one file, and what to do as the walk goes.
pub trait Work: Sync + Sized {
    /// Root to walk, such as a platform, with the path of its folder.
    type Root: AsRef<Path> + Sync;
    /// What `load` gets for a root, such as the records an earlier run saved, checked by `is_processed` and handed back to `root_finished`.
    type Loaded: Send;
    /// What `read` gets from one file for `work`, such as its bytes.
    type Content: Send;
    /// What `work` returns for one file, such as its record.
    type Output: Send;

    /// Creates a run of the work over the roots inside the selected root folders, with the walk, read and work threads, limit and overwrite of the arguments.
    fn walk<'env>(&'env self, roots: &'env [&'env Self::Root], args: &'env WalkWorkArgs) -> WalkWork<'env, Self> {
        WalkWork::new(self, roots, args)
    }

    /// Loads on a walk thread what the client needs to tell the files of a root already processed; not called when the run overwrites.
    fn load(&self, root: &Self::Root) -> anyhow::Result<Self::Loaded>;

    /// Tells on a walk thread whether a file is already processed, so it is skipped; not called when the run overwrites.
    fn is_processed(&self, loaded: &mut Self::Loaded, task: &Task) -> anyhow::Result<bool>;

    /// Reads on a read thread the content of one file.
    fn read(&self, task: &Task) -> anyhow::Result<Self::Content>;

    /// Processes on a worker thread one file and its content into its output.
    fn work(&self, task: &Task, content: Self::Content) -> anyhow::Result<Self::Output>;

    /// Called on a walk thread when `is_processed` tells a file is already processed; does nothing by default.
    fn file_skipped(&self, _task: &Task) {}

    /// Called on a walk thread when `is_processed` failed, or on a read or worker thread when a file failed to read or process; does nothing by default.
    fn file_failed(&self, _task: &Task, _error: anyhow::Error) {}

    /// Called on a walk thread once the walk of a root starts: after `load` succeeded, or without it when the run overwrites; does nothing by default.
    fn root_started(&self, _root: &Self::Root) {}

    /// Called on a walk thread once the walk of a root ended, with how many files it submitted, before they all came back; does nothing by default.
    fn root_walked(&self, _root: &Self::Root, _queued: usize) {}

    /// Called on a walk thread when `load` failed, so the root is not walked, or an entry could not be read, so the walk is not complete; does nothing by default.
    fn root_failed(&self, _root: &Self::Root, _error: anyhow::Error) {}

    /// Called on the calling thread at each checkpoint with the outputs of a root processed since the last one; does nothing by default.
    fn root_checkpointed(&self, _root: &Self::Root, _outputs: &[Self::Output]) {}

    /// Called on the calling thread once the walk of a root ended and every file came back, with what `load` got, `None` when the run overwrites, the outputs, and whether the walk listed every file; does nothing by default.
    fn root_finished(&self, _root: &Self::Root, _loaded: Option<Self::Loaded>, _outputs: Vec<Self::Output>, _complete: bool) {}
}

/// File found by a walk: handed to the readers and then the workers, or skipped when `Work::is_processed` tells it is already processed.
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
    pub(crate) queues: Arc<Queues>,
}

impl Task {
    /// Reads the whole file.
    pub fn read(&self) -> anyhow::Result<Vec<u8>> {
        Ok(fs_err::read(&self.path)?)
    }

    /// Reads at most `len` bytes of the file from `offset`, fewer when the file ends first.
    pub fn read_range(&self, offset: u64, len: usize) -> anyhow::Result<Vec<u8>> {
        let mut content = Vec::with_capacity(len.min(self.size.saturating_sub(offset) as usize));
        let mut file = fs_err::File::open(&self.path)?;
        file.seek(SeekFrom::Start(offset))?;
        file.take(len as u64).read_to_end(&mut content)?;
        Ok(content)
    }

    /// Number of files waiting for a reader, not counting the ones being read.
    pub fn read_queued(&self) -> usize {
        self.queues.read.len()
    }

    /// Number of read files waiting for a worker, not counting the ones being processed.
    pub fn work_queued(&self) -> usize {
        self.queues.work.len()
    }
}

/// Files waiting for a reader, and read files waiting for a worker.
#[derive(Default)]
pub(crate) struct Queues {
    pub read: Queue,
    pub work: Queue,
}

/// Files submitted to a stage and not yet taken by one of its threads.
#[derive(Default)]
pub(crate) struct Queue {
    files: AtomicUsize,
}

impl Queue {
    /// Counts a file submitted to the stage.
    pub fn push(&self) {
        self.files.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a file taken by a thread of the stage, or a submission that failed.
    pub fn pop(&self) {
        self.files.fetch_sub(1, Ordering::Relaxed);
    }

    /// Number of files waiting for a thread of the stage.
    pub fn len(&self) -> usize {
        self.files.load(Ordering::Relaxed)
    }
}
