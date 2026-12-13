use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::SystemTime;

use crossbeam_channel::Sender;
use crossbeam_channel::TrySendError;
use ignore::WalkBuilder;

use crate::Task;
use crate::Work;
use crate::runs::Message;
use crate::slots::Slots;
use crate::work::Queues;

const PATH_CAPACITY: usize = 512;

/// Synology system folders that NFS shows and SMB hides, skipped in every walk.
const SYNOLOGY_FOLDERS: [&str; 3] = ["@eaDir", "#recycle", "#snapshot"];

/// What the walk of a root found: what `Work::load` got, `None` when the run overwrites, how many files it submitted, and how much of the root it listed.
pub(crate) struct Walk<L> {
    pub loaded: Option<L>,
    pub queued: usize,
    pub coverage: WalkCoverage,
}

/// How much of a root a walk listed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WalkCoverage {
    /// Every file.
    Complete,
    /// Part of the files, because entries failed or the walk stopped early.
    Partial,
}

impl WalkCoverage {
    /// Coverage of a walk from whether an entry failed and whether it stopped early.
    fn from_walk(failed: bool, stopped: bool) -> Self {
        if !failed && !stopped { WalkCoverage::Complete } else { WalkCoverage::Partial }
    }

    /// Tells whether the walk listed every file.
    pub fn complete(self) -> bool {
        self == WalkCoverage::Complete
    }
}

/// File sent to the readers, with the position of its root.
pub(crate) struct Submitted {
    /// Position of the root in the roots.
    pub root: usize,
    /// File to read.
    pub task: Task,
}

/// File read and sent to the workers, with the position of its root and its content.
pub(crate) struct ReadFile<C> {
    /// Position of the root in the roots.
    pub root: usize,
    /// File to process.
    pub task: Task,
    /// What `Work::read` got from the file.
    pub content: C,
}

/// Walk of the roots on several threads, each taking the next root and walking it alone, that submits the files that need work to the readers.
pub(crate) struct Walker<'env, W: Work> {
    pub work: &'env W,
    pub roots: &'env [&'env W::Root],
    pub selection: &'env [PathBuf],
    pub folders: &'static [&'static str],
    pub skipped_folders: &'static [&'static str],
    pub extensions: &'static [&'static str],
    pub accept: fn(&str) -> bool,
    pub threads: NonZeroUsize,
    pub overwrite: bool,
    pub remaining: AtomicUsize,
    pub closed: AtomicBool,
    pub queues: Arc<Queues>,
    pub slots: &'env Slots,
    pub tasks: Sender<Submitted>,
    pub messages: Sender<Message<W>>,
}

impl<W: Work> Walker<'_, W> {
    /// Walks the selected roots on `threads` threads, each taking the next root until the limit runs out or nobody listens, calling `root_started` and `root_walked` around the walk of each root and sending it, or calling `root_failed` when `load` failed. Each thread gives its I/O slot to the readers once it ends.
    pub fn walk_roots(&self) {
        let next = AtomicUsize::new(0);
        thread::scope(|scope| {
            for i in 0..self.threads.get() {
                thread::Builder::new()
                    .name(format!("walk-{:03}", i + 1))
                    .spawn_scoped(scope, || {
                        loop {
                            // stop
                            if self.remaining.load(Ordering::Relaxed) == 0 || self.closed.load(Ordering::Relaxed) {
                                break;
                            }
                            let root = next.fetch_add(1, Ordering::Relaxed);
                            let Some(value) = self.roots.get(root) else {
                                break;
                            };

                            // select
                            if !is_selected(self.selection, value.as_ref()) {
                                continue;
                            }

                            // load
                            let loaded = if self.overwrite {
                                None
                            } else {
                                match self.work.load(value) {
                                    Ok(loaded) => Some(loaded),
                                    Err(error) => {
                                        self.work.root_failed(value, error);
                                        continue;
                                    }
                                }
                            };

                            // walk
                            self.work.root_started(value);
                            let walk = self.walk_root(root, value, loaded);
                            self.work.root_walked(value, walk.queued);
                            if self.messages.send(Message::Walked { root, walk }).is_err() {
                                break;
                            }
                        }

                        // release
                        self.slots.give();
                    })
                    .expect("walk thread starts");
            }
        });
    }

    /// Walks one root on the calling thread, skips the files `is_processed` tells are processed, and submits the other files it takes while the limit allows; returns what `load` got, how many files it submitted and how much of the root it listed.
    fn walk_root(&self, root: usize, value: &W::Root, mut loaded: Option<W::Loaded>) -> Walk<W::Loaded> {
        // walk
        let folder = value.as_ref();
        let folders = self.folders;
        let skipped_folders = self.skipped_folders;
        let entries = WalkBuilder::new(folder)
            .standard_filters(false)
            .hidden(true)
            .filter_entry(move |found| {
                let directory = found.file_type().is_some_and(|kind| kind.is_dir());
                if directory && found.depth() > 0 && SYNOLOGY_FOLDERS.iter().chain(skipped_folders).any(|name| found.file_name().eq_ignore_ascii_case(name)) {
                    return false;
                }
                found.depth() != 1 || folders.is_empty() || (directory && folders.iter().any(|name| found.file_name().eq_ignore_ascii_case(name)))
            })
            .build();
        let mut queued = 0;
        let mut failed = false;
        let mut stopped = false;
        let mut task =
            Task { relative: String::with_capacity(PATH_CAPACITY), path: PathBuf::with_capacity(PATH_CAPACITY), size: 0, modified: SystemTime::UNIX_EPOCH, queues: Arc::clone(&self.queues) };
        for result in entries {
            // filter files
            let found = match result {
                Ok(found) => found,
                Err(error) => {
                    failed = true;
                    self.work.root_failed(value, error.into());
                    continue;
                }
            };
            if !found.file_type().is_some_and(|kind| kind.is_file()) {
                continue;
            }
            let Some(name) = found.file_name().to_str() else {
                continue;
            };
            let extension_taken = self.extensions.is_empty() || Path::new(name).extension().is_some_and(|extension| self.extensions.iter().any(|wanted| extension.eq_ignore_ascii_case(wanted)));
            if !extension_taken || !(self.accept)(name) {
                continue;
            }
            let Some(suffix) = found.path().strip_prefix(folder).ok().and_then(Path::to_str) else {
                continue;
            };

            // read file
            let read = found.metadata().and_then(|metadata| {
                task.size = metadata.len();
                task.modified = metadata.modified().map_err(|error| ignore::Error::WithPath { path: found.path().to_path_buf(), err: Box::new(ignore::Error::Io(error)) })?;
                Ok(())
            });
            if let Err(error) = read {
                failed = true;
                self.work.root_failed(value, error.into());
                continue;
            }
            task.relative.clear();
            task.relative.extend(suffix.chars().map(|character| if character == '\\' { '/' } else { character }));
            task.path.as_mut_os_string().clear();
            task.path.as_mut_os_string().push(found.path());

            // skip processed
            if self.remaining.load(Ordering::Relaxed) == 0 {
                stopped = true;
                break;
            }
            if let Some(loaded) = &mut loaded {
                match self.work.is_processed(loaded, &task) {
                    Ok(true) => {
                        self.work.file_skipped(&task);
                        continue;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        self.work.file_failed(&task, error);
                        continue;
                    }
                }
            }

            // submit
            if self.remaining.try_update(Ordering::Relaxed, Ordering::Relaxed, |left: usize| left.checked_sub(1)).is_err() {
                stopped = true;
                break;
            }
            self.queues.read.push();
            let sent = match self.tasks.try_send(Submitted { root, task: task.clone() }) {
                Ok(()) => true,
                Err(TrySendError::Full(submitted)) => {
                    self.slots.give();
                    let sent = self.tasks.send(submitted).is_ok();
                    self.slots.take();
                    sent
                }
                Err(TrySendError::Disconnected(_)) => false,
            };
            if !sent {
                self.queues.read.pop();
                self.closed.store(true, Ordering::Relaxed);
                stopped = true;
                break;
            }
            queued += 1;
        }

        // report
        Walk { loaded, queued, coverage: WalkCoverage::from_walk(failed, stopped) }
    }
}

/// Tells whether a root folder is inside one of the resolved selected folders, or whether there is no selection.
pub(crate) fn is_selected(selection: &[PathBuf], folder: &Path) -> bool {
    if selection.is_empty() {
        return true;
    }
    let folder = resolve_folder(folder);
    selection.iter().any(|selected| folder.starts_with(selected))
}

/// Folder resolved for comparing root folders: absolute, with links followed when it exists, and in lowercase.
pub(crate) fn resolve_folder(folder: &Path) -> PathBuf {
    let resolved = dunce::canonicalize(folder).unwrap_or_else(|_| folder.to_path_buf());
    PathBuf::from(resolved.to_string_lossy().to_lowercase())
}
