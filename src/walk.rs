use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use crossbeam_channel::Sender;
use crossbeam_channel::TrySendError;
use ignore::WalkBuilder;
use ignore::WalkState;

use crate::Task;
use crate::Work;
use crate::runs::Message;
use crate::slots::Slots;
use crate::tracking::Tracking;
use crate::work::Queues;

const PATH_CAPACITY: usize = 512;

/// What the walk of a root found: the records to keep, how many missing files it removed, and how many files it submitted.
pub(crate) struct Walk<R> {
    pub kept: Vec<R>,
    pub removed: usize,
    pub queued: usize,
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

    /// Tells whether the walk did not list every file.
    pub fn partial(self) -> bool {
        self == WalkCoverage::Partial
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

/// Walk of the roots one after the other, each on several threads, that submits the files that need work to the readers.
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
    /// Walks each selected root until the limit runs out or nobody listens, sending its walk, or calling `root_failed` when its records could not be loaded.
    pub fn walk_roots(&self) {
        for (root, value) in self.roots.iter().enumerate() {
            // stop
            if self.remaining.load(Ordering::Relaxed) == 0 || self.closed.load(Ordering::Relaxed) {
                return;
            }

            // select
            if !self.selection.is_empty() && !self.selection.iter().any(|selected| resolve_folder(value.as_ref()).starts_with(selected)) {
                continue;
            }

            // load
            let tracking = match self.work.load(value) {
                Ok(records) => Tracking::from_records::<W>(records, self.overwrite),
                Err(error) => {
                    self.work.root_failed(value, error);
                    continue;
                }
            };

            // walk
            let walk = self.walk_root(root, value, tracking);
            if self.messages.send(Message::Walked { root, walk }).is_err() {
                return;
            }
        }
    }

    /// Walks one root in parallel, skips the files with a record of the same size, and submits the other files it takes while the limit allows; returns the records to keep, how many it removed and how many it submitted.
    fn walk_root(&self, root: usize, value: &W::Root, tracking: Tracking<W::Record>) -> Walk<W::Record> {
        // walk
        let folder = value.as_ref();
        let queued = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let stopped = AtomicBool::new(false);
        WalkBuilder::new(folder).standard_filters(false).hidden(true).threads(self.threads.get()).build_parallel().run(|| {
            let queued = &queued;
            let failed = &failed;
            let stopped = &stopped;
            let tracking = &tracking;
            let mut task =
                Task { relative: String::with_capacity(PATH_CAPACITY), path: PathBuf::with_capacity(PATH_CAPACITY), size: 0, modified: SystemTime::UNIX_EPOCH, queues: Arc::clone(&self.queues) };
            Box::new(move |result| {
                // filter files
                let found = match result {
                    Ok(found) => found,
                    Err(error) => {
                        failed.store(true, Ordering::Relaxed);
                        self.work.root_failed(value, error.into());
                        return WalkState::Continue;
                    }
                };
                let directory = found.file_type().is_some_and(|kind| kind.is_dir());
                if directory && found.depth() > 0 && self.skipped_folders.iter().any(|name| found.file_name().eq_ignore_ascii_case(name)) {
                    return WalkState::Skip;
                }
                if found.depth() == 1 && !self.folders.is_empty() && !(directory && self.folders.iter().any(|name| found.file_name().eq_ignore_ascii_case(name))) {
                    return if directory { WalkState::Skip } else { WalkState::Continue };
                }
                if directory || !found.file_type().is_some_and(|kind| kind.is_file()) {
                    return WalkState::Continue;
                }
                let Some(name) = found.file_name().to_str() else {
                    return WalkState::Continue;
                };
                let extension_taken = self.extensions.is_empty() || Path::new(name).extension().is_some_and(|extension| self.extensions.iter().any(|wanted| extension.eq_ignore_ascii_case(wanted)));
                if !extension_taken || !(self.accept)(name) {
                    return WalkState::Continue;
                }
                let Some(suffix) = found.path().strip_prefix(folder).ok().and_then(Path::to_str) else {
                    return WalkState::Continue;
                };

                // read file
                let read = found.metadata().and_then(|metadata| {
                    task.size = metadata.len();
                    task.modified = metadata.modified().map_err(|error| ignore::Error::WithPath { path: found.path().to_path_buf(), err: Box::new(ignore::Error::Io(error)) })?;
                    Ok(())
                });
                if let Err(error) = read {
                    failed.store(true, Ordering::Relaxed);
                    self.work.root_failed(value, error.into());
                    return WalkState::Continue;
                }
                task.relative.clear();
                task.relative.extend(suffix.chars().map(|character| if character == '\\' { '/' } else { character }));
                task.path.as_mut_os_string().clear();
                task.path.as_mut_os_string().push(found.path());

                // skip done
                if tracking.mark_unchanged(&task.relative, task.size) {
                    self.work.file_skipped(&task);
                    return WalkState::Continue;
                }

                // submit
                if self.remaining.try_update(Ordering::Relaxed, Ordering::Relaxed, |left: usize| left.checked_sub(1)).is_err() {
                    stopped.store(true, Ordering::Relaxed);
                    return WalkState::Quit;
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
                    stopped.store(true, Ordering::Relaxed);
                    return WalkState::Quit;
                }
                tracking.mark_replaced(&task.relative);
                queued.fetch_add(1, Ordering::Relaxed);
                WalkState::Continue
            })
        });

        // report
        tracking.into_walk(queued.into_inner(), WalkCoverage::from_walk(failed.into_inner(), stopped.into_inner()))
    }
}

/// Folder resolved for comparing root folders: absolute, with links followed when it exists, and in lowercase.
pub(crate) fn resolve_folder(folder: &Path) -> PathBuf {
    let resolved = dunce::canonicalize(folder).unwrap_or_else(|_| folder.to_path_buf());
    PathBuf::from(resolved.to_string_lossy().to_lowercase())
}
