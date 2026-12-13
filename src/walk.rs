use std::ffi::OsStr;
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
#[cfg(feature = "nfs")]
use crate::nfs::NfsMounts;
#[cfg(feature = "nfs")]
use crate::nfs::NfsUrl;
use crate::runs::Message;
use crate::slots::Slots;
use crate::tracking::Tracking;
use crate::work::Queues;

pub(crate) const PATH_CAPACITY: usize = 512;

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
    pub fn from_walk(failed: bool, stopped: bool) -> Self {
        if !failed && !stopped { WalkCoverage::Complete } else { WalkCoverage::Partial }
    }

    /// Tells whether the walk did not list every file.
    pub fn partial(self) -> bool {
        self == WalkCoverage::Partial
    }
}

/// Folders and files a walk takes: the root subfolders it walks, the folders it skips, and the extensions and names of the files it takes.
#[derive(Clone, Copy)]
pub(crate) struct Filter {
    pub folders: &'static [&'static str],
    pub skipped_folders: &'static [&'static str],
    pub extensions: &'static [&'static str],
    pub accept: fn(&str) -> bool,
}

impl Filter {
    /// Tells whether the walk enters a folder at this depth, the root being at 0.
    pub fn takes_folder(&self, name: &OsStr, depth: usize) -> bool {
        if depth == 0 {
            return true;
        }
        if self.skipped_folders.iter().any(|skipped| name.eq_ignore_ascii_case(skipped)) {
            return false;
        }
        depth != 1 || self.folders.is_empty() || self.folders.iter().any(|folder| name.eq_ignore_ascii_case(folder))
    }

    /// Tells whether the walk takes a file at this depth, the root being at 0.
    pub fn takes_file(&self, name: &str, depth: usize) -> bool {
        if depth == 1 && !self.folders.is_empty() {
            return false;
        }
        let extension_taken = self.extensions.is_empty() || Path::new(name).extension().is_some_and(|extension| self.extensions.iter().any(|wanted| extension.eq_ignore_ascii_case(wanted)));
        extension_taken && (self.accept)(name)
    }
}

/// What the walk did with a file it took.
pub(crate) enum Submission {
    /// Skipped, because a record of it with the same size was loaded.
    Skipped,
    /// Sent to the readers.
    Queued,
    /// Not sent, because the limit ran out or nobody listens: the walk stops.
    Stopped,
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
    pub filter: Filter,
    pub threads: NonZeroUsize,
    pub overwrite: bool,
    pub remaining: AtomicUsize,
    pub closed: AtomicBool,
    pub queues: Arc<Queues>,
    pub slots: &'env Slots,
    pub tasks: Sender<Submitted>,
    pub messages: Sender<Message<W>>,
    #[cfg(feature = "nfs")]
    pub nfs: NfsMounts,
}

impl<W: Work> Walker<'_, W> {
    /// Walks the selected roots on `threads` threads, each taking the next root until the limit runs out or nobody listens, sending the walk of each root, or calling `root_failed` when its records could not be loaded. Each thread gives its I/O slot to the readers once it ends.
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
                            if !self.selection.is_empty() {
                                let folder = resolve_folder(value.as_ref());
                                if !self.selection.iter().any(|selected| folder.starts_with(selected)) {
                                    continue;
                                }
                            }

                            // load
                            let tracking = match self.work.load(value) {
                                Ok(records) => Tracking::<W>::from_records(records, self.overwrite),
                                Err(error) => {
                                    self.work.root_failed(value, error);
                                    continue;
                                }
                            };

                            // walk
                            let walk = self.walk_root(root, value, tracking);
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

    /// Walks one root on the calling thread, from disk or over NFS when its folder is an `nfs://` URL, skips the files with a record of the same size, and submits the other files it takes while the limit allows; returns the records to keep, how many it removed and how many it submitted.
    fn walk_root(&self, root: usize, value: &W::Root, tracking: Tracking<W>) -> Walk<W::Record> {
        // nfs
        let folder = value.as_ref();
        #[cfg(feature = "nfs")]
        if let Some(url) = folder.to_str().filter(|text| NfsUrl::is_url(text)) {
            return self.walk_nfs_root(root, value, url, tracking);
        }

        // walk
        let filter = self.filter;
        let entries = WalkBuilder::new(folder)
            .standard_filters(false)
            .hidden(true)
            .filter_entry(move |found| !found.file_type().is_some_and(|kind| kind.is_dir()) || filter.takes_folder(found.file_name(), found.depth()))
            .build();
        let mut queued = 0;
        let mut failed = false;
        let mut stopped = false;
        let mut task = Task {
            relative: String::with_capacity(PATH_CAPACITY),
            path: PathBuf::with_capacity(PATH_CAPACITY),
            size: 0,
            modified: SystemTime::UNIX_EPOCH,
            queues: Arc::clone(&self.queues),
            #[cfg(feature = "nfs")]
            nfs: None,
        };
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
            if !self.filter.takes_file(name, found.depth()) {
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

            // submit
            match self.submit(root, &task, &tracking) {
                Submission::Skipped => {}
                Submission::Queued => queued += 1,
                Submission::Stopped => {
                    stopped = true;
                    break;
                }
            }
        }

        // report
        tracking.into_walk(queued, WalkCoverage::from_walk(failed, stopped))
    }

    /// Skips a file with a record of the same size, or sends it to the readers while the limit allows, lending the I/O thread to the readers while the read queue is full.
    pub(crate) fn submit(&self, root: usize, task: &Task, tracking: &Tracking<W>) -> Submission {
        // skip done
        if tracking.mark_unchanged(&task.relative, task.size) {
            self.work.file_skipped(task);
            return Submission::Skipped;
        }

        // limit
        if self.remaining.try_update(Ordering::Relaxed, Ordering::Relaxed, |left: usize| left.checked_sub(1)).is_err() {
            return Submission::Stopped;
        }

        // send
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
            return Submission::Stopped;
        }
        tracking.mark_replaced(&task.relative);
        Submission::Queued
    }
}

/// Folder resolved for comparing root folders: absolute, with links followed when it exists, and in lowercase; an `nfs://` URL is only normalized.
pub(crate) fn resolve_folder(folder: &Path) -> PathBuf {
    #[cfg(feature = "nfs")]
    if let Some(text) = folder.to_str().filter(|text| NfsUrl::is_url(text)) {
        let normalized = NfsUrl::parse(text).map_or_else(|_| text.to_owned(), |url| url.to_string());
        return PathBuf::from(normalized.to_lowercase());
    }
    let resolved = dunce::canonicalize(folder).unwrap_or_else(|_| folder.to_path_buf());
    PathBuf::from(resolved.to_string_lossy().to_lowercase())
}
