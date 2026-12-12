use std::ffi::OsStr;
use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use crossbeam_channel::Sender;
use ignore::DirEntry;
use ignore::WalkBuilder;
use ignore::WalkState;

use crate::Event;
use crate::Task;
use crate::Work;
use crate::tracking::Tracking;
use crate::work::Queue;

const PATH_CAPACITY: usize = 512;

/// Folders of a root that a walk goes into.
#[derive(Clone, Copy)]
pub enum Folders {
    /// Every folder.
    All,
    /// Only the subfolders of the root with one of these names, case ignored, and everything inside them.
    Named(&'static [&'static str]),
}

impl Folders {
    /// Tells whether a walk goes into a folder or takes a file: with named folders, only what is inside them.
    fn includes(self, entry: &DirEntry) -> bool {
        match self {
            Folders::All => true,
            Folders::Named(names) => entry.depth() != 1 || (entry.file_type().is_some_and(|kind| kind.is_dir()) && names.iter().any(|name| entry.file_name().eq_ignore_ascii_case(name))),
        }
    }
}

/// What the walk of a root found, from the files an earlier run saved.
pub struct Walk<S> {
    /// Files submitted to the workers.
    pub queued: usize,
    /// Saved files the walk did not find, removed because it listed every file.
    pub removed: usize,
    /// Saved files the walk did not find, kept because it did not list every file.
    pub kept_missing: usize,
    /// Saved files to keep, with their path relative to the root, size and saved data.
    pub kept: Vec<(String, u64, S)>,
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
    /// Coverage of a walk from its failed entries and whether it stopped early.
    fn from_walk(failures: u64, stopped: bool) -> Self {
        if failures == 0 && !stopped { WalkCoverage::Complete } else { WalkCoverage::Partial }
    }

    /// Tells whether the walk did not list every file.
    pub fn partial(self) -> bool {
        self == WalkCoverage::Partial
    }
}

/// Tells whether a file name ends with one of the extensions, case ignored.
pub fn has_extension(file_name: &OsStr, extensions: &[&str]) -> bool {
    Path::new(file_name).extension().is_some_and(|extension| extensions.iter().any(|wanted| extension.eq_ignore_ascii_case(wanted)))
}

/// File sent to the workers, with the position of its root.
pub(crate) struct Submitted {
    /// Position of the root in the roots.
    pub root: usize,
    /// File to process.
    pub task: Task,
}

/// Thread that walks the roots one after the other and submits the files that need work to the workers.
pub(crate) struct Walker<'env, W: Work> {
    pub work: &'env W,
    pub roots: &'env [W::Root],
    pub folders: Folders,
    pub threads: NonZeroUsize,
    pub overwrite: bool,
    pub remaining: AtomicUsize,
    pub closed: AtomicBool,
    pub queue: Arc<Queue>,
    pub tasks: Sender<Submitted>,
    pub events: Sender<Event<W>>,
}

impl<W: Work> Walker<'_, W> {
    /// Walks each root until the limit runs out or nobody listens, sending `Walked` or `WalkFailed` for each one.
    pub fn walk_roots(&self) {
        for (root, value) in self.roots.iter().enumerate() {
            // stop
            if self.remaining.load(Ordering::Relaxed) == 0 || self.closed.load(Ordering::Relaxed) {
                return;
            }

            // load
            let tracking = match self.work.load(value) {
                Ok(saved) => Tracking::from_saved(saved, self.overwrite),
                Err(error) => {
                    if self.events.send(Event::WalkFailed { root, error }).is_err() {
                        return;
                    }
                    continue;
                }
            };

            // walk
            let (queued, coverage) = self.walk_root(root, &self.work.folder(value), &tracking);
            if self.events.send(Event::Walked { root, walk: tracking.into_walk(queued, coverage) }).is_err() {
                return;
            }
        }
    }

    /// Walks one root in parallel, skips the saved files with the same size, and submits the other accepted files while the limit allows; returns how many it submitted and how much of the root it listed.
    fn walk_root(&self, root: usize, folder: &Path, tracking: &Tracking<W::Saved>) -> (usize, WalkCoverage) {
        // walk
        let (queued, failures, stopped) = (AtomicUsize::new(0), AtomicU64::new(0), AtomicBool::new(false));
        WalkBuilder::new(folder).standard_filters(false).hidden(true).threads(self.threads.get()).build_parallel().run(|| {
            let (queued, failures, stopped) = (&queued, &failures, &stopped);
            let mut task =
                Task { relative: String::with_capacity(PATH_CAPACITY), path: PathBuf::with_capacity(PATH_CAPACITY), size: 0, modified: SystemTime::UNIX_EPOCH, queue: Arc::clone(&self.queue) };
            Box::new(move |result| {
                // filter files
                let found = match result {
                    Ok(found) => found,
                    Err(error) => {
                        failures.fetch_add(1, Ordering::Relaxed);
                        return if self.events.send(Event::EntryFailed { root, error }).is_ok() { WalkState::Continue } else { WalkState::Quit };
                    }
                };
                let directory = found.file_type().is_some_and(|kind| kind.is_dir());
                if !self.folders.includes(&found) {
                    return if directory { WalkState::Skip } else { WalkState::Continue };
                }
                if directory || !found.file_type().is_some_and(|kind| kind.is_file()) || !self.work.accept(found.file_name()) {
                    return WalkState::Continue;
                }
                let Some(suffix) = found.path().strip_prefix(folder).ok().and_then(Path::to_str) else {
                    return WalkState::Continue;
                };

                // read file
                let read = found.metadata().and_then(|metadata| {
                    Ok((metadata.len(), metadata.modified().map_err(|error| ignore::Error::WithPath { path: found.path().to_path_buf(), err: Box::new(ignore::Error::Io(error)) })?))
                });
                let (size, modified) = match read {
                    Ok(read) => read,
                    Err(error) => {
                        failures.fetch_add(1, Ordering::Relaxed);
                        return if self.events.send(Event::EntryFailed { root, error }).is_ok() { WalkState::Continue } else { WalkState::Quit };
                    }
                };
                task.relative.clear();
                task.relative.extend(suffix.chars().map(|character| if character == '\\' { '/' } else { character }));
                task.path.as_mut_os_string().clear();
                task.path.as_mut_os_string().push(found.path());
                task.size = size;
                task.modified = modified;

                // skip saved
                if tracking.mark_found(&task.relative, size) {
                    return if self.events.send(Event::Skipped { root, task: task.clone() }).is_ok() { WalkState::Continue } else { WalkState::Quit };
                }

                // submit
                if self.remaining.try_update(Ordering::Relaxed, Ordering::Relaxed, |left: usize| left.checked_sub(1)).is_err() {
                    stopped.store(true, Ordering::Relaxed);
                    return WalkState::Quit;
                }
                self.queue.push();
                if self.tasks.send(Submitted { root, task: task.clone() }).is_err() {
                    self.queue.pop();
                    self.closed.store(true, Ordering::Relaxed);
                    stopped.store(true, Ordering::Relaxed);
                    return WalkState::Quit;
                }
                queued.fetch_add(1, Ordering::Relaxed);
                WalkState::Continue
            })
        });

        // report
        (queued.into_inner(), WalkCoverage::from_walk(failures.into_inner(), stopped.into_inner()))
    }
}
