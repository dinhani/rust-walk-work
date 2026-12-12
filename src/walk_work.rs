use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::thread;
use std::time::Duration;

use crate::WalkWorkArgs;
use crate::Work;
use crate::runs::Checkpoints;
use crate::runs::Message;
use crate::runs::Runs;
use crate::walk::Submitted;
use crate::walk::Walker;
use crate::walk::resolve_folder;
use crate::work::Pending;

/// Settings of a run, created by `Work::walk`: walk threads that list the files of each selected root and submit the ones that need work, worker threads that process them, and the calling thread that hands the records back.
pub struct WalkWork<'env, W: Work> {
    work: &'env W,
    roots: &'env [&'env W::Root],
    args: &'env WalkWorkArgs,
    folders: &'static [&'static str],
    extensions: &'static [&'static str],
    accept: fn(&str) -> bool,
    checkpoint_every: Option<Duration>,
    checkpoint_files: Option<usize>,
    max_queued: Option<usize>,
    walk_threads: Option<usize>,
}

impl<'env, W: Work> WalkWork<'env, W> {
    /// Creates a run of the work over the roots with the arguments, walking every folder and taking every file.
    pub(crate) fn new(work: &'env W, roots: &'env [&'env W::Root], args: &'env WalkWorkArgs) -> Self {
        WalkWork { work, roots, args, folders: &[], extensions: &[], accept: |_| true, checkpoint_every: None, checkpoint_files: None, max_queued: None, walk_threads: None }
    }

    /// Walks only the subfolders of each root with these names, case ignored, and everything inside them.
    pub fn folders(self, folders: &'static [&'static str]) -> Self {
        WalkWork { folders, ..self }
    }

    /// Takes only the files with these extensions, case ignored.
    pub fn extensions(self, extensions: &'static [&'static str]) -> Self {
        WalkWork { extensions, ..self }
    }

    /// Takes only the files whose name the function accepts.
    pub fn accept(self, accept: fn(&str) -> bool) -> Self {
        WalkWork { accept, ..self }
    }

    /// Calls `Work::checkpoint` at this interval.
    pub fn checkpoint_every(self, interval: Duration) -> Self {
        WalkWork { checkpoint_every: Some(interval), ..self }
    }

    /// Calls `Work::checkpoint` for a root once this many of its files were processed since its last checkpoint.
    pub fn checkpoint_every_files(self, count: usize) -> Self {
        WalkWork { checkpoint_files: Some(count), ..self }
    }

    /// Holds at most this many files waiting for a worker: the walk waits while the queue is full. Without it the queue has no limit.
    pub fn max_queued(self, count: usize) -> Self {
        WalkWork { max_queued: Some(count), ..self }
    }

    /// Lists the files of a root with this many threads. Without it the walk uses as many threads as the workers.
    pub fn walk_threads(self, count: usize) -> Self {
        WalkWork { walk_threads: Some(count), ..self }
    }

    /// Runs the walk and the workers on their own threads and hands the records back on the calling thread, until every root ends.
    pub fn run(self) {
        let selection: Vec<PathBuf> = self.args.roots.iter().map(|root| resolve_folder(root)).collect();
        thread::scope(|scope| {
            // channels
            let (tasks_sender, tasks_receiver) = match self.max_queued {
                Some(count) => crossbeam_channel::bounded(count),
                None => crossbeam_channel::unbounded(),
            };
            let (messages_sender, messages_receiver) = crossbeam_channel::unbounded();

            // walk
            let walker = Walker {
                work: self.work,
                roots: self.roots,
                selection: &selection,
                folders: self.folders,
                extensions: self.extensions,
                accept: self.accept,
                threads: self.walk_threads.unwrap_or(self.args.parallel.get()),
                overwrite: self.args.overwrite,
                remaining: AtomicUsize::new(self.args.limit.map_or(usize::MAX, NonZeroUsize::get)),
                closed: AtomicBool::new(false),
                pending: Arc::new(Pending::default()),
                tasks: tasks_sender,
                messages: messages_sender.clone(),
            };
            scope.spawn(move || walker.walk_roots());

            // work
            for _ in 0..self.args.parallel.get() {
                let work = self.work;
                let tasks = tasks_receiver.clone();
                let messages = messages_sender.clone();
                scope.spawn(move || {
                    for Submitted { root, task } in tasks {
                        let processed = work.process(&task);
                        task.pending.remove();
                        let message = match processed {
                            Ok(record) => Message::Processed { root, record },
                            Err(error) => {
                                work.file_failed(&task, error);
                                Message::Failed { root }
                            }
                        };
                        if messages.send(message).is_err() {
                            return;
                        }
                    }
                });
            }

            // collect
            drop(messages_sender);
            Runs::new(self.work, self.roots).collect(&messages_receiver, &Checkpoints { every: self.checkpoint_every, files: self.checkpoint_files });
        });
    }
}
