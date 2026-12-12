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
use crate::walk::ReadFile;
use crate::walk::Submitted;
use crate::walk::Walker;
use crate::walk::resolve_folder;
use crate::work::Queues;

const WORK_QUEUED_PER_WORKER: usize = 2;

/// Settings of a run, created by `Work::walk`: walk threads that list the files of each selected root and submit the ones that need work, read threads that read them, worker threads that process them, and the calling thread that hands the records back.
pub struct WalkWork<'env, W: Work> {
    work: &'env W,
    roots: &'env [&'env W::Root],
    args: &'env WalkWorkArgs,
    folders: &'static [&'static str],
    extensions: &'static [&'static str],
    accept: fn(&str) -> bool,
    checkpoint_every: Option<Duration>,
    checkpoint_files: Option<usize>,
    max_read_queued: Option<usize>,
    max_work_queued: Option<usize>,
}

impl<'env, W: Work> WalkWork<'env, W> {
    /// Creates a run of the work over the roots with the arguments, walking every folder and taking every file.
    pub(crate) fn new(work: &'env W, roots: &'env [&'env W::Root], args: &'env WalkWorkArgs) -> Self {
        WalkWork { work, roots, args, folders: &[], extensions: &[], accept: |_| true, checkpoint_every: None, checkpoint_files: None, max_read_queued: None, max_work_queued: None }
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

    /// Calls `Work::root_checkpointed` at this interval.
    pub fn checkpoint_every(self, interval: Duration) -> Self {
        WalkWork { checkpoint_every: Some(interval), ..self }
    }

    /// Calls `Work::root_checkpointed` for a root once this many of its files were processed since its last checkpoint.
    pub fn checkpoint_every_files(self, count: usize) -> Self {
        WalkWork { checkpoint_files: Some(count), ..self }
    }

    /// Holds at most this many files waiting for a reader: the walk waits while the queue is full. Without it the queue has no limit.
    pub fn max_read_queued(self, count: usize) -> Self {
        WalkWork { max_read_queued: Some(count), ..self }
    }

    /// Holds at most this many read files waiting for a worker: the readers wait while the queue is full. Without it the queue holds two files per work thread.
    pub fn max_work_queued(self, count: usize) -> Self {
        WalkWork { max_work_queued: Some(count), ..self }
    }

    /// Runs the walk, the readers and the workers on their own threads and hands the records back on the calling thread, until every root ends.
    pub fn run(self) {
        let selection: Vec<PathBuf> = self.args.roots.iter().map(|root| resolve_folder(root)).collect();
        let queues = Arc::new(Queues::default());
        thread::scope(|scope| {
            // channels
            let (tasks_sender, tasks_receiver) = match self.max_read_queued {
                Some(count) => crossbeam_channel::bounded(count),
                None => crossbeam_channel::unbounded(),
            };
            let (files_sender, files_receiver) = crossbeam_channel::bounded(self.max_work_queued.unwrap_or(self.args.threads_work.get() * WORK_QUEUED_PER_WORKER));
            let (messages_sender, messages_receiver) = crossbeam_channel::unbounded();

            // walk
            let walker = Walker {
                work: self.work,
                roots: self.roots,
                selection: &selection,
                folders: self.folders,
                extensions: self.extensions,
                accept: self.accept,
                threads: self.args.threads_walk,
                overwrite: self.args.overwrite,
                remaining: AtomicUsize::new(self.args.limit.map_or(usize::MAX, NonZeroUsize::get)),
                closed: AtomicBool::new(false),
                queues: Arc::clone(&queues),
                tasks: tasks_sender,
                messages: messages_sender.clone(),
            };
            scope.spawn(move || walker.walk_roots());

            // read
            for _ in 0..self.args.threads_read.get() {
                let work = self.work;
                let tasks = tasks_receiver.clone();
                let files = files_sender.clone();
                let messages = messages_sender.clone();
                let queues = &queues;
                scope.spawn(move || {
                    for Submitted { root, task } in tasks {
                        queues.read.pop();
                        match work.read(&task) {
                            Ok(content) => {
                                queues.work.push();
                                if files.send(ReadFile { root, task, content }).is_err() {
                                    queues.work.pop();
                                    return;
                                }
                            }
                            Err(error) => {
                                work.file_failed(&task, error);
                                if messages.send(Message::Failed { root }).is_err() {
                                    return;
                                }
                            }
                        }
                    }
                });
            }
            drop(files_sender);

            // work
            for _ in 0..self.args.threads_work.get() {
                let work = self.work;
                let files = files_receiver.clone();
                let messages = messages_sender.clone();
                let queues = &queues;
                scope.spawn(move || {
                    for ReadFile { root, task, content } in files {
                        queues.work.pop();
                        let processed = work.work(&task, content);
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
