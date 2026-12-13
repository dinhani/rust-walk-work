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
use crate::slots::Slots;
use crate::walk::ReadFile;
use crate::walk::Submitted;
use crate::walk::Walker;
use crate::walk::resolve_folder;
use crate::work::Queues;

const WORK_QUEUED_PER_WORKER: usize = 4;

/// Run options. Created by `Work::walk`.
pub struct WalkWork<'env, W: Work> {
    work: &'env W,
    roots: &'env [&'env W::Root],
    args: &'env WalkWorkArgs,
    folders: &'static [&'static str],
    skipped_folders: &'static [&'static str],
    extensions: &'static [&'static str],
    accept: fn(&str) -> bool,
    checkpoint_every: Option<Duration>,
    checkpoint_files: Option<usize>,
    max_read_queued: Option<usize>,
    max_work_queued: Option<usize>,
}

impl<'env, W: Work> WalkWork<'env, W> {
    /// Creates a run with no options.
    pub(crate) fn new(work: &'env W, roots: &'env [&'env W::Root], args: &'env WalkWorkArgs) -> Self {
        WalkWork {
            work,
            roots,
            args,
            folders: &[],
            skipped_folders: &[],
            extensions: &[],
            accept: |_| true,
            checkpoint_every: None,
            checkpoint_files: None,
            max_read_queued: None,
            max_work_queued: None,
        }
    }

    /// Walks only these subfolders of each root.
    pub fn folders(self, folders: &'static [&'static str]) -> Self {
        WalkWork { folders, ..self }
    }

    /// Skips folders with these names at any depth.
    pub fn skip_folders(self, skipped_folders: &'static [&'static str]) -> Self {
        WalkWork { skipped_folders, ..self }
    }

    /// Takes only files with these extensions.
    pub fn extensions(self, extensions: &'static [&'static str]) -> Self {
        WalkWork { extensions, ..self }
    }

    /// Takes only files whose name the function accepts.
    pub fn accept(self, accept: fn(&str) -> bool) -> Self {
        WalkWork { accept, ..self }
    }

    /// Calls `root_checkpointed` at this interval.
    pub fn checkpoint_every(self, interval: Duration) -> Self {
        WalkWork { checkpoint_every: Some(interval), ..self }
    }

    /// Calls `root_checkpointed` after this many files of a root.
    pub fn checkpoint_every_files(self, count: usize) -> Self {
        WalkWork { checkpoint_files: Some(count), ..self }
    }

    /// Maximum files waiting to be read. No limit by default.
    pub fn max_read_queued(self, count: usize) -> Self {
        WalkWork { max_read_queued: Some(count), ..self }
    }

    /// Maximum read files waiting to be processed. Four per work thread by default.
    pub fn max_work_queued(self, count: usize) -> Self {
        WalkWork { max_work_queued: Some(count), ..self }
    }

    /// Runs the walk, read and work threads until every root is done.
    pub fn run(self) {
        let selection: Vec<PathBuf> = self.args.roots.iter().map(|root| resolve_folder(root)).collect();
        let queues = Arc::new(Queues::default());
        let threads_io = self.args.threads_io.get();
        let threads_walk = self.args.threads_walk.unwrap_or(NonZeroUsize::new(threads_io / 2).unwrap_or(NonZeroUsize::MIN)).min(self.args.threads_io);
        let slots = Slots::new(threads_io, threads_io - threads_walk.get());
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
                skipped_folders: self.skipped_folders,
                extensions: self.extensions,
                accept: self.accept,
                threads: threads_walk,
                overwrite: self.args.overwrite,
                remaining: AtomicUsize::new(self.args.limit.map_or(usize::MAX, NonZeroUsize::get)),
                closed: AtomicBool::new(false),
                queues: Arc::clone(&queues),
                slots: &slots,
                tasks: tasks_sender,
                messages: messages_sender.clone(),
            };
            let slots = &slots;
            thread::Builder::new().name("walk".to_owned()).spawn_scoped(scope, move || walker.walk_roots()).expect("walk thread starts");

            // read
            for i in 0..threads_io {
                let work = self.work;
                let tasks = tasks_receiver.clone();
                let files = files_sender.clone();
                let messages = messages_sender.clone();
                let queues = &queues;
                thread::Builder::new()
                    .name(format!("read-{:03}", i + 1))
                    .spawn_scoped(scope, move || {
                        for Submitted { root, task } in tasks {
                            queues.read.pop();
                            slots.take();
                            let read = work.read(&task);
                            slots.give();
                            match read {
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
                    })
                    .expect("read thread starts");
            }
            drop(files_sender);

            // work
            for i in 0..self.args.threads_work.get() {
                let work = self.work;
                let files = files_receiver.clone();
                let messages = messages_sender.clone();
                let queues = &queues;
                thread::Builder::new()
                    .name(format!("work-{:03}", i + 1))
                    .spawn_scoped(scope, move || {
                        for ReadFile { root, task, content } in files {
                            queues.work.pop();
                            let processed = work.work(&task, content);
                            let message = match processed {
                                Ok(output) => Message::Processed { root, output },
                                Err(error) => {
                                    work.file_failed(&task, error);
                                    Message::Failed { root }
                                }
                            };
                            if messages.send(message).is_err() {
                                return;
                            }
                        }
                    })
                    .expect("work thread starts");
            }

            // collect
            drop(messages_sender);
            Runs::new(self.work, self.roots).collect(&messages_receiver, &Checkpoints { every: self.checkpoint_every, files: self.checkpoint_files });
        });
    }
}
