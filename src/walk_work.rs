use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::thread;
use std::time::Duration;

use crate::WalkWorkArgs;
use crate::Work;
#[cfg(feature = "nfs")]
use crate::nfs::NfsMounts;
use crate::runs::Checkpoints;
use crate::runs::Message;
use crate::runs::Runs;
use crate::slots::Slots;
use crate::walk::Filter;
use crate::walk::ReadFile;
use crate::walk::Submitted;
use crate::walk::Walker;
use crate::walk::resolve_folder;
use crate::work::Queues;

const WORK_QUEUED_PER_WORKER: usize = 4;

/// Settings of a run, created by `Work::walk`: I/O threads shared by the walk, that lists the files of each selected root and submits the ones that need work, and the readers that read them; worker threads that process them; and the calling thread that hands the records back.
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
    /// Creates a run of the work over the roots with the arguments, walking every folder and taking every file.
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

    /// Walks only the subfolders of each root with these names, case ignored, and everything inside them.
    pub fn folders(self, folders: &'static [&'static str]) -> Self {
        WalkWork { folders, ..self }
    }

    /// Skips the folders with these names at any depth, case ignored, and everything inside them.
    pub fn skip_folders(self, skipped_folders: &'static [&'static str]) -> Self {
        WalkWork { skipped_folders, ..self }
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

    /// Holds at most this many files waiting for a reader: the walk waits while the queue is full, and lends its I/O threads to the readers meanwhile. Without it the queue has no limit.
    pub fn max_read_queued(self, count: usize) -> Self {
        WalkWork { max_read_queued: Some(count), ..self }
    }

    /// Holds at most this many read files waiting for a worker: the readers wait while the queue is full. Without it the queue holds four files per work thread.
    pub fn max_work_queued(self, count: usize) -> Self {
        WalkWork { max_work_queued: Some(count), ..self }
    }

    /// Runs the walk, the readers and the workers on their own threads and hands the records back on the calling thread, until every root ends. The walk takes `threads_walk` I/O threads, half without it, and the readers the rest; a walk thread waiting on a full read queue lends its thread to the readers, and each walk thread gives its I/O thread to the readers once it runs out of roots.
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
                filter: Filter { folders: self.folders, skipped_folders: self.skipped_folders, extensions: self.extensions, accept: self.accept },
                threads: threads_walk,
                overwrite: self.args.overwrite,
                remaining: AtomicUsize::new(self.args.limit.map_or(usize::MAX, NonZeroUsize::get)),
                closed: AtomicBool::new(false),
                queues: Arc::clone(&queues),
                slots: &slots,
                tasks: tasks_sender,
                messages: messages_sender.clone(),
                #[cfg(feature = "nfs")]
                nfs: NfsMounts::default(),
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
                    })
                    .expect("work thread starts");
            }

            // collect
            drop(messages_sender);
            Runs::new(self.work, self.roots).collect(&messages_receiver, &Checkpoints { every: self.checkpoint_every, files: self.checkpoint_files });
        });
    }
}
