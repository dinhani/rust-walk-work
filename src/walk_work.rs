use std::num::NonZeroUsize;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::thread::Scope;
use std::time::Duration;

use crate::Event;
use crate::Files;
use crate::Folders;
use crate::Work;
use crate::events::Events;
use crate::events::Message;
use crate::walk::Submitted;
use crate::walk::Walker;
use crate::work::Queue;
use crate::work::error_from_panic;

/// Settings of a run: one walker thread that submits the files of each root that need work, and worker threads that process them.
pub struct WalkWork<'env, W: Work> {
    work: &'env W,
    roots: &'env [&'env W::Root],
    selection: &'env [PathBuf],
    workers: NonZeroUsize,
    folders: Folders,
    files: Files,
    overwrite: bool,
    limit: Option<NonZeroUsize>,
    tick_every: Option<Duration>,
}

impl<'env, W: Work> WalkWork<'env, W> {
    /// Creates a run of the work over the roots with this many worker threads, and as many threads walking each root.
    pub fn new(work: &'env W, roots: &'env [&'env W::Root], workers: NonZeroUsize) -> Self {
        WalkWork { work, roots, selection: &[], workers, folders: Folders::All, files: Files::All, overwrite: false, limit: None, tick_every: None }
    }

    /// Creates a run of the work over the roots inside the selected root folders, with the workers, limit and overwrite of the command-line arguments.
    #[cfg(feature = "clap")]
    pub fn from_args(work: &'env W, roots: &'env [&'env W::Root], args: &'env crate::WalkWorkArgs) -> Self {
        WalkWork { selection: &args.roots, ..WalkWork::new(work, roots, args.parallel).limit(args.limit).overwrite(args.overwrite) }
    }

    /// Sets the folders of each root the walk goes into.
    pub fn folders(self, folders: Folders) -> Self {
        WalkWork { folders, ..self }
    }

    /// Sets the files the walk takes.
    pub fn files(self, files: Files) -> Self {
        WalkWork { files, ..self }
    }

    /// Sets whether saved files are processed again even when their size is unchanged.
    pub fn overwrite(self, overwrite: bool) -> Self {
        WalkWork { overwrite, ..self }
    }

    /// Sets the most files submitted to the workers in the whole run, or no maximum.
    pub fn limit(self, limit: Option<NonZeroUsize>) -> Self {
        WalkWork { limit, ..self }
    }

    /// Sets the interval of `Event::Tick`.
    pub fn tick_every(self, interval: Duration) -> Self {
        WalkWork { tick_every: Some(interval), ..self }
    }

    /// Starts the walker and the workers on threads of the scope, and returns their events.
    pub fn start<'scope>(self, scope: &'scope Scope<'scope, 'env>) -> impl Iterator<Item = Event<W>> {
        // channels
        let (tasks_sender, tasks_receiver) = crossbeam_channel::unbounded::<Submitted>();
        let (messages_sender, messages_receiver) = crossbeam_channel::unbounded::<Message<W>>();

        // walk
        let walker = Walker {
            work: self.work,
            roots: self.roots,
            selection: self.selection,
            folders: self.folders,
            files: self.files,
            threads: self.workers,
            overwrite: self.overwrite,
            remaining: AtomicUsize::new(self.limit.map_or(usize::MAX, NonZeroUsize::get)),
            closed: AtomicBool::new(false),
            queue: Arc::new(Queue::default()),
            tasks: tasks_sender,
            messages: messages_sender.clone(),
        };
        scope.spawn(move || walker.walk_roots());

        // work
        for _ in 0..self.workers.get() {
            let (work, tasks, messages) = (self.work, tasks_receiver.clone(), messages_sender.clone());
            scope.spawn(move || {
                for Submitted { root, task } in tasks {
                    task.queue.pop();
                    let processed = panic::catch_unwind(AssertUnwindSafe(|| work.process(&task))).unwrap_or_else(|payload| Err(error_from_panic(payload)));
                    let event = match processed {
                        Ok(output) => Event::Processed { root, task, output },
                        Err(error) => Event::Failed { root, task, error },
                    };
                    if messages.send(Message::Event(event)).is_err() {
                        return;
                    }
                }
            });
        }

        // events
        Events::new(messages_receiver, self.tick_every)
    }
}
