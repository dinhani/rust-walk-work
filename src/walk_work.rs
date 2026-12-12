use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::thread::Scope;
use std::time::Duration;

use crate::Event;
use crate::Folders;
use crate::Work;
use crate::events::Events;
use crate::walk::Submitted;
use crate::walk::Walker;
use crate::work::Queue;

/// Settings of a run: one walker thread that submits the files of each root that need work, and worker threads that process them.
pub struct WalkWork<'env, W: Work> {
    work: &'env W,
    roots: &'env [W::Root],
    workers: NonZeroUsize,
    walkers: NonZeroUsize,
    folders: Folders,
    overwrite: bool,
    limit: Option<NonZeroUsize>,
    tick_every: Option<Duration>,
}

impl<'env, W: Work> WalkWork<'env, W> {
    /// Creates a run of the work over the roots with this many worker threads, and as many threads walking each root.
    pub fn new(work: &'env W, roots: &'env [W::Root], workers: NonZeroUsize) -> Self {
        WalkWork { work, roots, workers, walkers: workers, folders: Folders::All, overwrite: false, limit: None, tick_every: None }
    }

    /// Creates a run of the work over the roots with the workers, limit and overwrite of the command-line arguments.
    #[cfg(feature = "clap")]
    pub fn from_args(work: &'env W, roots: &'env [W::Root], args: &crate::WalkWorkArgs) -> Self {
        WalkWork::new(work, roots, args.parallel).limit(args.limit).overwrite(args.overwrite)
    }

    /// Sets how many threads walk each root.
    pub fn walkers(self, walkers: NonZeroUsize) -> Self {
        WalkWork { walkers, ..self }
    }

    /// Sets the folders of each root the walk goes into.
    pub fn folders(self, folders: Folders) -> Self {
        WalkWork { folders, ..self }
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
        let (events_sender, events_receiver) = crossbeam_channel::unbounded::<Event<W>>();

        // walk
        let walker = Walker {
            work: self.work,
            roots: self.roots,
            folders: self.folders,
            threads: self.walkers,
            overwrite: self.overwrite,
            remaining: AtomicUsize::new(self.limit.map_or(usize::MAX, NonZeroUsize::get)),
            closed: AtomicBool::new(false),
            queue: Arc::new(Queue::default()),
            tasks: tasks_sender,
            events: events_sender.clone(),
        };
        scope.spawn(move || walker.walk_roots());

        // work
        for _ in 0..self.workers.get() {
            let (work, tasks, events) = (self.work, tasks_receiver.clone(), events_sender.clone());
            scope.spawn(move || {
                for Submitted { root, task } in tasks {
                    task.queue.pop();
                    let event = match work.process(&task) {
                        Ok(output) => Event::Processed { root, task, output },
                        Err(error) => Event::Failed { root, task, error },
                    };
                    if events.send(event).is_err() {
                        return;
                    }
                }
            });
        }

        // events
        Events::new(events_receiver, self.tick_every)
    }
}
