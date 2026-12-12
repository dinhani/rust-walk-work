use std::num::NonZeroUsize;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::thread::Scope;
use std::time::Duration;

use crate::Event;
use crate::WalkWorkArgs;
use crate::Work;
use crate::events::Events;
use crate::events::Message;
use crate::walk::Submitted;
use crate::walk::Walker;
use crate::work::Queue;
use crate::work::error_from_panic;

/// Settings of a run, created by `Work::walk`: one walker thread that submits the files of each selected root that need work, and worker threads that process them.
pub struct WalkWork<'env, W: Work> {
    work: &'env W,
    roots: &'env [&'env W::Root],
    args: &'env WalkWorkArgs,
    folders: &'static [&'static str],
    extensions: &'static [&'static str],
    accept: fn(&str) -> bool,
    tick_every: Option<Duration>,
}

impl<'env, W: Work> WalkWork<'env, W> {
    /// Creates a run of the work over the roots with the arguments, walking every folder and taking every file.
    pub(crate) fn new(work: &'env W, roots: &'env [&'env W::Root], args: &'env WalkWorkArgs) -> Self {
        WalkWork { work, roots, args, folders: &[], extensions: &[], accept: |_| true, tick_every: None }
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

    /// Sends `Event::Tick` at this interval.
    pub fn tick_every(self, interval: Duration) -> Self {
        WalkWork { tick_every: Some(interval), ..self }
    }

    /// Starts the walker and the workers on threads of the scope, and returns their events.
    pub fn start<'scope>(self, scope: &'scope Scope<'scope, 'env>) -> impl Iterator<Item = Event<W>> {
        // channels
        let (tasks_sender, tasks_receiver) = crossbeam_channel::unbounded();
        let (messages_sender, messages_receiver) = crossbeam_channel::unbounded();

        // walk
        let walker = Walker {
            work: self.work,
            roots: self.roots,
            selection: &self.args.roots,
            folders: self.folders,
            extensions: self.extensions,
            accept: self.accept,
            threads: self.args.parallel,
            overwrite: self.args.overwrite,
            remaining: AtomicUsize::new(self.args.limit.map_or(usize::MAX, NonZeroUsize::get)),
            closed: AtomicBool::new(false),
            queue: Arc::new(Queue::default()),
            tasks: tasks_sender,
            messages: messages_sender.clone(),
        };
        scope.spawn(move || walker.walk_roots());

        // work
        for _ in 0..self.args.parallel.get() {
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
