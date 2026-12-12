use std::collections::VecDeque;
use std::time::Duration;
use std::time::Instant;

use anyhow::Error;
use crossbeam_channel::Receiver;
use crossbeam_channel::RecvTimeoutError;
use hashbrown::HashMap;

use crate::Task;
use crate::Work;
use crate::walk::Walk;

/// What happened during a run, in the order the calling thread receives it. `root` is the position of the root in the roots.
pub enum Event<W: Work> {
    /// A worker processed a file.
    Processed { root: usize, task: Task, output: W::Output },
    /// A worker failed to process a file, or panicked on it.
    Failed { root: usize, task: Task, error: Error },
    /// The walk found a file an earlier run saved a record of with the same size.
    Skipped { root: usize, task: Task },
    /// The walk of a root ended and every file it submitted came back: the records to keep, how many records of missing files it removed, and whether it submitted or removed any file.
    Finished { root: usize, kept: Vec<W::Record>, removed: usize, changed: bool },
    /// `load` failed, so the root was not walked, or the walk could not read an entry, so it keeps the records of the files it did not find.
    WalkFailed { root: usize, error: Error },
    /// The tick interval passed.
    Tick,
}

/// What the walker and the workers send to the calling thread.
pub(crate) enum Message<W: Work> {
    /// An event handed to the caller as it is.
    Event(Event<W>),
    /// The walk of a root ended, with what it found.
    Walked { root: usize, walk: Walk<W::Record> },
}

/// Events of a run, received on the calling thread until the walker and every worker end.
pub(crate) struct Events<W: Work> {
    messages: Receiver<Message<W>>,
    runs: HashMap<usize, RootRun<W::Record>>,
    ready: VecDeque<Event<W>>,
    tick_every: Option<Duration>,
    ticked: Instant,
    disconnected: bool,
}

impl<W: Work> Events<W> {
    /// Creates the events of a run from the channel its threads send to.
    pub(crate) fn new(messages: Receiver<Message<W>>, tick_every: Option<Duration>) -> Self {
        Events { messages, runs: HashMap::new(), ready: VecDeque::with_capacity(2), tick_every, ticked: Instant::now(), disconnected: false }
    }
}

impl<W: Work> Iterator for Events<W> {
    type Item = Event<W>;

    /// Returns the next event, adding `Finished` after the last file of a root comes back and `Tick` each interval.
    fn next(&mut self) -> Option<Event<W>> {
        loop {
            // ready
            if let Some(event) = self.ready.pop_front() {
                return Some(event);
            }
            if self.disconnected {
                return None;
            }

            // tick
            if let Some(every) = self.tick_every
                && self.ticked.elapsed() >= every
            {
                self.ticked = Instant::now();
                return Some(Event::Tick);
            }

            // receive
            let received = match self.tick_every {
                Some(every) => self.messages.recv_timeout(every.saturating_sub(self.ticked.elapsed())),
                None => self.messages.recv().map_err(|_| RecvTimeoutError::Disconnected),
            };
            let message = match received {
                Ok(message) => message,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    self.disconnected = true;
                    return None;
                }
            };

            // track
            let root = match message {
                Message::Walked { root, walk } => {
                    self.runs.entry(root).or_insert_with(RootRun::new).walk = Some(walk);
                    root
                }
                Message::Event(event) => {
                    let returned = match &event {
                        Event::Processed { root, .. } | Event::Failed { root, .. } => Some(*root),
                        _ => None,
                    };
                    self.ready.push_back(event);
                    let Some(root) = returned else {
                        continue;
                    };
                    self.runs.entry(root).or_insert_with(RootRun::new).returned += 1;
                    root
                }
            };

            // finish
            if self.runs.get(&root).is_some_and(RootRun::is_finished)
                && let Some(RootRun { walk: Some(walk), .. }) = self.runs.remove(&root)
            {
                let changed = walk.queued > 0 || walk.removed > 0;
                self.ready.push_back(Event::Finished { root, kept: walk.kept, removed: walk.removed, changed });
            }
        }
    }
}

/// Progress of one root: what its walk found once it ended, and how many submitted files came back.
struct RootRun<R> {
    walk: Option<Walk<R>>,
    returned: usize,
}

impl<R> RootRun<R> {
    /// Creates the progress of a root before any of its events.
    fn new() -> Self {
        RootRun { walk: None, returned: 0 }
    }

    /// Tells whether the walk ended and every file it submitted came back.
    fn is_finished(&self) -> bool {
        self.walk.as_ref().is_some_and(|walk| walk.queued == self.returned)
    }
}
