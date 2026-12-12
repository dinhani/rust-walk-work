use std::collections::VecDeque;
use std::time::Duration;
use std::time::Instant;

use crossbeam_channel::Receiver;
use crossbeam_channel::RecvTimeoutError;
use hashbrown::HashMap;

use crate::Error;
use crate::Task;
use crate::WalkReport;
use crate::Work;

/// What happened during a run, in the order the calling thread receives it. `root` is the position of the root in the roots.
pub enum Event<W: Work> {
    /// A worker processed a task.
    Processed { root: usize, task: Task<W::Kind>, output: W::Output },
    /// A worker failed to process a task.
    Failed { root: usize, task: Task<W::Kind>, error: Error },
    /// The walk of a root ended, with what `open` loaded and the totals of the walk.
    Walked { root: usize, known: W::Known, report: WalkReport },
    /// The walk of a root ended and every task it submitted came back.
    Finished { root: usize },
    /// The run ended before a root that had events finished.
    Unfinished { root: usize },
    /// `open` failed, so the root was not walked.
    WalkFailed { root: usize, error: Error },
    /// The walk could not read an entry, so the coverage of the root is partial.
    EntryFailed { root: usize, error: ignore::Error },
    /// `create_worker` failed, so the run has one worker less.
    WorkerFailed { error: Error },
    /// The tick interval passed.
    Tick,
}

/// Events of a run, received on the calling thread until the walker and every worker end.
pub struct Events<W: Work> {
    events: Receiver<Event<W>>,
    runs: HashMap<usize, RootRun>,
    ready: VecDeque<Event<W>>,
    tick_every: Option<Duration>,
    ticked: Instant,
    disconnected: bool,
}

impl<W: Work> Events<W> {
    /// Creates the events of a run from the channel its threads send to.
    pub(crate) fn new(events: Receiver<Event<W>>, tick_every: Option<Duration>) -> Self {
        Events { events, runs: HashMap::new(), ready: VecDeque::with_capacity(2), tick_every, ticked: Instant::now(), disconnected: false }
    }
}

impl<W: Work> Iterator for Events<W> {
    type Item = Event<W>;

    /// Returns the next event, adding `Finished` after the last event of a root, `Tick` each interval and `Unfinished` at the end.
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
                Some(every) => self.events.recv_timeout(every.saturating_sub(self.ticked.elapsed())),
                None => self.events.recv().map_err(|_| RecvTimeoutError::Disconnected),
            };
            let event = match received {
                Ok(event) => event,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    self.disconnected = true;
                    let mut unfinished = self.runs.drain().map(|(root, _)| root).collect::<Vec<_>>();
                    unfinished.sort_unstable();
                    self.ready.extend(unfinished.into_iter().map(|root| Event::Unfinished { root }));
                    continue;
                }
            };

            // track
            let root = match &event {
                Event::Processed { root, .. } | Event::Failed { root, .. } => {
                    self.runs.entry(*root).or_default().add_returned();
                    Some(*root)
                }
                Event::Walked { root, report, .. } => {
                    self.runs.entry(*root).or_default().set_queued(report.queued);
                    Some(*root)
                }
                _ => None,
            };
            self.ready.push_back(event);
            if let Some(root) = root
                && self.runs.get(&root).is_some_and(RootRun::is_finished)
            {
                self.runs.remove(&root);
                self.ready.push_back(Event::Finished { root });
            }
        }
    }
}

/// Progress of one root: how many tasks its walk submitted, once known, and how many came back.
#[derive(Default)]
struct RootRun {
    queued: Option<usize>,
    returned: usize,
}

impl RootRun {
    /// Records the tasks the walk submitted.
    fn set_queued(&mut self, queued: usize) {
        self.queued = Some(queued);
    }

    /// Records a task that came back from a worker.
    fn add_returned(&mut self) {
        self.returned += 1;
    }

    /// Tells whether the walk ended and every task it submitted came back.
    fn is_finished(&self) -> bool {
        self.queued == Some(self.returned)
    }
}
