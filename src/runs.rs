use std::time::Duration;
use std::time::Instant;

use crossbeam_channel::Receiver;
use crossbeam_channel::RecvTimeoutError;
use hashbrown::HashMap;

use crate::Work;
use crate::walk::Walk;

/// What the walker and the workers send to the calling thread.
pub(crate) enum Message<W: Work> {
    /// A worker processed a file into its record.
    Processed { root: usize, record: W::Record },
    /// A reader or worker failed to handle a file.
    Failed { root: usize },
    /// The walk of a root ended, with what it found.
    Walked { root: usize, walk: Walk<W::Record> },
}

/// When the run calls `root_checkpointed`: every interval, and for a root once this many of its files were processed since its last checkpoint.
pub(crate) struct Checkpoints {
    pub every: Option<Duration>,
    pub files: Option<usize>,
}

/// Roots being walked, on the calling thread: the records processed for each one, handed back at each checkpoint and once the root ends.
pub(crate) struct Runs<'env, W: Work> {
    work: &'env W,
    roots: &'env [&'env W::Root],
    runs: HashMap<usize, RootRun<W::Record>>,
}

impl<'env, W: Work> Runs<'env, W> {
    /// Creates the runs of the roots before any message.
    pub fn new(work: &'env W, roots: &'env [&'env W::Root]) -> Self {
        Runs { work, roots, runs: HashMap::new() }
    }

    /// Receives the messages until the walker and every worker end, calling `root_checkpointed` every interval or file count and `root_finished` once a root ends.
    pub fn collect(mut self, messages: &Receiver<Message<W>>, checkpoints: &Checkpoints) {
        let mut checkpointed = Instant::now();
        loop {
            // checkpoint
            if let Some(every) = checkpoints.every
                && checkpointed.elapsed() >= every
            {
                checkpointed = Instant::now();
                for (root, run) in &mut self.runs {
                    run.checkpoint(self.work, self.roots[*root]);
                }
            }

            // receive
            let received = match checkpoints.every {
                Some(every) => messages.recv_timeout(every.saturating_sub(checkpointed.elapsed())),
                None => messages.recv().map_err(|_| RecvTimeoutError::Disconnected),
            };
            let message = match received {
                Ok(message) => message,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return,
            };

            // track
            let root = match message {
                Message::Processed { root, record } => {
                    let run = self.runs.entry(root).or_insert_with(RootRun::new);
                    run.added.push(record);
                    run.returned += 1;
                    root
                }
                Message::Failed { root } => {
                    self.runs.entry(root).or_insert_with(RootRun::new).returned += 1;
                    root
                }
                Message::Walked { root, walk } => {
                    self.runs.entry(root).or_insert_with(RootRun::new).walk = Some(walk);
                    root
                }
            };

            // finish
            if self.runs.get(&root).is_some_and(RootRun::is_finished)
                && let Some(RootRun { walk: Some(walk), added, .. }) = self.runs.remove(&root)
            {
                let changed = walk.queued > 0 || walk.removed > 0;
                let mut records = walk.kept;
                records.extend(added);
                self.work.root_finished(self.roots[root], records, changed);
                continue;
            }

            // checkpoint files
            if let Some(files) = checkpoints.files
                && let Some(run) = self.runs.get_mut(&root)
                && run.added.len() - run.checkpointed >= files
            {
                run.checkpoint(self.work, self.roots[root]);
            }
        }
    }
}

/// Progress of one root: what its walk found once it ended, the records processed, how many of them `root_checkpointed` already got, and how many submitted files came back.
struct RootRun<R> {
    walk: Option<Walk<R>>,
    added: Vec<R>,
    checkpointed: usize,
    returned: usize,
}

impl<R> RootRun<R> {
    /// Creates the progress of a root before any of its messages.
    fn new() -> Self {
        RootRun { walk: None, added: Vec::new(), checkpointed: 0, returned: 0 }
    }

    /// Hands the records processed since the last checkpoint to `Work::root_checkpointed`, when there are any.
    fn checkpoint<W: Work<Record = R>>(&mut self, work: &W, root: &W::Root) {
        if self.checkpointed < self.added.len() {
            work.root_checkpointed(root, &self.added[self.checkpointed..]);
            self.checkpointed = self.added.len();
        }
    }

    /// Tells whether the walk ended and every file it submitted came back.
    fn is_finished(&self) -> bool {
        self.walk.as_ref().is_some_and(|walk| walk.queued == self.returned)
    }
}
