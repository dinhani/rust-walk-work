use std::time::Duration;
use std::time::Instant;

use crossbeam_channel::Receiver;
use crossbeam_channel::RecvTimeoutError;
use hashbrown::HashMap;

use crate::Work;
use crate::walk::Walk;

/// Message sent to the calling thread.
pub(crate) enum Message<W: Work> {
    /// File processed.
    Processed { root: usize, output: W::Output },
    /// File failed.
    Failed { root: usize },
    /// Walk of a root ended.
    Walked { root: usize, walk: Walk<W::Loaded> },
}

/// When to call `root_checkpointed`.
pub(crate) struct Checkpoints {
    pub every: Option<Duration>,
    pub files: Option<usize>,
}

/// Outputs of the roots being walked.
pub(crate) struct Runs<'env, W: Work> {
    work: &'env W,
    roots: &'env [&'env W::Root],
    runs: HashMap<usize, RootRun<W::Loaded, W::Output>>,
}

impl<'env, W: Work> Runs<'env, W> {
    /// Creates empty runs.
    pub fn new(work: &'env W, roots: &'env [&'env W::Root]) -> Self {
        Runs { work, roots, runs: HashMap::new() }
    }

    /// Receives messages until all threads end, and calls `root_checkpointed` and `root_finished`.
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
                Message::Processed { root, output } => {
                    let run = self.runs.entry(root).or_insert_with(RootRun::new);
                    run.outputs.push(output);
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
                && let Some(RootRun { walk: Some(walk), outputs, .. }) = self.runs.remove(&root)
            {
                self.work.root_finished(self.roots[root], walk.loaded, outputs, walk.coverage.complete());
                continue;
            }

            // checkpoint files
            if let Some(files) = checkpoints.files
                && let Some(run) = self.runs.get_mut(&root)
                && run.outputs.len() - run.checkpointed >= files
            {
                run.checkpoint(self.work, self.roots[root]);
            }
        }
    }
}

/// Progress of one root.
struct RootRun<L, O> {
    walk: Option<Walk<L>>,
    outputs: Vec<O>,
    checkpointed: usize,
    returned: usize,
}

impl<L, O> RootRun<L, O> {
    /// Creates empty progress.
    fn new() -> Self {
        RootRun { walk: None, outputs: Vec::new(), checkpointed: 0, returned: 0 }
    }

    /// Calls `root_checkpointed` with the new outputs, if any.
    fn checkpoint<W: Work<Output = O>>(&mut self, work: &W, root: &W::Root) {
        if self.checkpointed < self.outputs.len() {
            work.root_checkpointed(root, &self.outputs[self.checkpointed..]);
            self.checkpointed = self.outputs.len();
        }
    }

    /// Returns whether the walk ended and all its files are done.
    fn is_finished(&self) -> bool {
        self.walk.as_ref().is_some_and(|walk| walk.queued == self.returned)
    }
}
