use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::thread;

use clap::Args;
use clap::ValueEnum;

/// Arguments of a run: the roots to walk, the workers, and how the run reports its work.
#[derive(Args)]
pub struct WalkWorkArgs {
    /// Root folders to scan. All roots without any.
    pub roots: Vec<PathBuf>,

    /// Parallel workers.
    #[arg(short = 'j', long, default_value_t = thread::available_parallelism().unwrap_or(NonZeroUsize::MIN), overrides_with = "parallel")]
    pub parallel: NonZeroUsize,

    /// Process files already done.
    #[arg(short = 'f', long)]
    pub overwrite: bool,

    /// Process at most N files (testing).
    #[arg(short = 'n', long)]
    pub limit: Option<NonZeroUsize>,

    /// Log the totals every few seconds, or one line per file.
    #[arg(short = 'l', long, value_enum, default_value_t = LogPattern::Progress)]
    pub log: LogPattern,
}

/// How a run reports its work: a line with the totals every few seconds, or one line per file.
#[derive(Clone, Copy, PartialEq, Eq, Debug, ValueEnum)]
pub enum LogPattern {
    /// A line with the totals every few seconds.
    Progress,
    /// One line per file.
    Files,
}

impl LogPattern {
    /// Tells whether the run logs the totals every few seconds.
    pub fn logs_progress(self) -> bool {
        self == LogPattern::Progress
    }

    /// Tells whether the run logs one line per file.
    pub fn logs_files(self) -> bool {
        self == LogPattern::Files
    }
}
