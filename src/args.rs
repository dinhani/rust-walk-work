use std::num::NonZeroUsize;
use std::path::PathBuf;

/// Arguments of a run: the roots to walk, the walk, read and work threads, whether to process files already done, and how many.
#[cfg_attr(feature = "clap", derive(clap::Args))]
pub struct WalkWorkArgs {
    /// Root folders to scan. All roots without any.
    pub roots: Vec<PathBuf>,

    /// Threads that list the files of a root.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN), overrides_with = "threads_walk"))]
    pub threads_walk: NonZeroUsize,

    /// Threads that read the files.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN), overrides_with = "threads_read"))]
    pub threads_read: NonZeroUsize,

    /// Threads that process the files.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN), overrides_with = "threads_work"))]
    pub threads_work: NonZeroUsize,

    /// Process files already done.
    #[cfg_attr(feature = "clap", arg(short = 'f', long))]
    pub overwrite: bool,

    /// Process at most N files (testing).
    #[cfg_attr(feature = "clap", arg(short = 'n', long))]
    pub limit: Option<NonZeroUsize>,
}
