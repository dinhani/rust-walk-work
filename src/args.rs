use std::num::NonZeroUsize;
use std::path::PathBuf;

/// Arguments of a run: the roots to walk, the workers, whether to process files already done, and how many.
#[cfg_attr(feature = "clap", derive(clap::Args))]
pub struct WalkWorkArgs {
    /// Root folders to scan. All roots without any.
    pub roots: Vec<PathBuf>,

    /// Parallel workers.
    #[cfg_attr(feature = "clap", arg(short = 'j', long, default_value_t = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN), overrides_with = "parallel"))]
    pub parallel: NonZeroUsize,

    /// Process files already done.
    #[cfg_attr(feature = "clap", arg(short = 'f', long))]
    pub overwrite: bool,

    /// Process at most N files (testing).
    #[cfg_attr(feature = "clap", arg(short = 'n', long))]
    pub limit: Option<NonZeroUsize>,
}
