use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;

use crate::walk::is_selected;
use crate::walk::resolve_folder;

/// Run arguments.
#[cfg_attr(feature = "clap", derive(clap::Args))]
pub struct WalkWorkArgs {
    /// Walks only the roots inside these folders. All roots by default.
    pub roots: Vec<PathBuf>,

    /// Walk and read threads.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN), overrides_with = "threads_io"))]
    pub threads_io: NonZeroUsize,

    /// Walk threads, taken from --threads-io. Half by default.
    #[cfg_attr(feature = "clap", arg(long, overrides_with = "threads_walk"))]
    pub threads_walk: Option<NonZeroUsize>,

    /// Work threads.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN), overrides_with = "threads_work"))]
    pub threads_work: NonZeroUsize,

    /// Processes every file, including the ones already processed.
    #[cfg_attr(feature = "clap", arg(short = 'f', long))]
    pub overwrite: bool,

    /// Processes at most N files.
    #[cfg_attr(feature = "clap", arg(short = 'n', long))]
    pub limit: Option<NonZeroUsize>,
}

impl WalkWorkArgs {
    /// Returns whether the run walks a root folder.
    pub fn selects(&self, folder: &Path) -> bool {
        let selection: Vec<PathBuf> = self.roots.iter().map(|root| resolve_folder(root)).collect();
        is_selected(&selection, folder)
    }
}
