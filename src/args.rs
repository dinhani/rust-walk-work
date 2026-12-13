use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;

use crate::walk::is_selected;
use crate::walk::resolve_folder;

/// Arguments of a run: the roots to walk, the I/O and work threads, whether to process files already done, and how many.
#[cfg_attr(feature = "clap", derive(clap::Args))]
pub struct WalkWorkArgs {
    /// Root folders to scan. All roots without any.
    pub roots: Vec<PathBuf>,

    /// Threads that list and read the files, shared by the walk and the readers.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN), overrides_with = "threads_io"))]
    pub threads_io: NonZeroUsize,

    /// I/O threads the walk takes while it runs, at most all of them; the readers take the rest. Half without it.
    #[cfg_attr(feature = "clap", arg(long, overrides_with = "threads_walk"))]
    pub threads_walk: Option<NonZeroUsize>,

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

impl WalkWorkArgs {
    /// Tells whether a run with these arguments walks a root folder: every one without `roots`, else the ones inside one of them, compared resolved and case ignored.
    pub fn selects(&self, folder: &Path) -> bool {
        let selection: Vec<PathBuf> = self.roots.iter().map(|root| resolve_folder(root)).collect();
        is_selected(&selection, folder)
    }
}
