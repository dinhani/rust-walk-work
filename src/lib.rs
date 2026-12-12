#[cfg(feature = "clap")]
mod args;
mod events;
mod tracking;
mod walk;
mod walk_work;
mod work;

#[cfg(feature = "clap")]
pub use args::LogPattern;
#[cfg(feature = "clap")]
pub use args::WalkWorkArgs;
pub use events::Event;
pub use walk::Files;
pub use walk::Folders;
pub use walk::Walk;
pub use walk_work::WalkWork;
pub use work::SavedFile;
pub use work::Task;
pub use work::Work;

/// Error returned by a work, sent between threads.
pub type Error = Box<dyn std::error::Error + Send + Sync>;
