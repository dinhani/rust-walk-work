mod args;
mod events;
mod saved;
mod tracking;
mod walk;
mod walk_work;
mod work;

pub use args::LogPattern;
pub use args::WalkWorkArgs;
pub use events::Event;
pub use saved::Saved;
pub use saved::SavedFile;
pub use walk_work::WalkWork;
pub use work::Task;
pub use work::Work;

/// Error returned by a work, sent between threads.
pub type Error = Box<dyn std::error::Error + Send + Sync>;
