/// Files an earlier run saved for a root: filled by `Work::load`, and handed back by `Event::Finished` with the files to keep and what the walk found.
pub struct Saved<S> {
    /// Files an earlier run saved; after the walk, the ones to keep.
    pub files: Vec<SavedFile<S>>,
    pub(crate) queued: usize,
    /// Saved files the walk did not find, removed because it listed every file.
    pub removed: usize,
    /// Saved files the walk did not find, kept because it did not list every file.
    pub kept_missing: usize,
}

impl<S> Saved<S> {
    /// Creates the saved files of a root before `Work::load` fills them.
    pub(crate) fn new() -> Self {
        Saved { files: Vec::new(), queued: 0, removed: 0, kept_missing: 0 }
    }

    /// Adds a file an earlier run saved: its path relative to the root, with `/` separators, its size, and what the run saved for it.
    pub fn add(&mut self, relative: String, size: u64, data: S) {
        self.files.push(SavedFile { relative, size, data });
    }

    /// Tells whether the walk submitted files to the workers or removed saved files.
    pub fn changed(&self) -> bool {
        self.queued > 0 || self.removed > 0
    }
}

/// File an earlier run saved for a root.
pub struct SavedFile<S> {
    /// Path relative to the root folder, with `/` separators.
    pub relative: String,
    /// Size of the file in bytes when it was saved.
    pub size: u64,
    /// What the earlier run saved for the file.
    pub data: S,
}
