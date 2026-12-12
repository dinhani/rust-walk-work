use std::fs;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use tempfile::TempDir;
use walk_work::Error;
use walk_work::Event;
use walk_work::Task;
use walk_work::WalkWork;
use walk_work::WalkWorkArgs;
use walk_work::Work;

const WORKERS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// Work over the files of a test root with some files saved, failing or panicking on one, that returns the relative path.
#[derive(Default)]
struct TextFiles {
    saved: &'static [(&'static str, u64)],
    failing: Option<&'static str>,
    panicking: Option<&'static str>,
    delay: Duration,
}

impl Work for TextFiles {
    type Root = PathBuf;
    type Record = TextRecord;
    type Output = String;

    fn folder(&self, root: &PathBuf) -> PathBuf {
        root.clone()
    }

    fn load(&self, root: &PathBuf) -> Result<Vec<TextRecord>, Error> {
        if !root.exists() {
            return Err("root missing".into());
        }
        Ok(self.saved.iter().map(|(relative, size)| TextRecord { relative: relative.to_string(), size: *size }).collect())
    }

    fn record_path(record: &TextRecord) -> &str {
        &record.relative
    }

    fn record_size(record: &TextRecord) -> u64 {
        record.size
    }

    fn process(&self, task: &Task) -> Result<String, Error> {
        thread::sleep(self.delay);
        if self.failing == Some(task.relative.as_str()) {
            return Err("failing file".into());
        }
        if self.panicking == Some(task.relative.as_str()) {
            panic!("panicking file");
        }
        Ok(task.relative.clone())
    }
}

/// Record of a test file: its relative path and size.
struct TextRecord {
    relative: String,
    size: u64,
}

/// Creates a folder with one-byte files at the relative paths.
fn create_root(files: &[&str]) -> TempDir {
    let dir = TempDir::new().unwrap();
    for file in files {
        let path = dir.path().join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, "x").unwrap();
    }
    dir
}

/// Creates the arguments of a run with every root, the test workers, and no limit.
fn create_args() -> WalkWorkArgs {
    WalkWorkArgs { roots: Vec::new(), parallel: WORKERS, overwrite: false, limit: None }
}

/// Runs the work and collects its events.
fn run(walk_work: WalkWork<'_, TextFiles>) -> Vec<Event<TextFiles>> {
    thread::scope(|scope| walk_work.start(scope).collect())
}

/// Sorted relative paths of the processed files.
fn processed(events: &[Event<TextFiles>]) -> Vec<&str> {
    let mut paths = events.iter().filter_map(|event| if let Event::Processed { output, .. } = event { Some(output.as_str()) } else { None }).collect::<Vec<_>>();
    paths.sort_unstable();
    paths
}

/// Sorted relative paths of the records kept for the first finished root, and how many records it removed.
fn finished(events: &[Event<TextFiles>]) -> (Vec<&str>, usize) {
    let (kept, removed) = events.iter().find_map(|event| if let Event::Finished { kept, removed, .. } = event { Some((kept, *removed)) } else { None }).unwrap();
    let mut paths = kept.iter().map(|record| record.relative.as_str()).collect::<Vec<_>>();
    paths.sort_unstable();
    (paths, removed)
}

#[test]
fn processes_taken_files_then_finishes() {
    let dir = create_root(&["a.txt", "b.txt", "c.png"]);
    let (work, root) = (TextFiles::default(), dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).extensions(&["txt"]));

    assert_eq!(processed(&events), ["a.txt", "b.txt"]);
    assert!(matches!(events.last(), Some(Event::Finished { root: 0, .. })));
}

#[test]
fn skips_saved_files_with_same_size() {
    let dir = create_root(&["same.txt", "changed.txt", "new.txt"]);
    let (work, root) = (TextFiles { saved: &[("same.txt", 1), ("changed.txt", 9)], ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).extensions(&["txt"]));

    assert_eq!(processed(&events), ["changed.txt", "new.txt"]);
    assert!(events.iter().any(|event| matches!(event, Event::Skipped { task, .. } if task.relative == "same.txt")));
    assert_eq!(finished(&events), (vec!["same.txt"], 0));
}

#[test]
fn complete_walk_removes_missing_files() {
    let dir = create_root(&["a.txt"]);
    let (work, root) = (TextFiles { saved: &[("a.txt", 1), ("gone.txt", 1)], ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).extensions(&["txt"]));

    assert_eq!(finished(&events), (vec!["a.txt"], 1));
}

#[test]
fn limit_stops_walk_and_keeps_missing_files() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt"]);
    let (work, root) = (TextFiles { saved: &[("gone.txt", 1)], ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &WalkWorkArgs { limit: NonZeroUsize::new(1), ..create_args() }).extensions(&["txt"]));

    assert_eq!(processed(&events).len(), 1);
    assert_eq!(finished(&events), (vec!["gone.txt"], 0));
}

#[test]
fn overwrite_processes_saved_files() {
    let dir = create_root(&["a.txt"]);
    let (work, root) = (TextFiles { saved: &[("a.txt", 1)], ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &WalkWorkArgs { overwrite: true, ..create_args() }).extensions(&["txt"]));

    assert_eq!(processed(&events), ["a.txt"]);
    assert_eq!(finished(&events), (vec![], 0));
}

#[test]
fn folders_walk_only_those_folders() {
    let dir = create_root(&["Manuals/a.txt", "Manuals/sub/b.txt", "other/c.txt", "d.txt"]);
    let (work, root) = (TextFiles::default(), dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).folders(&["manuals"]));

    assert_eq!(processed(&events), ["Manuals/a.txt", "Manuals/sub/b.txt"]);
}

#[test]
fn accept_takes_only_accepted_names() {
    let dir = create_root(&["a.txt", "a-frame.txt", "b.png"]);
    let (work, root) = (TextFiles::default(), dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).accept(|name| !name.contains("frame")));

    assert_eq!(processed(&events), ["a.txt", "b.png"]);
}

#[test]
fn roots_select_root_folders() {
    let (first, second) = (create_root(&["a.txt"]), create_root(&["b.txt"]));
    let (work, first_root, second_root) = (TextFiles::default(), first.path().to_path_buf(), second.path().to_path_buf());

    let events = run(work.walk(&[&first_root, &second_root], &WalkWorkArgs { roots: vec![second_root.clone()], ..create_args() }).extensions(&["txt"]));

    assert_eq!(processed(&events), ["b.txt"]);
    assert!(matches!(events.as_slice(), [.., Event::Finished { root: 1, .. }]));
}

#[test]
fn failed_file_still_finishes_root() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let (work, root) = (TextFiles { failing: Some("a.txt"), ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).extensions(&["txt"]));

    assert!(events.iter().any(|event| matches!(event, Event::Failed { task, .. } if task.relative == "a.txt")));
    assert!(matches!(events.last(), Some(Event::Finished { root: 0, .. })));
}

#[test]
fn panicking_file_fails_and_root_finishes() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let (work, root) = (TextFiles { panicking: Some("a.txt"), ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).extensions(&["txt"]));

    assert!(events.iter().any(|event| matches!(event, Event::Failed { task, error, .. } if task.relative == "a.txt" && error.to_string() == "panicked: panicking file")));
    assert_eq!(processed(&events), ["b.txt"]);
    assert!(matches!(events.last(), Some(Event::Finished { root: 0, .. })));
}

#[test]
fn load_error_fails_walk() {
    let dir = create_root(&["a.txt"]);
    let (work, missing, root) = (TextFiles::default(), dir.path().join("missing"), dir.path().to_path_buf());

    let events = run(work.walk(&[&missing, &root], &create_args()).extensions(&["txt"]));

    assert!(matches!(events.first(), Some(Event::WalkFailed { root: 0, .. })));
    assert!(matches!(events.last(), Some(Event::Finished { root: 1, .. })));
}

#[test]
fn empty_root_finishes() {
    let dir = create_root(&[]);
    let (work, root) = (TextFiles::default(), dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).extensions(&["txt"]));

    assert!(matches!(events.as_slice(), [Event::Finished { root: 0, changed: false, .. }]));
}

#[test]
fn ticks_each_interval() {
    let dir = create_root(&["a.txt"]);
    let (work, root) = (TextFiles { delay: Duration::from_millis(100), ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(work.walk(&[&root], &create_args()).tick_every(Duration::from_millis(10)));

    assert!(events.iter().any(|event| matches!(event, Event::Tick)));
}
