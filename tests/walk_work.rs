use std::fs;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use tempfile::TempDir;
use walk_work::Task;
use walk_work::WalkWorkArgs;
use walk_work::Work;

const THREADS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// Work over the files of a test root with some files done before, failing or slow on one, that records what the run called.
#[derive(Default)]
struct TextFiles {
    done: &'static [&'static str],
    failing: Option<&'static str>,
    slow: Option<&'static str>,
    processed: boxcar::Vec<String>,
    alone: boxcar::Vec<String>,
    skipped: boxcar::Vec<String>,
    failed: boxcar::Vec<String>,
    walk_failed: boxcar::Vec<PathBuf>,
    checkpoints: boxcar::Vec<Vec<String>>,
    finished: boxcar::Vec<Finished>,
}

impl Work for TextFiles {
    type Root = PathBuf;
    type Record = String;

    fn load(&self, root: &PathBuf) -> anyhow::Result<Vec<String>> {
        if !root.exists() {
            anyhow::bail!("root missing");
        }
        Ok(self.done.iter().map(|relative| relative.to_string()).collect())
    }

    fn record_path(record: &String) -> &str {
        record
    }

    fn record_size(_record: &String) -> u64 {
        1
    }

    fn process(&self, task: &Task) -> anyhow::Result<String> {
        if self.slow == Some(task.relative.as_str()) {
            thread::sleep(Duration::from_millis(100));
        }
        if self.failing == Some(task.relative.as_str()) {
            anyhow::bail!("failing file");
        }
        self.processed.push(task.relative.clone());
        if task.is_alone() {
            self.alone.push(task.relative.clone());
        }
        Ok(task.relative.clone())
    }

    fn skipped(&self, task: &Task) {
        self.skipped.push(task.relative.clone());
    }

    fn file_failed(&self, task: &Task, _error: anyhow::Error) {
        self.failed.push(task.relative.clone());
    }

    fn walk_failed(&self, root: &PathBuf, _error: anyhow::Error) {
        self.walk_failed.push(root.clone());
    }

    fn checkpoint(&self, _root: &PathBuf, records: &[String]) {
        self.checkpoints.push(records.to_vec());
    }

    fn finished(&self, root: &PathBuf, records: Vec<String>, changed: bool) {
        self.finished.push(Finished { root: root.clone(), records: sorted(records.iter()), changed });
    }
}

/// What `finished` got for a root: its sorted records and whether the walk changed any file.
#[derive(Debug, PartialEq)]
struct Finished {
    root: PathBuf,
    records: Vec<String>,
    changed: bool,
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

/// Creates the arguments of a run with every root, the test threads, and no limit.
fn create_args() -> WalkWorkArgs {
    WalkWorkArgs { roots: Vec::new(), threads_walk: THREADS, threads_work: THREADS, overwrite: false, limit: None }
}

/// Sorted copy of the paths.
fn sorted<'a>(paths: impl Iterator<Item = &'a String>) -> Vec<String> {
    let mut paths = paths.cloned().collect::<Vec<_>>();
    paths.sort_unstable();
    paths
}

/// Records of the only finished root.
fn finished_records(work: &TextFiles) -> Vec<String> {
    assert_eq!(work.finished.count(), 1);
    work.finished[0].records.clone()
}

#[test]
fn processes_taken_files_then_finishes() {
    let dir = create_root(&["a.txt", "b.txt", "c.png"]);
    let work = TextFiles::default();
    let root = dir.path().to_path_buf();

    work.walk(&[&root], &create_args()).extensions(&["txt"]).run();

    assert_eq!(work.finished.into_iter().collect::<Vec<_>>(), [Finished { root, records: vec!["a.txt".into(), "b.txt".into()], changed: true }]);
}

#[test]
fn skips_done_files_with_same_size() {
    let dir = create_root(&["same.txt", "new.txt"]);
    let work = TextFiles { done: &["same.txt"], ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).extensions(&["txt"]).run();

    assert_eq!(sorted(work.skipped.iter().map(|(_, path)| path)), ["same.txt"]);
    assert_eq!(sorted(work.processed.iter().map(|(_, path)| path)), ["new.txt"]);
    assert_eq!(finished_records(&work), ["new.txt", "same.txt"]);
}

#[test]
fn complete_walk_removes_missing_files() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles { done: &["a.txt", "gone.txt"], ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).extensions(&["txt"]).run();

    assert_eq!(finished_records(&work), ["a.txt"]);
    assert!(work.finished[0].changed);
}

#[test]
fn limit_stops_walk_and_keeps_missing_files() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt"]);
    let work = TextFiles { done: &["gone.txt"], ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { limit: NonZeroUsize::new(1), ..create_args() }).extensions(&["txt"]).run();

    assert_eq!(work.processed.count(), 1);
    assert!(finished_records(&work).contains(&"gone.txt".to_owned()));
}

#[test]
fn limit_with_overwrite_keeps_records_not_processed() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt"]);
    let work = TextFiles { done: &["a.txt", "b.txt", "c.txt"], ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { limit: NonZeroUsize::new(1), overwrite: true, ..create_args() }).run();

    assert_eq!(work.processed.count(), 1);
    assert_eq!(finished_records(&work), ["a.txt", "b.txt", "c.txt"]);
}

#[test]
fn max_queued_processes_every_file() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt", "d.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).max_queued(1).run();

    assert_eq!(finished_records(&work), ["a.txt", "b.txt", "c.txt", "d.txt"]);
}

#[test]
fn overwrite_processes_done_files() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles { done: &["a.txt"], ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { overwrite: true, ..create_args() }).extensions(&["txt"]).run();

    assert_eq!(sorted(work.processed.iter().map(|(_, path)| path)), ["a.txt"]);
    assert_eq!(finished_records(&work), ["a.txt"]);
}

#[test]
fn folders_walk_only_those_folders() {
    let dir = create_root(&["Manuals/a.txt", "Manuals/sub/b.txt", "other/c.txt", "d.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).folders(&["manuals"]).run();

    assert_eq!(finished_records(&work), ["Manuals/a.txt", "Manuals/sub/b.txt"]);
}

#[test]
fn accept_takes_only_accepted_names() {
    let dir = create_root(&["a.txt", "a-frame.txt", "b.png"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).accept(|name| !name.contains("frame")).run();

    assert_eq!(finished_records(&work), ["a.txt", "b.png"]);
}

#[test]
fn roots_select_root_folders() {
    let first = create_root(&["a.txt"]);
    let second = create_root(&["b.txt"]);
    let work = TextFiles::default();
    let second_root = second.path().to_path_buf();

    work.walk(&[&first.path().to_path_buf(), &second_root], &WalkWorkArgs { roots: vec![second_root.clone()], ..create_args() }).run();

    assert_eq!(work.finished.into_iter().collect::<Vec<_>>(), [Finished { root: second_root, records: vec!["b.txt".into()], changed: true }]);
}

#[test]
fn roots_match_case_and_resolved_folders() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();
    let root = dir.path().to_path_buf();

    work.walk(&[&root], &WalkWorkArgs { roots: vec![PathBuf::from(root.to_string_lossy().to_uppercase()).join(".")], ..create_args() }).run();

    assert_eq!(finished_records(&work), ["a.txt"]);
}

#[test]
fn only_file_is_alone() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { threads_walk: NonZeroUsize::MIN, ..create_args() }).run();

    assert_eq!(sorted(work.alone.iter().map(|(_, path)| path)), ["a.txt"]);
}

#[test]
fn failed_file_still_finishes_root() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let work = TextFiles { failing: Some("a.txt"), ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).run();

    assert_eq!(sorted(work.failed.iter().map(|(_, path)| path)), ["a.txt"]);
    assert_eq!(finished_records(&work), ["b.txt"]);
}

#[test]
fn load_error_fails_walk() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();
    let missing = dir.path().join("missing");
    let root = dir.path().to_path_buf();

    work.walk(&[&missing, &root], &create_args()).extensions(&["txt"]).run();

    assert_eq!(work.walk_failed.into_iter().collect::<Vec<_>>(), [missing]);
    assert_eq!(work.finished[0].root, root);
}

#[test]
fn empty_root_finishes_unchanged() {
    let dir = create_root(&[]);
    let work = TextFiles::default();
    let root = dir.path().to_path_buf();

    work.walk(&[&root], &create_args()).run();

    assert_eq!(work.finished.into_iter().collect::<Vec<_>>(), [Finished { root, records: Vec::new(), changed: false }]);
}

#[test]
fn checkpoints_processed_records_each_interval() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let work = TextFiles { slow: Some("b.txt"), ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).checkpoint_every(Duration::from_millis(10)).run();

    assert_eq!(work.checkpoints.into_iter().collect::<Vec<_>>(), [vec!["a.txt".to_owned()]]);
}

#[test]
fn checkpoints_every_file_count() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt"]);
    let work = TextFiles { slow: Some("c.txt"), ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).checkpoint_every_files(2).run();

    assert_eq!(sorted(work.checkpoints.iter().flat_map(|(_, records)| records)), ["a.txt", "b.txt"]);
    assert_eq!(finished_records(&work), ["a.txt", "b.txt", "c.txt"]);
}
