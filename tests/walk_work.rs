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

/// Work over the files of a test root with some files done before, failing to check, read or process one, or slow on one, that records what the run called.
#[derive(Default)]
struct TextFiles {
    done: &'static [&'static str],
    failing_check: Option<&'static str>,
    failing_read: Option<&'static str>,
    failing_work: Option<&'static str>,
    slow: Option<&'static str>,
    loads: boxcar::Vec<PathBuf>,
    processed: boxcar::Vec<String>,
    contents: boxcar::Vec<String>,
    ranges: boxcar::Vec<Vec<u8>>,
    read_queued: boxcar::Vec<usize>,
    work_queued: boxcar::Vec<usize>,
    skipped: boxcar::Vec<String>,
    failed: boxcar::Vec<String>,
    root_failed: boxcar::Vec<PathBuf>,
    stages: boxcar::Vec<(&'static str, PathBuf)>,
    checkpoints: boxcar::Vec<Vec<String>>,
    finished: boxcar::Vec<Finished>,
}

impl Work for TextFiles {
    type Root = PathBuf;
    type Loaded = Vec<String>;
    type Content = String;
    type Output = String;

    fn load(&self, root: &PathBuf) -> anyhow::Result<Vec<String>> {
        self.loads.push(root.clone());
        if !root.exists() {
            anyhow::bail!("root missing");
        }
        Ok(self.done.iter().map(|relative| relative.to_string()).collect())
    }

    fn is_processed(&self, done: &mut Vec<String>, task: &Task) -> anyhow::Result<bool> {
        if self.failing_check == Some(task.relative.as_str()) {
            anyhow::bail!("failing check");
        }
        let Some(position) = done.iter().position(|relative| *relative == task.relative) else {
            return Ok(false);
        };
        done.swap_remove(position);
        Ok(true)
    }

    fn read(&self, task: &Task) -> anyhow::Result<String> {
        if self.failing_read == Some(task.relative.as_str()) {
            anyhow::bail!("failing read");
        }
        self.read_queued.push(task.read_queued());
        self.ranges.push(task.read_range(1, 5)?);
        Ok(String::from_utf8(task.read()?)?)
    }

    fn work(&self, task: &Task, content: String) -> anyhow::Result<String> {
        if self.slow == Some(task.relative.as_str()) {
            thread::sleep(Duration::from_millis(100));
        }
        if self.failing_work == Some(task.relative.as_str()) {
            anyhow::bail!("failing work");
        }
        self.processed.push(task.relative.clone());
        self.contents.push(content);
        self.work_queued.push(task.work_queued());
        Ok(task.relative.clone())
    }

    fn file_skipped(&self, task: &Task) {
        self.skipped.push(task.relative.clone());
    }

    fn file_failed(&self, task: &Task, _error: anyhow::Error) {
        self.failed.push(task.relative.clone());
    }

    fn root_started(&self, root: &PathBuf) {
        self.stages.push(("started", root.clone()));
    }

    fn root_walked(&self, root: &PathBuf, _queued: usize) {
        self.stages.push(("walked", root.clone()));
    }

    fn root_failed(&self, root: &PathBuf, _error: anyhow::Error) {
        self.root_failed.push(root.clone());
    }

    fn root_checkpointed(&self, _root: &PathBuf, outputs: &[String]) {
        self.checkpoints.push(outputs.to_vec());
    }

    fn root_finished(&self, root: &PathBuf, loaded: Option<Vec<String>>, outputs: Vec<String>, complete: bool) {
        self.stages.push(("finished", root.clone()));
        self.finished.push(Finished { root: root.clone(), loaded: loaded.map(|done| sorted(done.iter())), outputs: sorted(outputs.iter()), complete });
    }
}

/// What `root_finished` got for a root: the sorted done files `is_processed` did not find, its sorted outputs, and whether the walk listed every file.
#[derive(Debug, PartialEq)]
struct Finished {
    root: PathBuf,
    loaded: Option<Vec<String>>,
    outputs: Vec<String>,
    complete: bool,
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
    WalkWorkArgs { roots: Vec::new(), threads_io: THREADS, threads_walk: None, threads_work: THREADS, overwrite: false, limit: None }
}

/// Sorted copy of the paths.
fn sorted<'a>(paths: impl Iterator<Item = &'a String>) -> Vec<String> {
    let mut paths = paths.cloned().collect::<Vec<_>>();
    paths.sort_unstable();
    paths
}

/// Outputs of the only finished root.
fn finished_outputs(work: &TextFiles) -> Vec<String> {
    assert_eq!(work.finished.count(), 1);
    work.finished[0].outputs.clone()
}

#[test]
fn processes_taken_files_then_finishes() {
    let dir = create_root(&["a.txt", "b.txt", "c.png"]);
    let work = TextFiles::default();
    let root = dir.path().to_path_buf();

    work.walk(&[&root], &create_args()).extensions(&["txt"]).run();

    assert_eq!(work.finished.into_iter().collect::<Vec<_>>(), [Finished { root, loaded: Some(Vec::new()), outputs: vec!["a.txt".into(), "b.txt".into()], complete: true }]);
}

#[test]
fn is_processed_skips_file() {
    let dir = create_root(&["done.txt", "new.txt"]);
    let work = TextFiles { done: &["done.txt", "gone.txt"], ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).extensions(&["txt"]).run();

    assert_eq!(sorted(work.skipped.iter().map(|(_, path)| path)), ["done.txt"]);
    assert_eq!(sorted(work.processed.iter().map(|(_, path)| path)), ["new.txt"]);
    assert_eq!(work.finished[0].loaded, Some(vec!["gone.txt".to_owned()]));
}

#[test]
fn is_processed_error_fails_file() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let work = TextFiles { failing_check: Some("a.txt"), ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).run();

    assert_eq!(sorted(work.failed.iter().map(|(_, path)| path)), ["a.txt"]);
    assert_eq!(finished_outputs(&work), ["b.txt"]);
}

#[test]
fn overwrite_skips_load_and_is_processed() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles { done: &["a.txt"], ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { overwrite: true, ..create_args() }).run();

    assert_eq!(work.loads.count(), 0);
    assert_eq!(work.finished[0].loaded, None);
    assert_eq!(finished_outputs(&work), ["a.txt"]);
}

#[test]
fn limit_finishes_incomplete() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { limit: NonZeroUsize::new(1), ..create_args() }).run();

    assert_eq!(work.processed.count(), 1);
    assert!(!work.finished[0].complete);
}

#[test]
fn limit_counts_only_queued_files() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt"]);
    let work = TextFiles { done: &["a.txt", "b.txt"], ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { limit: NonZeroUsize::new(1), ..create_args() }).run();

    assert_eq!(finished_outputs(&work), ["c.txt"]);
}

#[test]
fn max_read_queued_processes_every_file() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt", "d.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).max_read_queued(1).run();

    assert_eq!(finished_outputs(&work), ["a.txt", "b.txt", "c.txt", "d.txt"]);
}

#[test]
fn walk_waiting_on_full_read_queue_lends_its_io_thread() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt", "d.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { threads_io: NonZeroUsize::MIN, ..create_args() }).max_read_queued(1).run();

    assert_eq!(finished_outputs(&work), ["a.txt", "b.txt", "c.txt", "d.txt"]);
}

#[test]
fn walk_taking_every_io_thread_still_reads() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { threads_walk: Some(THREADS), ..create_args() }).run();

    assert_eq!(finished_outputs(&work), ["a.txt", "b.txt"]);
}

#[test]
fn max_work_queued_processes_every_file() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt", "d.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).max_work_queued(1).run();

    assert_eq!(finished_outputs(&work), ["a.txt", "b.txt", "c.txt", "d.txt"]);
}

#[test]
fn work_gets_read_content() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).run();

    assert_eq!(work.contents.into_iter().collect::<Vec<_>>(), ["x"]);
}

#[test]
fn read_range_gets_part_of_file() {
    let dir = create_root(&["a.txt"]);
    fs::write(dir.path().join("a.txt"), "hello world").unwrap();
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).run();

    assert_eq!(work.ranges.into_iter().collect::<Vec<_>>(), [b"ello ".to_vec()]);
}

#[test]
fn folders_walk_only_those_folders() {
    let dir = create_root(&["Manuals/a.txt", "Manuals/sub/b.txt", "other/c.txt", "d.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).folders(&["manuals"]).run();

    assert_eq!(finished_outputs(&work), ["Manuals/a.txt", "Manuals/sub/b.txt"]);
}

#[test]
fn skip_folders_leave_out_those_folders_at_any_depth() {
    let dir = create_root(&["a.txt", "Frames/b.txt", "video/frames/c.txt", "video/d.txt", "video/@eaDir/e.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).skip_folders(&["frames"]).run();

    assert_eq!(finished_outputs(&work), ["a.txt", "video/d.txt"]);
}

#[test]
fn synology_folders_are_skipped_without_skip_folders() {
    let dir = create_root(&["a.txt", "@eaDir/a.txt/SYNOFILE_THUMB_M.jpg", "sub/@EADIR/b.txt", "#recycle/c.txt", "#snapshot/GMT-2026/d.txt", "sub/e.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).run();

    assert_eq!(finished_outputs(&work), ["a.txt", "sub/e.txt"]);
}

#[test]
fn accept_takes_only_accepted_names() {
    let dir = create_root(&["a.txt", "a-frame.txt", "b.png"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &create_args()).accept(|name| !name.contains("frame")).run();

    assert_eq!(finished_outputs(&work), ["a.txt", "b.png"]);
}

#[test]
fn roots_select_root_folders() {
    let first = create_root(&["a.txt"]);
    let second = create_root(&["b.txt"]);
    let work = TextFiles::default();
    let second_root = second.path().to_path_buf();

    work.walk(&[&first.path().to_path_buf(), &second_root], &WalkWorkArgs { roots: vec![second_root.clone()], ..create_args() }).run();

    assert_eq!(work.finished.into_iter().collect::<Vec<_>>(), [Finished { root: second_root, loaded: Some(Vec::new()), outputs: vec!["b.txt".into()], complete: true }]);
}

#[test]
fn roots_match_case_and_resolved_folders() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();
    let root = dir.path().to_path_buf();

    work.walk(&[&root], &WalkWorkArgs { roots: vec![PathBuf::from(root.to_string_lossy().to_uppercase()).join(".")], ..create_args() }).run();

    assert_eq!(finished_outputs(&work), ["a.txt"]);
}

#[test]
fn args_select_the_roots_the_walk_selects() {
    let first = create_root(&[]);
    let second = create_root(&[]);
    let args = WalkWorkArgs { roots: vec![PathBuf::from(second.path().to_string_lossy().to_uppercase())], ..create_args() };

    assert!(!args.selects(first.path()));
    assert!(args.selects(second.path()));
    assert!(create_args().selects(first.path()));
}

#[test]
fn handled_file_is_not_queued() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();

    work.walk(&[&dir.path().to_path_buf()], &WalkWorkArgs { threads_io: NonZeroUsize::MIN, ..create_args() }).run();

    assert_eq!(work.read_queued.into_iter().collect::<Vec<_>>(), [0]);
    assert_eq!(work.work_queued.into_iter().collect::<Vec<_>>(), [0]);
}

#[test]
fn failed_read_still_finishes_root() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let work = TextFiles { failing_read: Some("a.txt"), ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).run();

    assert_eq!(sorted(work.failed.iter().map(|(_, path)| path)), ["a.txt"]);
    assert_eq!(finished_outputs(&work), ["b.txt"]);
}

#[test]
fn failed_work_still_finishes_root() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let work = TextFiles { failing_work: Some("a.txt"), ..TextFiles::default() };

    work.walk(&[&dir.path().to_path_buf()], &create_args()).run();

    assert_eq!(sorted(work.failed.iter().map(|(_, path)| path)), ["a.txt"]);
    assert_eq!(finished_outputs(&work), ["b.txt"]);
}

#[test]
fn load_error_fails_walk() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();
    let missing = dir.path().join("missing");
    let root = dir.path().to_path_buf();

    work.walk(&[&missing, &root], &create_args()).extensions(&["txt"]).run();

    assert_eq!(work.root_failed.into_iter().collect::<Vec<_>>(), [missing]);
    assert_eq!(work.finished[0].root, root);
}

#[test]
fn root_starts_then_walks_then_finishes() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();
    let missing = dir.path().join("missing");
    let root = dir.path().to_path_buf();

    work.walk(&[&missing, &root], &create_args()).extensions(&["txt"]).run();

    assert_eq!(work.stages.into_iter().collect::<Vec<_>>(), [("started", root.clone()), ("walked", root.clone()), ("finished", root)]);
}

#[test]
fn overwrite_still_starts_and_walks_root() {
    let dir = create_root(&["a.txt"]);
    let work = TextFiles::default();
    let root = dir.path().to_path_buf();

    work.walk(&[&root], &WalkWorkArgs { overwrite: true, ..create_args() }).run();

    assert_eq!(work.stages.iter().map(|(_, (stage, _))| *stage).collect::<Vec<_>>(), ["started", "walked", "finished"]);
}

#[test]
fn empty_root_finishes_with_no_outputs() {
    let dir = create_root(&[]);
    let work = TextFiles::default();
    let root = dir.path().to_path_buf();

    work.walk(&[&root], &create_args()).run();

    assert_eq!(work.finished.into_iter().collect::<Vec<_>>(), [Finished { root, loaded: Some(Vec::new()), outputs: Vec::new(), complete: true }]);
}

#[test]
fn checkpoints_processed_outputs_each_interval() {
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

    assert_eq!(sorted(work.checkpoints.iter().flat_map(|(_, outputs)| outputs)), ["a.txt", "b.txt"]);
    assert_eq!(finished_outputs(&work), ["a.txt", "b.txt", "c.txt"]);
}
