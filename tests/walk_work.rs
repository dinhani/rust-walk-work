use std::fs;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use tempfile::TempDir;
use walk_work::Error;
use walk_work::Event;
use walk_work::Files;
use walk_work::Folders;
use walk_work::SavedFile;
use walk_work::Task;
use walk_work::Walk;
use walk_work::WalkWork;
use walk_work::Work;

const WORKERS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// Work over text files with some files saved, failing or panicking on one, that returns the relative path.
#[derive(Default)]
struct TextFiles {
    saved: &'static [(&'static str, u64)],
    failing: Option<&'static str>,
    panicking: Option<&'static str>,
    delay: Duration,
}

impl Work for TextFiles {
    type Root = PathBuf;
    type Saved = ();
    type Output = String;

    fn folder(&self, root: &PathBuf) -> PathBuf {
        root.clone()
    }

    fn load(&self, root: &PathBuf) -> Result<Vec<SavedFile<()>>, Error> {
        if !root.exists() {
            return Err("root missing".into());
        }
        Ok(self.saved.iter().map(|(relative, size)| SavedFile { relative: relative.to_string(), size: *size, data: () }).collect())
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

/// Creates a run of the work over the roots that takes the `.txt` files.
fn create_walk_work<'env>(work: &'env TextFiles, roots: &'env [&'env PathBuf]) -> WalkWork<'env, TextFiles> {
    WalkWork::new(work, roots, WORKERS).files(Files::Extensions(&["txt"]))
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

/// What the walk of the first finished root found.
fn finished(events: &[Event<TextFiles>]) -> &Walk<()> {
    events.iter().find_map(|event| if let Event::Finished { walk, .. } = event { Some(walk) } else { None }).unwrap()
}

/// Sorted relative paths of the kept files.
fn kept(walk: &Walk<()>) -> Vec<&str> {
    let mut paths = walk.kept.iter().map(|saved| saved.relative.as_str()).collect::<Vec<_>>();
    paths.sort_unstable();
    paths
}

#[test]
fn processes_taken_files_then_finishes() {
    let dir = create_root(&["a.txt", "b.txt", "c.png"]);
    let (work, root) = (TextFiles::default(), dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]));

    assert_eq!(processed(&events), ["a.txt", "b.txt"]);
    assert!(matches!(events.last(), Some(Event::Finished { root: 0, .. })));
}

#[test]
fn skips_saved_files_with_same_size() {
    let dir = create_root(&["same.txt", "changed.txt", "new.txt"]);
    let (work, root) = (TextFiles { saved: &[("same.txt", 1), ("changed.txt", 9)], ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]));

    assert_eq!(processed(&events), ["changed.txt", "new.txt"]);
    assert!(events.iter().any(|event| matches!(event, Event::Skipped { task, .. } if task.relative == "same.txt")));
    assert_eq!(kept(finished(&events)), ["same.txt"]);
}

#[test]
fn complete_walk_removes_missing_files() {
    let dir = create_root(&["a.txt"]);
    let (work, root) = (TextFiles { saved: &[("a.txt", 1), ("gone.txt", 1)], ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]));

    let walk = finished(&events);
    assert_eq!((walk.removed, walk.kept_missing), (1, 0));
    assert_eq!(kept(walk), ["a.txt"]);
}

#[test]
fn limit_stops_walk_and_keeps_missing_files() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt"]);
    let (work, root) = (TextFiles { saved: &[("gone.txt", 1)], ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]).limit(NonZeroUsize::new(1)));

    let walk = finished(&events);
    assert_eq!(processed(&events).len(), 1);
    assert_eq!((walk.removed, walk.kept_missing), (0, 1));
    assert_eq!(kept(walk), ["gone.txt"]);
}

#[test]
fn overwrite_processes_saved_files() {
    let dir = create_root(&["a.txt"]);
    let (work, root) = (TextFiles { saved: &[("a.txt", 1)], ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]).overwrite(true));

    assert_eq!(processed(&events), ["a.txt"]);
    assert!(finished(&events).kept.is_empty());
}

#[test]
fn named_folders_walk_only_those_folders() {
    let dir = create_root(&["Manuals/a.txt", "Manuals/sub/b.txt", "other/c.txt", "d.txt"]);
    let (work, root) = (TextFiles::default(), dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]).folders(Folders::Named(&["manuals"])));

    assert_eq!(processed(&events), ["Manuals/a.txt", "Manuals/sub/b.txt"]);
}

#[test]
fn matching_files_take_only_accepted_names() {
    let dir = create_root(&["a.txt", "a-frame.txt", "b.png"]);
    let (work, root) = (TextFiles::default(), dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]).files(Files::Matching(|name| name.to_str().is_some_and(|name| !name.contains("frame")))));

    assert_eq!(processed(&events), ["a.txt", "b.png"]);
}

#[test]
fn failed_file_still_finishes_root() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let (work, root) = (TextFiles { failing: Some("a.txt"), ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]));

    assert!(events.iter().any(|event| matches!(event, Event::Failed { task, .. } if task.relative == "a.txt")));
    assert!(matches!(events.last(), Some(Event::Finished { root: 0, .. })));
}

#[test]
fn panicking_file_fails_and_root_finishes() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let (work, root) = (TextFiles { panicking: Some("a.txt"), ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]));

    assert!(events.iter().any(|event| matches!(event, Event::Failed { task, error, .. } if task.relative == "a.txt" && error.to_string() == "panicked: panicking file")));
    assert_eq!(processed(&events), ["b.txt"]);
    assert!(matches!(events.last(), Some(Event::Finished { root: 0, .. })));
}

#[test]
fn load_error_fails_walk() {
    let dir = create_root(&["a.txt"]);
    let (work, missing, root) = (TextFiles::default(), dir.path().join("missing"), dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&missing, &root]));

    assert!(matches!(events.first(), Some(Event::WalkFailed { root: 0, .. })));
    assert!(matches!(events.last(), Some(Event::Finished { root: 1, .. })));
}

#[test]
fn empty_root_finishes() {
    let dir = create_root(&[]);
    let (work, root) = (TextFiles::default(), dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]));

    assert!(matches!(events.as_slice(), [Event::Finished { root: 0, walk }] if walk.queued == 0));
}

#[test]
fn ticks_each_interval() {
    let dir = create_root(&["a.txt"]);
    let (work, root) = (TextFiles { delay: Duration::from_millis(100), ..TextFiles::default() }, dir.path().to_path_buf());

    let events = run(create_walk_work(&work, &[&root]).tick_every(Duration::from_millis(10)));

    assert!(events.iter().any(|event| matches!(event, Event::Tick)));
}

#[cfg(feature = "clap")]
#[test]
fn args_roots_select_root_folders() {
    use clap::Parser;
    use walk_work::WalkWorkArgs;

    /// Command that flattens the run arguments.
    #[derive(Parser)]
    struct Command {
        #[command(flatten)]
        run: WalkWorkArgs,
    }

    let (first, second) = (create_root(&["a.txt"]), create_root(&["b.txt"]));
    let (work, first_root, second_root) = (TextFiles::default(), first.path().to_path_buf(), second.path().to_path_buf());
    let args = Command::parse_from(["program", second.path().to_str().unwrap()]).run;

    let events = run(WalkWork::from_args(&work, &[&first_root, &second_root], &args));

    assert_eq!(processed(&events), ["b.txt"]);
    assert!(matches!(events.as_slice(), [.., Event::Finished { root: 1, .. }]));
}
