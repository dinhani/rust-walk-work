use std::ffi::OsStr;
use std::fs;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use tempfile::TempDir;
use walk_work::Entry;
use walk_work::Error;
use walk_work::Event;
use walk_work::Folders;
use walk_work::Queue;
use walk_work::Task;
use walk_work::Tracking;
use walk_work::WalkWork;
use walk_work::Work;
use walk_work::has_extension;

const WORKERS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// Work over `.txt` files that knows some files already, fails on one and returns the relative path.
#[derive(Default)]
struct TextFiles {
    known: &'static [(&'static str, u64)],
    failing: Option<&'static str>,
    delay: Duration,
}

impl Work for TextFiles {
    type Root = PathBuf;
    type Known = Tracking<()>;
    type Kind = ();
    type Worker = ();
    type Output = String;

    fn folder(&self, root: &PathBuf) -> PathBuf {
        root.clone()
    }

    fn open(&self, root: &PathBuf) -> Result<Tracking<()>, Error> {
        if !root.exists() {
            return Err("root missing".into());
        }
        let mut known = Tracking::with_capacity(self.known.len(), false);
        for (relative, size) in self.known {
            known.insert(relative, *size, ());
        }
        Ok(known)
    }

    fn accept(&self, file_name: &OsStr) -> Option<()> {
        has_extension(file_name, &["txt"]).then_some(())
    }

    fn is_done(&self, known: &Tracking<()>, entry: &Entry) -> bool {
        known.mark_found(&entry.relative, entry.size)
    }

    fn create_worker(&self) -> Result<(), Error> {
        Ok(())
    }

    fn process(&self, _: &mut (), task: &Task<()>, _: &Queue) -> Result<String, Error> {
        thread::sleep(self.delay);
        if self.failing == Some(task.entry.relative.as_str()) {
            return Err("failing file".into());
        }
        Ok(task.entry.relative.clone())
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

/// Runs the work and collects its events.
fn run<'env>(walk_work: WalkWork<'env, TextFiles>) -> Vec<Event<TextFiles>> {
    thread::scope(|scope| walk_work.start(scope).collect())
}

/// Sorted relative paths of the processed tasks.
fn processed(events: &[Event<TextFiles>]) -> Vec<&str> {
    let mut paths = events.iter().filter_map(|event| if let Event::Processed { output, .. } = event { Some(output.as_str()) } else { None }).collect::<Vec<_>>();
    paths.sort_unstable();
    paths
}

#[test]
fn processes_accepted_files_then_finishes() {
    let dir = create_root(&["a.txt", "b.txt", "c.png"]);
    let (work, roots) = (TextFiles::default(), [dir.path().to_path_buf()]);

    let events = run(WalkWork::new(&work, &roots, WORKERS));

    assert_eq!(processed(&events), ["a.txt", "b.txt"]);
    assert!(matches!(events.last(), Some(Event::Finished { root: 0 })));
}

#[test]
fn skips_done_files() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let (work, roots) = (TextFiles { known: &[("a.txt", 1)], ..TextFiles::default() }, [dir.path().to_path_buf()]);

    let events = run(WalkWork::new(&work, &roots, WORKERS));

    assert_eq!(processed(&events), ["b.txt"]);
}

#[test]
fn limit_stops_walk_with_partial_coverage() {
    let dir = create_root(&["a.txt", "b.txt", "c.txt"]);
    let (work, roots) = (TextFiles::default(), [dir.path().to_path_buf()]);

    let events = run(WalkWork::new(&work, &roots, WORKERS).limit(NonZeroUsize::new(1)));

    assert_eq!(processed(&events).len(), 1);
    assert!(events.iter().any(|event| matches!(event, Event::Walked { report, .. } if report.coverage.partial())));
}

#[test]
fn named_folders_walk_only_those_folders() {
    let dir = create_root(&["Manuals/a.txt", "Manuals/sub/b.txt", "other/c.txt", "d.txt"]);
    let (work, roots) = (TextFiles::default(), [dir.path().to_path_buf()]);

    let events = run(WalkWork::new(&work, &roots, WORKERS).folders(Folders::Named(&["manuals"])));

    assert_eq!(processed(&events), ["Manuals/a.txt", "Manuals/sub/b.txt"]);
}

#[test]
fn failed_task_still_finishes_root() {
    let dir = create_root(&["a.txt", "b.txt"]);
    let (work, roots) = (TextFiles { failing: Some("a.txt"), ..TextFiles::default() }, [dir.path().to_path_buf()]);

    let events = run(WalkWork::new(&work, &roots, WORKERS));

    assert!(events.iter().any(|event| matches!(event, Event::Failed { task, .. } if task.entry.relative == "a.txt")));
    assert!(matches!(events.last(), Some(Event::Finished { root: 0 })));
}

#[test]
fn open_error_fails_walk() {
    let dir = create_root(&["a.txt"]);
    let (work, roots) = (TextFiles::default(), [dir.path().join("missing"), dir.path().to_path_buf()]);

    let events = run(WalkWork::new(&work, &roots, WORKERS));

    assert!(matches!(events.first(), Some(Event::WalkFailed { root: 0, .. })));
    assert!(matches!(events.last(), Some(Event::Finished { root: 1 })));
}

#[test]
fn empty_root_walks_then_finishes() {
    let dir = create_root(&[]);
    let (work, roots) = (TextFiles::default(), [dir.path().to_path_buf()]);

    let events = run(WalkWork::new(&work, &roots, WORKERS));

    assert!(matches!(events.as_slice(), [Event::Walked { root: 0, .. }, Event::Finished { root: 0 }]));
}

#[test]
fn ticks_each_interval() {
    let dir = create_root(&["a.txt"]);
    let (work, roots) = (TextFiles { delay: Duration::from_millis(100), ..TextFiles::default() }, [dir.path().to_path_buf()]);

    let events = run(WalkWork::new(&work, &roots, WORKERS).tick_every(Duration::from_millis(10)));

    assert!(events.iter().any(|event| matches!(event, Event::Tick)));
}
