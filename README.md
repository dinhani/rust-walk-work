# walk-work

Walks folders in parallel, hands the files that need work to worker threads, and returns what happened as events.

A run has one walker thread, which walks the roots one after the other and submits the files that need work, and worker threads, which process them. The calling thread reads the results as an iterator of events.

## Install

```toml
[dependencies]
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.1.0" }
```

## Usage

The work is a `Work` trait implementation:

| Method          | Runs on        | Does                                                        |
| --------------- | -------------- | ----------------------------------------------------------- |
| `folder`        | walker         | Returns the folder of a root                                |
| `open`          | walker         | Loads what is already known about a root, before its walk   |
| `accept`        | walker threads | Takes a file by its name, and tells what kind it is         |
| `is_done`       | walker threads | Tells whether a file needs no work                          |
| `create_worker` | each worker    | Creates the state a worker keeps between tasks              |
| `process`       | workers        | Processes one task                                          |

```rust
struct Covers {
    overwrite: bool,
}

impl Work for Covers {
    type Root = Platform;
    type Known = Tracking<()>;
    type Kind = ();
    type Worker = ();
    type Output = Rendering;

    fn folder(&self, platform: &Platform) -> PathBuf {
        platform.folder()
    }

    fn open(&self, platform: &Platform) -> Result<Tracking<()>, Error> {
        let mut known = Tracking::with_capacity(1024, self.overwrite);
        for (relative, size) in platform.load_covers()? {
            known.insert(&relative, size, ());
        }
        Ok(known)
    }

    fn accept(&self, file_name: &OsStr) -> Option<()> {
        has_extension(file_name, &["pdf"]).then_some(())
    }

    fn is_done(&self, known: &Tracking<()>, entry: &Entry) -> bool {
        known.mark_found(&entry.relative, entry.size)
    }

    fn create_worker(&self) -> Result<(), Error> {
        Ok(())
    }

    fn process(&self, _: &mut (), task: &Task<()>, _: &Queue) -> Result<Rendering, Error> {
        render_cover(&task.entry.path, self.overwrite)
    }
}
```

The settings go through the `WalkWork` builder, and `start` returns the events:

```rust
thread::scope(|scope| {
    let events = WalkWork::new(&covers, &platforms, workers)
        .folders(Folders::Named(&["manuals"]))
        .limit(limit)
        .tick_every(Duration::from_secs(30))
        .start(scope);

    for event in events {
        match event {
            Event::Processed { root, task, output } => runs[root].add(task, output),
            Event::Failed { task, error, .. } => error!(path = %task.entry.path.display(), %error, "Rendering failed"),
            Event::Walked { root, known, report } => runs[root].walked(known, report),
            Event::Finished { root } => runs[root].save(&platforms[root]),
            Event::Unfinished { root } => runs[root].checkpoint(&platforms[root]),
            Event::Tick => runs.checkpoint_all(&platforms),
            Event::WalkFailed { root, error } => error!(platform = %platforms[root], %error, "Opening failed"),
            Event::EntryFailed { error, .. } => error!(%error, "Walking failed"),
            Event::WorkerFailed { error } => error!(%error, "Creating worker failed"),
        }
    }
});
```

## Events

| Event          | When                                                                  |
| -------------- | --------------------------------------------------------------------- |
| `Processed`    | A worker processed a task                                             |
| `Failed`       | A worker failed to process a task                                     |
| `Walked`       | The walk of a root ended; carries what `open` loaded and the totals   |
| `Finished`     | The walk of a root ended and every task it submitted came back        |
| `Unfinished`   | The run ended before a root that had events finished                  |
| `WalkFailed`   | `open` failed, so the root was not walked                             |
| `EntryFailed`  | The walk could not read an entry; the coverage of the root is partial |
| `WorkerFailed` | `create_worker` failed, so the run has one worker less                |
| `Tick`         | The `tick_every` interval passed                                      |

`root` is the position of the root in the roots slice. The iterator ends when the walker and every worker end.

## Arguments

With the `clap` feature, `WalkWorkArgs` holds the command-line arguments of a run, to flatten into a `clap` parser:

```toml
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.1.0", features = ["clap"] }
```

```rust
#[derive(Parser)]
struct Args {
    #[command(flatten)]
    run: WalkWorkArgs,
}
```

| Argument           | Does                                                                   |
| ------------------ | ---------------------------------------------------------------------- |
| `roots`            | Root folders to scan; `includes(folder)` tells whether one is selected |
| `-j`, `--parallel` | Parallel workers, the CPU count by default; the last one given wins    |
| `-f`, `--overwrite`| Process files already done                                             |
| `-n`, `--limit`    | Process at most N files                                                |
| `-l`, `--log`      | `progress` (totals every few seconds) or `files` (one line per file)   |

## Tracking

`Tracking<T>` holds the files already known for a root, by relative path, with their size and a value. `mark_found` marks a file as seen when its size is unchanged, or as replaced when it changed. After the walk, `removed` counts the files gone and `into_kept` returns the files to keep. When the walk did not list every file (`WalkCoverage::Partial`, after a failed entry or the limit), the missing files are kept instead of removed.
