# walk-work

Walks folders in parallel, hands the files that need work to worker threads, and returns what happened as events.

A run has one walker thread, which walks the roots one after the other, and worker threads, which process the files. For each root, the walker skips the files an earlier run saved with the same size and submits the rest. The calling thread reads the results as an iterator of events.

## Install

```toml
[dependencies]
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.1.0" }
```

## Usage

The work is a `Work` trait implementation:

| Item          | Runs on | Does                                                                     |
| ------------- | ------- | ------------------------------------------------------------------------ |
| `type Root`   |         | What a root is, such as a platform                                       |
| `type Saved`  |         | What an earlier run saved for a file, `()` when only path and size count |
| `type Output` |         | Result of processing one file                                            |
| `folder`      | walker  | Returns the folder of a root                                             |
| `load`        | walker  | Returns the files an earlier run saved for a root, as `SavedFile`        |
| `process`     | workers | Processes one file                                                       |

```rust
use walk_work::{Event, Files, Folders, SavedFile, Task, WalkWork, Work};

struct CoverRendering {
    overwrite: bool,
}

impl Work for CoverRendering {
    type Root = Platform;
    type Saved = ();
    type Output = Rendering;

    fn folder(&self, platform: &Platform) -> PathBuf {
        platform.folder()
    }

    fn load(&self, platform: &Platform) -> Result<Vec<SavedFile<()>>, walk_work::Error> {
        Ok(platform.load_covers()?.into_iter().map(|(relative, size)| SavedFile { relative, size, data: () }).collect())
    }

    fn process(&self, task: &Task) -> Result<Rendering, walk_work::Error> {
        render_cover(&task.path, self.overwrite)
    }
}
```

The settings go through the `WalkWork` builder, and `start` returns the events:

```rust
thread::scope(|scope| {
    let events = WalkWork::new(&covers, &platforms, workers)
        .folders(Folders::Named(&["manuals"]))
        .files(Files::Extensions(&["pdf"]))
        .limit(limit)
        .tick_every(Duration::from_secs(30))
        .start(scope);

    for event in events {
        match event {
            Event::Processed { root, task, output } => runs[root].add(task, output),
            Event::Failed { task, error, .. } => error!(path = %task.path.display(), %error, "Rendering failed"),
            Event::Skipped { task, .. } => info!(path = %task.path.display(), "Skipped"),
            Event::Finished { root, walk } => runs[root].save(walk, platforms[root]),
            Event::Tick => runs.checkpoint_all(&platforms),
            Event::WalkFailed { root, error } => error!(platform = %platforms[root], %error, "Walking failed"),
        }
    }
});
```

`roots` is a slice of references, so a `Vec<&Platform>` filtered by the caller goes in as it is.

| Setting      | Does                                                                                         |
| ------------ | -------------------------------------------------------------------------------------------- |
| `folders`    | `Folders::All`, or `Folders::Named` to walk only the root subfolders with those names        |
| `files`      | `Files::All`, `Files::Extensions` to take files by extension, or `Files::Matching` with a `fn` |
| `overwrite`  | Processes saved files again even when their size is unchanged                                |
| `limit`      | Submits at most this many files in the whole run                                             |
| `tick_every` | Sends `Event::Tick` at this interval                                                         |

`Task` is the file: `relative` (path from the root, with `/`), `path`, `size`, `modified`, and `queue_is_empty()`, which tells whether other files wait for a worker.

## Events

| Event        | When                                                                                       |
| ------------ | ------------------------------------------------------------------------------------------ |
| `Processed`  | A worker processed a file                                                                  |
| `Failed`     | A worker failed to process a file, or panicked on it                                       |
| `Skipped`    | The walk found a file an earlier run saved with the same size                              |
| `Finished`   | The walk of a root ended and every file it submitted came back; carries a `Walk`           |
| `WalkFailed` | `load` failed, so the root was not walked, or the walk could not read an entry             |
| `Tick`       | The `tick_every` interval passed                                                           |

`root` is the position of the root in the roots slice. The iterator ends when the walker and every worker end.

`Walk` sums up a root from its saved files:

| Field          | Holds                                                                                  |
| -------------- | -------------------------------------------------------------------------------------- |
| `queued`       | Files submitted to the workers                                                         |
| `removed`      | Saved files not found, removed because the walk listed every file                      |
| `kept_missing` | Saved files not found, kept because the walk did not list every file (failed entry, limit) |
| `kept`         | Saved files to keep, as `SavedFile`                                                    |

## Arguments

With the `clap` feature, `WalkWorkArgs` holds the command-line arguments of a run, to flatten into a `clap` parser, and `WalkWork::from_args` takes the roots selection, workers, limit and overwrite from it:

```toml
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.1.0", features = ["clap"] }
```

```rust
#[derive(Parser)]
struct Args {
    #[command(flatten)]
    run: WalkWorkArgs,
}

let events = WalkWork::from_args(&covers, &platforms, &args.run).start(scope);
```

| Argument            | Does                                                                         |
| ------------------- | ---------------------------------------------------------------------------- |
| `roots`             | Root folders to walk; a root is walked when its folder is inside one of them |
| `-j`, `--parallel`  | Parallel workers, the CPU count by default; the last one given wins          |
| `-f`, `--overwrite` | Process files already done                                                   |
| `-n`, `--limit`     | Process at most N files                                                      |
| `-l`, `--log`       | `progress` (totals every few seconds) or `files` (one line per file)         |
