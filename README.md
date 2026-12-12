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
| `load`        | walker  | Adds the files an earlier run saved for a root to `Saved`                |
| `process`     | workers | Processes one file                                                       |

```rust
use walk_work::{Event, Saved, Task, WalkWorkArgs, Work};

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

    fn load(&self, platform: &Platform, saved: &mut Saved<()>) -> Result<(), walk_work::Error> {
        for (relative, size) in platform.load_covers()? {
            saved.add(relative, size, ());
        }
        Ok(())
    }

    fn process(&self, task: &Task) -> Result<Rendering, walk_work::Error> {
        render_cover(&task.path, self.overwrite)
    }
}
```

`walk` creates a run over the roots with the run arguments; its settings are methods, and `start` returns the events:

```rust
thread::scope(|scope| {
    let events = covers.walk(&platforms, &args)
        .folders(&["manuals"])
        .extensions(&["pdf"])
        .tick_every(Duration::from_secs(30))
        .start(scope);

    for event in events {
        match event {
            Event::Processed { root, task, output } => runs[root].add(task, output),
            Event::Failed { task, error, .. } => error!(path = %task.path.display(), %error, "Rendering failed"),
            Event::Skipped { task, .. } => info!(path = %task.path.display(), "Skipped"),
            Event::Finished { root, saved } => runs[root].save(saved, platforms[root]),
            Event::Tick => runs.checkpoint_all(&platforms),
            Event::WalkFailed { root, error } => error!(platform = %platforms[root], %error, "Walking failed"),
        }
    }
});
```

| Setting      | Does                                                                          |
| ------------ | ----------------------------------------------------------------------------- |
| `folders`    | Walks only the root subfolders with these names, case ignored                 |
| `extensions` | Takes only the files with these extensions, case ignored                      |
| `accept`     | Takes only the files whose name the `fn` accepts                              |
| `tick_every` | Sends `Event::Tick` at this interval                                          |

`roots` is a slice of references, so a `Vec<&Platform>` filtered by the caller goes in as it is.

`Task` is the file: `relative` (path from the root, with `/`), `path`, `size`, `modified`, and `queue_is_empty()`, which tells whether other files wait for a worker.

## Events

| Event        | When                                                                                       |
| ------------ | ------------------------------------------------------------------------------------------ |
| `Processed`  | A worker processed a file                                                                  |
| `Failed`     | A worker failed to process a file, or panicked on it                                       |
| `Skipped`    | The walk found a file an earlier run saved with the same size                              |
| `Finished`   | The walk of a root ended and every file it submitted came back; carries its `Saved`        |
| `WalkFailed` | `load` failed, so the root was not walked, or the walk could not read an entry             |
| `Tick`       | The `tick_every` interval passed                                                           |

`root` is the position of the root in the roots slice. The iterator ends when the walker and every worker end.

`Saved` holds the saved files of a root. `load` adds them with `add`; `Finished` hands it back with the files to keep and what the walk found:

| Item           | Holds                                                                                      |
| -------------- | ------------------------------------------------------------------------------------------ |
| `files`        | Saved files to keep, as `SavedFile`: `relative`, `size`, `data`                            |
| `removed`      | Saved files not found, removed because the walk listed every file                          |
| `kept_missing` | Saved files not found, kept because the walk did not list every file (failed entry, limit) |
| `changed()`    | Whether the walk submitted files to the workers or removed saved files                     |

## Arguments

`WalkWorkArgs` holds the arguments of a run. With the `clap` feature, it flattens into a `clap` parser:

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

| Argument            | Does                                                                         |
| ------------------- | ---------------------------------------------------------------------------- |
| `roots`             | Root folders to walk; a root is walked when its folder is inside one of them |
| `-j`, `--parallel`  | Parallel workers, the CPU count by default; the last one given wins          |
| `-f`, `--overwrite` | Process files already done, even when their size is unchanged                |
| `-n`, `--limit`     | Process at most N files                                                      |
| `-l`, `--log`       | `progress` (totals every few seconds) or `files` (one line per file)         |
