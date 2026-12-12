# walk-work

Walks folders in parallel, hands the files that need work to worker threads, and returns what happened as events.

A run has one walker thread, which walks the roots one after the other, and worker threads, which process the files. For each root, the walker skips the files an earlier run saved with the same size and submits the rest. The calling thread reads the results as an iterator of events.

## Install

```toml
[dependencies]
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.1.0" }
```

## Usage

The work is a `Work` trait implementation. Its records are what an earlier run saved for each file, in the client's own type:

| Item          | Runs on | Does                                                              |
| ------------- | ------- | ----------------------------------------------------------------- |
| `type Root`   |         | What a root is, such as a platform                                |
| `type Record` |         | What an earlier run saved for one file, such as a metadata row    |
| `type Output` |         | Result of processing one file                                     |
| `folder`      | walker  | Returns the folder of a root                                      |
| `load`        | walker  | Returns the records an earlier run saved for a root               |
| `record_path` | walker  | Returns the path of the file of a record, relative to the root    |
| `record_size` | walker  | Returns the size of the file of a record when it was saved        |
| `process`     | workers | Processes one file                                                |

```rust
use walk_work::{Event, Task, WalkWorkArgs, Work};

struct CoverRendering {
    overwrite: bool,
}

impl Work for CoverRendering {
    type Root = Platform;
    type Record = Cover;
    type Output = Rendering;

    fn folder(&self, platform: &Platform) -> PathBuf {
        platform.folder()
    }

    fn load(&self, platform: &Platform) -> Result<Vec<Cover>, walk_work::Error> {
        platform.load_covers()
    }

    fn record_path(cover: &Cover) -> &str {
        &cover.path
    }

    fn record_size(cover: &Cover) -> u64 {
        cover.size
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
            Event::Finished { root, kept, removed, changed } => runs[root].save(kept, removed, changed, platforms[root]),
            Event::Tick => runs.checkpoint_all(&platforms),
            Event::WalkFailed { root, error } => error!(platform = %platforms[root], %error, "Walking failed"),
        }
    }
});
```

| Setting      | Does                                                          |
| ------------ | ------------------------------------------------------------- |
| `folders`    | Walks only the root subfolders with these names, case ignored |
| `extensions` | Takes only the files with these extensions, case ignored      |
| `accept`     | Takes only the files whose name the `fn` accepts              |
| `tick_every` | Sends `Event::Tick` at this interval                          |

`roots` is a slice of references, so a `Vec<&Platform>` filtered by the caller goes in as it is.

`Task` is the file: `relative` (path from the root, with `/`), `path`, `size`, `modified`, and `queue_is_empty()`, which tells whether other files wait for a worker.

## Events

| Event        | When                                                                                       |
| ------------ | ------------------------------------------------------------------------------------------ |
| `Processed`  | A worker processed a file                                                                  |
| `Failed`     | A worker failed to process a file, or panicked on it                                       |
| `Skipped`    | The walk found a file with a record of the same size                                       |
| `Finished`   | The walk of a root ended and every file it submitted came back                             |
| `WalkFailed` | `load` failed, so the root was not walked, or the walk could not read an entry             |
| `Tick`       | The `tick_every` interval passed                                                           |

`root` is the position of the root in the roots slice. The iterator ends when the walker and every worker end.

`Finished` carries:

| Field     | Holds                                                                                              |
| --------- | -------------------------------------------------------------------------------------------------- |
| `kept`    | Records to keep: files found with the same size, and files not found when the walk did not list every file (failed entry, limit) |
| `removed` | Records of files not found, removed because the walk listed every file                             |
| `changed` | Whether the walk submitted files to the workers or removed records                                 |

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
