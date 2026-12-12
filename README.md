# walk-work

Walks folders in parallel, hands the files that need work to worker threads, and calls the work back with what happened.

A run walks the roots one after the other, each with `--threads-walk` threads, and processes the files with `--threads-work` threads. For each root, the walk skips the files with a loaded record of the same size and submits the rest. The walk and work threads read the disk at the same time. The calling thread collects the records each root gets and hands them back.

## Install

```toml
[dependencies]
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.1.0" }
```

## Usage

The work is a `Work` trait implementation. Its records are what a run saves for each file, in the client's own type: `load` returns the ones saved before, `work` returns a new one, and `root_finished` gets them all back once the root ends.

| Item                | Runs on | Does                                                                                   |
| ------------------- | ------- | -------------------------------------------------------------------------------------- |
| `type Root`         |         | What a root is, such as a platform, with its folder as `AsRef<Path>`                   |
| `type Record`       |         | What a run saves for one file, such as a metadata row                                  |
| `record_path`       | walk    | Returns the path of the file of a record, relative to the root                         |
| `record_size`       | walk    | Returns the size of the file of a record when it was saved                             |
| `load`              | walk    | Returns the records saved before for a root                                            |
| `work`              | workers | Processes one file into its record                                                     |
| `file_skipped`      | walk    | Gets a file with a record of the same size; optional                                   |
| `file_failed`       | workers | Gets a file that failed to process, with the error                                     |
| `root_failed`       | walk    | Gets a root whose `load` failed, so it is not walked, or whose entry could not be read |
| `root_checkpointed` | caller  | Gets the records of a root processed since its last checkpoint; optional               |
| `root_finished`     | caller  | Gets the records of a root once its walk ended and every file came back                |

```rust
use walk_work::{Task, WalkWorkArgs, Work};

struct CoverRendering {
    overwrite: bool,
}

impl Work for CoverRendering {
    type Root = Platform;
    type Record = Cover;

    fn record_path(cover: &Cover) -> &str {
        &cover.path
    }

    fn record_size(cover: &Cover) -> u64 {
        cover.size
    }

    fn load(&self, platform: &Platform) -> anyhow::Result<Vec<Cover>> {
        platform.load_covers()
    }

    fn work(&self, task: &Task) -> anyhow::Result<Cover> {
        render_cover(&task.path, self.overwrite)
    }

    fn file_failed(&self, task: &Task, error: anyhow::Error) {
        error!(path = %task.path.display(), %error, "Rendering failed");
    }

    fn root_failed(&self, platform: &Platform, error: anyhow::Error) {
        error!(%platform, %error, "Walking failed");
    }

    fn root_checkpointed(&self, platform: &Platform, covers: &[Cover]) {
        platform.append_covers(covers);
    }

    fn root_finished(&self, platform: &Platform, covers: Vec<Cover>, changed: bool) {
        if changed {
            platform.save_covers(&covers);
        }
    }
}
```

`walk` creates a run over the roots with the run arguments; its settings are methods, and `run` walks until every root ends:

```rust
covers.walk(&platforms, &args)
    .folders(&["manuals"])
    .extensions(&["pdf"])
    .checkpoint_every(Duration::from_secs(30))
    .run();
```

| Setting                  | Does                                                                                                      |
| ------------------------ | --------------------------------------------------------------------------------------------------------- |
| `folders`                | Walks only the root subfolders with these names, case ignored                                             |
| `extensions`             | Takes only the files with these extensions, case ignored                                                  |
| `accept`                 | Takes only the files whose name the `fn` accepts                                                          |
| `checkpoint_every`       | Calls `root_checkpointed` at this interval                                                                |
| `checkpoint_every_files` | Calls `root_checkpointed` for a root once this many of its files were processed since its last checkpoint |
| `max_queued`             | Holds at most this many files waiting for a worker; no limit without it                                   |

`roots` is a slice of references, so a `Vec<&Platform>` filtered by the caller goes in as it is.

`Task` is the file: `relative` (path from the root, with `/`), `path`, `size`, `modified`, and `queued()`, the number of files waiting for a worker, not counting the ones being processed.

`roots` in the arguments match the root folders resolved and case ignored, so a relative path or a different case selects the same roots.

The library does not catch panics: a panic in a `Work` method ends the run.

`root_finished` gets:

| Argument  | Holds                                                                                                                                                        |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `records` | Records kept, then the ones processed. Kept: files found with the same size, and files not found when the walk did not list every file (failed entry, limit) |
| `changed` | Whether the walk processed files or removed the records of files not found                                                                                   |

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

| Argument            | Does                                                                                     |
| ------------------- | ---------------------------------------------------------------------------------------- |
| `roots`             | Root folders to walk; a root is walked when its folder is inside one of them             |
| `--threads-walk`    | Threads that list the files of a root, the CPU count by default; the last one given wins |
| `--threads-work`    | Threads that process the files, the CPU count by default; the last one given wins        |
| `-f`, `--overwrite` | Process files already done, even when their size is unchanged                            |
| `-n`, `--limit`     | Process at most N files                                                                  |
