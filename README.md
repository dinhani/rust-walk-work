# walk-work

Walks folders in parallel, hands the files that need work to read threads and then to worker threads, and calls the work back with what happened.

A run walks several roots at once, one per walk thread, reads the files, and processes what they read with `--threads-work` threads. The walk and the readers share `--threads-io` threads, so the disk never serves more than that many at once: while the walk runs, it takes `--threads-walk` of them, half by default, and the readers the rest. A walk thread waiting on a full read queue (`max_read_queued`) lends its thread to the readers, and each walk thread gives its I/O thread to the readers once it runs out of roots. For each root, the walk skips the files the work tells are already processed and submits the rest to the readers. Each reader hands the content of its file to the workers, so the disk and the processing have their own thread counts: few I/O threads keep a hard disk from thrashing while every CPU processes. The calling thread collects the outputs of each root and hands them back.

## Install

```toml
[dependencies]
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.2.0" }
```

## Usage

The work is a `Work` trait implementation. The library keeps no records: `load` gets what the client needs for a root, such as the records an earlier run saved, `is_processed` tells from it whether a file is already done, `work` returns an output from what `read` got, and `root_finished` gets the loaded state and the outputs back once the root ends, for the client to merge and save.

| Item                | Runs on         | Does                                                                                          |
| ------------------- | --------------- | --------------------------------------------------------------------------------------------- |
| `type Root`         |                 | What a root is, such as a platform, with its folder as `AsRef<Path>`                          |
| `type Loaded`       |                 | What `load` gets for a root, such as the records saved before                                 |
| `type Content`      |                 | What `read` gets from one file for `work`, such as its bytes; `()` to read in `work`          |
| `type Output`       |                 | What `work` returns for one file, such as a metadata row; `()` when nothing is saved          |
| `load`              | walk            | Returns the loaded state of a root; not called with `--overwrite`                             |
| `is_processed`      | walk            | Tells from the loaded state whether a file is already processed; not called with `--overwrite` |
| `read`              | readers         | Reads the content of one file                                                                 |
| `work`              | workers         | Processes one file and its content into its output                                            |
| `file_skipped`      | walk            | Gets a file `is_processed` told is processed; optional                                        |
| `file_failed`       | walk/readers/workers | Gets a file whose check, read or processing failed, with the error; optional             |
| `root_started`      | walk            | Gets a root once its walk starts, after `load` or with `--overwrite`; optional                |
| `root_walked`       | walk            | Gets a root once its walk ended, with how many files it submitted, before they come back; optional |
| `root_failed`       | walk            | Gets a root whose `load` failed, so it is not walked, or whose entry could not be read; optional |
| `root_checkpointed` | caller          | Gets the outputs of a root processed since its last checkpoint; optional                      |
| `root_finished`     | caller          | Gets the loaded state and outputs of a root once its walk ended and every file came back; optional |

```rust
use walk_work::{Task, WalkWorkArgs, Work};

struct CoverRendering;

impl Work for CoverRendering {
    type Root = Platform;
    type Loaded = HashMap<String, Cover>;
    type Content = Vec<u8>;
    type Output = Cover;

    fn load(&self, platform: &Platform) -> anyhow::Result<HashMap<String, Cover>> {
        platform.load_covers()
    }

    fn is_processed(&self, covers: &mut HashMap<String, Cover>, task: &Task) -> anyhow::Result<bool> {
        Ok(covers.get(&task.relative).is_some_and(|cover| cover.size == task.size))
    }

    fn read(&self, task: &Task) -> anyhow::Result<Vec<u8>> {
        task.read()
    }

    fn work(&self, task: &Task, pdf: Vec<u8>) -> anyhow::Result<Cover> {
        render_cover(&task.path, &pdf)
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

    fn root_finished(&self, platform: &Platform, loaded: Option<HashMap<String, Cover>>, covers: Vec<Cover>, complete: bool) {
        platform.save_covers(loaded, covers, complete);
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
| `skip_folders`           | Skips the folders with these names at any depth, case ignored, and everything inside them, on top of the Synology system folders |
| `extensions`             | Takes only the files with these extensions, case ignored                                                  |
| `accept`                 | Takes only the files whose name the `fn` accepts                                                          |
| `checkpoint_every`       | Calls `root_checkpointed` at this interval                                                                |
| `checkpoint_every_files` | Calls `root_checkpointed` for a root once this many of its files were processed since its last checkpoint |
| `max_read_queued`        | Holds at most this many files waiting for a reader, the walk lending its I/O threads while full; no limit without it |
| `max_work_queued`        | Holds at most this many read files waiting for a worker; four per work thread without it                  |

Every walk skips the Synology system folders that NFS shows and SMB hides: `@eaDir`, `#recycle` and `#snapshot`, at any depth, case ignored.

`roots` is a slice of references, so a `Vec<&Platform>` filtered by the caller goes in as it is.

`Task` is the file: `relative` (path from the root, with `/`), `path`, `size`, `modified`, `read()`, the whole file, `read_range(offset, len)`, at most `len` bytes from `offset`, `read_queued()`, the number of files waiting for a reader, and `work_queued()`, the number of read files waiting for a worker. Neither counts the files being read or processed.

`roots` in the arguments match the root folders resolved and case ignored, so a relative path or a different case selects the same roots.

The library does not catch panics: a panic in a `Work` method ends the run.

`root_finished` gets:

| Argument   | Holds                                                                                                                       |
| ---------- | --------------------------------------------------------------------------------------------------------------------------- |
| `loaded`   | What `load` got, after the changes `is_processed` made to it; `None` with `--overwrite`                                     |
| `outputs`  | Outputs of the files processed                                                                                              |
| `complete` | Whether the walk listed every file; `false` when an entry failed or the limit stopped it, so files not seen may still exist |

## Arguments

`WalkWorkArgs` holds the arguments of a run. With the `clap` feature, it flattens into a `clap` parser:

```toml
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.2.0", features = ["clap"] }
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
| `--threads-io`      | Threads that list and read the files, shared by the walk and the readers, the CPU count by default; the last one given wins |
| `--threads-walk`    | I/O threads the walk takes while it runs, half of `--threads-io` by default; the readers take the rest; the last one given wins |
| `--threads-work`    | Threads that process the files, the CPU count by default; the last one given wins        |
| `-f`, `--overwrite` | Process every file, without calling `load` and `is_processed`                            |
| `-n`, `--limit`     | Process at most N files                                                                  |

`args.selects(folder)` tells whether the run walks a root folder, so a client can count or prepare only the roots the walk takes.
