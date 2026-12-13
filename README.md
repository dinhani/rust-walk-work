# walk-work

Walks folders in parallel, hands the files that need work to read threads and then to worker threads, and calls the work back with what happened.

A run walks several roots at once, one per walk thread, reads the files, and processes what they read with `--threads-work` threads. The walk and the readers share `--threads-io` threads, so the disk never serves more than that many at once: while the walk runs, it takes `--threads-walk` of them, half by default, and the readers the rest. A walk thread waiting on a full read queue (`max_read_queued`) lends its thread to the readers, and each walk thread gives its I/O thread to the readers once it runs out of roots. For each root, the walk skips the files with a loaded record of the same size and submits the rest to the readers. Each reader hands the content of its file to the workers, so the disk and the processing have their own thread counts: few I/O threads keep a hard disk from thrashing while every CPU processes. The calling thread collects the records each root gets and hands them back.

## Install

```toml
[dependencies]
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.1.0" }
```

## Usage

The work is a `Work` trait implementation. Its records are what a run saves for each file, in the client's own type: `load` returns the ones saved before, `work` returns a new one from what `read` got, and `root_finished` gets them all back once the root ends.

| Item                | Runs on         | Does                                                                                   |
| ------------------- | --------------- | -------------------------------------------------------------------------------------- |
| `type Root`         |                 | What a root is, such as a platform, with its folder as `AsRef<Path>`                   |
| `type Record`       |                 | What a run saves for one file, such as a metadata row                                  |
| `type Content`      |                 | What `read` gets from one file for `work`, such as its bytes; `()` to read in `work`   |
| `record_path`       | walk            | Returns the path of the file of a record, relative to the root                         |
| `record_size`       | walk            | Returns the size of the file of a record when it was saved                             |
| `load`              | walk            | Returns the records saved before for a root                                            |
| `read`              | readers         | Reads the content of one file                                                          |
| `work`              | workers         | Processes one file and its content into its record                                     |
| `file_skipped`      | walk            | Gets a file with a record of the same size; optional                                   |
| `file_failed`       | readers/workers | Gets a file that failed to read or process, with the error                             |
| `root_failed`       | walk            | Gets a root whose `load` failed, so it is not walked, or whose entry could not be read |
| `root_checkpointed` | caller          | Gets the records of a root processed since its last checkpoint; optional               |
| `root_finished`     | caller          | Gets the records of a root once its walk ended and every file came back                |

```rust
use walk_work::{Task, WalkWorkArgs, Work};

struct CoverRendering {
    overwrite: bool,
}

impl Work for CoverRendering {
    type Root = Platform;
    type Record = Cover;
    type Content = Vec<u8>;

    fn record_path(cover: &Cover) -> &str {
        &cover.path
    }

    fn record_size(cover: &Cover) -> u64 {
        cover.size
    }

    fn load(&self, platform: &Platform) -> anyhow::Result<Vec<Cover>> {
        platform.load_covers()
    }

    fn read(&self, task: &Task) -> anyhow::Result<Vec<u8>> {
        Ok(fs::read(&task.path)?)
    }

    fn work(&self, task: &Task, pdf: Vec<u8>) -> anyhow::Result<Cover> {
        render_cover(&task.path, &pdf, self.overwrite)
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
| `skip_folders`           | Skips the folders with these names at any depth, case ignored, and everything inside them                 |
| `extensions`             | Takes only the files with these extensions, case ignored                                                  |
| `accept`                 | Takes only the files whose name the `fn` accepts                                                          |
| `checkpoint_every`       | Calls `root_checkpointed` at this interval                                                                |
| `checkpoint_every_files` | Calls `root_checkpointed` for a root once this many of its files were processed since its last checkpoint |
| `max_read_queued`        | Holds at most this many files waiting for a reader, the walk lending its I/O threads while full; no limit without it |
| `max_work_queued`        | Holds at most this many read files waiting for a worker; four per work thread without it                  |

`roots` is a slice of references, so a `Vec<&Platform>` filtered by the caller goes in as it is.

`Task` is the file: `relative` (path from the root, with `/`), `path`, `size`, `modified`, `read()` and `read_range(offset, len)`, which read it from disk or over NFS, `read_queued()`, the number of files waiting for a reader, and `work_queued()`, the number of read files waiting for a worker. Neither counts the files being read or processed.

`roots` in the arguments match the root folders resolved and case ignored, so a relative path or a different case selects the same roots.

The library does not catch panics: a panic in a `Work` method ends the run.

`root_finished` gets:

| Argument  | Holds                                                                                                                                                        |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `records` | Records kept, then the ones processed. Kept: files found with the same size, and files not found when the walk did not list every file (failed entry, limit) |
| `changed` | Whether the walk processed files or removed the records of files not found                                                                                   |

## NFS

With the `nfs` feature, a root whose folder is `nfs://<server>[:<port>]/<path>` is walked and read over NFSv3, without mounting it in the system:

```toml
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.1.0", features = ["nfs"] }
```

- The port is the NFS port; without it, the portmapper gives it. `\` separators and trailing ones are accepted.
- The run mounts each export once: the folder itself, or the longest export that holds it when the server refuses to mount a subfolder. Roots on the same server share its connections.
- Connections come from a privileged port (below 1024), as most servers require, or from any port when the system refuses to bind one. Calls use `AUTH_SYS` as root, which servers that squash root map to their anonymous user.
- `Task::path` is the file's `nfs://` URL; `Task::read` and `Task::read_range` read it by its handle, with no lookup.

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
| `--threads-io`      | Threads that list and read the files, shared by the walk and the readers, the CPU count by default; the last one given wins |
| `--threads-walk`    | I/O threads the walk takes while it runs, half of `--threads-io` by default; the readers take the rest; the last one given wins |
| `--threads-work`    | Threads that process the files, the CPU count by default; the last one given wins        |
| `-f`, `--overwrite` | Process files already done, even when their size is unchanged                            |
| `-n`, `--limit`     | Process at most N files                                                                  |
