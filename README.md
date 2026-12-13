# walk-work

Rust library that walks folders, reads files and processes them in parallel.

Three stages:

1. Walk: lists the files of each root. One root per walk thread.
2. Read: reads each file.
3. Work: processes the read content.

Walk and read share `--threads-io` threads. The walk uses `--threads-walk` of them, half by default. Work uses `--threads-work` threads. Keep `--threads-io` low on hard disks and `--threads-work` at the CPU count.

When a walk thread waits on a full read queue or has no roots left, a reader uses its thread.

The library does not save, log or count anything. It calls the `Work` methods and the client does that.

## Install

```toml
[dependencies]
walk-work = { git = "https://github.com/dinhani/rust-walk-work", tag = "v0.2.0" }
```

## Usage

Implement the `Work` trait:

| Item                | Thread               | Does                                                                     |
| ------------------- | -------------------- | ------------------------------------------------------------------------ |
| `type Root`         |                      | Root to walk. Its folder comes from `AsRef<Path>`                        |
| `type Loaded`       |                      | Return of `load`, such as saved records                                  |
| `type Content`      |                      | Return of `read`, such as the file bytes. `()` to read in `work`         |
| `type Output`       |                      | Return of `work`, such as a record. `()` when nothing is saved           |
| `load`              | walk                 | Loads the state of a root. Not called with `--overwrite`                 |
| `is_processed`      | walk                 | Returns whether a file is already processed. Not called with `--overwrite` |
| `read`              | read                 | Reads a file                                                             |
| `work`              | work                 | Processes a file                                                         |
| `file_skipped`      | walk                 | Optional. File that `is_processed` skipped                               |
| `file_failed`       | walk, read, work     | Optional. File whose `is_processed`, `read` or `work` failed             |
| `root_started`      | walk                 | Optional. Root whose walk started                                        |
| `root_walked`       | walk                 | Optional. Root whose walk ended, with the number of files queued         |
| `root_failed`       | walk                 | Optional. Root whose `load` failed or whose walk hit an error            |
| `root_checkpointed` | caller               | Optional. Outputs of a root since its last checkpoint                    |
| `root_finished`     | caller               | Optional. Loaded state and outputs of a root after all its files are done |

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

Start a run with `walk`, set options, then call `run`:

```rust
covers.walk(&platforms, &args)
    .folders(&["manuals"])
    .extensions(&["pdf"])
    .checkpoint_every(Duration::from_secs(30))
    .run();
```

| Option                   | Does                                                                         |
| ------------------------ | ---------------------------------------------------------------------------- |
| `folders`                | Walks only these subfolders of each root                                     |
| `skip_folders`           | Skips folders with these names at any depth                                  |
| `extensions`             | Takes only files with these extensions                                       |
| `accept`                 | Takes only files whose name the function accepts                             |
| `checkpoint_every`       | Calls `root_checkpointed` at this interval                                   |
| `checkpoint_every_files` | Calls `root_checkpointed` after this many files of a root                    |
| `max_read_queued`        | Maximum files waiting to be read. No limit by default                        |
| `max_work_queued`        | Maximum read files waiting to be processed. Four per work thread by default  |

Name and extension matches ignore case.

The walk always skips the Synology folders `@eaDir`, `#recycle` and `#snapshot`.

`Task` fields and methods:

| Item              | Is                                        |
| ----------------- | ----------------------------------------- |
| `relative`        | Path from the root, with `/`              |
| `path`            | Full path                                 |
| `size`            | Size in bytes                             |
| `modified`        | Last modified time                        |
| `read()`          | Reads the file                            |
| `read_range(offset, len)` | Reads up to `len` bytes from `offset` |
| `read_queued()`   | Files waiting to be read                  |
| `work_queued()`   | Read files waiting to be processed        |

`root_finished` arguments:

| Argument   | Is                                                                              |
| ---------- | ------------------------------------------------------------------------------- |
| `loaded`   | Return of `load`, with the changes from `is_processed`. `None` with `--overwrite` |
| `outputs`  | Outputs of the processed files                                                  |
| `complete` | `false` when the walk hit an error or `--limit`, so some files were not seen     |

A panic in a `Work` method ends the run.

## Arguments

`WalkWorkArgs` holds the run arguments. With the `clap` feature it can be flattened into a `clap` parser:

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

| Argument            | Does                                                          |
| ------------------- | ------------------------------------------------------------- |
| `roots`             | Walks only the roots inside these folders. All roots by default |
| `--threads-io`      | Walk and read threads. CPU count by default                   |
| `--threads-walk`    | Walk threads, taken from `--threads-io`. Half by default      |
| `--threads-work`    | Work threads. CPU count by default                            |
| `-f`, `--overwrite` | Processes every file. Skips `load` and `is_processed`         |
| `-n`, `--limit`     | Processes at most N files                                     |

`roots` paths are resolved and compared ignoring case.

`args.selects(folder)` returns whether the run walks a root folder.
