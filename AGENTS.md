# rust-walk-work

Rust library that walks folders in parallel, hands the files that need work to read threads and then to worker threads, and calls the work back with what happened.

- Every release bumps `version` in `Cargo.toml` and gets a matching `v<version>` tag.
- The API is a `Work` trait: the library calls its methods as the walk goes, and its provided `walk` returns the run settings as methods. The only types clients name are `Work`, `Task` and `WalkWorkArgs`, the command-line arguments; no closures in the public API, except the plain `fn` of `accept`.
- The library only walks and hands out work. Saving, logging and counting belong to the client, in the `Work` methods the library calls.
- The library tracks the records in the client's own `Record` type; clients load them and get the kept and processed ones back in `root_finished`.
- The library does not log: errors go to `file_failed` and `root_failed`.
- The library does not catch panics.
- Every function, struct and enum has a one-line `///` doc comment.
- `just lint` passes before every commit.
