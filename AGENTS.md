# rust-walk-work

Rust library that walks folders in parallel, hands the files that need work to worker threads, and returns what happened as events.

- Every release bumps `version` in `Cargo.toml` and gets a matching `v<version>` tag.
- The API is a `Work` trait, the `WalkWork` builder and an iterator of `Event`; no closures in the public API, except the plain `fn` of `Files::Matching`.
- The library tracks the files an earlier run saved; clients only load them and read `Walk`.
- The library does not log: errors and results leave as events.
- Every function, struct and enum has a one-line `///` doc comment.
- `just lint` passes before every commit.
