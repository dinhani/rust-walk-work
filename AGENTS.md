# rust-walk-work

Rust library that walks folders in parallel, hands the files that need work to worker threads, and returns what happened as events.

- Every release bumps `version` in `Cargo.toml` and gets a matching `v<version>` tag.
- The API is a `Work` trait, whose provided `walk` returns the run settings as methods, and an iterator of `Event`. Clients never name a settings type; no closures in the public API, except the plain `fn` of `accept`.
- The library tracks the records an earlier run saved, in the client's own `Record` type; clients only load them and get the ones to keep back in `Finished`.
- The library does not log: errors and results leave as events.
- Every function, struct and enum has a one-line `///` doc comment.
- `just lint` passes before every commit.
