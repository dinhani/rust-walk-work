set windows-shell := ["pwsh.exe", "-NoLogo", "-NoProfile", "-Command"]

export PATH := env("MINGW64") / "bin" + ";" + env("PATH")

[doc("List recipes")]
[group("project")]
default:
    @just --list --unsorted

[doc("Check format, lints")]
[group("project")]
lint:
    cargo +nightly fmt --check
    cargo +nightly clippy --all-targets -- -D warnings
    cargo +nightly clippy --all-targets --features clap -- -D warnings
    cargo +nightly clippy --all-targets --features nfs -- -D warnings

[doc("Build library")]
[group("run")]
build:
    cargo +stable-x86_64-pc-windows-gnu build

[doc("Run tests")]
[group("test")]
test:
    cargo +stable-x86_64-pc-windows-gnu test
    cargo +stable-x86_64-pc-windows-gnu test --features clap
    cargo +stable-x86_64-pc-windows-gnu test --features nfs
