#![cfg(feature = "clap")]

use std::num::NonZeroUsize;
use std::thread;

use clap::Parser;
use walk_work::WalkWorkArgs;

/// Command that flattens the run arguments.
#[derive(Parser)]
struct Command {
    #[command(flatten)]
    run: WalkWorkArgs,
}

/// Parses the arguments after the program name.
fn parse(args: &[&str]) -> WalkWorkArgs {
    Command::parse_from(std::iter::once("program").chain(args.iter().copied())).run
}

#[test]
fn threads_default_to_cpu_count() {
    let run = parse(&[]);

    assert_eq!(run.threads_io, thread::available_parallelism().unwrap());
    assert_eq!(run.threads_walk, None);
    assert_eq!(run.threads_work, thread::available_parallelism().unwrap());
}

#[test]
fn last_threads_win() {
    let run = parse(&["--threads-io", "8", "--threads-io", "3", "--threads-walk", "8", "--threads-walk", "2", "--threads-work", "8", "--threads-work", "4"]);

    assert_eq!(run.threads_io, NonZeroUsize::new(3).unwrap());
    assert_eq!(run.threads_walk, NonZeroUsize::new(2));
    assert_eq!(run.threads_work, NonZeroUsize::new(4).unwrap());
}
