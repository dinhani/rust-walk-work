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

    assert_eq!(run.threads_walk, thread::available_parallelism().unwrap());
    assert_eq!(run.threads_read, thread::available_parallelism().unwrap());
    assert_eq!(run.threads_work, thread::available_parallelism().unwrap());
}

#[test]
fn last_threads_win() {
    let run = parse(&["--threads-walk", "8", "--threads-walk", "2", "--threads-read", "8", "--threads-read", "3", "--threads-work", "8", "--threads-work", "4"]);

    assert_eq!(run.threads_walk, NonZeroUsize::new(2).unwrap());
    assert_eq!(run.threads_read, NonZeroUsize::new(3).unwrap());
    assert_eq!(run.threads_work, NonZeroUsize::new(4).unwrap());
}
