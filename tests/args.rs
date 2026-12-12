#![cfg(feature = "clap")]

use std::num::NonZeroUsize;
use std::thread;

use clap::Parser;
use walk_work::LogPattern;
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
fn defaults_to_cpu_count_and_progress() {
    let run = parse(&[]);

    assert_eq!(run.parallel, thread::available_parallelism().unwrap());
    assert_eq!(run.log, LogPattern::Progress);
}

#[test]
fn last_parallel_wins() {
    let run = parse(&["--parallel", "8", "-j", "2"]);

    assert_eq!(run.parallel, NonZeroUsize::new(2).unwrap());
}

#[test]
fn includes_everything_without_roots() {
    let run = parse(&[]);

    assert!(run.includes("Z:/any/folder"));
}

#[test]
fn includes_only_folders_inside_roots() {
    let run = parse(&["Z:/assets/emumovies"]);

    assert!(run.includes("Z:/assets/emumovies/Atari 2600"));
    assert!(!run.includes("Z:/assets/skraper/Atari 2600"));
}
