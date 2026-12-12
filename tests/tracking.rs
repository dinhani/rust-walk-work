use walk_work::Tracking;
use walk_work::WalkCoverage;

/// Tracking of `same.txt`, `changed.txt` and `missing.txt`, after a walk that found the first two, `changed.txt` with a new size.
fn walked(overwrite: bool) -> Tracking<u8> {
    let mut tracking = Tracking::with_capacity(3, overwrite);
    tracking.insert("same.txt", 1, 1);
    tracking.insert("changed.txt", 1, 2);
    tracking.insert("missing.txt", 1, 3);
    tracking.mark_found("same.txt", 1);
    tracking.mark_found("changed.txt", 2);
    tracking
}

/// Sorted relative paths of the kept files.
fn kept(tracking: Tracking<u8>, coverage: WalkCoverage) -> Vec<String> {
    let mut paths = tracking.into_kept(coverage).map(|(relative, _, _)| relative.into_string()).collect::<Vec<_>>();
    paths.sort_unstable();
    paths
}

#[test]
fn mark_found_tells_unchanged() {
    let tracking = walked(false);

    assert!(tracking.mark_found("same.txt", 1));
    assert!(!tracking.mark_found("changed.txt", 2));
    assert!(!tracking.mark_found("new.txt", 1));
}

#[test]
fn complete_walk_removes_missing() {
    let tracking = walked(false);

    assert_eq!(tracking.removed(WalkCoverage::Complete), 1);
    assert_eq!(kept(tracking, WalkCoverage::Complete), ["same.txt"]);
}

#[test]
fn partial_walk_keeps_missing() {
    let tracking = walked(false);

    assert_eq!(tracking.missing(), 1);
    assert_eq!(tracking.removed(WalkCoverage::Partial), 0);
    assert_eq!(kept(tracking, WalkCoverage::Partial), ["missing.txt", "same.txt"]);
}

#[test]
fn overwrite_replaces_unchanged() {
    let tracking = walked(true);

    assert_eq!(kept(tracking, WalkCoverage::Complete), Vec::<String>::new());
}
