# ADR 0019: Lints and supply-chain checks

## Status

Accepted

## Decision

Deny lock and `RefCell` borrows held across awaits, debug and TODO macros, undocumented
`#[allow]` attributes, and undocumented unsafe blocks. Warn on large futures; the merge gate
denies warnings, so large futures must be boxed at their call sites.

Use cargo-deny to reject yanked crates, wildcard dependencies, unapproved licenses, and
non-crates.io sources. Use cargo-audit to check the locked dependency graph for known advisories.

Do not ban `unwrap`, `expect`, or `panic` globally. The AOF recovery path deliberately panics on
invalid records because continuing after persisted-data corruption could silently diverge state.
Other fallible operations should still return errors where recovery is possible.
