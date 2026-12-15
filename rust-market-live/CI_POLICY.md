# Rust CI cost and coverage policy

The existing 10M, 100M and disk stress workloads are unchanged.
The expensive Rust market stress workflow runs on push when either
crate's source, tests, benches, examples, build script, Cargo manifest,
lockfile, Cargo configuration, toolchain file or the stress workflow
itself changes. Root Cargo/toolchain inputs are also covered.
Manual workflow_dispatch remains available for any ref.

Documentation under the crate directories and Python-only changes no
longer trigger the heavy stress suite. Normal Python regression,
Rust live collector tests, Rust core parity and Windows/browser
workflows retain their existing triggers and checks. A change to the
stress workflow itself intentionally triggers the complete suite once.

When introducing a new Rust build input outside these paths, update
the trigger list in the same commit. GitHub path filters are not a
replacement for review of build dependencies. No existing workflow
run is cancelled, and no branch protection rule is changed.

A non-triggered workflow is not a new passing test. Record the commit
of the last successful stress run separately from the current
regression run. Live market qualification is separate from CI.
