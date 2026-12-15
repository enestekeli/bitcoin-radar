# P0.15 technical debt, staged baseline

Stage A adds a pinned Ruff developer dependency and a blocking lint
baseline for the data audit, reconciliation, book parity, regime,
clock, lineage modules and their tests. Only unused-import and
undefined-name classes are enforced. No global auto-formatting or
legacy style gate yet. Existing test jobs remain unchanged.
Run `python -m pip install -r requirements-dev.txt` and see
the Python lint workflow for the exact initial scope.

Resolved live Cargo.lock artifacts already exist from the successful
P0.14 Linux/Windows CI. The Linux CI now also exports a chunked
base64 representation and SHA256 of the generated lock for a
byte-exact review/import. Cargo dependency metadata is not a secret.
This temporary export will be removed after the lock is committed;
until then builds still generate a lock and are not fully reproducible.
Do not pin a guessed lock or claim reproducible builds from a
source fingerprint alone.

Pending: commit the tested lock and remove regeneration from CI;
cross-platform locked tests; Rust warnings/formatting; locate exact
historical flaky test and reproduce it before claiming a fix.
No blanket retries, skipped tests, or changed strategy behavior.
The heavy stress policy remains unchanged. Live exchange validation
and complete research qualification are separate.

## Stage B

Cargo.lock imported byte-for-byte from the successful Linux CI
job 152339040103, commit c425494. Recorded SHA256:
4a0307e84c24d4c412174174d8f967863ed25b03c9d1ea2be8c741d7a940afce

The live and heavy stress workflows now use Cargo --locked and
Rust 1.100.1 (the compiler observed on both successful Stage A jobs);
automatic lock regeneration and temporary base64 export removed.
CI checks the lock remains unchanged. LF checkout policy avoids
platform-only source and lock fingerprints. The two deprecated
fetch_update calls use a shared checked CAS reservation helper,
preserving acquire/release semantics, byte caps and overflow behavior.
Unit fixtures cover capacity and concurrent producers. Compiler and
dependency versions are pinned in live CI, not a guarantee of
bit-for-bit binary equivalence across targets. Explicit dependency
updates require a deliberate lock change and normal CI.
The older core-only CI still uses stable; full formatting and flaky
test root cause remain open.
