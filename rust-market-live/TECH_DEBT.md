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

## Stage C

Stage B all six workflows passed (including 100M synthetic stress).
Live Linux 82 tests passed; committed lock SHA256 matched the original
CI export. Core CI now uses the same pinned Rust 1.100.1.

Historical failures identified: Tests runs 49162586146 and
49162548201 both failed test_refill_receipt_clock, comparing literal
12.2 to the last depth receipt 61*.2. The latter is slightly greater
in binary floating point. The current branch already shares the
receipt timestamp in that fixture. Do not add a tolerance that would
accept real time regressions. Add an exact binary-fraction regression
fixture for an actual backward receipt. Six Linux/Windows/hash-seed
combinations independently run receipt-clock and refill tests;
no hidden retries or weakening of assertions. This identifies a
documented historical failure, not necessarily every flaky test.

Another historical failure, cross-sectional development run
49168737275, reported SOLUSDT failed while other symbols completed.
The log does not identify its underlying cause; it is not classified
as the receipt-clock bug.

Root README simplified, old text preserved verbatim in
README_HISTORY.md. Native README updated to current pilot commands
and limitations. Rustfmt advisory workflow measures existing debt
and uploads the diff, explicitly does not enforce formatting yet.
Full mechanical formatting and any other unidentified flakes
remain open; no engine or research strategy code changed in Stage C.

## Stage D — local Windows archive fixture failure

User local run at 207f489: 515 tests, one failure in
test_overflow_marks_prefix_failed; expected queue_overflow, got
monotonic_order. The first accepted event uses origin + 1ms, while
the second submit omitted its receipt stamp and used the actual
monotonic clock. A fast test can execute before that synthetic
timestamp. The recorder checks monotonic order before queue capacity,
so the reported failure is consistent with the mixed-clock fixture.
The overflow fixture now supplies a strictly increasing explicit stamp
and retains its original queue-overflow and failed-prefix assertions.
A separate backward-receipt test exercises the existing rejection
path, committed prefix and replay state. Production logic unchanged.
Receipt-clock CI now runs the entire archive test module five times
in each of six OS/hash-seed combinations; each iteration must pass.
This fixes the identified fixture, not every possible flaky test.
Real market qualification and full formatting remain open.
