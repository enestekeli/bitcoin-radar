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
