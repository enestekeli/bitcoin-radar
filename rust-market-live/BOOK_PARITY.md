# P0.11 — independent spot book checkpoint verification

Offline Python parser and book reconstruction, independent of Rust.
The independent REST collector is a separate process, read-only, with
bounded response size, 100-level snapshots, no redirects, minimum 10s
interval, maximum 120 attempts. Stops after HTTP error/rate limit. Record
failed attempts, keep raw responses. No modification to primary capture.

Run in two terminals during the same Binance spot capture:

    radar-market-live --multi run-spot 240 binance
    python scripts/binance_book_parity.py collect checkpoints.jsonl --probes 6 --interval 30

After both finish:

    python scripts/binance_book_parity.py verify run-spot/binance.jsonl checkpoints.jsonl parity.json --top 20

The verifier validates complete raw V2 capture identity, hash, bootstraps
from its initial snapshot and buffered deltas, applies absolute quantities
and enforces U/u bridge and sequence. It invalidates on gaps, crossed or
empty books, capacity and malformed input. For a REST checkpoint at the
end of an applied event, compare top N exactly only within the known
original snapshot coverage. When a checkpoint ID is inside a batched event,
compare untouched levels within the common known price band only; never
count as exact. Anchor-only, insufficient coverage, unmatched IDs and
failed probes stay in the denominator. Exact match ratio and exact
coverage ratio are separate, null when no exact evidence. Exit 2 for no
exact evidence, mismatch or replay error. Exit 0 is not a production
eligibility certificate; it only indicates observed exact comparisons
with no detected replay error or comparison mismatch.

This verifies an independently reconstructed raw spot book against a
separate provider REST read, not the actual Rust in-memory state. REST
and WS share upstream provider. No claim of complete market truth.
Futures has different pu/bootstrap semantics and currently records
deltas without a snapshot; separate futures verification remains open.
Periodic REST polling must be budgeted alongside the primary capture
and is opt-in. No live API test yet.

Provider reference: https://developers.binance.com/en/docs/products/spot/rest-api
and https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md
