"""Development-only quality gate and causal L1 book features.

Inputs are stopped, trusted local captures. The book export is hash-bound and
receipt-aligned, not independently authenticated or a proof of exchange parity.
"""
import argparse
from collections import Counter, deque
import hashlib
import json
import os
from pathlib import Path
import sys

from capture_bundle import read_manifest, sha_file
from market_book_replay import MAX_AGE_NS, MAX_OUTPUT, MAX_ROWS, FAILURES
from rust_capture_audit import audit, parse, require, integer, MAX_FILE, MAX_LINE
from verify_normalization import verify, NORM_MAX

HORIZONS = (1_000_000_000, 5_000_000_000)
MAX_WINDOW_EVENTS = 100_000
MAX_BOOK_LINE = 128 * 1024
STATES = {"ready", "warming_up", "stale", "uncovered", "invalid", "closed"}


def ofi(previous, current):
    """Cont-style best-level order flow, in fixed8 BTC quantity units."""
    pb, qb, pa, qa = previous
    b, q, a, r = current
    return ((q if b >= pb else 0) - (qb if b <= pb else 0)
            - (r if a <= pa else 0) + (qa if a >= pa else 0))


def l1_features(book):
    b, q, a, r = book
    # Exact rationals: the microprice numerator/denominator yields fixed8
    # price units; divide by the fixed scale to obtain USDT/BTC.
    return {"mid_twice_fixed8": str(b+a), "spread_fixed8": str(a-b),
            "microprice_fixed8_numerator": str(a*q+b*r),
            "microprice_fixed8_denominator": str(q+r),
            "imbalance_numerator": str(q-r), "imbalance_denominator": str(q+r)}


def best_levels(row, top):
    sides = []
    for name, descending in (("bids_fixed8", True), ("asks_fixed8", False)):
        side = row[name]
        require(type(side) is list and len(side) == top, "invalid ready depth")
        prices = []
        for level in side:
            require(type(level) is list and len(level) == 2
                    and all(type(x) is int and 0 < x <= 2**63-1 for x in level),
                    "invalid fixed8 book level")
            prices.append(level[0])
        require(len(set(prices)) == top and prices == sorted(prices, reverse=descending),
                "unordered or duplicate price")
        sides.extend(side[0])
    require(sides[0] < sides[2], "crossed book")
    return tuple(sides)


class Window:
    def __init__(self, horizon):
        self.horizon = horizon
        self.events = deque()
        self.total = 0

    def update(self, now, start, event):
        cutoff = now-self.horizon
        while self.events and self.events[0][0] <= cutoff:
            self.total -= self.events.popleft()[1]
        if event is not None:
            require(len(self.events) < MAX_WINDOW_EVENTS, "OFI window capacity")
            self.events.append((now, event))
            self.total += event
        return str(self.total) if now-start >= self.horizon else None


class Features:
    def __init__(self):
        self.reset()

    def reset(self):
        self.previous = None
        self.windows = [Window(h) for h in HORIZONS]
        self.start = None

    def observe(self, row, book):
        if book is None:
            self.reset()
            return None
        now = row["available_mono_ns"]
        applied = row["last_applied_raw_seq"]
        receipt = row["last_applied_receipt_mono_ns"]
        identity = (row["session"], row["anchor_raw_seq"])
        event = None
        if self.previous is not None:
            old_id, old_applied, old_receipt, old_book = self.previous
            if identity != old_id or now-old_receipt > MAX_AGE_NS:
                self.reset()
            else:
                require(applied >= old_applied and receipt >= old_receipt,
                        "regressed applied depth")
                if applied == old_applied:
                    require(book == old_book and receipt == old_receipt,
                            "changed book without applied update")
                else:
                    event = ofi(old_book, book)
        if self.start is None:
            self.start = now
        self.previous = (identity, applied, receipt, book)
        result = l1_features(book)
        result["ofi_event_fixed8"] = None if event is None else str(event)
        for w in self.windows:
            result[f"ofi_{w.horizon//1_000_000_000}s_fixed8"] = w.update(now, self.start, event)
        result["continuous_since_mono_ns"] = self.start
        return result


def check_row(row, raw, top):
    require(type(row) is dict and row.get("version") == 1
            and all(integer(row.get(k)) for k in
                    ("raw_seq", "session", "available_mono_ns", "available_wall_ms")),
            "invalid book row")
    require((row["raw_seq"], row["session"], row["available_mono_ns"],
             row["available_wall_ms"], row["raw_kind"]) ==
            (raw["seq"], raw["session"], raw["receipt_mono_ns"],
             raw["receipt_wall_ms"], raw["kind"]), "book/raw receipt mismatch")
    status = row["state"]
    require(status in STATES, "unknown book state")
    closed = raw["kind"] in ("session_end", "session_error", "run_end")
    require((status == "closed") == closed, "book lifecycle mismatch")
    if raw["kind"] == "session_begin":
        require(status == "warming_up", "invalid book session start")
    if status != "ready":
        require(row["bids_fixed8"] is None and row["asks_fixed8"] is None,
                "non-ready book has levels")
        return None
    require(raw["kind"] in ("snapshot", "event") and row["session"] > 0
            and all(integer(row.get(k)) for k in ("anchor_raw_seq", "last_applied_raw_seq",
                    "last_applied_receipt_mono_ns", "last_applied_receipt_wall_ms", "update_id")),
            "invalid ready book lineage")
    require(row["anchor_raw_seq"] <= row["raw_seq"]
            and row["last_applied_raw_seq"] <= row["raw_seq"]
            and 0 <= row["available_mono_ns"]-row["last_applied_receipt_mono_ns"] <= MAX_AGE_NS,
            "future or stale ready book")
    return best_levels(row, top)


def gate(raw_audit, normalized, book, expected):
    require(book["source"] == raw_audit["metadata"]
            and book["raw_sha256"] == raw_audit["sha256"]
            and book["normalized_sha256"] == normalized["normalized_sha256"]
            and book["normalizer_implementation_sha256"] == normalized["implementation_sha256"],
            "book input lineage mismatch")
    require(book["fixed_scale"] == 100_000_000
            and book["price_unit"] == "USDT_per_BTC" and book["quantity_unit"] == "BTC"
            and book["max_applied_depth_age_ns"] == MAX_AGE_NS, "unknown book units/policy")
    require(type(book["top_n_per_side"]) is int and 1 <= book["top_n_per_side"] <= 100,
            "invalid top depth")
    require(raw_audit["metadata"]["venue"] == "binance"
            and raw_audit["metadata"]["market"] in ("spot", "usdt_perpetual")
            and raw_audit["metadata"]["symbol"] == "BTCUSDT", "unsupported book source")
    summary = raw_audit["collector_summary"]
    require(book["collector_depth"] == summary["depth"]
            and book["collector_interruptions"] == summary["interruptions"],
            "book collector count mismatch")
    reasons = []
    if normalized["rejected"]:
        reasons.append("normalization_rejections")
    if summary["interruptions"]:
        reasons.append("collector_interruptions")
    if raw_audit["record_counts"].get("malformed_payload", 0):
        reasons.append("malformed_raw_payload")
    if raw_audit["wall_clock_backsteps"]:
        reasons.append("wall_clock_backsteps")
    if book["replay_counts"].get("applied_deltas", 0) != summary["depth"]:
        reasons.append("replay_depth_mismatch")
    if any(book["replay_counts"].get(k, 0) for k in FAILURES):
        reasons.append("replay_failure")
    if book["replay_checks_passed"] is not True or book["some_ready_books"] is not True:
        reasons.append("replay_not_passed")
    return {"development_book_features_allowed": not reasons, "blocking_reasons": reasons,
            "expected_implementation_pinned": expected is not None,
            "trading_ready": False, "holdout_eligible": False,
            "not_established": ["independent_exchange_parity", "exchange_event_completeness",
                                "calibrated_clock_and_processing_delay", "out_of_sample_edge",
                                "execution_costs_and_risk"]}


def build(raw, normalized, book_dir, output, expected=None):
    raw, normalized, book_dir, output = map(Path, (raw, normalized, book_dir, output))
    require(not output.exists(), "output exists")
    a = audit(raw)
    v = verify(raw, normalized, expected)
    require(v["raw_sha256"] == a["sha256"] and v["records"] == a["records"],
            "raw/normalized disagreement")
    m, mh = read_manifest(book_dir/"manifest.json")
    quality = gate(a, v, m, expected)
    top = m["top_n_per_side"]
    path = book_dir/"books.jsonl"
    require(path.is_file() and not path.is_symlink(), "missing or linked book file")
    output.mkdir()
    fh = hashlib.sha256()
    bh = hashlib.sha256()
    rh = hashlib.sha256()
    nrows = bbytes = obytes = raw_bytes = 0
    counts = Counter()
    availability = Counter()
    features = Features()
    with raw.open("rb") as rfile, path.open("rb") as bfile, (output/"features.jsonl").open("xb") as out:
        pending = bfile.readline(MAX_BOOK_LINE+1)
        while rawline := rfile.readline(MAX_LINE+1):
            raw_bytes += len(rawline)
            require(raw_bytes <= MAX_FILE and len(rawline) <= MAX_LINE and rawline.endswith(b"\n"),
                    "invalid raw line")
            rh.update(rawline)
            r = parse(rawline)
            required = r["kind"] in ("session_begin", "snapshot", "session_end", "session_error", "run_end")
            if r["kind"] == "event":
                try:
                    obj = parse(r["raw"])
                    required = type(obj) is dict and obj.get("stream") == "btcusdt@depth@100ms"
                except (ValueError, TypeError, RecursionError):
                    pass
            if pending:
                require(len(pending) <= MAX_BOOK_LINE and pending.endswith(b"\n"), "invalid book line")
                row = parse(pending)
                require(type(row) is dict and integer(row.get("raw_seq"))
                        and row["raw_seq"] >= r["seq"], "book order mismatch")
            else:
                row = None
            if row is None or row["raw_seq"] != r["seq"]:
                require(not required, "missing required book observation")
                continue
            book = check_row(row, r, top)
            nrows += 1
            bbytes += len(pending)
            require(nrows <= MAX_ROWS and bbytes <= MAX_OUTPUT, "book input bound")
            bh.update(pending)
            counts[row["state"]] += 1
            f = features.observe(row, book) if quality["development_book_features_allowed"] else None
            if f is not None:
                availability["l1"] += 1
                for k in ("ofi_event_fixed8", "ofi_1s_fixed8", "ofi_5s_fixed8"):
                    availability[k] += int(f[k] is not None)
            record = {"version": 1, "raw_seq": row["raw_seq"], "session": row["session"],
                      "available_mono_ns": row["available_mono_ns"],
                      "available_wall_ms": row["available_wall_ms"],
                      "last_applied_raw_seq": row["last_applied_raw_seq"],
                      "book_state": row["state"], "features": f}
            encoded = (json.dumps(record, separators=(",", ":"), allow_nan=False)+"\n").encode()
            obytes += len(encoded)
            require(obytes <= MAX_OUTPUT, "feature output bound")
            fh.update(encoded)
            out.write(encoded)
            pending = bfile.readline(MAX_BOOK_LINE+1)
        require(not pending, "extra book records")
        out.flush()
        os.fsync(out.fileno())
    require(nrows == m["rows"] and bbytes == m["books_bytes"] and
            bh.hexdigest() == m["books_sha256"] and dict(counts) == m["state_counts"],
            "book file/manifest mismatch")
    require((counts["ready"] > 0) is m["some_ready_books"], "ready count disagreement")
    require(rh.hexdigest() == a["sha256"] and sha_file(normalized, NORM_MAX) == v["normalized_sha256"]
            and read_manifest(book_dir/"manifest.json")[1] == mh,
            "input changed during feature export")
    result = {"version": 1, "source": a["metadata"], "raw_sha256": a["sha256"],
              "normalized_sha256": v["normalized_sha256"], "book_manifest_sha256": mh,
              "books_sha256": bh.hexdigest(), "features_sha256": fh.hexdigest(),
              "features_bytes": obytes, "rows": nrows, "state_counts": dict(counts),
              "feature_availability_counts": dict(availability), "quality_gate": quality,
              "fixed_scale": 100_000_000, "ofi_window_ns": list(HORIZONS),
              "scope": "development-only receipt-order L1 features; exact integers/rationals; no trading signal, holdout claim, or measured availability latency"}
    with (output/"manifest.json").open("x", encoding="utf-8") as out:
        json.dump(result, out, indent=2, allow_nan=False)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for k in ("raw", "normalized", "book_dir", "new_output"):
        p.add_argument(k, type=Path)
    p.add_argument("--expect-implementation")
    a = p.parse_args()
    try:
        r = build(a.raw, a.normalized, a.book_dir, a.new_output, a.expect_implementation)
        print(json.dumps(r, indent=2))
        return 0 if r["quality_gate"]["development_book_features_allowed"] else 2
    except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
