"""Causal Binance spot/USD-M book observation export from stopped archives.

Only publish a bounded top-N after snapshot and a valid bridge. All pre-anchor
updates become available at the snapshot receipt boundary, never retroactively.
Not a replication of the collector's full event validation or measured runtime.
"""
import argparse
from collections import Counter, deque
import hashlib
import json
import os
from pathlib import Path
import sys

from binance_book_parity import Replay, FuturesReplay
from capture_bundle import sha_file
from rust_capture_audit import audit, parse, require, integer, MAX_FILE, MAX_LINE
from verify_normalization import verify, NORM_MAX

MAX_ROWS = 1_000_000
MAX_OUTPUT = 2 * 1024**3
MAX_AGE_NS = 2_000_000_000
FAILURES = ("sequence_gaps", "invalid_book_after_delta", "bootstrap_overflow",
            "invalid_replay_input", "depth_timestamp_invalid", "wall_backstep")


class CausalMixin:
    def reset(self):
        super().reset()
        self.pending_stamps = deque()
        self.last_applied = None
        self.anchor_seq = None
        self.anchoring = False
        self.current = None
        self.failure_reason = None

    def invalidate(self, reason):
        super().invalidate(reason)
        self.pending_stamps.clear()
        self.last_applied = None
        self.failure_reason = reason

    def apply(self, d):
        stamp = self.pending_stamps.popleft() if self.anchoring else self.current
        before = self.stats["applied_deltas"]
        super().apply(d)
        if not self.failed and self.stats["applied_deltas"] > before:
            self.last_applied = stamp

    def observe(self, r):
        self.current = (r["seq"], r["receipt_mono_ns"], r["receipt_wall_ms"])
        if self.failed:
            return
        if r["kind"] == "snapshot":
            self.anchor_seq = r["seq"]
            self.anchoring = True
            try:
                super().anchor(r["raw"])
            finally:
                self.anchoring = False
                self.pending_stamps.clear()
        elif r["kind"] == "event":
            before = len(self.pending)
            super().event(r["raw"])
            if not self.failed and len(self.pending) > before:
                self.pending_stamps.append(self.current)


class Spot(CausalMixin, Replay):
    pass


class Perpetual(CausalMixin, FuturesReplay):
    pass


def depth_timestamp(obj, wall, futures):
    d = obj["data"]
    keys = ("E", "T") if futures else ("E",)
    return all(integer(d.get(k)) and d[k] > 0
               and -5000 <= wall - d[k] <= 30000 for k in keys)


def state(replay, record, top):
    # Receipt order is the information-availability lower bound, not measured
    # application completion. Consumers must add decision/processing delay.
    out = {"version": 1, "raw_seq": record["seq"], "session": record["session"],
           "available_mono_ns": record["receipt_mono_ns"],
           "available_wall_ms": record["receipt_wall_ms"], "raw_kind": record["kind"],
           "anchor_raw_seq": replay.anchor_seq, "last_applied_raw_seq": None,
           "last_applied_receipt_mono_ns": None, "last_applied_receipt_wall_ms": None,
           "update_id": None, "state": "warming_up", "reason": None,
           "bids_fixed8": None, "asks_fixed8": None}
    if record["kind"] in ("session_end", "session_error", "run_end"):
        out.update(state="closed", reason=record["kind"])
        return out
    if replay.failed:
        out.update(state="invalid", reason=replay.failure_reason)
        return out
    if replay.book is None or replay.last_applied is None:
        return out
    ident, bids, asks, bid_floor, ask_ceiling = replay.book
    seq, mono, wall = replay.last_applied
    require(seq <= record["seq"] and mono <= record["receipt_mono_ns"],
            "future information in replay")
    out.update(update_id=ident, last_applied_raw_seq=seq,
               last_applied_receipt_mono_ns=mono, last_applied_receipt_wall_ms=wall)
    if record["receipt_mono_ns"] - mono > MAX_AGE_NS:
        out.update(state="stale", reason="last_applied_depth_too_old")
        return out
    b = sorted(bids, reverse=True)[:top]
    a = sorted(asks)[:top]
    if len(b) < top or len(a) < top or b[-1] < bid_floor or a[-1] > ask_ceiling:
        out.update(state="uncovered", reason="outside_initial_snapshot_band")
        return out
    out.update(state="ready", bids_fixed8=[[p, bids[p]] for p in b],
               asks_fixed8=[[p, asks[p]] for p in a])
    return out


def build(raw, normalized, output, top=20, expected=None):
    raw, normalized, output = map(Path, (raw, normalized, output))
    require(1 <= top <= 100 and not output.exists(), "invalid top N or existing output")
    a = audit(raw)
    m = a["metadata"]
    require(m["venue"] == "binance" and m["symbol"] == "BTCUSDT"
            and m["market"] in ("spot", "usdt_perpetual"), "Binance BTCUSDT only")
    v = verify(raw, normalized, expected)
    require(v["raw_sha256"] == a["sha256"] and v["records"] == a["records"]
            and v["rejected"] == 0, "raw/normalized lineage disagreement or mapping rejection")
    futures = m["market"] == "usdt_perpetual"
    replay = (Perpetual if futures else Spot)([], [], top)
    output.mkdir()
    rows_path = output / "books.jsonl"
    h, out_hash = hashlib.sha256(), hashlib.sha256()
    counts = Counter()
    total = written = nrows = 0
    previous_wall = None
    with raw.open("rb") as f, rows_path.open("xb") as out:
        while line := f.readline(MAX_LINE + 1):
            total += len(line)
            require(total <= MAX_FILE and len(line) <= MAX_LINE and line.endswith(b"\n"),
                    "raw size/line limit")
            h.update(line)
            r = parse(line)
            kind = r["kind"]
            wall = r["receipt_wall_ms"]
            if kind == "run_begin":
                previous_wall = wall
                continue
            emit = kind in ("session_begin", "session_end", "session_error", "run_end", "snapshot")
            if kind == "session_begin":
                replay.reset()
                replay.sid = r["session"]
            elif kind in ("session_end", "session_error", "run_end"):
                replay.reset()
            elif kind in ("snapshot", "event"):
                try:
                    if previous_wall is not None and wall < previous_wall and not replay.failed:
                        replay.invalidate("wall_backstep")
                        emit = True
                    if kind == "snapshot":
                        replay.observe(r)
                    else:
                        obj = parse(r["raw"])
                        require(type(obj) is dict, "invalid stream frame")
                        is_depth = obj.get("stream") == "btcusdt@depth@100ms"
                        emit = emit or is_depth
                        if is_depth and not depth_timestamp(obj, wall, futures):
                            if not replay.failed:
                                replay.invalidate("depth_timestamp_invalid")
                        else:
                            was_failed = replay.failed
                            replay.observe(r)
                            emit = emit or (replay.failed and not was_failed)
                except (ValueError, KeyError, TypeError, RecursionError):
                    if not replay.failed:
                        replay.invalidate("invalid_replay_input")
                    emit = True
            previous_wall = wall
            if emit:
                row = state(replay, r, top)
                data = (json.dumps(row, separators=(",", ":"), allow_nan=False)+"\n").encode()
                nrows += 1
                written += len(data)
                require(nrows <= MAX_ROWS and written <= MAX_OUTPUT, "book export limit")
                out.write(data)
                out_hash.update(data)
                counts[row["state"]] += 1
        out.flush()
        os.fsync(out.fileno())
    require(h.hexdigest() == a["sha256"] and
            sha_file(normalized, NORM_MAX) == v["normalized_sha256"], "input changed during replay")
    depth_matches = replay.stats["applied_deltas"] == a["collector_summary"]["depth"]
    no_failures = not any(replay.stats[k] for k in FAILURES)
    result = {"version": 1, "source": m, "raw_sha256": a["sha256"],
              "normalized_sha256": v["normalized_sha256"],
              "normalizer_implementation_sha256": v["implementation_sha256"],
              "top_n_per_side": top, "fixed_scale": 100_000_000,
              "price_unit": "USDT_per_BTC", "quantity_unit": "BTC",
              "max_applied_depth_age_ns": MAX_AGE_NS, "rows": nrows,
              "books_sha256": out_hash.hexdigest(), "books_bytes": written,
              "state_counts": dict(counts), "replay_counts": dict(replay.stats),
              "collector_depth": a["collector_summary"]["depth"],
              "collector_interruptions": a["collector_summary"]["interruptions"],
              "depth_count_matches": depth_matches,
              "some_ready_books": counts["ready"] > 0,
              "replay_without_detected_book_failure": no_failures,
              "replay_checks_passed": bool(counts["ready"] and depth_matches and no_failures
                                            and not a["collector_summary"]["interruptions"]
                                            and not a["record_counts"].get("malformed_payload", 0)),
              "scope": "independent offline book reconstruction; receipt boundary lower bound, not runtime completion; no trade validation, independent exchange parity, feature eligibility or execution claim"}
    with (output/"manifest.json").open("x", encoding="utf-8") as f:
        json.dump(result, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("raw", type=Path)
    p.add_argument("normalized", type=Path)
    p.add_argument("new_output", type=Path)
    p.add_argument("--top", type=int, default=20)
    p.add_argument("--expect-implementation")
    a = p.parse_args()
    try:
        r = build(a.raw, a.normalized, a.new_output, a.top, a.expect_implementation)
        print(json.dumps(r, indent=2))
        return 0 if r["replay_checks_passed"] else 2
    except (OSError, ValueError, KeyError, TypeError, RecursionError) as e:
        print(json.dumps({"error": str(e)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
