"""Exact same-capture book/trade join; development features, not a trading signal."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import sys

from capture_bundle import ERRORS, read_manifest, require
from market_book_features import build as book_build
from market_book_replay import build as replay_build
from market_trade_features import build as trade_build
from rust_capture_audit import parse, integer

MAX_ROWS = 1_000_000
MAX_BYTES = 2 * 1024**3
MAX_LINE = 128 * 1024


def feature_rows(path, manifest, *, dense=False):
    h = hashlib.sha256()
    total = n = 0
    previous = None
    require(path.is_file() and not path.is_symlink(), "missing or linked features")
    with path.open("rb") as f:
        while line := f.readline(MAX_LINE + 1):
            total += len(line)
            n += 1
            require(n <= MAX_ROWS and total <= MAX_BYTES and len(line) <= MAX_LINE
                    and line.endswith(b"\n"), "feature input bound")
            h.update(line)
            row = parse(line)
            require(type(row) is dict and row.get("version") == 1
                    and all(integer(row.get(k)) for k in
                            ("raw_seq", "session", "available_mono_ns", "available_wall_ms"))
                    and (row["features"] is None or type(row["features"]) is dict),
                    "invalid feature row")
            seq, mono = row["raw_seq"], row["available_mono_ns"]
            require(previous is None or (seq > previous[0] and mono >= previous[1]),
                    "feature receipt order")
            require(not dense or seq == n - 1, "missing trade boundary")
            previous = seq, mono
            yield row
    require(n == manifest["rows"] and total == manifest["features_bytes"]
            and h.hexdigest() == manifest["features_sha256"], "feature digest/count mismatch")


def identity(r):
    return tuple(r[k] for k in ("raw_seq", "session", "available_mono_ns", "available_wall_ms"))


def join_rows(book, trade, allowed):
    """Sparse book boundaries against dense trade boundaries; no as-of fill."""
    trades = iter(trade)
    head = next(trades, None)
    for b in book:
        while head is not None and head["raw_seq"] < b["raw_seq"]:
            head = next(trades, None)
        require(head is not None and identity(head) == identity(b),
                "book/trade boundary mismatch")
        ready = b["book_state"] == "ready"
        bf = b["features"]
        tf = head["features"]
        require(ready or bf is None, "features in non-ready book")
        yield dict(version=1, raw_seq=b["raw_seq"], session=b["session"],
                   available_mono_ns=b["available_mono_ns"],
                   available_wall_ms=b["available_wall_ms"],
                   book_state=b["book_state"],
                   book_features=bf if allowed else None,
                   trade_features=tf if allowed and ready else None,
                   last_applied_raw_seq=b["last_applied_raw_seq"],
                   last_trade_receipt_mono_ns=head["last_trade_receipt_mono_ns"],
                   joint_available=bool(allowed and ready and bf is not None and tf is not None))
        head = next(trades, None)
    # Exhaust dense stream to trigger digest/row accounting.
    for _ in trades:
        pass


def combine(book_dir, trade_dir, output):
    book_dir, trade_dir, output = map(Path, (book_dir, trade_dir, output))
    output = output.resolve()
    require(not output.exists() and all(p.resolve() not in output.parents
            for p in (book_dir, trade_dir)), "use a new external output directory")
    b, bh = read_manifest(book_dir / "manifest.json")
    t, th = read_manifest(trade_dir / "manifest.json")
    for key in ("source", "raw_sha256", "normalized_sha256"):
        require(b[key] == t[key], "book/trade capture lineage mismatch")
    require(b["source"]["venue"] == "binance" and b["source"]["symbol"] == "BTCUSDT"
            and b["source"]["market"] in ("spot", "usdt_perpetual")
            and b["fixed_scale"] == 10**8 and b["ofi_window_ns"] == [10**9, 5*10**9]
            and t["notional_scale"] == 10**16 and t["notional_unit"] == "USDT"
            and t["window_ns"] == [10**9, 5*10**9, 30*10**9], "feature policy mismatch")
    allowed = (b["quality_gate"]["development_book_features_allowed"] is True
               and t["quality_gate"]["development_trade_features_allowed"] is True)
    output.mkdir()
    h = hashlib.sha256()
    counts = Counter()
    total = n = 0
    with (output / "joined.jsonl").open("xb") as out:
        for row in join_rows(feature_rows(book_dir / "features.jsonl", b),
                             feature_rows(trade_dir / "trade_features.jsonl", t, dense=True), allowed):
            n += 1
            counts["joint_available"] += int(row["joint_available"])
            counts["ready"] += int(row["book_state"] == "ready")
            if row["joint_available"]:
                for window, flow in row["trade_features"].items():
                    counts["tfi_" + window] += int(flow is not None and flow["tfi_denominator"] is not None)
                for window in ("1s", "5s"):
                    counts["ofi_" + window] += int(row["book_features"]["ofi_" + window + "_fixed8"] is not None)
            data = (json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n").encode()
            total += len(data)
            require(n <= MAX_ROWS and total <= MAX_BYTES, "joined output bound")
            h.update(data)
            out.write(data)
        out.flush()
        os.fsync(out.fileno())
    require(n == b["rows"] and read_manifest(book_dir / "manifest.json")[1] == bh
            and read_manifest(trade_dir / "manifest.json")[1] == th, "feature inputs changed")
    result = dict(version=1, source=b["source"], raw_sha256=b["raw_sha256"],
                  normalized_sha256=b["normalized_sha256"], book_manifest_sha256=bh,
                  trade_manifest_sha256=th, joined_sha256=h.hexdigest(), bytes=total,
                  rows=n, counts=dict(counts), development_join_allowed=allowed,
                  book_gate=b["quality_gate"], trade_gate=t["quality_gate"],
                  trading_ready=False, holdout_eligible=False,
                  scope="Exact receipt boundary join within a single capture; nulls preserved; no future labels or measured processing latency.")
    with (output / "manifest.json").open("x", encoding="utf-8") as f:
        json.dump(result, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def build(raw, normalized, output):
    raw, normalized, output = map(Path, (raw, normalized, output))
    require(not output.exists() and output.resolve() not in raw.resolve().parents
            and output.resolve() not in normalized.resolve().parents, "use a new output directory")
    output.mkdir()
    replay_build(raw, normalized, output / "books", top=1)
    book_build(raw, normalized, output / "books", output / "book_features")
    trade_build(raw, normalized, output / "trade_features")
    return combine(output / "book_features", output / "trade_features", output / "joint")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("raw", "normalized", "new_output"):
        p.add_argument(name, type=Path)
    a = p.parse_args()
    try:
        r = build(a.raw, a.normalized, a.new_output)
        print(json.dumps(r, indent=2))
        return 0 if r["development_join_allowed"] and r["counts"].get("joint_available") else 2
    except ERRORS as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
