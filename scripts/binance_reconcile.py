"""P0 provider reconciliation. Binance BTCUSDT aggregate trades, no orders.
Read only: official daily ZIP + CHECKSUM and completed raw V2 captures.
Not independent proof of exchange truth, accepted-event replay or alpha.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import zipfile

from rust_capture_audit import audit, parse, require, MAX_FILE, MAX_LINE

SCALE = 10**8
DAY_MS = 86_400_000
MAX_ZIP = 2 * 1024**3
MAX_CSV = 16 * 1024**3
MAX_ROWS = 50_000_000
MAX_LIVE = 10_000_000
MAX_CAPTURE_BYTES = 32 * 1024**3
SCHEMA = 1


def sha256_file(path, limit):
    h = hashlib.sha256()
    total = 0
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            total += len(chunk)
            require(total <= limit, "input byte cap exceeded")
            h.update(chunk)
    return h.hexdigest()


def unsigned(v):
    if type(v) is str:
        require(re.fullmatch(r"[0-9]{1,19}", v), "invalid unsigned integer")
        v = int(v)
    require(type(v) is int and 0 <= v <= 2**63 - 1, "integer out of range")
    return v


def fixed(v):
    require(type(v) is str and re.fullmatch(r"[0-9]{1,11}(?:\.[0-9]{1,8})?", v),
            "unsupported decimal")
    a, _, b = v.partition(".")
    result = int(a) * SCALE + int((b + "00000000")[:8])
    require(0 < result <= 2**63 - 1, "nonpositive or excessive decimal")
    return result


def boolean(v):
    if type(v) is bool:
        return int(v)
    require(type(v) is str and v.lower() in ("true", "false"), "invalid maker flag")
    return int(v.lower() == "true")


def amount(n):
    whole, fraction = divmod(n, SCALE * SCALE)
    return f"{whole}.{fraction:016d}"


def ratio(n, d):
    # Decimal string: no float rounding or division-by-zero masquerading as 100%.
    if not d:
        return None
    p = n * 10**9 // d
    return f"{p // 10**7}.{p % 10**7:07d}"


def day_start(day):
    return int(datetime.combine(day, datetime.min.time(), timezone.utc).timestamp()) * 1000


def archive_identity(market, day, path, checksum):
    require(market in ("spot", "usdt_perpetual"), "unsupported market")
    name = f"BTCUSDT-aggTrades-{day.isoformat()}.zip"
    require(path.name == name, "unexpected daily ZIP name")
    with checksum.open("rb") as f:
        raw = f.read(4097)
    require(len(raw) <= 4096, "checksum file too large")
    m = re.fullmatch(r"([a-fA-F0-9]{64})[ \t]+\*?([^\r\n]+)\r?\n?", raw.decode("ascii"))
    require(m and m.group(2) == name, "checksum must name requested ZIP")
    expected = m.group(1).lower()
    actual = sha256_file(path, MAX_ZIP)
    require(actual == expected, "ZIP checksum mismatch")
    prefix = "spot" if market == "spot" else "futures/um"
    return actual, f"https://data.binance.vision/data/{prefix}/daily/aggTrades/BTCUSDT/{name}"


def timestamp_ms(value, start):
    n = unsigned(value)
    if start <= n < start + DAY_MS:
        return n, "ms"
    if start * 1000 <= n < (start + DAY_MS) * 1000:
        return n // 1000, "us"
    raise ValueError("reference timestamp outside UTC day")


def archive_rows(path, market, start):
    """Strict row schema, one CSV member, no extraction, bounded lines/rows."""
    name = path.name[:-4] + ".csv"
    count = 8 if market == "spot" else 7
    with zipfile.ZipFile(path) as z:
        entries = z.infolist()
        require(len(entries) == 1 and entries[0].filename == name, "unexpected ZIP members")
        item = entries[0]
        require(0 < item.file_size <= MAX_CSV, "uncompressed size limit")
        with z.open(item) as f:
            first = True
            rows = 0
            total = 0
            unit = None
            while line := f.readline(4097):
                total += len(line)
                require(total <= MAX_CSV and len(line) <= 4096, "CSV byte/line limit")
                a = line.decode("ascii").rstrip("\r\n").split(",")
                if first and a[0] in ("agg_trade_id", "aggTradeId", "agg_tradeId"):
                    normalized = [x.replace("_", "").lower() for x in a]
                    require(len(a) == count and normalized[:2] == ["aggtradeid", "price"]
                            and normalized[2] in ("quantity", "qty")
                            and normalized[3:7] == ["firsttradeid", "lasttradeid", "transacttime", "isbuyermaker"]
                            and (count == 7 or normalized[7] == "isbestmatch"), "unexpected CSV header")
                    first = False
                    continue
                first = False
                require(len(a) == count, "unexpected CSV column count")
                ident, price, qty, f_id, l_id = unsigned(a[0]), fixed(a[1]), fixed(a[2]), unsigned(a[3]), unsigned(a[4])
                require(f_id <= l_id, "invalid archive trade span")
                ts, u = timestamp_ms(a[5], start)
                require(unit is None or u == unit, "mixed reference timestamp units")
                require(market == "spot" or u == "ms", "unsupported futures timestamp unit")
                unit = u
                maker = boolean(a[6])
                if market == "spot":
                    boolean(a[7])  # optional in live payload; not part of shared comparison
                rows += 1
                require(rows <= MAX_ROWS, "reference row cap exceeded")
                yield (ident, price, qty, f_id, l_id, ts, maker), u
            require(rows > 0, "empty reference archive")


def live_trade(raw, market):
    obj = parse(raw)
    require(type(obj) is dict, "invalid event object")
    if obj.get("stream") != "btcusdt@aggTrade":
        return None
    v = obj.get("data")
    require(type(v) is dict and v.get("e") == "aggTrade" and v.get("s") == "BTCUSDT", "invalid trade identity")
    require(market == "spot" or ("st" not in v or type(v["st"]) is int and v["st"] == 1), "wrong futures market")
    require(type(v.get("m")) is bool, "invalid live maker flag")
    require(all(type(v.get(k)) is int for k in ("a", "f", "l", "T")), "invalid live integer type")
    row = (unsigned(v["a"]), fixed(v["p"]), fixed(v["q"]), unsigned(v["f"]),
           unsigned(v["l"]), unsigned(v["T"]), boolean(v["m"]))
    require(row[3] <= row[4], "invalid live trade span")
    return row


def ingest(db, paths, market):
    total_bytes = 0
    total = 0
    duplicates = conflicts = 0
    audits = []
    for path in paths:
        a = audit(path)
        meta = a["metadata"]
        require((meta["venue"], meta["market"], meta["symbol"]) == ("binance", market, "BTCUSDT"), "capture identity mismatch")
        total_bytes += a["bytes"]
        require(total_bytes <= MAX_CAPTURE_BYTES, "capture input budget exceeded")
        h = hashlib.sha256()
        bad = 0
        with path.open("rb") as f:
            read = 0
            while line := f.readline(MAX_LINE + 1):
                read += len(line)
                require(read <= MAX_FILE and len(line) <= MAX_LINE and line.endswith(b"\n"), "capture changed/oversize")
                h.update(line)
                r = parse(line)
                if r["kind"] != "event":
                    continue
                try:
                    row = live_trade(r["raw"], market)
                except (ValueError, KeyError, TypeError, RecursionError):
                    bad += 1
                    continue
                if row is None:
                    continue
                total += 1
                require(total <= MAX_LIVE, "live row cap exceeded")
                previous = db.execute("SELECT price,qty,f,l,ts,maker,conflict FROM live WHERE id=?", (row[0],)).fetchone()
                if previous is None:
                    db.execute("INSERT INTO live VALUES (?,?,?,?,?,?,?,0,0)", row)
                elif previous[:6] == row[1:]:
                    duplicates += 1
                else:
                    conflicts += 1
                    db.execute("UPDATE live SET conflict=1 WHERE id=?", (row[0],))
        require(h.hexdigest() == a["sha256"], "capture changed during scan")
        db.commit()
        audits.append({"path": str(path), "sha256": a["sha256"], "records": a["records"],
                       "malformed_payloads": a["record_counts"].get("malformed_payload", 0),
                       "invalid_trade_or_event_rows": bad,
                       "interruptions": a["collector_summary"]["interruptions"],
                       "wall_clock_backsteps": a["wall_clock_backsteps"]})
    return {"capture_rows": total, "duplicate_identical_rows": duplicates,
            "duplicate_conflicting_rows": conflicts, "captures": audits}


def reconcile(market, day, archive, checksum, captures, start_ms=None, end_ms=None):
    day_ms = day_start(day)
    start = day_ms if start_ms is None else start_ms
    end = day_ms + DAY_MS if end_ms is None else end_ms
    require(day_ms <= start < end <= day_ms + DAY_MS, "comparison interval outside UTC day")
    require(1 <= len(captures) <= 1024, "capture file count limit")
    require(len({p.resolve() for p in captures}) == len(captures), "duplicate capture path")
    digest, url = archive_identity(market, day, archive, checksum)
    with tempfile.TemporaryDirectory(prefix="radar-reconcile-") as scratch:
        db = sqlite3.connect(Path(scratch) / "live.sqlite")
        try:
            db.execute("PRAGMA cache_size=-16384")
            db.execute("PRAGMA max_page_count=1048576")  # normally 4 GiB
            db.execute("CREATE TABLE live(id INTEGER PRIMARY KEY,price INTEGER,qty INTEGER,f INTEGER,l INTEGER,ts INTEGER,maker INTEGER,conflict INTEGER,seen INTEGER)")
            live = ingest(db, captures, market)
            counts = Counter()
            field_mismatch = Counter()
            examples = []
            minutes = {}
            reference_total = reference_holes = trade_span_holes = span_overlaps = 0
            first_id = first_trade_id = previous = previous_l = previous_ts = None
            time_backsteps = 0
            reference_notional = missing_notional = mismatch_notional = 0
            reference_units = None
            largest_gap = None
            gap = None
            for row, unit in archive_rows(archive, market, day_ms):
                ident, price, qty, f_id, l_id, ts, maker = row
                reference_units = unit
                reference_total += 1
                if previous is None:
                    first_id, first_trade_id = ident, f_id
                else:
                    require(ident > previous, "reference duplicate/out-of-order aggregate ID")
                    reference_holes += ident - previous - 1
                    if f_id > previous_l + 1:
                        trade_span_holes += f_id - previous_l - 1
                    elif f_id <= previous_l:
                        span_overlaps += 1
                    time_backsteps += int(ts < previous_ts)
                previous, previous_l, previous_ts = ident, l_id, ts
                if not start <= ts < end:
                    continue
                n = price * qty
                counts["reference"] += 1
                reference_notional += n
                bucket = minutes.setdefault(ts // 60000, {"expected": 0, "missing": 0,
                    "mismatch": 0, "notional": 0, "missing_notional": 0, "low": price, "high": price,
                    "last_price": None, "sum_sq_log_returns": 0.0, "return_count": 0})
                if bucket["last_price"] is not None:
                    bucket["sum_sq_log_returns"] += math.log(price / bucket["last_price"]) ** 2
                    bucket["return_count"] += 1
                bucket["last_price"] = price
                bucket["expected"] += 1
                bucket["notional"] += n
                bucket["low"] = min(bucket["low"], price)
                bucket["high"] = max(bucket["high"], price)
                got = db.execute("SELECT price,qty,f,l,ts,maker,conflict FROM live WHERE id=?", (ident,)).fetchone()
                if got is None:
                    counts["archive_only"] += 1
                    missing_notional += n
                    bucket["missing"] += 1
                    bucket["missing_notional"] += n
                    if gap is None or ident != gap["last_id"] + 1:
                        gap = {"first_id": ident, "last_id": ident, "first_ms": ts, "last_ms": ts, "rows": 1}
                    else:
                        gap["last_id"], gap["last_ms"] = ident, ts
                        gap["rows"] += 1
                    if largest_gap is None or gap["rows"] > largest_gap["rows"]:
                        largest_gap = dict(gap)
                else:
                    gap = None
                    db.execute("UPDATE live SET seen=1 WHERE id=?", (ident,))
                    differences = [name for name, a, b in zip(("price","quantity","first_trade_id","last_trade_id","time_ms","buyer_maker"), got[:6], row[1:]) if a != b]
                    if got[6]:
                        differences.append("live_conflict")
                    if differences:
                        counts["field_mismatch"] += 1
                        mismatch_notional += n
                        bucket["mismatch"] += 1
                        field_mismatch.update(differences)
                        if len(examples) < 20:
                            examples.append({"id": ident, "different_fields": differences})
                    else:
                        counts["matched"] += 1
            counts["live_only"] = db.execute("SELECT count(*) FROM live WHERE seen=0 AND ts>=? AND ts<?", (start,end)).fetchone()[0]
            counts["live_unique_all_input"] = db.execute("SELECT count(*) FROM live").fetchone()[0]
        finally:
            db.close()
    # Confirm the actual reference read had the expected immutable bytes.
    require(sha256_file(archive, MAX_ZIP) == digest, "reference changed during comparison")
    minute_rows = []
    for k, v in sorted(minutes.items()):
        minute_rows.append({"utc_minute_ms": k*60000, "expected": v["expected"],
            "missing": v["missing"], "mismatch": v["mismatch"],
            "reference_notional_usdt": amount(v["notional"]),
            "missing_notional_usdt": amount(v["missing_notional"]),
            "reference_realized_variation_bps": math.sqrt(v["sum_sq_log_returns"]) * 10_000,
            "reference_return_count": v["return_count"],
            "reference_range_bps": ratio(v["high"]-v["low"], v["low"]),
            "scope": "range in percent; not realized volatility"})
        # Convert percent to basis points exactly; ratio() is percent.
        x = (v["high"]-v["low"])*10_000*10**6//v["low"]
        minute_rows[-1]["reference_range_bps"] = f"{x//10**6}.{x%10**6:06d}"
        minute_rows[-1]["scope"] = "intraminute trade price range; not realized volatility"
    expected = counts["reference"]
    quality_ok = bool(expected and not reference_holes and not trade_span_holes and not span_overlaps
        and not time_backsteps and not live["duplicate_conflicting_rows"]
        and not any(a["malformed_payloads"] or a["invalid_trade_or_event_rows"] for a in live["captures"]))
    exact = quality_ok and counts["matched"] == expected and not counts["live_only"]
    return {"version": SCHEMA, "market": market, "symbol": "BTCUSDT", "utc_day": day.isoformat(),
        "window_ms": [start, end], "minute_metric_version": 2, "reference": {"url": url, "sha256": digest,
        "checksum_matches": True, "all_day_rows": reference_total, "first_id": first_id,
        "last_id": previous, "first_underlying_trade_id": first_trade_id,
        "last_underlying_trade_id": previous_l, "aggregate_id_holes": reference_holes,
        "underlying_trade_id_holes": trade_span_holes, "underlying_span_overlaps": span_overlaps,
        "timestamp_backsteps": time_backsteps, "timestamp_unit": reference_units,
        "comparison_time_precision": "milliseconds; archive sub-ms remainder not comparable"},
        "live": live, "counts": {k: counts[k] for k in ("reference","matched","archive_only","field_mismatch","live_only","live_unique_all_input")},
        "field_mismatches": dict(field_mismatch), "mismatch_examples": examples,
        "id_presence_pct": ratio(expected-counts["archive_only"], expected),
        "exact_field_match_pct": ratio(counts["matched"], expected),
        "reference_notional_usdt": amount(reference_notional), "missing_notional_usdt": amount(missing_notional),
        "mismatch_notional_usdt": amount(mismatch_notional),
        "notional_presence_pct": ratio(reference_notional-missing_notional,reference_notional),
        "notional_exact_match_pct": ratio(reference_notional-missing_notional-mismatch_notional,reference_notional),
        "largest_contiguous_missing_id_run": largest_gap, "minute_diagnostics": minute_rows,
        "reference_and_input_checks_ok": quality_ok, "exact_window_reconciliation": exact,
        "scope": "provider-to-provider comparison of raw observations; not independent market truth or accepted-event replay. Window selected by trade time; complete capture files only. No proof beyond requested interval. Daily archive continuity checked within day only."}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--market", choices=("spot","usdt_perpetual"), required=True)
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--archive", type=Path, required=True)
    p.add_argument("--checksum", type=Path, required=True)
    p.add_argument("--capture", type=Path, nargs="+", required=True)
    p.add_argument("--start-ms", type=int)
    p.add_argument("--end-ms", type=int)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    try:
        require(not a.output.exists(), "output already exists")
        r = reconcile(a.market,a.day,a.archive,a.checksum,a.capture,a.start_ms,a.end_ms)
        with a.output.open("x", encoding="utf-8") as f:
            json.dump(r,f,indent=2,allow_nan=False)
            f.write("\n")
        print(json.dumps({"report":str(a.output),"exact_window_reconciliation":r["exact_window_reconciliation"],
                          "counts":r["counts"],"notional_presence_pct":r["notional_presence_pct"]}))
        return 0 if r["exact_window_reconciliation"] else 2
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, zipfile.BadZipFile, RecursionError) as e:
        print(json.dumps({"error":str(e),"comparison_completed":False}),file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
