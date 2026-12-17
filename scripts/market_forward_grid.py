"""Fixed receipt grid with strictly pre-boundary features and separate future labels."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import sys

from capture_bundle import ERRORS, read_manifest, require
from market_absorption import CoverageGrid
from market_joint_features import build as joint_build, MAX_ROWS, MAX_BYTES, MAX_LINE
from market_lead_lag import STEP, MAX_AGE, rows as book_rows
from rust_capture_audit import parse, integer

HORIZONS = (1, 5, 15, 30, 60)
MAX_SECONDS = 3600
TRADE_MAX_AGE = 15 * STEP


def joined_rows(path, manifest):
    h = hashlib.sha256()
    n = total = 0
    last = None
    require(path.is_file() and not path.is_symlink(), "missing or linked join")
    with path.open("rb") as f:
        while line := f.readline(MAX_LINE+1):
            n += 1
            total += len(line)
            require(n <= MAX_ROWS and total <= MAX_BYTES and len(line) <= MAX_LINE
                    and line.endswith(b"\n"), "joined input bound")
            h.update(line)
            r = parse(line)
            require(type(r) is dict and r.get("version") == 1 and all(integer(r.get(k))
                    for k in ("raw_seq", "session", "available_mono_ns", "available_wall_ms")),
                    "invalid joined boundary")
            key = (r["raw_seq"], r["available_mono_ns"])
            require(last is None or (key[0] > last[0] and key[1] >= last[1]),
                    "joined receipt order")
            last = key
            yield r
    require(n == manifest["rows"] and total == manifest["bytes"]
            and h.hexdigest() == manifest["joined_sha256"], "joined integrity mismatch")


class JoinedGrid:
    def __init__(self, iterable):
        self.iterator = iter(iterable)
        self.head = next(self.iterator, None)
        self.latest = None

    def sample(self, at):
        while self.head is not None and self.head["available_mono_ns"] < at:
            self.latest = self.head
            self.head = next(self.iterator, None)
        return self.latest

    def finish(self):
        for _ in self.iterator:
            pass


def sample_grid(book, joined, seconds, allowed):
    require(type(seconds) is int and 1 <= seconds <= MAX_SECONDS, "invalid grid duration")
    result = []
    for second in range(1, seconds+1):
        at = second*STEP
        quote = book.sample(at)
        j = joined.sample(at)
        r = dict(version=1, grid_second=second, decision_mono_ns=at,
                 quote=None, book_features=None, trade_features=None,
                 feature_raw_seq=None, feature_receipt_mono_ns=None)
        if quote is not None:
            r["quote"] = quote
            require(j is not None and j["raw_seq"] == quote["raw_seq"]
                    and j["session"] == quote["session"]
                    and j["available_mono_ns"] == quote["book_available_mono_ns"]
                    and j["book_state"] == "ready", "grid/join boundary disagreement")
            if allowed:
                bf = j["book_features"]
                if bf is not None:
                    require(int(bf["mid_twice_fixed8"]) == quote["mid_twice_fixed8"],
                            "feature/quote mid disagreement")
                r["book_features"] = bf
                last = j["last_trade_receipt_mono_ns"]
                if last is not None:
                    require(integer(last) and last <= j["available_mono_ns"], "future trade receipt")
                    if at-last <= TRADE_MAX_AGE:
                        r["trade_features"] = j["trade_features"]
                r["feature_raw_seq"] = j["raw_seq"]
                r["feature_receipt_mono_ns"] = j["available_mono_ns"]
        result.append(r)
    book.finish()
    joined.finish()
    return result


def labels(grid, allowed):
    # Labels never enter the feature artifact. All intermediate grid ticks
    # must be covered in the same replay continuity generation and session.
    for i, r in enumerate(grid):
        first = r["quote"]
        target = {}
        for horizon in HORIZONS:
            end = i+horizon
            reason = None
            if not allowed:
                reason = "quality_blocked"
            elif first is None:
                reason = "entry_uncovered"
            elif end >= len(grid):
                reason = "capture_end"
            else:
                key = (first["session"], first["generation"])
                if any(q is None or (q["session"], q["generation"]) != key
                       for q in (p["quote"] for p in grid[i:end+1])):
                    reason = "coverage_break"
            if reason:
                target[str(horizon)] = dict(return_fraction=None, reason=reason)
            else:
                last = grid[end]["quote"]
                a, b = first["mid_twice_fixed8"], last["mid_twice_fixed8"]
                require(a > 0 and b > 0, "nonpositive mid")
                target[str(horizon)] = dict(return_fraction=dict(
                    numerator=str(b-a), denominator=str(a)),
                    target_mono_ns=grid[end]["decision_mono_ns"],
                    target_raw_seq=last["raw_seq"], reason=None)
        yield dict(version=1, grid_second=r["grid_second"],
                   decision_mono_ns=r["decision_mono_ns"], targets=target)


def write_rows(path, iterable):
    h = hashlib.sha256()
    n = total = 0
    with path.open("xb") as f:
        for r in iterable:
            data = (json.dumps(r, separators=(",", ":"), allow_nan=False)+"\n").encode()
            n += 1
            total += len(data)
            require(n <= MAX_SECONDS and total <= 64*1024**2, "grid output bound")
            h.update(data)
            f.write(data)
        f.flush()
        os.fsync(f.fileno())
    return dict(rows=n, bytes=total, sha256=h.hexdigest())


def export(root, output):
    root, output = map(Path, (root, output))
    require(not output.exists(), "output exists")
    b, bh = read_manifest(root/"books"/"manifest.json")
    j, jh = read_manifest(root/"joint"/"manifest.json")
    require(all(b[k] == j[k] for k in ("source", "raw_sha256", "normalized_sha256"))
            and b["top_n_per_side"] == 1 and b["rows"] == j["rows"], "grid lineage mismatch")
    allowed = b["replay_checks_passed"] is True and j["development_join_allowed"] is True
    grid = sample_grid(CoverageGrid(book_rows(root/"books"/"books.jsonl", b)),
                       JoinedGrid(joined_rows(root/"joint"/"joined.jsonl", j)),
                       b["source"]["requested_seconds"], allowed)
    output.mkdir()
    feature_meta = write_rows(output/"grid.jsonl", grid)
    counts = Counter()
    def counted():
        for r in labels(grid, allowed):
            for k, v in r["targets"].items():
                counts[k] += int(v["return_fraction"] is not None)
            yield r
    label_meta = write_rows(output/"targets.jsonl", counted())
    require(read_manifest(root/"books"/"manifest.json")[1] == bh
            and read_manifest(root/"joint"/"manifest.json")[1] == jh, "grid input manifests changed")
    m = dict(version=1, source=b["source"], raw_sha256=b["raw_sha256"],
             normalized_sha256=b["normalized_sha256"], book_manifest_sha256=bh,
             joint_manifest_sha256=jh, grid=feature_meta, targets=label_meta,
             horizon_seconds=list(HORIZONS), grid_step_ns=STEP, quote_max_age_ns=MAX_AGE,
             trade_max_age_ns=TRADE_MAX_AGE, valid_targets=dict(counts),
             feature_ticks=sum(r["book_features"] is not None and r["trade_features"] is not None for r in grid),
             development_allowed=allowed, trading_ready=False, holdout_eligible=False,
             scope="Within-capture receipt grid, descriptive future mid returns, no execution or measured processing latency.")
    with (output/"manifest.json").open("x", encoding="utf-8") as f:
        json.dump(m, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return m


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for k in ("raw", "normalized", "new_output"):
        p.add_argument(k, type=Path)
    a = p.parse_args()
    try:
        joint_build(a.raw, a.normalized, a.new_output)
        m = export(a.new_output, a.new_output/"grid")
        print(json.dumps(m, indent=2))
        return 0 if m["development_allowed"] and m["feature_ticks"] and any(m["valid_targets"].values()) else 2
    except ERRORS as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
