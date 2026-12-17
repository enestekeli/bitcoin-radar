"""Join completed absorption windows at their exact decision grid boundary."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys

from capture_bundle import ERRORS, read_manifest, require
from market_forward_grid import STEP, MAX_SECONDS, write_rows
from market_absorption import WINDOW_SECONDS
from rust_capture_audit import parse

LIMIT = 64 * 1024**2
LINE_LIMIT = 128 * 1024
LABELS = {"insufficient_activity", "balanced_flow", "material_price_move",
          "buy_pressure_resisted", "sell_pressure_resisted", "book_coverage_blocked"}


def checked_rows(path, meta, limit):
    require(path.is_file() and not path.is_symlink(), "missing or linked rows")
    h = hashlib.sha256()
    n = total = 0
    with path.open("rb") as f:
        while line := f.readline(LINE_LIMIT+1):
            total += len(line)
            n += 1
            require(n <= limit and total <= LIMIT and len(line) <= LINE_LIMIT
                    and line.endswith(b"\n"), "row input bound")
            h.update(line)
            row = parse(line)
            require(type(row) is dict and row.get("version") == 1, "invalid row")
            yield row
    require(n == meta["rows"] and total == meta["bytes"] and
            h.hexdigest() == meta["sha256"], "row digest/count mismatch")


def merge(grid, absorption, seconds, allowed):
    it = iter(absorption)
    head = next(it, None)
    n = 0
    for n, row in enumerate(grid, 1):
        at = n*STEP
        require(n <= seconds and row["grid_second"] == n
                and row["decision_mono_ns"] == at, "invalid grid boundary")
        out = dict(row, absorption=None)
        # No carry-forward. The end boundary is the first time a window can
        # be observed, not its start. Never expose failed coverage flow.
        if n >= 1+WINDOW_SECONDS and (n-1) % WINDOW_SECONDS == 0:
            require(head is not None and head["available_mono_ns"] == at
                    and head["start_mono_ns"] == at-WINDOW_SECONDS*STEP,
                    "missing or misplaced absorption window")
            label = head["label"]
            require(label in LABELS and type(head["book_coverage_passed"]) is bool
                    and head["book_coverage_passed"] == (label != "book_coverage_blocked"),
                    "unknown absorption state")
            if head["book_coverage_passed"]:
                q = row["quote"]
                require(q is not None and q["raw_seq"] == head["end_book_raw_seq"]
                        and str(q["mid_twice_fixed8"]) == head["end_mid_twice_fixed8"],
                        "absorption/grid quote mismatch")
                if allowed:
                    out["absorption"] = head
            head = next(it, None)
        yield out
    require(n == seconds and head is None, "grid/window count mismatch")


def combine(grid_dir, absorption_dir, output):
    grid_dir, absorption_dir, output = map(Path, (grid_dir, absorption_dir, output))
    require(not output.exists() and all(p.resolve() not in output.resolve().parents
            for p in (grid_dir, absorption_dir)), "use a new external output")
    g, gh = read_manifest(grid_dir/"manifest.json")
    a, ah = read_manifest(absorption_dir/"manifest.json")
    require(all(g[k] == a[k] for k in ("source", "raw_sha256", "normalized_sha256")),
            "absorption/grid lineage mismatch")
    seconds = g["source"]["requested_seconds"]
    require(type(seconds) is int and 1 <= seconds <= MAX_SECONDS
            and g["grid_step_ns"] == STEP and a["window_seconds"] == WINDOW_SECONDS
            and g["quote_max_age_ns"] == a["grid_book_max_age_ns"], "grid policy mismatch")
    allowed = (g["development_allowed"] is True
               and a["trade_quality"]["development_trade_features_allowed"] is True)
    am = dict(rows=a["windows"], bytes=a["bytes"], sha256=a["absorption_sha256"])
    output.mkdir()
    count = 0
    def counted():
        nonlocal count
        for r in merge(checked_rows(grid_dir/"grid.jsonl", g["grid"], MAX_SECONDS),
                       checked_rows(absorption_dir/"absorption.jsonl", am, MAX_SECONDS),
                       seconds, allowed):
            count += int(r["absorption"] is not None)
            yield r
    meta = write_rows(output/"features.jsonl", counted())
    # Validate label bytes, without inserting them into the feature file.
    n = 0
    for n, row in enumerate(checked_rows(grid_dir/"targets.jsonl", g["targets"], MAX_SECONDS), 1):
        require(row["grid_second"] == n and row["decision_mono_ns"] == n*STEP,
                "target/grid boundary mismatch")
    require(n == seconds and read_manifest(grid_dir/"manifest.json")[1] == gh
            and read_manifest(absorption_dir/"manifest.json")[1] == ah,
            "target count or input manifests changed")
    result = dict(version=1, source=g["source"], raw_sha256=g["raw_sha256"],
                  normalized_sha256=g["normalized_sha256"], grid_manifest_sha256=gh,
                  absorption_manifest_sha256=ah, features=meta, absorption_ticks=count,
                  feature_ticks=g["feature_ticks"], targets=g["targets"],
                  target_file=str((grid_dir/"targets.jsonl").resolve()),
                  development_allowed=allowed, trading_ready=False, holdout_eligible=False,
                  scope="Exact completed-window boundary; no absorption carry-forward, future labels kept separate.")
    with (output/"manifest.json").open("x", encoding="utf-8") as f:
        json.dump(result, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for k in ("grid_dir", "absorption_dir", "new_output"):
        p.add_argument(k, type=Path)
    a = p.parse_args()
    try:
        r = combine(a.grid_dir, a.absorption_dir, a.new_output)
        print(json.dumps(r, indent=2))
        return 0 if r["development_allowed"] and r["absorption_ticks"] else 2
    except ERRORS as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
