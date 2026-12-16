"""Audit a stopped multi-source capture; optionally rebuild missing/incomplete sidecars.

Exit 0: every selected source has structurally verified raw and zero-rejection
normalized lineage, with accepted market samples. Exit 2: incomplete/degraded
sources. Exit 1: invalid bundle or output failure. Never trading readiness.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from rust_capture_audit import audit, parse, require, integer, MAX_FILE
from verify_normalization import verify, digest

MODES = {
    "binance": ("binance", "spot", "BTCUSDT"),
    "binance-futures": ("binance", "usdt_perpetual", "BTCUSDT"),
    "okx": ("okx", "spot", "BTC-USDT"),
    "okx-futures": ("okx", "usdt_perpetual", "BTC-USDT-SWAP"),
    "bybit": ("bybit", "spot", "BTCUSDT"),
    "bybit-futures": ("bybit", "usdt_perpetual", "BTCUSDT"),
    "coinbase": ("coinbase", "spot", "BTC-USD"),
    "kraken": ("kraken", "spot", "BTC/USD"),
    "hyperliquid": ("hyperliquid", "usdc_collateral_perpetual", "BTC"),
    "deribit-options": ("deribit", "btc_settled_options", "BTC"),
}
REPORT_LIMIT = 16 * 1024**2
ERRORS = (OSError, ValueError, TypeError, KeyError, RecursionError)


def read_manifest(path):
    require(path.is_file() and not path.is_symlink(), "missing or linked manifest")
    with path.open("rb") as f:
        data = f.read(REPORT_LIMIT + 1)
    require(len(data) <= REPORT_LIMIT, "manifest too large")
    result = parse(data)
    require(type(result) is dict and result.get("version") == 1, "invalid manifest")
    return result, hashlib.sha256(data).hexdigest()


def sha_file(path, limit):
    h = hashlib.sha256()
    total = 0
    with path.open("rb") as f:
        while data := f.read(1024**2):
            total += len(data)
            require(total <= limit, "file exceeds hash limit")
            h.update(data)
    return h.hexdigest()


def load_bundle(root):
    run, rh = read_manifest(root / "run.json")
    report, ph = read_manifest(root / "report.json")
    modes = run["modes"]
    require(type(modes) is list and 1 <= len(modes) <= len(MODES)
            and all(type(m) is str and m in MODES for m in modes)
            and len(set(modes)) == len(modes), "invalid modes")
    seconds = run["requested_seconds"]
    require(integer(seconds) and 1 <= seconds <= 3600, "invalid duration")
    require(run["archive_limit_bytes_per_source"] == MAX_FILE, "unknown raw size limit")
    clock = run["clock"]
    require(clock["origin"] == "shared process monotonic"
            and integer(clock["wall_before_ms"]) and integer(clock["wall_after_ms"]),
            "unknown clock origin")
    rows = report["results"]
    require(type(rows) is list and len(rows) == len(modes)
            and all(type(r) is dict for r in rows), "missing source reports")
    require([r["mode"] for r in rows] == modes, "source order/identity mismatch")
    for m, r in zip(modes, rows):
        require(r["archive"] == m + ".jsonl" and type(r["ok"]) is bool,
                "invalid source report")
    passed = sum(r["ok"] for r in rows)
    present = sum(r.get("accepted_samples_present") is True for r in rows)
    require(report["requested_sources"] == len(modes)
            and report["sources_with_complete_pipeline"] == passed
            and report["sources_with_accepted_market_samples"] == present
            and report["all_sources_present"] is (passed == len(modes)),
            "aggregate report disagreement")
    return run, report, rh, ph


def check_raw(path, mode, seconds, row):
    require(path.is_file() and not path.is_symlink(), "missing or linked raw archive")
    a = audit(path)
    meta = a["metadata"]
    require((meta["venue"], meta["market"], meta["symbol"]) == MODES[mode]
            and meta["requested_seconds"] == seconds, "raw source mismatch")
    require(row.get("archive_complete") is True, "collector did not report complete raw")
    require(row.get("bytes") == a["bytes"] and row.get("summary") == a["collector_summary"],
            "raw/report counts mismatch")
    require(row.get("accepted_samples_present") is a["accepted_market_present"],
            "raw/report market evidence mismatch")
    telemetry = row["telemetry"]
    require(telemetry.get("local_archive_accounting_balanced") is True
            and all(telemetry.get(k) == a["records"] for k in
                    ("record_attempts", "enqueued_records", "written_records", "synced_records"))
            and all(telemetry.get(k) == 0 for k in
                    ("rejected_records", "writer_errors", "remaining_reserved_queue_bytes")),
            "raw/report archive accounting mismatch")
    live = row.get("live_quality") or {}
    provenance = live.get("provenance")
    pinned = provenance is not None
    if pinned:
        require(digest(provenance["raw_sha256"]) == a["sha256"]
                and provenance["raw_bytes"] == a["bytes"], "raw/report digest mismatch")
    a["raw_digest_pinned_by_live_report"] = pinned
    return a


def check_normalized(raw, normalized, a, row, expected, historical):
    require(normalized.is_file() and not normalized.is_symlink(),
            "missing or linked normalized archive")
    v = verify(raw, normalized, expected)
    require(v["raw_sha256"] == a["sha256"] and v["records"] == a["records"],
            "raw changed after audit")
    if historical:
        live = row["live_quality"]
        require(live.get("complete") is True and live.get("normalized_records") == v["records"]
                and live.get("mapped_records") == v["mapped"]
                and live.get("normalization_rejections") == v["rejected"],
                "normalized/report accounting mismatch")
        provenance = live["provenance"]
        require(v["implementation_sha256"] == provenance["implementation"]["implementation_sha256"],
                "normalized/report implementation mismatch")
        # The independent verifier checks prefix against the terminal. Also
        # compare that exact prefix to the previously reported digest.
        prefix_size = provenance["normalized_prefix_bytes"]
        require(integer(prefix_size) and prefix_size <= 2*1024**3, "invalid prefix size")
        h = hashlib.sha256()
        with normalized.open("rb") as f:
            remaining = prefix_size
            while remaining:
                data = f.read(min(remaining, 1024**2))
                require(data, "short normalized prefix")
                remaining -= len(data)
                h.update(data)
            terminal = parse(f.read(1024**2 + 1))
            require(terminal["provenance"] == provenance, "terminal/report lineage mismatch")
        require(h.hexdigest() == digest(provenance["normalized_prefix_sha256"]),
                "normalized/report prefix mismatch")
        require(sha_file(normalized, 2*1024**3) == v["normalized_sha256"],
                "normalized changed during report comparison")
    return v


def rebuild(exe, raw, target):
    require(not target.exists(), "rebuild output exists")
    # Absolute executable/path arguments, no shell; bounded execution time.
    # Rust stdout/stderr are small summaries; no unbounded captured pipe.
    result = subprocess.run([str(exe), "--normalize", str(raw), str(target)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            timeout=600, check=False)
    return result.returncode


def run_bundle(root, output, exe=None, expected=None):
    root = Path(root).resolve()
    output = Path(output).resolve()
    require(root.is_dir() and not output.exists() and root not in output.parents
            and output != root, "use a new output directory outside the capture")
    if expected is not None:
        digest(expected)
    if exe is not None:
        exe = Path(exe).resolve(strict=True)
        require(exe.is_file(), "normalizer executable missing")
    run, report, rh, ph = load_bundle(root)
    output.mkdir()
    result = []
    for mode, row in zip(run["modes"], report["results"]):
        raw = root / (mode + ".jsonl")
        normalized = root / (mode + ".jsonl.normalized.jsonl")
        item = {"mode": mode, "live_pipeline_ok": row["ok"], "raw": None,
                "historical_normalization": None, "rebuilt_normalization": None,
                "normalization_origin": None, "usable_for_observation_research": False}
        result.append(item)
        try:
            a = check_raw(raw, mode, run["requested_seconds"], row)
            item["raw"] = a
        except ERRORS as exc:
            item["raw_error"] = str(exc)[:512]
            continue
        try:
            v = check_normalized(raw, normalized, a, row, expected, True)
            item["historical_normalization"] = v
            item["normalization_origin"] = "live"
        except ERRORS as exc:
            item["historical_error"] = str(exc)[:512]
            if exe is None:
                continue
            try:
                target = output / (mode + ".rebuilt.normalized.jsonl")
                code = rebuild(exe, raw, target)
                item["rebuild_exit_code"] = code
                v = check_normalized(raw, target, a, row, expected, False)
                item["rebuilt_normalization"] = v
                item["normalization_origin"] = "offline_rebuild"
                require(code == 0 and v["rejected"] == 0, "rebuild rejected observations or failed")
            except ERRORS + (subprocess.TimeoutExpired,) as exc:
                item["rebuild_error"] = str(exc)[:512]
                continue
        item["usable_for_observation_research"] = (
            v["rejected"] == 0 and a["accepted_market_present"]
            and not a["record_counts"].get("malformed_payload", 0))
    # Detect changes to stopped input metadata during the run.
    require(read_manifest(root/"run.json")[1] == rh
            and read_manifest(root/"report.json")[1] == ph, "capture manifests changed")
    passed = sum(r["usable_for_observation_research"] for r in result)
    manifest = {"version": 1, "capture_directory": str(root), "run_sha256": rh,
                "report_sha256": ph, "expected_implementation": expected,
                "sources": result, "observation_sources_verified": passed,
                "all_observation_sources_verified": passed == len(result),
                "scope": "stopped trusted files; structural raw/report and normalized lineage checks, not exchange completeness, accepted replay or trading readiness; rebuilt output never changes historical live status"}
    with (output/"manifest.json").open("x", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return manifest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("capture_directory", type=Path)
    p.add_argument("new_output", type=Path)
    p.add_argument("--rebuild-with", type=Path)
    p.add_argument("--expect-implementation")
    a = p.parse_args()
    try:
        r = run_bundle(a.capture_directory, a.new_output, a.rebuild_with, a.expect_implementation)
        print(json.dumps({"observation_sources_verified": r["observation_sources_verified"],
                          "all_observation_sources_verified": r["all_observation_sources_verified"]}))
        return 0 if r["all_observation_sources_verified"] else 2
    except ERRORS as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
