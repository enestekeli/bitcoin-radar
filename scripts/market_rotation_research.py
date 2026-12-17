"""Opt-in bounded research run over verified, closed background segments."""
import argparse
import json
import os
from pathlib import Path
import shutil
import sys

from capture_bundle import ERRORS, read_manifest, require
from rotation_verify import verify_rotation, NAME
from market_joint_features import build as joint_build
from market_forward_grid import export as grid_export
from market_absorption import build as absorption_build
from market_absorption_join import combine
from background_collector import GIB

MODES = ("binance", "binance-futures")
# Conservative admission for intermediate files; not a filesystem quota.
MIN_FREE = 16 * GIB
MAX_BATCH = 4


def run_source(segment, mode, out, evidence):
    raw = segment/(mode+".jsonl")
    norm = segment/(mode+".jsonl.normalized.jsonl")
    j = joint_build(raw, norm, out)
    expected = (evidence["raw"]["sha256"],
                evidence["historical_normalization"]["normalized_sha256"])
    require((j["raw_sha256"], j["normalized_sha256"]) == expected, "verified input changed")
    g = grid_export(out, out/"grid")
    require(g["development_allowed"] and g["feature_ticks"] and any(g["valid_targets"].values()),
            "grid quality or availability blocked")
    a = absorption_build(raw, norm, out/"absorption")
    replay, _ = read_manifest(out/"books"/"manifest.json")
    require(a["books_sha256"] == replay["books_sha256"], "independent replay disagrees")
    r = combine(out/"grid", out/"absorption", out/"combined")
    require((r["raw_sha256"], r["normalized_sha256"]) == expected, "source lineage changed")
    return r


def run(rotation, output, *, after=-1, limit=1):
    rotation = Path(rotation).resolve(strict=True)
    output = Path(output).resolve()
    require(not output.exists() and rotation != output and rotation not in output.parents
            and output.parent.is_dir(), "use new output outside rotation")
    require(type(limit) is int and 1 <= limit <= MAX_BATCH, "batch limit 1..4")
    require(shutil.disk_usage(output.parent).free >= MIN_FREE, "insufficient free space")
    output.mkdir()
    verification = verify_rotation(rotation, output/"verification", after=after, limit=limit)
    entries = []
    for seg in verification["segments"]:
        name = seg["segment"]
        require(NAME.fullmatch(name) is not None, "invalid segment name")
        for mode in MODES:
            item = dict(segment=name, mode=mode, state="blocked")
            entries.append(item)
            if seg["state"] != "verified":
                item["reason"] = "segment_" + seg["state"]
                continue
            if shutil.disk_usage(output).free < MIN_FREE:
                item["reason"] = "insufficient_free_space"
                continue
            try:
                m, _ = read_manifest(output/"verification"/name/"manifest.json")
                require(m["run_sha256"] == seg["run_sha256"] and m["report_sha256"] == seg["report_sha256"]
                        and m["all_observation_sources_verified"] is True, "verification mismatch")
                evidence = next(s for s in m["sources"] if s["mode"] == mode)
                require(evidence["usable_for_observation_research"] is True
                        and evidence["normalization_origin"] == "live", "source not verified")
                dest = output/name/mode
                dest.parent.mkdir(exist_ok=True)
                r = run_source(rotation/name, mode, dest, evidence)
                _, digest = read_manifest(dest/"combined"/"manifest.json")
                item.update(state="ready" if r["development_allowed"] and r["feature_ticks"] else "blocked",
                            feature_ticks=r["feature_ticks"], absorption_ticks=r["absorption_ticks"],
                            manifest=str(Path(name)/mode/"combined"/"manifest.json"),
                            manifest_sha256=digest, raw_sha256=r["raw_sha256"])
            except ERRORS + (StopIteration,) as exc:
                item["reason"] = str(exc)[:512]
    result = dict(version=1, rotation=str(rotation), entries=entries,
                  next_after=verification["next_after"], more_eligible=verification["more_eligible"],
                  ready=sum(e["state"] == "ready" for e in entries),
                  scope="Sequential development-only capture-local exports; newest excluded; no continuous uptime or trading claim.")
    with (output/"manifest.json").open("x", encoding="utf-8") as f:
        json.dump(result, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("rotation", type=Path)
    p.add_argument("new_output", type=Path)
    p.add_argument("--after", type=int, default=-1)
    p.add_argument("--limit", type=int, default=1)
    a = p.parse_args()
    try:
        r = run(a.rotation, a.new_output, after=a.after, limit=a.limit)
        print(json.dumps(r, indent=2))
        return 0 if r["entries"] and r["ready"] == len(r["entries"]) else 2
    except ERRORS as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
