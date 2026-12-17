"""Verify a bounded batch of closed rotation segments without touching the active one."""
import argparse
import json
import os
from pathlib import Path
import re
import sys

from capture_bundle import ERRORS, load_bundle, read_manifest, run_bundle, require
from background_collector import MODES

NAME = re.compile(r"segment-[0-9]{6}")
MAX_SEGMENTS = 32


def linked(path):
    return path.is_symlink() or getattr(path, "is_junction", lambda: False)()


def verify_rotation(rotation, output, *, after=-1, limit=8, stopped=False):
    rotation = Path(rotation).resolve(strict=True)
    output = Path(output).resolve()
    require(rotation.is_dir() and output != rotation and rotation not in output.parents
            and not output.exists(), "use new output outside rotation")
    require(type(after) is int and -1 <= after <= 999999
            and type(limit) is int and 1 <= limit <= MAX_SEGMENTS, "invalid batch bounds")
    plan, plan_hash = read_manifest(rotation / "rotation.json")
    require(plan.get("modes") == MODES and type(plan.get("segment_seconds")) is int
            and 60 <= plan["segment_seconds"] <= 1800, "unknown background rotation plan")
    candidates = sorted(p for p in rotation.iterdir() if NAME.fullmatch(p.name))
    require(all(p.is_dir() and not linked(p) for p in candidates), "invalid segment directory")
    # Freeze the directory inventory. The newest may still be written even
    # if report.json exists; a successor proves the prior rotation advanced.
    newest = candidates[-1].name if candidates else None
    eligible = candidates if stopped else candidates[:-1]
    eligible = [p for p in eligible if int(p.name[8:]) > after]
    chosen = eligible[:limit]
    output.mkdir()
    rows = []
    for segment in chosen:
        item = {"segment": segment.name, "state": "invalid"}
        rows.append(item)
        if not (segment / "report.json").is_file():
            item["state"] = "missing_report"
            continue
        if (segment / "compaction.json").is_file():
            item["error"] = "compacted segment; restore externally before audit"
            continue
        try:
            run, _, rh, ph = load_bundle(segment)
            require(run["modes"] == plan["modes"]
                    and run["requested_seconds"] == plan["segment_seconds"],
                    "segment/rotation plan mismatch")
            result = run_bundle(segment, output / segment.name)
            require(result["run_sha256"] == rh and result["report_sha256"] == ph,
                    "segment metadata changed")
            item.update(state="verified" if result["all_observation_sources_verified"]
                        else "degraded", verified_sources=result["observation_sources_verified"],
                        run_sha256=rh, report_sha256=ph,
                        bundle_manifest=segment.name + "/manifest.json")
        except ERRORS as exc:
            item["error"] = str(exc)[:512]
    require(read_manifest(rotation / "rotation.json")[1] == plan_hash, "rotation plan changed")
    counts = {state: sum(row["state"] == state for row in rows)
              for state in ("verified", "degraded", "missing_report", "invalid")}
    manifest = dict(version=1, rotation=str(rotation), plan_sha256=plan_hash,
                    newest_seen=newest, newest_excluded=None if stopped else newest,
                    operator_asserted_stopped=stopped, after=after, limit=limit,
                    next_after=int(chosen[-1].name[8:]) if chosen else after,
                    more_eligible=len(eligible)>len(chosen), counts=counts, segments=rows,
                    scope="Independent structural verification; no seamless coverage, exchange completeness or strategy eligibility.")
    with (output / "manifest.json").open("x", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return manifest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("rotation", type=Path)
    p.add_argument("new_output", type=Path)
    p.add_argument("--after", type=int, default=-1)
    p.add_argument("--limit", type=int, default=8)
    p.add_argument("--stopped", action="store_true",
                   help="Only if collector and Rust child have stopped; include newest")
    a = p.parse_args()
    try:
        r = verify_rotation(a.rotation, a.new_output, after=a.after,
                            limit=a.limit, stopped=a.stopped)
        print(json.dumps({k: r[k] for k in ("counts", "next_after", "more_eligible", "newest_excluded")}))
        return 0 if r["segments"] and r["counts"]["verified"] == len(r["segments"]) else 2
    except ERRORS as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
