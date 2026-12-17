"""Chronological development walk-forward; select on earlier rotation segments only."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys

from capture_bundle import ERRORS, read_manifest, require
from market_signal_study import (capture_study, MARKETS, SIGNALS, HORIZONS,
                                 MAX_BATCHES, MAX_CAPTURES)
from rust_capture_audit import parse, integer, MAX_FILE, MAX_LINE

TRAIN = 6
EMBARGO = 1
MIN_ACTIVE_CAPTURES = 4
MIN_ACTIVE = 60


def wall_bounds(path, expected):
    """Rehash original closed raw bytes and check local wall ordering."""
    h = hashlib.sha256()
    total = 0
    first = last = None
    require(path.is_file() and not path.is_symlink(), "missing or linked raw")
    with path.open("rb") as f:
        while line := f.readline(MAX_LINE+1):
            total += len(line)
            require(total <= MAX_FILE and len(line) <= MAX_LINE and line.endswith(b"\n"),
                    "raw input bound")
            h.update(line)
            r = parse(line)
            wall = r["receipt_wall_ms"]
            require(integer(wall) and (last is None or wall >= last), "wall backstep")
            if first is None:
                first = wall
                require(r["kind"] == "run_begin", "missing run begin")
            last = wall
    require(first is not None and r["kind"] == "run_end" and
            h.hexdigest() == expected, "raw boundary/digest mismatch")
    return first, last


def choose(training):
    """Equal-segment mean gross signed mid bps; fixed tie order."""
    best = None
    candidates = 0
    for signal in SIGNALS:
        for horizon in HORIZONS:
            rows = [c["metrics"][signal][str(horizon)] for c in training if c is not None]
            active = [r for r in rows if r["active"] > 0]
            count = sum(r["active"] for r in active)
            if len(active) < MIN_ACTIVE_CAPTURES or count < MIN_ACTIVE:
                continue
            score = sum(r["mean_signed_mid_bps"] for r in active)/len(active)
            require(math.isfinite(score), "nonfinite training score")
            candidates += 1
            if score > 0 and (best is None or score > best["training_score_bps"]):
                best = dict(signal=signal, horizon=horizon, training_score_bps=score,
                            training_active=count, training_active_captures=len(active))
    return best, candidates


def folds(by_index, mode):
    indices = sorted(by_index)
    result = []
    for i in range(TRAIN+EMBARGO, len(indices)):
        test = indices[i]
        train = indices[i-TRAIN-EMBARGO:i-EMBARGO]
        gap = indices[i-EMBARGO:i]
        history = [by_index[n][mode] for n in train]
        selection, candidates = choose(history)
        row = dict(test_segment=test, training_segments=train, embargo_segments=gap,
                   eligible_candidates=candidates, selection=selection,
                   state="abstain", test_metrics=None)
        # Selection is frozen before inspecting this test's metric values.
        target = by_index[test][mode]
        if selection is None:
            row["reason"] = "no_positive_eligible_training_candidate"
        elif target is None:
            row.update(state="blocked", reason="test_capture_unavailable")
        else:
            for earlier in history:
                if earlier is not None:
                    require(earlier["wall_last_ms"] < target["wall_first_ms"],
                            "training/test wall overlap")
            r = target["metrics"][selection["signal"]][str(selection["horizon"])]
            row["test_metrics"] = r
            row["state"] = "evaluated" if r["active"] else "no_active_test_observations"
        result.append(row)
    return result


def summarize(rows):
    evaluated = [r["test_metrics"] for r in rows if r["state"] == "evaluated"]
    means = [r["mean_signed_mid_bps"] for r in evaluated]
    return dict(folds=len(rows), evaluated=len(evaluated),
                abstained=sum(r["state"] == "abstain" for r in rows),
                blocked=sum(r["state"] == "blocked" for r in rows),
                no_active=sum(r["state"] == "no_active_test_observations" for r in rows),
                active_observations=sum(r["active"] for r in evaluated),
                positive_folds=sum(v > 0 for v in means),
                equal_fold_mean_signed_mid_bps=sum(means)/len(means) if means else None,
                equal_fold_matched_long_mid_bps=sum(r["matched_long_mid_bps"] for r in evaluated)/len(evaluated) if evaluated else None)


def run(batches, output):
    require(1 <= len(batches) <= MAX_BATCHES, "batch bound")
    roots = [Path(p).resolve(strict=True) for p in batches]
    require(len(set(roots)) == len(roots), "duplicate batch")
    output = Path(output).resolve()
    require(not output.exists() and all(p not in output.parents for p in roots),
            "new external report required")
    rotation = None
    entries = {}
    inputs = []
    seen = set()
    for root in roots:
        m, mh = read_manifest(root/"manifest.json")
        current = Path(m["rotation"]).resolve(strict=True)
        if rotation is None:
            rotation = current
        require(current == rotation, "walk-forward requires one rotation root")
        inputs.append(dict(batch=str(root), manifest_sha256=mh))
        for entry in m["entries"]:
            name, mode = entry["segment"], entry["mode"]
            require(type(name) is str and re.fullmatch(r"segment-[0-9]{6}", name)
                    and mode in MARKETS and entry["state"] in ("ready","blocked"),
                    "invalid segment entry")
            idx = int(name[8:])
            key = idx, mode
            require(key not in entries and len(entries) < MAX_CAPTURES, "duplicate or excess entries")
            entries[key] = (root, entry)
            if entry["state"] == "ready":
                require(entry["raw_sha256"] not in seen, "duplicate raw capture")
                seen.add(entry["raw_sha256"])
        require(read_manifest(root/"manifest.json")[1] == mh, "batch changed")
    indices = sorted({idx for idx, _ in entries})
    require(indices and indices == list(range(indices[0],indices[-1]+1)),
            "explicit contiguous segment inventory required")
    require(all((idx,mode) in entries for idx in indices for mode in MARKETS),
            "missing market entry; blocked entries must be explicit")
    data = {}
    blocked = []
    previous_end = {}
    for idx in indices:
        data[idx] = {}
        for mode in MARKETS:
            root, entry = entries[idx,mode]
            if entry["state"] != "ready":
                data[idx][mode] = None
                blocked.append(dict(segment=idx,mode=mode,reason=entry.get("reason","blocked")))
                continue
            c = capture_study(root,entry)
            first,last = wall_bounds(rotation/entry["segment"]/(mode+".jsonl"),c["raw_sha256"])
            require(mode not in previous_end or first > previous_end[mode],
                    "same-market captures overlap or wall clock regressed")
            previous_end[mode] = last
            c.update(wall_first_ms=first,wall_last_ms=last)
            data[idx][mode] = c
    for item in inputs:
        require(read_manifest(Path(item["batch"])/"manifest.json")[1] == item["manifest_sha256"],
                "batch changed during study")
    results = {mode:folds(data,mode) for mode in MARKETS}
    result = dict(version=1, rotation=str(rotation), inputs=inputs,
                  segment_indices=indices, blocked=blocked,
                  captures=[c for idx in indices for c in data[idx].values() if c is not None],
                  policy=dict(training_segments=TRAIN,embargo_segments=EMBARGO,
                              minimum_active_training_captures=MIN_ACTIVE_CAPTURES,
                              minimum_active_training_observations=MIN_ACTIVE,
                              signals=list(SIGNALS),horizons=list(HORIZONS),
                              score="equal capture gross signed mid bps; positive only; fixed tie order"),
                  folds=results, summary={mode:summarize(rows) for mode,rows in results.items()},
                  trading_ready=False,holdout_eligible=False,
                  scope="Retrospective chronological development evaluation, not untouched holdout; no costs, execution or independence claim.")
    with output.open("x",encoding="utf-8") as f:
        json.dump(result,f,indent=2,allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("new_report",type=Path)
    p.add_argument("batches",type=Path,nargs="+")
    a=p.parse_args()
    try:
        r=run(a.batches,a.new_report)
        print(json.dumps(r["summary"],indent=2))
        return 0 if any(s["evaluated"] for s in r["summary"].values()) else 2
    except ERRORS + (OverflowError,) as exc:
        print(json.dumps({"error":str(exc)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
