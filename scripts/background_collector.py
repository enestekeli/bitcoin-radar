"""Windowless Windows worker for bounded Rust rotation; no API keys or orders."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from datetime import datetime, timezone
from archive_compact import compact_backlog

GIB = 1024**3
SOURCES = "binance,binance-futures,bybit,bybit-futures,okx,okx-futures"
MODES = SOURCES.split(",")
RESERVE = len(MODES) * (512 * 1024**2 + 2 * GIB) + 32 * 1024**2
MIN_FREE = 5 * GIB
RETRY_SECONDS = 60
DISK_RECHECK_SECONDS = 300


def utc():
    return datetime.now(timezone.utc).isoformat()


def load_config(root):
    with (root / "config.json").open(encoding="utf-8-sig") as f:
        c = json.load(f)
    if (c.get("version") != 1 or c.get("sources") != SOURCES
            or type(c.get("segment_seconds")) is not int
            or not 60 <= c["segment_seconds"] <= 1800
            or type(c.get("budget_gib")) is not int
            or not 16 <= c["budget_gib"] <= 4096):
        raise ValueError("invalid collector config")
    exe = Path(c["exe"])
    if not exe.is_absolute():
        raise ValueError("collector executable must be absolute")
    return c


def atomic_status(root, state, **fields):
    dest = root / "status.json"
    temp = root / "status.json.tmp"
    payload = dict(version=1, state=state, updated_utc=utc(),
                   worker_pid=os.getpid(), **fields)
    with temp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    # Explorer/status readers may briefly hold the file on Windows.
    for attempt in range(5):
        try:
            os.replace(temp, dest)
            return
        except PermissionError:
            if attempt == 4:
                raise
            time.sleep(0.2)


def usage(root):
    total = 0
    if not root.exists():
        return total
    for base, dirs, names in os.walk(root, followlinks=False):
        for name in dirs + names:
            path = Path(base) / name
            if path.is_symlink() or getattr(path, "is_junction", lambda: False)():
                raise ValueError("unexpected link in capture tree")
        for name in names:
            total += (Path(base) / name).stat().st_size
    return total


def admission(used, free, budget_gib):
    if used + RESERVE > budget_gib * GIB:
        return "logical_budget"
    if free < RESERVE + MIN_FREE:
        return "filesystem_free_space"
    return None


def command(c, capture):
    exe = c["exe"]
    if not capture.exists():
        return [exe, "--rotate", str(capture), str(c["segment_seconds"]),
                "1", SOURCES, str(c["budget_gib"])]
    with (capture / "rotation.json").open(encoding="utf-8") as f:
        plan = json.load(f)
    if (plan.get("version") != 1 or plan.get("segment_seconds") != c["segment_seconds"]
            or plan.get("selection") != SOURCES or plan.get("modes") != MODES
            or plan.get("budget_bytes") != c["budget_gib"] * GIB):
        raise ValueError("immutable rotation plan differs from config")
    return [exe, "--resume", str(capture), "1"]


def segments(capture):
    if not capture.exists():
        return []
    return sorted(p for p in capture.iterdir()
                  if p.is_dir() and p.name.startswith("segment-")
                  and len(p.name) == 14 and p.name[8:].isdigit())


def latest_report(capture):
    dirs = segments(capture)
    if not dirs:
        return dict(segments=0)
    last = dirs[-1]
    result = dict(segments=len(dirs), latest_segment=last.name)
    report = last / "report.json"
    if not report.is_file():
        return dict(result, complete_pipeline=False, report_missing=True)
    with report.open(encoding="utf-8") as f:
        r = json.load(f)
    rows = r.get("results", [])
    result.update(
        complete_pipeline=(r.get("all_sources_present") is True
                           and r.get("sources_with_complete_pipeline") == len(MODES)),
        sources_with_samples=r.get("sources_with_accepted_market_samples"),
        sources_complete=r.get("sources_with_complete_pipeline"),
        raw_records=sum(x.get("telemetry", {}).get("synced_records", 0) for x in rows),
        interruptions=sum((x.get("summary") or {}).get("interruptions", 0) for x in rows),
        stale_samples=sum((x.get("health_monitor") or {}).get("stale_samples", 0) for x in rows),
        degraded_samples=sum((x.get("health_monitor") or {}).get("degraded_samples", 0) for x in rows))
    return result


def wait(root, seconds):
    deadline = time.monotonic() + seconds
    while not (root / "pause").exists() and time.monotonic() < deadline:
        time.sleep(min(2, max(0, deadline - time.monotonic())))


def launch(root, argv, timeout, status_fields):
    # pythonw.exe has no console. CREATE_NO_WINDOW also suppresses the
    # console-subsystem Rust child; no shell, cmd.exe or PowerShell child.
    with (root / "last.stdout.log").open("wb") as out, (root / "last.stderr.log").open("wb") as err:
        with subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                              cwd=root, creationflags=subprocess.CREATE_NO_WINDOW) as child:
            try:
                atomic_status(root, "collecting", child_pid=child.pid, **status_fields)
                return child.wait(timeout=timeout)
            except BaseException:
                # On a normal worker exception, bound the orphan lifetime.
                # A forced OS shutdown may still leave a partial epoch;
                # Rust's persistent rotation lock prevents overlapping resume.
                child.kill()
                child.wait()
                raise


def worker(root):
    c = load_config(root)
    capture = root / "rotation"
    failures = 0
    while not (root / "pause").exists():
        try:
            maintenance = None
            if (root / "compact.enabled").is_file():
                atomic_status(root, "compacting")
                maintenance = compact_backlog(capture)
                if (root / "pause").exists():
                    break
            used = usage(capture)
            free = shutil.disk_usage(root).free
            fields = dict(used_bytes=used, free_bytes=free, budget_gib=c["budget_gib"],
                          segment_seconds=c["segment_seconds"], sources=MODES,
                          previous=latest_report(capture), compression=maintenance)
            reason = admission(used, free, c["budget_gib"])
            if reason:
                atomic_status(root, "paused_disk", reason=reason, **fields)
                wait(root, DISK_RECHECK_SECONDS)
                continue
            argv = command(c, capture)
            # Allow bounded startup/shutdown and REST time beyond the capture.
            code = launch(root, argv, c["segment_seconds"] + 120, fields)
            report = latest_report(capture)
            if code == 0 and report.get("complete_pipeline") and report.get("sources_with_samples") == len(MODES):
                failures = 0
                atomic_status(root, "segment_completed", exit_code=code, **report)
            else:
                failures += 1
                atomic_status(root, "retrying", exit_code=code, failures=failures, **report)
                wait(root, min(300, RETRY_SECONDS * failures))
        except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as e:
            failures += 1
            atomic_status(root, "retrying", failures=failures, error=str(e)[:1000])
            wait(root, min(300, RETRY_SECONDS * failures))
    atomic_status(root, "paused", **latest_report(capture))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, required=True)
    a = p.parse_args()
    root = a.root.resolve(strict=True)
    if os.name != "nt":
        raise SystemExit("Windows background collector only")
    import msvcrt
    # Exclusive worker lease in addition to the independent Rust lock.
    # Keep a byte in the lock file; no PID guessing or lock-file deletion.
    with (root / "worker.lock").open("a+b") as lease:
        if lease.seek(0, os.SEEK_END) == 0:
            lease.write(b"\0")
            lease.flush()
        lease.seek(0)
        try:
            msvcrt.locking(lease.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return 0
        try:
            worker(root)
            return 0
        except Exception as e:
            try:
                atomic_status(root, "failed", error=str(e)[:1000])
            except OSError:
                pass
            return 1
        finally:
            lease.seek(0)
            msvcrt.locking(lease.fileno(), msvcrt.LK_UNLCK, 1)


if __name__ == "__main__":
    raise SystemExit(main())
