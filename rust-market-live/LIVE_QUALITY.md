# P0.2 live raw observation normalization

Capture automatically creates <raw filename>.normalized.jsonl alongside
the raw archive. Dedicated per-source worker receives ownership of each
raw line after successful buffered raw write. The raw writer never waits
for analysis or sidecar IO. Side queue bounded to 64 records / 16MiB
serialized bytes per source (160MiB aggregate at ten sources, excluding
parser/state overhead). On overflow or worker error, permanently disable
the side queue for that capture, count skipped records, do not pretend
the sidecar is complete. Raw capture continues independently.

Same normalization and quality functions as offline; raw observation
semantics, not accepted-event replay. Output terminal only if run_end
seen, all offered records processed, queue drained, no side errors.
A mapping rejection preserves the original raw record, emits a rejection
record and marks live_quality_ok false; a diagnostics error also marks
false. Quality thresholds remain descriptive, not trading eligibility.
Sidecar is synced at end, raw archive retains periodic sync. No overwrite.
Use report.json live_quality.accounting, live_quality.quality and latency
histograms to assess overhead. Collector ok now also requires live quality
completion without mapping/diagnostic errors; archive_complete stays
independent. Supervisor distinguishes accepted samples from complete
pipeline counts. Offline normalization can rebuild a partial sidecar
into a new file from completed raw. No network tests or accepted-event
parity yet. Tests cover identical live/offline output, rejection,
bounded queue overflow and incomplete capture.
