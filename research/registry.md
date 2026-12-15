# Experiment registry v1

Baseline and cost-stress runs now create registry/<run_id>.jsonl
inside the existing data root, before fetching any dataset. Separate
create-only run files, canonical JSON, sequence numbers, chained SHA256,
flush/fsync each event. Existing trial ledgers and result schemas are
preserved. Full Config and trial labels are recorded before replay,
with terminal metrics or exception type. A failed run or an interrupted
prefix is not completed. Dataset manifest and loaded row digests are
recorded; baseline hashes hourly rows, cost stress hashes its actual
4h input series plus archive manifest and baseline protocol digest.
The code fingerprint hashes package Python sources and records runtime
and CI claims. It does not identify arbitrary injected loader behavior,
dependencies or the whole checkout. No new data windows.

    python -m bitcoin_radar.research.registry quant_data/registry/RUN.jsonl --report quant_data/development-RUN.json

Exit 0 completed, 2 failed/incomplete, 1 invalid. Report verification
checks bytes and filename, not recalculation. A clean truncation at an
event boundary is incomplete, not proof of tampering. Hash chains are
not signatures; store external head hashes or immutable copies for
stronger integrity. No recovery or automatic resume, no editing prior
journals. A storage failure can leave an incomplete or invalid file.
Lifetime historical trials remain unknown. This is not a preregistration
service, statistical correction or strategy promotion. Cross-section,
selector, futures, microstructure and prospective registry integration
remain open. Existing live diagnostics can fail with provider access
restrictions; this is not waived by successful offline CI.
