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

## Extension: cross-section, selector and futures direction

The original shared-dataset journal format remains readable. New
per-trial mode records each symbol start before loading its own data
and a separate dataset digest before replay; a load failure is counted
as a failed attempted symbol without fabricating rows. Incomplete
baskets retain their partial report digest and failed terminal status.
Selector and futures each register one fixed joint study execution,
not one independent trial for every reported arm or markout. Their
named input streams record counts and individual row hashes, combined
by canonical hash, so swapping series cannot preserve identity.
Selector with missing decisions or no valid points is failed, not
completed. Full reports remain separate from compact journal metrics.
Journal write failure poisons the writer; no further append attempted.

Three expensive development workflows (cross-section, selector,
perp) retain manual dispatch, remove the prior self-file push trigger
to avoid re-running market experiments just to update artifact
handling, and now verify/upload journals on execution. Baseline and
cost-stress retain their existing code-path triggers. Offline tests
exercise the new integration using synthetic/mocked inputs, not
market evidence. Microstructure and prospective registry integrations,
external head anchoring, historical trial inventory and independent
reproduction remain open. Existing v1 readers do not understand the
new per-trial event extension; use the updated verifier.
