# P0.14 — normalization lineage

New normalized JSONL keeps envelope schema v1 for existing readers.
The completed normalization_end marker includes provenance v1:
normalizer revision 2, SHA256 of mapping and live worker source,
provenance source, Cargo.toml and actual build Cargo.lock, combined
implementation fingerprint, package version, SHA256 and byte count of
the full raw archive and normalized prefix (all bytes before terminal).
Hashes are accumulated as bytes flow; terminal is deliberately excluded
from the prefix hash. Live and offline produce identical bytes when
using the same build and unchanged raw input. Failed or partial live
sidecars have no completed provenance. Mapping rejection still means
degraded, even if integrity checks pass.

    radar-market-live --normalize raw.jsonl normalized.jsonl
    python scripts/verify_normalization.py raw.jsonl normalized.jsonl

The independent Python verifier checks exact byte digests, record
correspondence, lifecycle, counts and fingerprint structure. It prints
the full normalized SHA256 (including terminal). Optionally supply
--expect-implementation HASH from a trusted release manifest.
Exit 0 verified no rejected mappings, 2 verified with rejections,
1 invalid/unversioned/incomplete. Earlier normalized files must be
regenerated to obtain this metadata. No input overwrite.

This is integrity and reproducibility metadata, not cryptographic
authentication or independent verification of normalized field values.
A source/lock fingerprint is not a Git commit or binary fingerprint;
compiler/toolchain/target and other dependencies can still matter.
Cargo.lock is now committed and live CI uses Rust 1.100.1 with --locked.
Source/manifest/lock LF checkout policy reduces platform-only fingerprint
changes; the fingerprint still does not attest to the whole toolchain.

Enrichment changes payload bytes, so its terminal moves the parent
normalization provenance to parent_normalization_provenance instead
of claiming the parent digest as its own. Enriched lineage verification,
metadata digests, trusted release manifests and a full research registry
remain open. No research protocol, raw schema or live eligibility changed.
