# P0.12 — host clock diagnostics

Run alongside capture, in a separate terminal, Windows or Linux:

    python scripts/host_clock_monitor.py clock.jsonl --rounds 288 --interval 300

The default Cloudflare endpoint is a single observation source, so
even a good offset does not qualify a two-peer target. For a second
source use --servers time.cloudflare.com <approved-standard-UTC-server>.
Choose compatible non-smearing sources and follow their polling policy.
The minimum interval is five minutes, max 24 hours per invocation;
default 12 rounds. NIST asks for minpoll >= 8 (256 seconds) and prefers
continuous adaptive clients; use the OS NTP service for synchronization.
This tool is only diagnostic and does not set the clock, modify W32Time,
install chrony or use administrative access.

Four NTP timestamps, originate echo, mode/version, leap indicator,
stratum, reference age, RTT, root delay/dispersion, and wall/monotonic
brackets are validated. It rejects leap warnings and kiss-of-death
replies (stops probing that host). DNS uses the OS resolver, UDP socket
timeout is two seconds; OS DNS resolution is not hard deadline bounded.
Only basic 48-byte unauthenticated packets accepted. No NTS.

A separate main loop samples wall vs monotonic roughly every second,
including during outstanding requests. It reports suspected >20ms
steps, >2.5s sampling gaps, brackets >1ms and per-round raw evidence.
Offset is server minus local; the uncertainty envelope includes network
RTT, upstream root distance, sampling and clock variation. This is an
engineering estimate, NOT a guaranteed UTC bound. RTT is not one-way
latency. The target requires all sources valid, at least two different
peer addresses, overlapping intervals and the entire union envelope
within target. Independent reference clocks are not guaranteed.
P99 uses only successful observed rounds; missing rounds are explicit.
Exit 2 means inconclusive/degraded; exit 0 means sampled diagnostic
target met, NOT continuous certification. Interrupted files have no
run_end. Existing output never overwritten. The journal contains raw
packets and timestamps, not secrets.

Exchange REST clock probe is separate. No automatic correction or
research gate yet; capture-to-host-clock time-window association,
authenticated time and live host measurements remain open.

References:
- https://www.rfc-editor.org/rfc/rfc5905.html
- https://developers.cloudflare.com/time-services/ntp/
- https://www.nist.gov/pml/time-and-frequency-division/time-distribution/internet-time-service-its
