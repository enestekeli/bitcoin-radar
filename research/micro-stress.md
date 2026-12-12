# Synthetic micro benchmark v1

PowerShell: .\start.ps1 -MicroStress -MicroEvents 100000 -MicroRate 2000
Or: .venv\Scripts\python.exe -m scripts.micro_stress --events 1000000 --rate 2000 --study

Generates deterministic mixed trades/depth (90%/10%), valid snapshot and sequence, captures via the actual bounded writer and replays via the actual offline engine. Synthetic market clock advances 10ms per event; producer wall pacing is separate, approximate in 32-event bursts. Rate 0 means unpaced and may deliberately overflow the queue; failure is reported rather than retrying dropped events. 100–1,000,000 market events. Uses only temporary files, removed afterwards; no network, no production archives, no changes to live strategy.

Measures accepted/committed counts, SQLite integrity, exact replay trade/depth counts and sequence gaps, capture/replay wall and process CPU seconds, sampled submit latency, writer queue high-water, disk bytes/event, RSS and process lifetime peak where available. --study includes candidate/control research; default benchmark is replay without study. CPU is process-wide, peak RSS is not isolated allocation. Synthetic small depth and deterministic trade mix do not replicate real market burst or large payload distribution. Throughput and storage projections are not guaranteed production capacity.
