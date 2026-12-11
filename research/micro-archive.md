# Local capture and offline replay v1

Opt in: .\start.ps1 -ResearchObserve -RecordMicro (normal observation remains unchanged).
One SQLite file per process in micro_data/. Records parsed Binance spot aggregate trade and depth events in local arrival order, snapshot at application time, session boundaries and disconnect reason, wall milliseconds and relative monotonic nanoseconds. Buffered depth is replayed only after its snapshot; trades use the original sequence validator. No data is filled across gaps. Local receipt timestamp is not provider latency.

Bounded nonblocking queue (4096 entries, 16 MiB estimated serialized payload budget); batch transactions on a dedicated thread. 512 MiB SQLite main-file limit per run, 1 GiB minimum free-space reserve checked per batch. Temporary rollback journal can require additional disk. No automatic deletion or overall retention limit; monitor disk and close normally. On overflow/write failure recording stops with a failed or incomplete prefix; live analysis continues. A clean SQLite close is not evidence of uninterrupted network coverage. Status: GET /api/micro-archive.

After stopping capture, run .venv\Scripts\python.exe micro_replay.py micro_data\capture-....sqlite3 (use actual file name). --speed 1 real time; --speed 10 accelerated; --trace prints each replay state. Read-only, no network, no live trading or historical strategy evaluation. The archive starts only when explicitly enabled; prior history cannot be recovered. Browser replay controls and archival retention across files are not included yet.
