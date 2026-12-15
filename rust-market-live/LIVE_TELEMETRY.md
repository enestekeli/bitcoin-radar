# Live reliability P0.1

All eight websocket adapter modules (nine market modes) measure text
handler elapsed time from local monotonic receipt to handler exit, including
controls, rejected frames and synchronous validation. Binance buffered
bootstrap replay and REST requests are not included in that histogram.
No extra normalization or disk sync on the hot task. Per-source bounded
atomic power-of-two histogram bins; percentiles are upper bounds.
Archive record call, queue wait, buffered write, flush+sync measured
separately. No claim of exchange-to-host network latency. Each write
increments a counter; writer flushes and syncs approximately once per
second when dirty, plus final sync. Actual durability interval may exceed
one second due to queue, scheduling and disk stalls. No crash recovery yet.
Report after task completion includes attempts, enqueued, rejected,
written, synced, queue peak and remaining bytes, writer/collector error
and last session error. Archive complete requires balanced accounting and
successful terminal record plus writer sync. Failed sources still emit
diagnostics; ok also requires accepted market samples. Interruptions may
exist in ok sources; exchange gaps not ruled out. Raw V2 schema unchanged.
No live tests yet, no strategy or order changes. Use --multi as before.
