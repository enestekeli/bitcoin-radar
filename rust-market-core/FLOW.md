# Offline aggregate trade flow

BTCUSDT spot aggTrade, exact fixed-point base and quote CVD, explicit
15/60/300-second buy/sell windows, bounded retention, sequence and clock
checks, fail-closed capacity/decimal/overflow handling. Exchange-time age
is not network latency. Session CVD resets on gaps. The core uses stricter
fixed-point, wall-clock and overflow contracts than Python. No live feed,
volume profile, divergence classifier or Python replacement yet.

The windows are a bounded scan, not an incremental rolling accumulator.
Before integration, compare actual captured trades and independent Python
reference windows, measure full-pipeline latency, and implement the transport
with distinct exchange, receipt-wall and receipt-monotonic clocks.
