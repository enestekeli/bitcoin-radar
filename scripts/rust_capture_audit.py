"""Independent streaming structural audit of Rust v2 multi-venue captures.
Exit 0 = structurally complete with accepted market events; not a data-quality
or connectivity pass. Interrupted sessions remain visible. No input modification.
"""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys

MAX_LINE = 8 * 1024 * 1024 + 1
MAX_FILE = 512 * 1024 * 1024
FIELDS = {"version", "seq", "kind", "session", "receipt_wall_ms", "receipt_mono_ns", "raw"}


class AuditError(ValueError):
    pass


def integer(v):
    return type(v) is int and 0 <= v <= 2**64 - 1


def require(condition, message):
    if not condition:
        raise AuditError(message)


def object_pairs(pairs):
    d = {}
    for k, v in pairs:
        require(k not in d, "duplicate JSON key")
        d[k] = v
    return d


def parse(text):
    return json.loads(text, object_pairs_hook=object_pairs,
                      parse_constant=lambda _: (_ for _ in ()).throw(AuditError("nonfinite JSON")))


def audit(path):
    sha = hashlib.sha256()
    counts = Counter()
    last_mono = None
    last_wall = None
    wall_backsteps = 0
    start_mono = None
    session = 0
    active = False
    snapshot = False
    final = None
    meta = None
    option_known = set()
    total_bytes = 0
    seq = 0
    with Path(path).open("rb") as file:
        while line := file.readline(MAX_LINE + 1):
            total_bytes += len(line)
            sha.update(line)
            require(total_bytes <= MAX_FILE, "file exceeds collector limit")
            require(len(line) <= MAX_LINE and line.endswith(b"\n"), "oversize or truncated line")
            require(final is None, "records after run_end")
            r = parse(line)
            require(type(r) is dict and set(r) == FIELDS, "invalid record schema")
            require(type(r["version"]) is int and r["version"] == 2, "unsupported format")
            for k in ("seq", "session", "receipt_wall_ms", "receipt_mono_ns"):
                require(integer(r[k]), f"invalid {k}")
            require(r["seq"] == seq, "archive sequence discontinuity")
            seq += 1
            mono, wall = r["receipt_mono_ns"], r["receipt_wall_ms"]
            require(last_mono is None or mono >= last_mono, "monotonic clock backstep")
            if last_wall is not None and wall < last_wall:
                wall_backsteps += 1
            last_mono, last_wall = mono, wall
            kind, raw, sid = r["kind"], r["raw"], r["session"]
            require(type(kind) is str and type(raw) is str, "invalid kind/raw")
            counts[kind] += 1
            if kind == "run_begin":
                require(seq == 1 and sid == 0, "misplaced run_begin")
                meta = parse(raw)
                require(type(meta) is dict and set(meta) == {"venue", "market", "symbol", "requested_seconds"}
                        and (meta["venue"], meta["market"], meta["symbol"]) in (("deribit", "btc_settled_options", "BTC"), ("hyperliquid", "usdc_collateral_perpetual", "BTC"), ("bybit", "usdt_perpetual", "BTCUSDT"), ("okx", "usdt_perpetual", "BTC-USDT-SWAP"), ("binance", "usdt_perpetual", "BTCUSDT"), ("binance", "spot", "BTCUSDT"), ("okx", "spot", "BTC-USDT"), ("bybit", "spot", "BTCUSDT"), ("coinbase", "spot", "BTC-USD"), ("kraken", "spot", "BTC/USD"))
                        and integer(meta["requested_seconds"]) and 1 <= meta["requested_seconds"] <= 3600,
                        "invalid run metadata")
                start_mono = mono
                continue
            require(meta is not None, "missing run_begin")
            if kind == "session_begin":
                require(not active and sid == session + 1 and raw == "", "invalid session begin")
                session = sid
                active, snapshot = True, False
                option_known.clear()
            elif kind in ("session_end", "session_error"):
                require(active and sid == session, "invalid session terminal")
                require(raw == ("time limit" if kind == "session_end" else "interrupted"), "invalid terminal reason")
                active = False
            elif kind in ("option_catalog", "option_chain"):
                require(active and sid == session and meta["venue"] == "deribit", "option record outside Deribit session")
                try:
                    payload = parse(raw)
                    require(type(payload) is dict and payload.get("jsonrpc") == "2.0" and "error" not in payload, "invalid Deribit RPC")
                    data = payload.get("result")
                    require(type(data) is list and 0 < len(data) <= 20000, "invalid Deribit rows")
                    names = set()
                    for d in data:
                        require(type(d) is dict, "invalid option row")
                        name = d.get("instrument_name")
                        require(type(name) is str and name.startswith("BTC-") and name.endswith(("-C", "-P")) and name not in names, "invalid option name")
                        require(d.get("base_currency") == "BTC", "wrong option base")
                        if kind == "option_catalog":
                            require(d.get("kind") == "option" and d.get("settlement_currency") == "BTC" and integer(d.get("expiration_timestamp")), "invalid option metadata")
                        else:
                            require(name in option_known and all(k in d for k in ("mark_price","mark_iv","open_interest")), "unmatched option summary")
                        names.add(name)
                    if kind == "option_catalog":
                        option_known = names
                        counts["raw_option_catalog"] += 1
                    else:
                        counts["raw_option_chain"] += 1
                        counts["raw_option_rows"] += len(names)
                except (ValueError, TypeError, RecursionError):
                    counts["malformed_payload"] += 1
            elif kind in ("oi", "oi_error"):
                require(active and sid == session and meta["market"] == "usdt_perpetual" and meta["venue"] == "binance", "OI outside Binance futures session")
                if kind == "oi_error":
                    require(raw == "unavailable_or_invalid", "invalid OI error marker")
                else:
                    try:
                        payload = parse(raw)
                        require(type(payload) is dict and payload.get("symbol") == "BTCUSDT" and integer(payload.get("time")) and type(payload.get("openInterest")) is str, "invalid OI shape")
                        counts["raw_oi"] += 1
                    except (ValueError, TypeError, RecursionError):
                        counts["malformed_payload"] += 1
            elif kind in ("snapshot", "event"):
                require(active and sid == session, "market record outside session")
                # Raw text can be malformed at source. Keep it as evidence but
                # count it explicitly; structural completion is not quality.
                if kind == "snapshot":
                    require(meta["venue"] == "binance" and meta["market"] in ("spot", "usdt_perpetual") and not snapshot, "unexpected or multiple snapshots in session")
                    snapshot = True
                try:
                    if meta["venue"] == "okx" and raw == "pong":
                        counts["raw_control"] += 1
                        continue
                    payload = parse(raw)
                    require(type(payload) is dict, "payload not object")
                    if kind == "snapshot":
                        require(integer(payload.get("lastUpdateId")) and type(payload.get("bids")) is list
                                and type(payload.get("asks")) is list, "invalid snapshot shape")
                        counts["snapshot_shape_ok"] += 1
                    elif meta["venue"] == "hyperliquid":
                        channel, data = payload.get("channel"), payload.get("data")
                        if channel in ("subscriptionResponse", "pong"):
                            counts["raw_control"] += 1
                        elif channel == "l2Book":
                            require(type(data) is dict and data.get("coin") == "BTC" and integer(data.get("time")) and type(data.get("levels")) is list, "invalid HL book")
                            counts["raw_depth"] += 1
                        elif channel == "trades":
                            require(type(data) is list and bool(data) and all(type(t) is dict and t.get("coin") == "BTC" and integer(t.get("time")) and integer(t.get("tid")) for t in data), "invalid HL trade batch")
                            counts["raw_trade"] += 1
                        elif channel == "activeAssetCtx":
                            require(type(data) is dict and data.get("coin") == "BTC" and type(data.get("ctx")) is dict, "invalid HL context")
                            require(all(type(data["ctx"].get(k)) is str for k in ("markPx","oraclePx","funding","openInterest")), "missing HL context fields")
                            for k in ("raw_mark","raw_index","raw_funding","raw_oi"):
                                counts[k] += 1
                        else:
                            raise AuditError("unknown HL channel")
                    elif meta["market"] == "usdt_perpetual" and meta["venue"] == "okx":
                        arg = payload.get("arg")
                        require(type(arg) is dict, "missing OKX swap arg")
                        channel = arg.get("channel")
                        categories = {"books5":"raw_depth", "trades":"raw_trade", "mark-price":"raw_mark", "index-tickers":"raw_index", "funding-rate":"raw_funding", "open-interest":"raw_oi"}
                        require(type(channel) is str and channel in categories, "unknown OKX swap channel")
                        symbol = "BTC-USDT" if channel == "index-tickers" else "BTC-USDT-SWAP"
                        require(arg.get("instId") == symbol, "wrong OKX swap symbol")
                        if payload.get("event") == "subscribe":
                            counts["raw_control"] += 1
                        else:
                            data = payload.get("data")
                            require(type(data) is list and bool(data) and all(type(d) is dict and (channel == "books5" or d.get("instId") == symbol) for d in data), "invalid OKX swap data")
                            counts[categories[channel]] += 1
                    elif meta["market"] == "usdt_perpetual" and meta["venue"] == "bybit":
                        topic, data = payload.get("topic"), payload.get("data")
                        if payload.get("op") in ("subscribe", "ping", "pong"):
                            counts["raw_control"] += 1
                        elif topic == "tickers.BTCUSDT":
                            require(payload.get("type") in ("snapshot", "delta") and type(data) is dict and data.get("symbol") == "BTCUSDT", "invalid Bybit perpetual ticker")
                            for field, counter in (("markPrice","raw_mark"), ("indexPrice","raw_index"), ("fundingRate","raw_funding"), ("openInterest","raw_oi")):
                                if field in data:
                                    counts[counter] += 1
                        else:
                            require(payload.get("type") == "snapshot", "invalid Bybit perpetual frame")
                            if topic == "orderbook.1.BTCUSDT":
                                require(type(data) is dict and data.get("s") == "BTCUSDT", "invalid Bybit book")
                                counts["raw_depth"] += 1
                            elif topic in ("publicTrade.BTCUSDT", "allLiquidation.BTCUSDT"):
                                require(type(data) is list and bool(data) and all(type(t) is dict and t.get("s") == "BTCUSDT" for t in data), "invalid Bybit batch")
                                counts["raw_trade" if topic == "publicTrade.BTCUSDT" else "raw_liquidation"] += 1
                            else:
                                raise AuditError("unknown Bybit perpetual topic")
                    elif meta["market"] == "usdt_perpetual":
                        stream, data = payload.get("stream"), payload.get("data")
                        require(type(data) is dict and ("st" not in data or type(data["st"]) is int and data["st"] == 1), "wrong futures market")
                        if stream == "btcusdt@depth@100ms" and data.get("e") == "depthUpdate":
                            require(data.get("s") == "BTCUSDT" and all(integer(data.get(k)) for k in ("U", "u", "pu")), "invalid futures depth")
                            counts["raw_depth"] += 1
                        elif stream == "btcusdt@markPrice@1s" and data.get("e") == "markPriceUpdate":
                            require(data.get("s") == "BTCUSDT", "wrong mark symbol")
                            counts["raw_mark"] += 1
                        elif stream == "btcusdt@aggTrade" and data.get("e") == "aggTrade":
                            require(data.get("s") == "BTCUSDT" and integer(data.get("a")), "invalid futures trade")
                            counts["raw_trade"] += 1
                        elif stream == "btcusdt@forceOrder" and data.get("e") == "forceOrder":
                            order = data.get("o")
                            require(type(order) is dict and order.get("s") == "BTCUSDT", "invalid liquidation symbol")
                            counts["raw_liquidation"] += 1
                        else:
                            raise AuditError("unknown futures stream")
                    elif meta["venue"] == "kraken":
                        channel = payload.get("channel")
                        if payload.get("method") == "subscribe" or channel in ("heartbeat", "status"):
                            counts["raw_control"] += 1
                        else:
                            data = payload.get("data")
                            require(type(data) is list and bool(data) and all(type(t) is dict and t.get("symbol") == "BTC/USD" for t in data), "invalid Kraken symbol/data")
                            if channel == "ticker":
                                require(payload.get("type") in ("snapshot", "update"), "invalid Kraken ticker type")
                                counts["raw_depth"] += 1
                            elif channel == "trade":
                                require(payload.get("type") == "update" and all(integer(t.get("trade_id")) for t in data), "invalid Kraken trade update")
                                counts["raw_trade"] += 1
                            else:
                                raise AuditError("unknown Kraken channel")
                    elif meta["venue"] == "coinbase":
                        kind_cb = payload.get("type")
                        if kind_cb == "subscriptions":
                            counts["raw_control"] += 1
                        else:
                            require(payload.get("product_id") == "BTC-USD", "invalid Coinbase product")
                            if kind_cb == "ticker":
                                counts["raw_depth"] += 1
                            elif kind_cb == "match":
                                require(integer(payload.get("trade_id")), "invalid Coinbase trade ID")
                                counts["raw_trade"] += 1
                            elif kind_cb in ("heartbeat", "last_match"):
                                counts["raw_control"] += 1
                            else:
                                raise AuditError("unknown Coinbase frame")
                    elif meta["venue"] == "bybit":
                        if payload.get("op") in ("subscribe", "ping", "pong"):
                            counts["raw_control"] += 1
                        else:
                            topic = payload.get("topic")
                            require(payload.get("type") == "snapshot", "invalid Bybit frame type")
                            data = payload.get("data")
                            if topic == "orderbook.1.BTCUSDT":
                                require(type(data) is dict and data.get("s") == "BTCUSDT", "invalid Bybit book")
                                counts["raw_depth"] += 1
                            elif topic == "publicTrade.BTCUSDT":
                                require(type(data) is list and bool(data) and all(type(t) is dict and t.get("s") == "BTCUSDT" for t in data), "invalid Bybit trade batch")
                                counts["raw_trade"] += 1
                            else:
                                raise AuditError("unknown Bybit topic")
                    elif meta["venue"] == "okx":
                        arg = payload.get("arg")
                        require(type(arg) is dict and arg.get("instId") == "BTC-USDT", "invalid OKX instrument")
                        channel = arg.get("channel")
                        require(channel in ("books5", "trades"), "unknown OKX channel")
                        if payload.get("event") == "subscribe":
                            counts["raw_control"] += 1
                        else:
                            data = payload.get("data")
                            require(type(data) is list and bool(data), "invalid OKX data")
                            counts["raw_depth" if channel == "books5" else "raw_trade"] += 1
                    else:
                        data = payload.get("data")
                        require(type(data) is dict and data.get("s") == "BTCUSDT", "invalid instrument")
                        stream = payload.get("stream")
                        if stream == "btcusdt@depth@100ms" and data.get("e") == "depthUpdate":
                            require(integer(data.get("U")) and integer(data.get("u")), "invalid depth IDs")
                            counts["raw_depth"] += 1
                        elif stream == "btcusdt@aggTrade" and data.get("e") == "aggTrade":
                            require(integer(data.get("a")), "invalid trade ID")
                            counts["raw_trade"] += 1
                        else:
                            raise AuditError("unknown stream")
                except (ValueError, TypeError, RecursionError):
                    counts["malformed_payload"] += 1
            elif kind == "run_end":
                require(not active and sid == 0, "run ended with active session")
                summary = parse(raw)
                expected = {"depth", "trade", "old", "sessions", "interruptions"}
                if meta["venue"] == "deribit":
                    expected |= {"option_catalog","option_chain","option_rows","oi_delay_seconds"}
                elif meta["market"] != "spot":
                    expected |= {"mark", "liquidation"}
                    if type(summary) is dict and ("oi" in summary or "oi_errors" in summary):
                        expected |= {"oi", "oi_errors"}
                    if meta["venue"] in ("okx", "bybit", "hyperliquid"):
                        expected |= {"oi", "oi_errors", "funding", "index"}
                require(type(summary) is dict and set(summary) == expected
                        and all(integer(x) for x in summary.values()), "invalid summary")
                require(summary["sessions"] == session and summary["interruptions"] == counts["session_error"],
                        "session summary mismatch")
                require(summary["depth"] <= counts["raw_depth"] and summary["trade"] <= counts["raw_trade"]
                        and summary["depth"] + summary["trade"] + summary["old"] <= counts["raw_depth"] + counts["raw_trade"],
                        "accepted counters exceed archived input")
                if meta["venue"] == "deribit":
                    require(summary["oi_delay_seconds"] == 28800 and summary["option_catalog"] <= counts["raw_option_catalog"] and summary["option_chain"] <= counts["raw_option_chain"] and summary["option_rows"] <= counts["raw_option_rows"], "option summary mismatch")
                elif meta["market"] != "spot":
                    require(summary["mark"] <= counts["raw_mark"] and summary["liquidation"] <= counts["raw_liquidation"] , "futures counters exceed archived input")
                    if meta["venue"] in ("okx", "bybit", "hyperliquid"):
                        require(summary["funding"] <= counts["raw_funding"] and summary["index"] <= counts["raw_index"], "perpetual funding/index summary mismatch")
                    if meta["venue"] in ("okx", "hyperliquid"):
                        require(summary["liquidation"] == 0, "liquidation unsupported")
                    if "oi" in summary:
                        require(summary["oi"] <= counts["raw_oi"] and summary["oi_errors"] == counts["oi_error"], "OI summary mismatch")
                    else:
                        require(summary["depth"] == 0 and not counts["oi"] and not counts["oi_error"], "legacy futures summary mismatch")
                final = summary
            else:
                raise AuditError("unknown record kind")
    require(meta is not None and final is not None, "incomplete capture: missing run marker")
    present = (final["option_catalog"] > 0 and final["option_chain"] > 0 and final["option_rows"] > 0) if meta["venue"] == "deribit" else ((final.get("mark", 0) > 0 and ("oi" not in final or final["depth"] > 0) if meta["market"] != "spot" else final["depth"] > 0) and final["trade"] > 0)
    return {"sha256": sha.hexdigest(), "bytes": total_bytes, "records": seq,
            "format": 2, "metadata": meta, "record_counts": dict(counts), "collector_summary": final,
            "wall_clock_backsteps": wall_backsteps, "observed_seconds": (last_mono-start_mono)/1e9,
            "structural_complete": True, "accepted_market_present": present,
            "scope": "structural audit only; no independent accepted-event replay, exchange completeness or latency proof"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("capture", type=Path)
    args = parser.parse_args()
    try:
        report = audit(args.capture)
    except (OSError, ValueError, TypeError, RecursionError) as exc:
        print(json.dumps({"structural_complete": False, "error": str(exc)}))
        return 1
    print(json.dumps(report, indent=2))
    return 0 if report["accepted_market_present"] else 1


if __name__ == "__main__":
    sys.exit(main())
