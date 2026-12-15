"""Offline differential test on shared BTCUSDT spot depth input contract."""
import argparse
from decimal import Decimal
from pathlib import Path
import random
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from orderbook import OrderBook, ResyncRequired

SCALE = 100_000_000


def fixture():
    rng = random.Random(20261215)
    commands = []
    for session in range(12):
        uid = session * 10000 + 100
        commands.append(("S", uid, [("99", "1"), ("98", "2")], [("101", "1"), ("102", "2")]))
        commands.append(("D", "BTCUSDT", uid - 1, uid, [], []))
        for i in range(500):
            n = uid + 1
            # Preserve anchor levels at 99/101. Other updates exercise
            # exact decimals, best-price changes and arbitrary deletion.
            side = rng.randrange(2)
            price = rng.choice(["99.25", "99.50", "99.75"] if side == 0 else ["100.25", "100.50", "100.75"])
            qty = rng.choice(["0", "0.00000001", "0.125", "1.23456789", "7"])
            b, a = ([(price, qty)], []) if side == 0 else ([], [(price, qty)])
            commands.append(("D", "BTCUSDT", uid if i % 9 == 0 else n, n, b, a))
            uid = n
            if i % 31 == 0:
                commands.append(("D", "BTCUSDT", uid, uid, [], []))
        bad = session % 6
        if bad == 0:
            commands.append(("D", "BTCUSDT", uid + 2, uid + 2, [], []))
        elif bad == 1:
            commands.append(("D", "BTCUSDT", uid + 1, uid + 1, [("103", "1")], []))
        elif bad == 2:
            commands.append(("D", "BTCUSDT", uid + 1, uid + 1, [("98", "1"), ("98.0", "2")], []))
        elif bad == 3:
            commands.append(("D", "ETHUSDT", uid + 1, uid + 1, [], []))
        elif bad == 4:
            commands.append(("D", "BTCUSDT", uid + 1, uid + 1, [("0", "1")], []))
        else:
            commands.append(("D", "BTCUSDT", uid + 2, uid + 1, [], []))
        commands.append(("D", "BTCUSDT", uid + 3, uid + 3, [], []))
        commands.append(("R",))
    return commands


def wire(command):
    def side(rows):
        return ",".join(f"{p}:{q}" for p, q in rows)
    if command[0] == "S":
        _, uid, bids, asks = command
        return "\t".join(("S", str(uid), side(bids), side(asks)))
    if command[0] == "D":
        _, symbol, first, last, bids, asks = command
        return "\t".join(("D", symbol, str(first), str(last), side(bids), side(asks)))
    return "R"


def reference(commands):
    book = OrderBook(clock=lambda: 1.0)
    def side(levels):
        return ",".join(f"{int(p*SCALE)}:{int(q*SCALE)}" for p, q in sorted(levels.items()))
    for c in commands:
        try:
            if c[0] == "S":
                _, uid, bids, asks = c
                book.load_snapshot(dict(lastUpdateId=uid, bids=bids, asks=asks))
                status = "snapshot"
            elif c[0] == "D":
                _, symbol, first, last, bids, asks = c
                status = "accepted" if book.apply(dict(e="depthUpdate", s=symbol, U=first, u=last, b=bids, a=asks)) else "old"
            else:
                book.reset()
                status = "reset"
        except ResyncRequired:
            status = "error"
        yield "\t".join((status, str(book.last_id) if book.last_id is not None else "-", str(int(book.synchronized)), side(book.bids), side(book.asks)))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    commands = fixture()
    actual = subprocess.run([str(args.binary.resolve())], input="\n".join(map(wire, commands))+"\n",
                            text=True, capture_output=True, check=True, timeout=60).stdout.splitlines()
    expected = list(reference(commands))
    if len(actual) != len(expected):
        raise AssertionError(f"line count {len(actual)} != {len(expected)}")
    for i, (got, want) in enumerate(zip(actual, expected)):
        if got != want:
            raise AssertionError(f"step {i}: {commands[i]}\nRust: {got!r}\nPython: {want!r}")
    print(f"Parity OK: {len(expected)} commands, full bid/ask levels, status, update ID and synchronization checked at every step")


if __name__ == "__main__":
    main()
