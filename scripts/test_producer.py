"""
Test tick producer — simulates live NSE feed by publishing
NormalizedTick events to Kafka every N milliseconds.

Usage:
    python3 scripts/test_producer.py                        # RELIANCE, 500ms interval
    python3 scripts/test_producer.py --symbols RELIANCE NIFTY50 HDFCBANK --interval 200
    python3 scripts/test_producer.py --burst --count 10000  # 10K ticks as fast as possible
"""
import argparse
import asyncio
import json
import math
import random
import sys
import time
from pathlib import Path

# Allow running from project root without installing package
sys.path.insert(0, str(Path(__file__).parent.parent))

from aiokafka import AIOKafkaProducer

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TICK_TOPIC = "market.ticks.normalized"


def make_tick(symbol: str, seq: int, base_price: float) -> dict:
    """Simulate a realistic NSE tick with random walk price."""
    now_ns = time.time_ns()
    # Small random price walk
    price = round(base_price + random.uniform(-0.5, 0.5), 2)
    spread = round(random.uniform(0.05, 0.20), 2)
    qty = random.randint(1, 500) * 5

    return {
        "symbol": symbol,
        "instrument_type": "EQ",
        "exchange": "NSE",
        "exchange_ts": now_ns,
        "recv_ts": now_ns,
        "event_type": random.choice(["TRADE", "TRADE", "TRADE", "QUOTE"]),  # 75% trades
        "sequence_no": seq,
        "source": "DMA",
        "last_price": price,
        "last_qty": qty,
        "bid_price": round(price - spread / 2, 2),
        "ask_price": round(price + spread / 2, 2),
        "bid_qty": random.randint(100, 2000),
        "ask_qty": random.randint(100, 2000),
        "open_interest": None,
        "volume": qty * seq,
        "total_traded_value": None,
        "strike": None,
        "expiry": None,
        "option_type": None,
        "tag": "LIVE",
        "dedup_key": f"{symbol}:{now_ns}:{seq}",
    }


async def produce(symbols: list[str], interval_ms: float, count: int, burst: bool):
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    await producer.start()
    print(f"Connected to Kafka. Publishing to {KAFKA_TICK_TOPIC}")
    print(f"Symbols: {symbols}  |  Interval: {interval_ms}ms  |  Count: {'∞' if count == -1 else count}")
    print("Press Ctrl+C to stop.\n")

    # Base prices per symbol
    prices = {
        "RELIANCE":  2850.0,
        "NIFTY50":   22000.0,
        "HDFCBANK":  1650.0,
        "INFOSYS":   1800.0,
        "TCS":       3900.0,
        "WIPRO":     480.0,
        "ICICIBANK": 1050.0,
    }
    base = {s: prices.get(s, 1000.0) for s in symbols}
    seqs = {s: 1 for s in symbols}
    total = 0

    try:
        while count == -1 or total < count:
            for sym in symbols:
                tick = make_tick(sym, seqs[sym], base[sym])
                # Drift the base price slowly
                base[sym] = round(base[sym] + random.uniform(-1, 1), 2)
                seqs[sym] += 1
                total += 1

                await producer.send(
                    KAFKA_TICK_TOPIC,
                    key=sym.encode(),
                    value=tick,
                )

                price_str = f"₹{tick['last_price']:>10.2f}"
                qty_str   = f"qty={tick['last_qty']:>5}"
                tag_str   = tick['event_type']
                print(f"  [{sym:<12}] {price_str}  {qty_str}  {tag_str}  seq={seqs[sym]-1}")

            if not burst:
                await asyncio.sleep(interval_ms / 1000)

    except KeyboardInterrupt:
        pass
    finally:
        await producer.flush()
        await producer.stop()
        print(f"\nDone. Published {total} ticks.")


def main():
    parser = argparse.ArgumentParser(description="Test tick producer for Market Data Platform")
    parser.add_argument("--symbols", nargs="+", default=["RELIANCE"],
                        help="Symbols to publish ticks for")
    parser.add_argument("--interval", type=float, default=500,
                        help="Interval between ticks in milliseconds (default: 500)")
    parser.add_argument("--count", type=int, default=-1,
                        help="Number of ticks per symbol to publish (-1 = infinite)")
    parser.add_argument("--burst", action="store_true",
                        help="No throttle — publish as fast as possible")
    args = parser.parse_args()
    asyncio.run(produce(args.symbols, args.interval, args.count, args.burst))


if __name__ == "__main__":
    main()
