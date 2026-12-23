import json
import sys
import time
from pathlib import Path

from kafka import KafkaProducer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # make src/ importable
from common.config import INJECT_RATE, KAFKA_BOOTSTRAP_SERVERS, TOPIC  # noqa: E402
from common.market import generate_tick, new_market  # noqa: E402


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    stocks = new_market()

    print(f"Starting stock tick producer → topic: {TOPIC} @ {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Injected jumps: {INJECT_RATE:.2%} of ticks" if INJECT_RATE else "Injected jumps: off")
    print("Press Ctrl+C to stop\n")

    try:
        while True:
            for symbol, stock in stocks.items():
                tick = generate_tick(symbol, stock, inject_rate=INJECT_RATE)
                producer.send(TOPIC, value=tick)
                marker = "  ⚡ injected jump" if tick["is_injected"] else ""
                print(f"[{tick['timestamp']}] {symbol}: ${tick['price']} ({tick['change_pct']:+.4f}%){marker}")

            producer.flush()
            time.sleep(1)  # one tick per second per stock

    except KeyboardInterrupt:
        print("\nProducer stopped.")
        producer.close()


if __name__ == "__main__":
    main()
