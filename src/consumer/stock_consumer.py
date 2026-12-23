import json
import sqlite3
import sys
from pathlib import Path

from kafka import KafkaConsumer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # make src/ importable
from common.config import (  # noqa: E402
    DB_PATH, KAFKA_BOOTSTRAP_SERVERS, TOPIC, Z_THRESHOLD, Z_WINDOW,
)
from common.detector import ReturnZScoreDetector  # noqa: E402

# Columns added after the first release; added in place to existing databases.
NEW_COLUMNS = {
    "is_injected": "INTEGER DEFAULT 0",
    "band_low": "REAL",
    "band_high": "REAL",
}


# --- Database Setup ---
def init_db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS stock_ticks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT,
            price REAL,
            change REAL,
            change_pct REAL,
            volume INTEGER,
            timestamp TEXT,
            is_anomaly INTEGER DEFAULT 0,
            z_score REAL DEFAULT 0.0
        )
    """)
    existing = {row[1] for row in cursor.execute("PRAGMA table_info(stock_ticks)")}
    for name, ddl in NEW_COLUMNS.items():
        if name not in existing:
            cursor.execute(f"ALTER TABLE stock_ticks ADD COLUMN {name} {ddl}")
    # The dashboard queries by time window
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_stock_ticks_timestamp
        ON stock_ticks (timestamp)
    """)
    conn.commit()
    conn.close()
    print("Database initialized at", DB_PATH)


# --- Save to DB ---
def save_tick(tick, score):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO stock_ticks
        (symbol, price, change, change_pct, volume, timestamp,
         is_anomaly, z_score, is_injected, band_low, band_high)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        tick["symbol"],
        tick["price"],
        tick["change"],
        tick["change_pct"],
        tick["volume"],
        tick["timestamp"],
        int(score.is_anomaly),
        score.z_score,
        int(tick.get("is_injected", False)),
        score.band_low,
        score.band_high,
    ))
    conn.commit()
    conn.close()


# --- Main ---
def main():
    init_db()
    detector = ReturnZScoreDetector(window=Z_WINDOW, threshold=Z_THRESHOLD)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="stock-consumer-group"
    )

    print(f"Listening on topic: {TOPIC} @ {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Anomaly rule: |Z| of log return > {Z_THRESHOLD} over the last {Z_WINDOW} returns\n")

    try:
        for message in consumer:
            tick = message.value
            symbol = tick["symbol"]
            price = tick["price"]

            score = detector.update(symbol, price)
            save_tick(tick, score)

            status = "🚨 ANOMALY" if score.is_anomaly else "✅"
            injected = "  (injected)" if tick.get("is_injected") else ""
            print(f"{status} [{tick['timestamp']}] {symbol}: ${price} | Z-score: {score.z_score}{injected}")

    except KeyboardInterrupt:
        print("\nConsumer stopped.")
        consumer.close()


if __name__ == "__main__":
    main()
