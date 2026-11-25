import json
import sqlite3
import numpy as np
from datetime import datetime
from kafka import KafkaConsumer
from collections import defaultdict, deque

# --- Configuration ---
KAFKA_BROKER = "localhost:9092"
TOPIC = "stock-ticks"
DB_PATH = "data/stocks.db"

# Rolling window for anomaly detection
WINDOW_SIZE = 20  # last 20 ticks per stock
Z_SCORE_THRESHOLD = 2.5  # flag if price moves > 2.5 standard deviations

# In-memory price windows per stock
price_windows = defaultdict(lambda: deque(maxlen=WINDOW_SIZE))

# --- Database Setup ---
def init_db():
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
    # The dashboard queries by time window
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_stock_ticks_timestamp
        ON stock_ticks (timestamp)
    """)
    conn.commit()
    conn.close()
    print("Database initialized at", DB_PATH)

# --- Anomaly Detection ---
def detect_anomaly(symbol, price):
    window = price_windows[symbol]
    
    if len(window) < WINDOW_SIZE:
        window.append(price)
        return False, 0.0
    
    mean = np.mean(window)
    std = np.std(window)
    
    if std == 0:
        window.append(price)
        return False, 0.0
    
    z_score = abs((price - mean) / std)
    window.append(price)
    
    is_anomaly = z_score > Z_SCORE_THRESHOLD
    return is_anomaly, round(z_score, 4)

# --- Save to DB ---
def save_tick(tick, is_anomaly, z_score):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO stock_ticks 
        (symbol, price, change, change_pct, volume, timestamp, is_anomaly, z_score)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        tick["symbol"],
        tick["price"],
        tick["change"],
        tick["change_pct"],
        tick["volume"],
        tick["timestamp"],
        int(is_anomaly),
        z_score
    ))
    conn.commit()
    conn.close()

# --- Main ---
def main():
    init_db()
    
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="stock-consumer-group"
    )
    
    print(f"Listening on topic: {TOPIC}")
    print(f"Anomaly threshold: Z-score > {Z_SCORE_THRESHOLD}\n")
    
    try:
        for message in consumer:
            tick = message.value
            symbol = tick["symbol"]
            price = tick["price"]
            
            is_anomaly, z_score = detect_anomaly(symbol, price)
            save_tick(tick, is_anomaly, z_score)
            
            status = "🚨 ANOMALY" if is_anomaly else "✅"
            print(f"{status} [{tick['timestamp']}] {symbol}: ${price} | Z-score: {z_score}")
            
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
        consumer.close()

if __name__ == "__main__":
    main()