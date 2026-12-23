"""Settings shared by every component. Environment variables override the defaults."""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# --- Kafka ---
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "stock-ticks")

# --- Storage ---
DB_PATH = Path(os.environ.get("STOCKS_DB_PATH", PROJECT_ROOT / "data" / "stocks.db"))

# --- Anomaly detector ---
# A tick is flagged when its log return is more than Z_THRESHOLD standard
# deviations from the mean of the previous Z_WINDOW returns of the same symbol.
# Defaults chosen with src/evaluation/evaluate_detector.py.
Z_WINDOW = int(os.environ.get("Z_WINDOW", 50))
Z_THRESHOLD = float(os.environ.get("Z_THRESHOLD", 4.0))

# --- Injected anomalies (ground truth for measuring the detector) ---
# Share of ticks that get a sudden price jump; set INJECT_RATE=0 to turn off.
INJECT_RATE = float(os.environ.get("INJECT_RATE", 0.005))
# Jump size range, in multiples of the symbol's per-tick standard deviation.
JUMP_SIGMAS = (5.0, 10.0)

# --- Simulated stocks ---
STOCKS = {
    "AAPL": {"price": 189.50, "volatility": 0.02},
    "GOOGL": {"price": 141.80, "volatility": 0.025},
    "MSFT": {"price": 415.20, "volatility": 0.018},
    "TSLA": {"price": 177.90, "volatility": 0.045},
    "NVDA": {"price": 875.40, "volatility": 0.038},
}
