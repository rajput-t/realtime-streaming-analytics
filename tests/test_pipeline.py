"""Fast unit tests: no Kafka broker or dashboard needed.

    pip install pytest
    python -m pytest
"""

import json
import math
import random
import sqlite3

import pytest

from common.detector import ReturnZScoreDetector
from common.market import generate_tick, new_market
from consumer import stock_consumer
from evaluation.evaluate_detector import evaluate


# --- Detector ---
def feed(detector, prices, symbol="AAPL"):
    return [detector.update(symbol, p) for p in prices]


def wobble(n, start=100.0):
    """n prices whose returns alternate between +0.1% and -0.1%."""
    prices = [start]
    for i in range(n - 1):
        prices.append(prices[-1] * (1.001 if i % 2 else 0.999))
    return prices


def test_no_flags_until_the_window_is_full():
    detector = ReturnZScoreDetector(window=10, threshold=3)
    # 11 prices give 10 returns, so the 12th tick is the first that can be scored.
    scores = feed(detector, wobble(10) + [200.0])
    assert not any(s.is_anomaly for s in scores)
    assert all(s.band_low is None for s in scores)


def test_jump_is_flagged_and_falls_outside_the_band():
    detector = ReturnZScoreDetector(window=10, threshold=3)
    prices = wobble(20)
    assert not any(s.is_anomaly for s in feed(detector, prices))
    jump = prices[-1] * 1.02
    score = detector.update("AAPL", jump)
    assert score.is_anomaly and score.z_score > 3
    assert jump > score.band_high


def test_steady_trend_is_not_an_anomaly():
    """The reason for scoring returns: a trending price is not unusual."""
    detector = ReturnZScoreDetector(window=20, threshold=4)
    rng = random.Random(0)
    price, flags = 100.0, 0
    for _ in range(500):
        price *= math.exp(0.002 + rng.uniform(-0.001, 0.001))
        flags += detector.update("AAPL", price).is_anomaly
    assert price > 200 and flags == 0


def test_symbols_do_not_affect_each_other():
    detector = ReturnZScoreDetector(window=10, threshold=3)
    feed(detector, wobble(20), "AAPL")
    assert detector.update("TSLA", 500.0).band_low is None


def test_constant_price_does_not_divide_by_zero():
    detector = ReturnZScoreDetector(window=5, threshold=3)
    assert not any(s.is_anomaly for s in feed(detector, [100.0] * 20))


# --- Market simulation ---
def test_injection_rate_controls_the_labels():
    stock = new_market()["AAPL"]
    rng = random.Random(1)
    assert not any(generate_tick("AAPL", stock, 0.0, rng)["is_injected"] for _ in range(200))
    assert all(generate_tick("AAPL", stock, 1.0, rng)["is_injected"] for _ in range(20))


def test_ticks_survive_json_and_markets_are_independent():
    first, second = new_market(), new_market()
    tick = generate_tick("AAPL", first["AAPL"], rng=random.Random(2))
    assert json.loads(json.dumps(tick)) == tick
    assert first["AAPL"]["price"] == tick["price"]
    assert second["AAPL"]["price"] == 189.50


# --- Storage ---
@pytest.fixture
def db(tmp_path, monkeypatch):
    path = tmp_path / "data" / "stocks.db"
    monkeypatch.setattr(stock_consumer, "DB_PATH", path)
    return path


def read_all(path):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    rows = [dict(r) for r in conn.execute("SELECT * FROM stock_ticks ORDER BY id")]
    conn.close()
    return rows


def test_scored_tick_is_saved(db):
    stock_consumer.init_db()
    detector = ReturnZScoreDetector(window=10, threshold=3)
    prices = wobble(20)
    feed(detector, prices)
    tick = {**generate_tick("AAPL", new_market()["AAPL"], 1.0), "price": prices[-1] * 1.02}
    score = detector.update("AAPL", tick["price"])
    stock_consumer.save_tick(tick, score)
    (row,) = read_all(db)
    assert row["symbol"] == "AAPL" and row["price"] == tick["price"]
    assert (row["is_anomaly"], row["is_injected"]) == (1, 1)
    assert row["band_high"] == score.band_high


def test_old_database_is_upgraded_without_losing_rows(db):
    db.parent.mkdir(parents=True)
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE stock_ticks (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT, price REAL, "
        "change REAL, change_pct REAL, volume INTEGER, timestamp TEXT, "
        "is_anomaly INTEGER DEFAULT 0, z_score REAL DEFAULT 0.0)"
    )
    conn.execute("INSERT INTO stock_ticks (symbol, price) VALUES ('MSFT', 415.2)")
    conn.commit()
    conn.close()
    stock_consumer.init_db()
    stock_consumer.init_db()  # safe to run on every start
    (row,) = read_all(db)
    assert row["price"] == 415.2 and row["is_injected"] == 0 and row["band_low"] is None


# --- Evaluation ---
def test_return_detector_beats_the_original_price_detector():
    tallies, injected, _ = evaluate(4000, 0.005, [50], [4.0], seed=42)
    _, base_precision, _, _ = tallies[("baseline",)].row()
    _, precision, recall, _ = tallies[(50, 4.0)].row()
    assert injected > 50
    assert precision > 0.8 and recall > 0.8 and base_precision < 0.2
