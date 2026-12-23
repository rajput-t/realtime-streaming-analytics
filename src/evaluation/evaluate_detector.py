"""Measure the anomaly detector against injected jumps — no Kafka needed.

Replays the simulated market with jumps injected at a known rate, runs the
detector over the same ticks the consumer would see, and scores its flags:

    precision = flagged ticks that were injected jumps / all flagged ticks
    recall    = injected jumps that were flagged       / all injected jumps

Also scores the original price-level detector (|price - rolling mean| / std
over 20 prices, threshold 2.5) as a baseline.

    python src/evaluation/evaluate_detector.py
    python src/evaluation/evaluate_detector.py --ticks 50000 --windows 20 50 --thresholds 3 3.5 4
"""

import argparse
import math
import random
import sys
from collections import defaultdict, deque
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # make src/ importable
from common.config import INJECT_RATE, Z_THRESHOLD, Z_WINDOW  # noqa: E402
from common.detector import ReturnZScoreDetector  # noqa: E402
from common.market import generate_tick, new_market  # noqa: E402


class PriceLevelZScoreDetector:
    """The original detector: z-score of the price against its rolling mean."""

    def __init__(self, window: int = 20, threshold: float = 2.5):
        self.threshold = threshold
        self._prices = defaultdict(lambda: deque(maxlen=window))

    def update(self, symbol: str, price: float) -> bool:
        window = self._prices[symbol]
        flagged = False
        if len(window) == window.maxlen:
            mean = sum(window) / len(window)
            std = math.sqrt(sum((p - mean) ** 2 for p in window) / len(window))
            if std > 0:
                flagged = abs(price - mean) / std > self.threshold
        window.append(price)
        return flagged


class Tally:
    def __init__(self):
        self.tp = self.fp = self.fn = self.n = 0

    def add(self, flagged: bool, injected: bool) -> None:
        self.n += 1
        self.tp += flagged and injected
        self.fp += flagged and not injected
        self.fn += injected and not flagged

    def row(self) -> tuple[float, float, float, float]:
        flag_rate = (self.tp + self.fp) / self.n if self.n else 0.0
        precision = self.tp / (self.tp + self.fp) if self.tp + self.fp else 0.0
        recall = self.tp / (self.tp + self.fn) if self.tp + self.fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        return flag_rate, precision, recall, f1


def evaluate(ticks: int, inject_rate: float, windows: list[int], thresholds: list[float], seed: int):
    rng = random.Random(seed)
    stocks = new_market()
    baseline = PriceLevelZScoreDetector()
    detectors = {
        (w, t): ReturnZScoreDetector(window=w, threshold=t) for w in windows for t in thresholds
    }
    tallies = {key: Tally() for key in [("baseline",), *detectors]}
    warmup = max(max(windows), 20) + 1  # score only ticks every detector can judge
    injected_total = 0

    for i in range(ticks):
        for symbol, stock in stocks.items():
            tick = generate_tick(symbol, stock, inject_rate=inject_rate, rng=rng)
            price, injected = tick["price"], tick["is_injected"]
            base_flag = baseline.update(symbol, price)
            flags = {key: d.update(symbol, price).is_anomaly for key, d in detectors.items()}
            if i < warmup:
                continue
            injected_total += injected
            tallies[("baseline",)].add(base_flag, injected)
            for key, flagged in flags.items():
                tallies[key].add(flagged, injected)

    return tallies, injected_total, warmup


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ticks", type=int, default=20_000, help="ticks per symbol (default 20000)")
    parser.add_argument("--inject-rate", type=float, default=INJECT_RATE or 0.005)
    parser.add_argument("--windows", type=int, nargs="+", default=[20, 50, 100])
    parser.add_argument("--thresholds", type=float, nargs="+", default=[2.5, 3.0, 3.5, 4.0])
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    tallies, injected, warmup = evaluate(
        args.ticks, args.inject_rate, args.windows, args.thresholds, args.seed
    )
    scored = tallies[("baseline",)].n
    print(f"{scored:,} ticks scored ({args.ticks:,} per symbol minus {warmup} warm-up), "
          f"{injected:,} injected jumps ({args.inject_rate:.2%})\n")
    print(f"{'Detector':<34}{'Flagged':>9}{'Precision':>11}{'Recall':>9}{'F1':>7}")
    print("-" * 70)
    for key, tally in tallies.items():
        if key == ("baseline",):
            name = "price level, window 20, |Z|>2.5"
        else:
            w, t = key
            name = f"returns,     window {w}, |Z|>{t:g}"
            if (w, t) == (Z_WINDOW, Z_THRESHOLD):
                name += " *"
        flag_rate, precision, recall, f1 = tally.row()
        print(f"{name:<34}{flag_rate:>9.2%}{precision:>11.1%}{recall:>9.1%}{f1:>7.2f}")
    print(f"\n* current setting (Z_WINDOW={Z_WINDOW}, Z_THRESHOLD={Z_THRESHOLD:g})")


if __name__ == "__main__":
    main()
