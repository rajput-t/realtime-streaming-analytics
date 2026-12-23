"""Streaming anomaly detection on tick-to-tick log returns."""

import math
from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class Score:
    z_score: float
    is_anomaly: bool
    # Price range this tick was expected to land in; None while warming up.
    band_low: float | None = None
    band_high: float | None = None


WARMING_UP = Score(0.0, False)


class ReturnZScoreDetector:
    """Flags a tick whose log return is more than `threshold` standard
    deviations from the mean of the previous `window` returns of its symbol.

    Scoring returns rather than price levels is the point: a random-walk price
    keeps drifting away from its own rolling mean, so a price-level z-score
    flags ordinary trends. See src/evaluation/evaluate_detector.py.
    """

    def __init__(self, window: int, threshold: float):
        self.window = window
        self.threshold = threshold
        self._last_price: dict[str, float] = {}
        self._returns: dict[str, deque] = {}
        self._sum: dict[str, float] = {}
        self._sum_sq: dict[str, float] = {}

    def update(self, symbol: str, price: float) -> Score:
        prev = self._last_price.get(symbol)
        self._last_price[symbol] = price
        if prev is None or prev <= 0 or price <= 0:
            return WARMING_UP

        ret = math.log(price / prev)
        history = self._returns.setdefault(symbol, deque())
        score = WARMING_UP

        if len(history) == self.window:
            mean = self._sum[symbol] / self.window
            var = max(self._sum_sq[symbol] / self.window - mean * mean, 0.0)
            std = math.sqrt(var)
            if std > 0:
                z = abs(ret - mean) / std
                score = Score(
                    z_score=round(z, 4),
                    is_anomaly=z > self.threshold,
                    band_low=round(prev * math.exp(mean - self.threshold * std), 4),
                    band_high=round(prev * math.exp(mean + self.threshold * std), 4),
                )
            oldest = history.popleft()
            self._sum[symbol] -= oldest
            self._sum_sq[symbol] -= oldest * oldest

        history.append(ret)
        self._sum[symbol] = self._sum.get(symbol, 0.0) + ret
        self._sum_sq[symbol] = self._sum_sq.get(symbol, 0.0) + ret * ret
        return score
