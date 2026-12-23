"""Simulated stock ticks: geometric Brownian motion plus optional injected jumps."""

import copy
import math
import random
from datetime import datetime, timezone

from common.config import JUMP_SIGMAS, STOCKS

DT = 1 / 252  # one trading day fraction
DRIFT = 0.001  # slight upward bias


def new_market() -> dict:
    """Fresh copy of the starting prices, so each simulation has its own state."""
    return copy.deepcopy(STOCKS)


def generate_tick(
    symbol: str,
    stock: dict,
    inject_rate: float = 0.0,
    rng: random.Random | None = None,
    timestamp: datetime | None = None,
) -> dict:
    """Advance `stock` by one tick and return the tick message.

    With probability `inject_rate` the tick also gets a sudden jump of
    JUMP_SIGMAS standard deviations, and is marked `is_injected` so the
    detector's flags can be scored against it.
    """
    rng = rng or random
    last_price = stock["price"]
    sigma = stock["volatility"] * math.sqrt(DT)

    ret = DRIFT * DT + sigma * rng.gauss(0, 1)
    injected = rng.random() < inject_rate
    if injected:
        ret += rng.choice((-1, 1)) * rng.uniform(*JUMP_SIGMAS) * sigma

    change = last_price * ret
    new_price = round(last_price + change, 2)
    stock["price"] = new_price

    ts = timestamp or datetime.now(timezone.utc)
    return {
        "symbol": symbol,
        "price": new_price,
        "change": round(change, 4),
        "change_pct": round(ret * 100, 4),
        "volume": rng.randint(100, 10000),
        # Naive UTC ISO string, as stored in SQLite and compared as text
        "timestamp": ts.replace(tzinfo=None).isoformat(),
        "is_injected": injected,
    }
