import json
import time
import random
import math
from datetime import datetime
from kafka import KafkaProducer

# --- Configuration ---
KAFKA_BROKER = "localhost:9092"
TOPIC = "stock-ticks"

# Stocks we'll simulate
STOCKS = {
    "AAPL": {"price": 189.50, "volatility": 0.02},
    "GOOGL": {"price": 141.80, "volatility": 0.025},
    "MSFT": {"price": 415.20, "volatility": 0.018},
    "TSLA": {"price": 177.90, "volatility": 0.045},
    "NVDA": {"price": 875.40, "volatility": 0.038},
}

def generate_tick(symbol, stock):
    """Generate a realistic stock tick using geometric brownian motion"""
    volatility = stock["volatility"]
    last_price = stock["price"]
    
    # Geometric Brownian Motion for realistic price movement
    dt = 1/252  # one trading day fraction
    drift = 0.001  # slight upward bias
    shock = random.gauss(0, 1)
    change = last_price * (drift * dt + volatility * math.sqrt(dt) * shock)
    
    new_price = round(last_price + change, 2)
    stock["price"] = new_price  # update for next tick
    
    return {
        "symbol": symbol,
        "price": new_price,
        "change": round(change, 4),
        "change_pct": round((change / last_price) * 100, 4),
        "volume": random.randint(100, 10000),
        "timestamp": datetime.utcnow().isoformat(),
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    
    print(f"Starting stock tick producer → topic: {TOPIC}")
    print("Press Ctrl+C to stop\n")
    
    try:
        while True:
            for symbol, stock in STOCKS.items():
                tick = generate_tick(symbol, stock)
                producer.send(TOPIC, value=tick)
                print(f"[{tick['timestamp']}] {symbol}: ${tick['price']} ({tick['change_pct']:+.4f}%)")
            
            producer.flush()
            time.sleep(1)  # one tick per second per stock
            
    except KeyboardInterrupt:
        print("\nProducer stopped.")
        producer.close()

if __name__ == "__main__":
    main()