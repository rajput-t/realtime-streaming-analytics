# Real-Time Streaming Analytics
### Kafka · Python · Streamlit · Anomaly Detection

[![tests](https://github.com/rajput-t/realtime-streaming-analytics/actions/workflows/tests.yml/badge.svg)](https://github.com/rajput-t/realtime-streaming-analytics/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/Python-3.12-blue)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.2.0-black)
![Streamlit](https://img.shields.io/badge/Streamlit-1.56.0-red)
![SQLite](https://img.shields.io/badge/SQLite-3-lightgrey)

A real-time stock market analytics pipeline built with Apache Kafka and Streamlit.
Simulates live stock tick data for 5 major equities, detects price anomalies using
statistical process control, measures the detector against injected price jumps, and
visualizes everything on a live auto-refreshing dashboard. Runs with one `docker compose up`.

---

## Architecture

```
Stock Producer → Apache Kafka → Stream Consumer → SQLite
                                      ↓
                              Anomaly Detection
                        (Z-score of log returns, scored
                         against injected ground truth)
                                      ↓
                            Streamlit Dashboard
                           (Auto-refresh: 2s)
```

---

## Screenshots

![Dashboard](screenshots/dashboard.png)
![Anomalies](screenshots/anomalies.png)

---

## Features

- **Real-Time Data Pipeline** — Kafka 4.2 in KRaft mode (no ZooKeeper) streaming 5 ticks/second
- **Realistic Price Simulation** — Geometric Brownian Motion (GBM) used in quantitative finance
- **Statistical Anomaly Detection** — Z-score of each tick's log return against the previous 50 returns, threshold 4σ
- **Measured, Not Guessed** — the producer injects labelled price jumps; the dashboard shows live precision/recall and an offline script compares detector settings
- **One-Command Startup** — Docker Compose runs Kafka, producer, consumer and dashboard together
- **Live Dashboard** — Streamlit UI that refreshes in place (`st.fragment`), with pipeline health, per-symbol price cards and Plotly charts
- **Persistent Storage** — Every tick stored in SQLite with anomaly flags and Z-scores

---

## Tech Stack

| Component | Technology |
|---|---|
| Message Broker | Apache Kafka 4.2 (KRaft mode) |
| Producer | Python, kafka-python-ng |
| Stream Processing | Python, NumPy, Pandas |
| Anomaly Detection | Z-score of log returns (Statistical Process Control) |
| Storage | SQLite |
| Dashboard | Streamlit, Plotly |
| Price Simulation | Geometric Brownian Motion |
| Deployment | Docker Compose |

---

## Project Structure

```
realtime-streaming-analytics/
├── src/
│   ├── common/
│   │   ├── config.py              # Shared settings (env vars override)
│   │   ├── market.py              # GBM tick simulation + injected jumps
│   │   └── detector.py            # Streaming return z-score detector
│   ├── producer/
│   │   └── stock_producer.py      # Publishes ticks to Kafka
│   ├── consumer/
│   │   └── stock_consumer.py      # Kafka consumer + anomaly detection → SQLite
│   ├── dashboard/
│   │   └── app.py                 # Streamlit live dashboard
│   └── evaluation/
│       └── evaluate_detector.py   # Offline precision/recall of detector settings
├── tests/
│   └── test_pipeline.py           # Unit tests (no Kafka needed)
├── .streamlit/
│   └── config.toml                # Dashboard theme
├── data/
│   └── stocks.db                  # SQLite database (auto-created)
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

## Quick Start

### Option A — Docker (one command)

Requires Docker with Compose v2.

```bash
git clone https://github.com/rajput-t/realtime-streaming-analytics.git
cd realtime-streaming-analytics
docker compose up --build
```

Open `http://localhost:8501`. Compose starts Kafka (KRaft), creates the `stock-ticks` topic,
then the consumer, producer and dashboard. Ticks are stored in the `stocks-data` volume.

```bash
docker compose logs -f consumer      # watch ticks being scored
docker compose down                  # stop (add -v to also delete the stored ticks)
DASHBOARD_PORT=8502 docker compose up -d   # use another port if 8501 is taken
```

### Option B — Run locally

#### Prerequisites
- Python 3.12
- Java 17
- Apache Kafka 4.2.0

### 1. Clone the repo
```bash
git clone https://github.com/rajput-t/realtime-streaming-analytics.git
cd realtime-streaming-analytics
```

### 2. Create virtual environment
```bash
py -3.12 -m venv py312kafka
py312kafka\Scripts\activate
pip install -r requirements.txt
```

### 3. Start Kafka
```bash
# In your Kafka directory
$env:KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"
bin\windows\kafka-server-start.bat config\server.properties
```

### 4. Create Kafka topic
```bash
bin\windows\kafka-topics.bat --create --topic stock-ticks --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 5. Start the pipeline (3 separate terminals)
```bash
# Terminal 1 — Consumer
python src/consumer/stock_consumer.py

# Terminal 2 — Producer
python src/producer/stock_producer.py

# Terminal 3 — Dashboard
streamlit run src/dashboard/app.py
```

### 6. Open dashboard
Navigate to `http://localhost:8501` in your browser.

Run Streamlit from the project root so it picks up `.streamlit/config.toml`.

---

## Configuration

All components read the same settings from `src/common/config.py`; environment variables override them.
Give the consumer and dashboard the same detector settings.

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | producer, consumer | Kafka broker address |
| `KAFKA_TOPIC` | `stock-ticks` | producer, consumer | Topic for tick messages |
| `STOCKS_DB_PATH` | `data/stocks.db` | consumer, dashboard | SQLite database file |
| `Z_WINDOW` | `50` | consumer, dashboard | Previous returns the z-score is measured against |
| `Z_THRESHOLD` | `4.0` | consumer, dashboard | \|Z\| above which a tick is flagged |
| `INJECT_RATE` | `0.005` | producer | Share of ticks given a labelled price jump; `0` turns it off |

---

## Dashboard

| Section | What it shows |
|---|---|
| **Status badge** | *Live* (newest tick < 10 s old), *Delayed*, or *Offline* with time since the last tick |
| **Price cards** | Latest price, % change over the selected window, sparkline, anomaly count per symbol |
| **Price & Z-score** | Price inside the range the detector expected for each tick (stored by the consumer, so a tick outside it is exactly what gets flagged), above a \|Z\| panel on the same time axis. Rings mark injected jumps: ring + red dot = caught, ring alone = missed, red dot alone = false alarm |
| **Pipeline** | Throughput (ticks/s), ticks in window, anomaly rate, peak \|Z\|, and the detector's precision and recall against injected jumps |
| **Anomaly feed** | Most recent flagged ticks with move, \|Z\| and whether the jump was injected |
| **Market overview** | % change since the start of the window for all five symbols on one axis, so very different share prices are comparable |

Sidebar controls: history window (1m / 5m / 15m / 1h), refresh interval, and a pause toggle.
The window is anchored to the newest tick, so an old database still renders (marked *Offline*).

---

## How It Works

### Price Simulation (Geometric Brownian Motion)
Each stock tick is generated using GBM — the same mathematical model used in the 
Black-Scholes options pricing formula:

```
ΔS = S × (μΔt + σ√Δt × ε)
```

Where:
- `S` = current price
- `μ` = drift (slight upward bias)
- `σ` = volatility (unique per stock)
- `ε` = random shock ~ N(0,1)

### Anomaly Detection (Z-Score of Returns)
For each incoming tick, the consumer takes its log return and compares it with the previous
50 returns of the same symbol:

```
r_t = ln(price_t / price_t-1)
Z   = |r_t - mean(r over last 50)| / std(r over last 50)
```

If `Z > 4`, the tick is flagged as an anomaly. The consumer also stores the price range
that corresponds to `|Z| ≤ 4`, which the dashboard draws as the shaded band.

Scoring **returns** instead of **price levels** matters. The first version compared the price
with its own 20-tick rolling mean, but a random-walk price drifts away from its recent average
all the time, so ordinary trends were flagged: about 1 tick in 11, and 95% of those flags were false.

### Injected Jumps and Measuring the Detector
The producer gives 0.5% of ticks a sudden jump of 5–10 standard deviations and marks them
`is_injected`. That label travels through Kafka to the database, so every flag can be scored:

- **Precision** — share of flagged ticks that were injected jumps
- **Recall** — share of injected jumps that were flagged

The dashboard shows both live. To compare settings offline (no Kafka needed):

```bash
python src/evaluation/evaluate_detector.py
```

| Detector | Ticks flagged | Precision | Recall | F1 |
|---|---|---|---|---|
| Price level, window 20, \|Z\| > 2.5 (original) | 8.69% | 4.8% | 81.2% | 0.09 |
| Returns, window 20, \|Z\| > 2.5 | 2.97% | 17.1% | 98.8% | 0.29 |
| Returns, window 50, \|Z\| > 3.5 | 0.60% | 82.0% | 95.5% | 0.88 |
| **Returns, window 50, \|Z\| > 4 (default)** | **0.50%** | **94.6%** | **91.8%** | **0.93** |
| Returns, window 100, \|Z\| > 4 | 0.48% | 96.7% | 91.0% | 0.94 |

100,000 simulated ticks, 512 injected jumps. A 100-return window scores about the same but needs
twice the warm-up (100 s per symbol), so the default uses 50. These numbers describe the simulated
jumps; real market data would need its own labels.

---

## Tests

```bash
pip install pytest
python -m pytest
```

They cover the detector, the price simulator, saving to SQLite (including upgrading an older database)
and the evaluation. No Kafka broker is needed.

---

## Stocks Simulated

| Symbol | Base Price | Volatility |
|---|---|---|
| AAPL | $189.50 | 2.0% |
| GOOGL | $141.80 | 2.5% |
| MSFT | $415.20 | 1.8% |
| TSLA | $177.90 | 4.5% |
| NVDA | $875.40 | 3.8% |

---

## License

MIT, see [LICENSE](LICENSE).
