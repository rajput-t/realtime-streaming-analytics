# Real-Time Streaming Analytics
### Kafka · Python · Streamlit · Anomaly Detection

![Python](https://img.shields.io/badge/Python-3.12-blue)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.2.0-black)
![Streamlit](https://img.shields.io/badge/Streamlit-1.56.0-red)
![SQLite](https://img.shields.io/badge/SQLite-3-lightgrey)

A real-time stock market analytics pipeline built with Apache Kafka and Streamlit. 
Simulates live stock tick data for 5 major equities, detects price anomalies using 
statistical process control, and visualizes everything on a live auto-refreshing dashboard.

---

## Architecture

```
Stock Producer → Apache Kafka → Stream Consumer → SQLite
                                      ↓
                              Anomaly Detection
                              (Z-Score Method)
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
- **Statistical Anomaly Detection** — Z-score method with rolling 20-tick window, threshold at 2.5σ
- **Live Dashboard** — Auto-refreshing Streamlit UI with Plotly charts
- **Persistent Storage** — Every tick stored in SQLite with anomaly flags and Z-scores

---

## Tech Stack

| Component | Technology |
|---|---|
| Message Broker | Apache Kafka 4.2 (KRaft mode) |
| Producer | Python, kafka-python-ng |
| Stream Processing | Python, NumPy, Pandas |
| Anomaly Detection | Z-Score (Statistical Process Control) |
| Storage | SQLite |
| Dashboard | Streamlit, Plotly |
| Price Simulation | Geometric Brownian Motion |

---

## Project Structure

```
realtime-streaming-analytics/
├── src/
│   ├── producer/
│   │   └── stock_producer.py      # GBM-based stock tick generator
│   ├── consumer/
│   │   └── stock_consumer.py      # Kafka consumer + anomaly detection
│   └── dashboard/
│       └── app.py                 # Streamlit live dashboard
├── data/
│   └── stocks.db                  # SQLite database (auto-created)
├── requirements.txt
└── README.md
```

---

## Quick Start

### Prerequisites
- Python 3.12
- Java 17
- Apache Kafka 4.2.0

### 1. Clone the repo
```bash
git clone https://github.com/YOUR_USERNAME/realtime-streaming-analytics.git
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

### Anomaly Detection (Z-Score)
For each incoming tick, a Z-score is calculated against a rolling window of the last 20 prices:

```
Z = |price - rolling_mean| / rolling_std
```

If `Z > 2.5`, the tick is flagged as an anomaly and highlighted on the dashboard.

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

## Resume Bullet Points

- Built end-to-end real-time data pipeline using Apache Kafka 4.2 (KRaft mode) streaming 5 equity ticks/second
- Implemented Geometric Brownian Motion for realistic stock price simulation used in quantitative finance
- Developed statistical anomaly detection using Z-score method with rolling window analysis (2.5σ threshold)
- Deployed live Streamlit dashboard with Plotly visualizations auto-refreshing every 2 seconds
- Persisted all streaming data to SQLite with anomaly flags for historical analysis

---

## Part of My Data Science Portfolio

| # | Project | Stack |
|---|---|---|
| 1 | [Loan Default MLOps](https://github.com/YOUR_USERNAME/loan-default-mlops) | MLflow, FastAPI, scikit-learn |
| 2 | [RAG Finance Assistant](https://github.com/YOUR_USERNAME/rag-finance-assistant) | Mistral 7B, LangChain, Streamlit |
| 3 | Real-Time Streaming Analytics | Kafka, Streamlit, Anomaly Detection |
