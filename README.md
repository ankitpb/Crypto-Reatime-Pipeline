# crypto-realtime-kafka-pipeline

Real-time cryptocurrency market data pipeline using Python and Kafka.

This project ingests live market data from the Coinbase Advanced Trade public WebSocket API and publishes it to Kafka topics. 
Independent consumers subscribe to these topics for downstream processing, analytics and (eventually) ML feature generation.

---

## Features

- Connects to Coinbase Advanced Trade public WebSocket
- Subscribes to multiple products (e.g. `BTC-USD`, `ETH-USD`)
- Streams:
  - `ticker` updates (best bid/ask, last price, 24h stats)
  - `market_trades` (individual trade prints)
- Publishes raw enriched JSON events into Kafka topics:
  - `crypto.ticker.raw`
  - `crypto.trades.raw`
- Includes a simple Python consumer for debugging and local exploration

---

## Architecture

High-level flow:

```text
Coinbase Advanced WebSocket (ticker, market_trades)
    → Python producer (ingest.py)
    → Kafka topics (crypto.ticker.raw, crypto.trades.raw)
    → Python consumer(s) (for now: console)
    → (later) Spark / S3 / AWS for bronze → silver → gold tables
