# consumer_ticker.py
import json
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = ['localhost:9092']
TOPIC_TICKER = "crypto.ticker.raw"

def main():
    consumer = KafkaConsumer(
        TOPIC_TICKER,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="crypto-ticker-consumer",
        auto_offset_reset="earliest",  # start from beginning
        enable_auto_commit=True,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print("Listening on topic:", TOPIC_TICKER)
    for msg in consumer:
        key = msg.key              # e.g. "BTC-USD"
        data = msg.value           # dict we sent from ingest.py
        channel = data.get("channel")
        ts = data.get("timestamp")
        ingest_ts = data.get("ingest_ts")

        print(f"[{channel}] key={key} event_ts={ts} ingest_ts={ingest_ts}")

if __name__ == "__main__":
    main()
