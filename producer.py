# Author: Natoli Mayu
# CSCI 312 - Final Task
# Real-Time Cryptocurrency Data Producer

import json
import time
import requests
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

TOPIC = "crypto-prices"
SYMBOLS = ["BTC", "ETH"]

print("Cryptocurrency producer started.", flush=True)

try:
    while True:
        for symbol in SYMBOLS:
            try:
                url = f"https://api.coinbase.com/v2/prices/{symbol}-USD/spot"

                response = requests.get(url, timeout=10)
                response.raise_for_status()

                price = float(response.json()["data"]["amount"])

                data = {
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "symbol": symbol,
                    "price": price,
                    "currency": "USD"
                }

                producer.send(TOPIC, value=data).get(timeout=10)

                print(f"Published: {data}", flush=True)

            except Exception as error:
                print(f"Error: {error}", flush=True)

        time.sleep(10)

except KeyboardInterrupt:
    print("Producer stopped.")

finally:
    producer.close()
