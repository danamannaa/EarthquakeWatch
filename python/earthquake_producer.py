import requests
import json
import time
from pathlib import Path
from kafka import KafkaProducer

# USGS earthquake feed
USGS_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson"

# Kafka configuration
KAFKA_SERVER = "localhost:9092"
TOPIC = "earthquake-events"

# Local storage
DATA_DIR = Path(__file__).resolve().parent.parent / "data"
DATA_DIR.mkdir(exist_ok=True)
OUTPUT_FILE = DATA_DIR / "earthquake_events.jsonl"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

sent_ids = set()


def fetch_earthquakes():
    response = requests.get(USGS_URL, timeout=30)
    response.raise_for_status()
    return response.json()["features"]


def process_earthquakes():
    events = fetch_earthquakes()

    for event in events:
        event_id = event.get("id")

        if not event_id or event_id in sent_ids:
            continue

        producer.send(
            TOPIC,
            key=event_id,
            value=event
        )

        with open(OUTPUT_FILE, "a", encoding="utf-8") as file:
            file.write(json.dumps(event) + "\n")

        sent_ids.add(event_id)
        print(f"Sent earthquake: {event_id}")

    time.sleep(0.2)

    producer.flush()
    print(f"Finished. Total new events: {len(sent_ids)}")


if __name__ == "__main__":
    print("EarthquakeWatch Producer Started!")

    try:
        while True:
            process_earthquakes()
            print("Waiting 60 seconds...")
            time.sleep(60)

    except KeyboardInterrupt:
        print("Producer stopped.")

    finally:
        producer.close()
