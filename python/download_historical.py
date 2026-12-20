import requests
import json
from pathlib import Path
from datetime import datetime, timedelta, timezone

URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"

START = datetime(2025, 12, 15, tzinfo=timezone.utc)
END = datetime(2026, 12, 15, tzinfo=timezone.utc)

OUTPUT = Path(__file__).resolve().parent.parent / "data" / "historical_earthquakes_1year.jsonl"
OUTPUT.parent.mkdir(exist_ok=True)

seen_ids = set()
total = 0
current = START

with open(OUTPUT, "w", encoding="utf-8") as file:

    while current < END:
        chunk_end = min(current + timedelta(days=30), END)

        params = {
            "starttime": current.strftime("%Y-%m-%dT%H:%M:%S"),
            "endtime": chunk_end.strftime("%Y-%m-%dT%H:%M:%S"),
            "format": "geojson",
            "orderby": "time-asc",
            "limit": 20000
        }

        print(f"Downloading: {current.date()} to {chunk_end.date()}")

        response = requests.get(URL, params=params, timeout=120)
        response.raise_for_status()

        events = response.json()["features"]

        for event in events:
            event_id = event.get("id")

            if event_id and event_id not in seen_ids:
                file.write(json.dumps(event) + "\n")
                seen_ids.add(event_id)
                total += 1

        print(f"Downloaded so far: {total}")

        current = chunk_end + timedelta(milliseconds=1)

print("\nDownload completed!")
print(f"Total real earthquakes: {total}")
print(f"Saved to: {OUTPUT}")