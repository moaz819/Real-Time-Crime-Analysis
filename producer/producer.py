import csv
import json
from pathlib import Path
from kafka import KafkaProducer

BASE_DIR = Path(__file__).resolve().parent.parent
FILE_PATH = BASE_DIR / "data" / "raw" / "Crimes_-_2020_20261128.csv"

TOPIC = "crime_raw"
BOOTSTRAP_SERVERS = "localhost:9092"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    batch_size=32768,
    linger_ms=10
)

sent = 0

with open(FILE_PATH, encoding="utf-8-sig", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        message = {
            "ID": row["ID"],
            "Case Number": row["Case Number"],
            "Date": row["Date"],
            "Primary Type": row["Primary Type"],
            "Description": row["Description"],
            "Location Description": row["Location Description"],
            "Arrest": row["Arrest"],
            "Domestic": row["Domestic"],
            "District": row["District"],
            "Ward": row["Ward"],
            "Community Area": row["Community Area"],
            "Latitude": row["Latitude"],
            "Longitude": row["Longitude"]
        }

        producer.send(TOPIC, value=message)
        sent += 1

        if sent % 10000 == 0:
            print(f"Sent {sent} records")

producer.flush()
producer.close()

print(f"Successfully sent {sent} records to {TOPIC}")