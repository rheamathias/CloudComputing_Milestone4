from google.cloud import pubsub_v1
import glob
import json
import os
import time
import csv

# Locate service account JSON key in the same folder or subfolders
script_dir = os.path.dirname(os.path.abspath(__file__))
files = glob.glob(os.path.join(script_dir, "**", "*.json"), recursive=True)

if not files:
    raise FileNotFoundError("No service account JSON key found in this folder.")
else:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]
    print("Using credentials:", files[0])


PROJECT_ID = "milestone4-488517"
TOPIC_NAME = "csv_design"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)

print("Publishing messages to:", topic_path)

csv_file_path = os.path.join(script_dir, "Labels.csv")

with open(csv_file_path, newline="", encoding="utf-8") as csvfile:
    reader = csv.DictReader(csvfile)

    for row in reader:
        temperature = float(row["temperature"]) if row.get("temperature") else None
        humidity = float(row["humidity"]) if row.get("humidity") else None
        pressure = float(row["pressure"]) if row.get("pressure") else None

        msg = {
            "time": int(time.time()),
            "profile_name": row.get("profileName", ""),
            "temperature": temperature,
            "humidity": humidity,
            "pressure": pressure,
            "stage": "raw"
        }

        data = json.dumps(msg).encode("utf-8")
        future = publisher.publish(topic_path, data)
        print("Published:", msg)

        time.sleep(0.5)