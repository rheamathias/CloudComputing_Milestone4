from google.cloud import pubsub_v1
import glob
import json
import os

# Locate service account JSON key
script_dir = os.path.dirname(os.path.abspath(__file__))
files = glob.glob(os.path.join(script_dir, "**", "*.json"), recursive=True)

if not files:
    raise FileNotFoundError("No service account JSON key found in this folder.")
else:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]
    print("Using credentials:", files[0])

# Hard-coded configuration
PROJECT_ID = "milestone4-488517"
TOPIC_NAME = "csv_design"
SUBSCRIPTION_NAME = "convert-sub"

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)
subscription_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_NAME)


def convert_reading(data: dict) -> dict:
    pressure_kpa = data["pressure"]
    temperature_c = data["temperature"]

    pressure_psi = pressure_kpa / 6.895
    temperature_f = temperature_c * 1.8 + 32

    return {
        "pressure_psi": pressure_psi,
        "temperature_f": temperature_f,
        "humidity": data.get("humidity"),
        "time": data.get("time"),
        "profile_name": data.get("profile_name")
    }


def callback(message):
    try:
        payload = message.data.decode("utf-8")
        data = json.loads(payload)

        # Only process FILTERED messages
        if data.get("stage") != "filtered":
            message.ack()
            return

        converted = convert_reading(data)
        converted["stage"] = "converted"

        publisher.publish(topic_path, json.dumps(converted).encode("utf-8"))
        print("Converted reading:", converted)
        message.ack()

    except Exception as e:
        print("Error in ConvertReading:", e)
        message.nack()



def main():
    print("ConvertReading listening on", subscription_path)
    future = subscriber.subscribe(subscription_path, callback=callback)
    future.result()


if __name__ == "__main__":
    main()
