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
SUBSCRIPTION_NAME = "filter_sub"

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)
subscription_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_NAME)


def is_valid_reading(data: dict) -> bool:
    return all(value is not None for value in [
        data.get("temperature"),
        data.get("humidity"),
        data.get("pressure")
    ])



def callback(message):
    try:
        payload = message.data.decode("utf-8")
        data = json.loads(payload)

        # Only process RAW messages
        if data.get("stage") != "raw":
            message.ack()
            return

        if not is_valid_reading(data):
            print("Dropping invalid reading:", data)
            message.ack()
            return

        # Mark as filtered
        data["stage"] = "filtered"

        publisher.publish(topic_path, json.dumps(data).encode("utf-8"))
        print("Forwarded valid reading:", data)
        message.ack()

    except Exception as e:
        print("Error in FilterReading:", e)
        message.nack()


def main():
    print("FilterReading listening on", subscription_path)
    future = subscriber.subscribe(subscription_path, callback=callback)
    future.result()


if __name__ == "__main__":
    main()
