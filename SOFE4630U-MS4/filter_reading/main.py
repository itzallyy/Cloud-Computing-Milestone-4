import os, json, glob, time
from google.cloud import pubsub_v1

json_files = glob.glob("*.json")
if not json_files:
    raise Exception("No GCP key JSON found")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = json_files[0]

project_id = os.environ["GCP_PROJECT"]
subscription_id = os.environ["SUB_ID"]
topic_name = os.environ["TOPIC_NAME"]

subscriber = pubsub_v1.SubscriberClient()
publisher = pubsub_v1.PublisherClient()

sub_path = subscriber.subscription_path(project_id, subscription_id)
topic_path = publisher.topic_path(project_id, topic_name)

filter_str = 'attributes.function="raw"'

try:
    subscriber.create_subscription(name=sub_path, topic=topic_path, filter=filter_str)
except Exception:
    pass

def callback(message):
    try:
        data = json.loads(message.data.decode("utf-8"))
        t = data.get("temperature")
        p = data.get("pressure")
        if t is None or p is None:
            message.ack()
            return
        publisher.publish(topic_path, json.dumps(data).encode("utf-8"), function="filtered")
        message.ack()
    except Exception:
        message.ack()

subscriber.subscribe(sub_path, callback=callback)

while True:
    time.sleep(5)
