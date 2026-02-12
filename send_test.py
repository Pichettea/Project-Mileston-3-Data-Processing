from google.cloud import pubsub_v1
import json

project_id = "pubsub-ms1"
topic_id = "smartmeter-raw"  

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

data = {
    "time": 123,
    "profileName": "testbad",
    "temperature": "",
    "humidity": 50.0,
    "pressure": 101.3
}

message = json.dumps(data).encode("utf-8")
future = publisher.publish(topic_path, message)
print("Published:", future.result())
