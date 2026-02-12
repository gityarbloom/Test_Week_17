from confluent_kafka import Producer
from dotenv import load_dotenv
from mongo_connection import *
import json

load_dotenv()


_producer = None
def get_producer():
    global _producer
    if _producer is None:
        host = os.getenv("KAFKA_HOST")
        port = os.getenv("KAFKA_PORT")
        producer_config = {"bootstrap.servers": f"{host}:{port}"}
        _producer = Producer(producer_config)
    return _producer

def delivery_report(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered {msg.value().decode('utf-8')}")
        print(f"✅ Delivered to {msg.topic()} : partition {msg.partition()} : at offset {msg.offset()}")

def send_to_kafka(doc):
    value = json.dumps(doc).encode('utf-8')
    producer = get_producer()
    producer.produce(topic="orders-and-costumers", value=value, callback=delivery_report)
    producer.poll(0)

def send_batch_to_kafka(doc_list):
    batch_size = 50
    producer = get_producer()
    for i in range(0, len(doc_list), batch_size):
        batch = doc_list[i : i + batch_size]
        for doc in batch:
            send_to_kafka(doc)
            time.sleep(0.5)
        producer.flush()



mongo_client = get_mongo_client()
mongo_db = mongo_client[mongo_db_name]
mongo_coll = mongo_db[mongo_coll_name]

doc_list = []

batch_size = 50
for doc in mongo_coll.find():
    doc_list.append(doc)
    batch_size -= 1
    if batch_size == 0:
        send_batch_to_kafka(doc_list)
        time.sleep(5)
        batch_size = 50
send_batch_to_kafka(doc_list)