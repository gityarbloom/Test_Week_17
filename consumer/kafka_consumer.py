from confluent_kafka import Consumer
from dotenv import load_dotenv
from mysql_connection import *
from datetime import datetime
import json
import time
import os

load_dotenv()

customers_table_set = """(
    customerNumber PRIMARY KEY INT,
    customerName VARCHAR(30),
    contactLastName VARCHAR(30),
    contactFirstName VARCHAR(30),
    phone VARCHAR(13),
    addressLine1 VARCHAR(50),
    addressLine2 VARCHAR(30),
    city VARCHAR(30),
    state VARCHAR(30),
    postalCode INT,
    country VARCHAR(30),
    salesRepEmployeeNumber INT,
    creditLimit FLOAT
    )"""

orders_table_set = """(
    orderNumber INT,
    orderDate VARCHAR(30),
    requiredDate VARCHAR(30),
    shippedDate VARCHAR(30),
    status VARCHAR(30),
    comments VARCHAR(30),
    customerNumber FOREIGN KEY
    )"""

sql_connection = mysqlconnect()
create_table("customers", customers_table_set)
create_table("orders", orders_table_set)


host = os.getenv("KAFKA_HOST", "localhost")
port = os.getenv("KAFKA_PORT", "9092")

consumer_config = {
    "bootstrap.servers": f"{host}:{port}",
    "group.id": "orders-and-costumers",
    "auto.offset.reset": "earliest"
    }

_consumer = None
def get_consumer():
    global _consumer
    if _consumer is None:
        for i in range(10):
            try:
                _consumer = Consumer(consumer_config)
                return _consumer
            except Exception as e:
                print(f"Consumer retry {i+1}/10...", e)
                if i == 9: raise Exception("Kafka failed")
                time.sleep(2)
    return _consumer


consumer = get_consumer()
consumer.subscribe(["orders-and-costumers"])
print("🟢 Consumer is running and subscribed to users topic")

def send_to_sql(table_name, *columns, fields):
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("❌ Error:", msg.error())
                continue
            value = msg.value().decode('utf-8')
            user = json.loads(value)
            insert_into(table_name, columns, fields)
            print(f"📦 Received")
    except KeyboardInterrupt:
        print("\n🔴 Stopping consumer")
    finally:
        consumer.close()