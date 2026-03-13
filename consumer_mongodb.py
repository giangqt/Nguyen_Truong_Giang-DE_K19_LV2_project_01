from kafka import KafkaConsumer
from pymongo import MongoClient
import json

# Kafka configuration
BOOTSTRAP_SERVERS = [
    "46.202.167.130:9194",
    "46.202.167.130:9094",
    "46.202.167.130:9294"
]

USERNAME = "kafka"
PASSWORD = "UnigapKafka@2024"

TOPIC = "giangqt_product_view"

# MongoDB configuration
MONGO_URI = "mongodb://localhost:27017/"
DATABASE_NAME = "kafka_db"
COLLECTION_NAME = "product_view"

print("Connecting to MongoDB...")

client = MongoClient(MONGO_URI)
db = client[DATABASE_NAME]
collection = db[COLLECTION_NAME]

print("Connecting to Kafka...")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    security_protocol="SASL_PLAINTEXT",
    sasl_mechanism="PLAIN",
    sasl_plain_username=USERNAME,
    sasl_plain_password=PASSWORD,
    api_version=(2, 5, 0),
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("Consumer started...")

for message in consumer:
    data = message.value

    print("Received:", data)

    # Insert into MongoDB
    collection.insert_one(data)

    print("Inserted into MongoDB")
