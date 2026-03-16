from kafka import KafkaConsumer
from pymongo import MongoClient
import json
import config

print("Connecting to MongoDB...")

client = MongoClient(config.MONGO_URI)
db = client[config.DATABASE_NAME]
collection = db[config.COLLECTION_NAME]

print("Connecting to Kafka...")

consumer = KafkaConsumer(
    config.TARGET_TOPIC,
    bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
    security_protocol=config.SECURITY_PROTOCOL,
    sasl_mechanism=config.SASL_MECHANISM,
    sasl_plain_username=config.USERNAME,
    sasl_plain_password=config.PASSWORD,
    api_version=config.API_VERSION,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("Consumer started...")

batch = []

for message in consumer:
    try:
        data = message.value
        batch.append(data)

        if len(batch) >= config.BATCH_SIZE:

            collection.insert_many(batch)

            print(f"Inserted {len(batch)} records into MongoDB")

            batch.clear()

    except Exception as e:
        print("Error processing message:", e)