from kafka import KafkaConsumer, KafkaProducer
import json

# Kafka configuration
BOOTSTRAP_SERVERS = [
    "46.202.167.130:9194",
    "46.202.167.130:9094",
    "46.202.167.130:9294"
]

USERNAME = "kafka"
PASSWORD = "UnigapKafka@2024"

SOURCE_TOPIC = "product_view"
TARGET_TOPIC = "giangqt_product_view"

print("Connecting to Kafka...")

# Consumer: read from provided topic
consumer = KafkaConsumer(
    SOURCE_TOPIC,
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

# Producer: send to your topic
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    security_protocol="SASL_PLAINTEXT",
    sasl_mechanism="PLAIN",
    sasl_plain_username=USERNAME,
    sasl_plain_password=PASSWORD,
    api_version=(2, 5, 0),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("Pipeline started...")

# Read from source topic and send to new topic
for message in consumer:
    data = message.value

    print("Received:", data)

    producer.send(TARGET_TOPIC, value=data)
    producer.flush()

    print("Sent to topic:", TARGET_TOPIC)
