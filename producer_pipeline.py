from kafka import KafkaConsumer, KafkaProducer
import json
import config

print("Connecting to Kafka...")

consumer = KafkaConsumer(
    config.SOURCE_TOPIC,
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

producer = KafkaProducer(
    bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
    security_protocol=config.SECURITY_PROTOCOL,
    sasl_mechanism=config.SASL_MECHANISM,
    sasl_plain_username=config.USERNAME,
    sasl_plain_password=config.PASSWORD,
    api_version=config.API_VERSION,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("Pipeline started...")

batch = []

for message in consumer:
    try:
        data = message.value
        batch.append(data)

        if len(batch) >= config.BATCH_SIZE:

            for item in batch:
                producer.send(config.TARGET_TOPIC, value=item)

            producer.flush()
            print(f"Sent batch of {len(batch)} messages")

            batch.clear()

    except Exception as e:
        print("Error processing message:", e)