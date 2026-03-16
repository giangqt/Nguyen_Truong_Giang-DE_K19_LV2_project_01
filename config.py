import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = [
    "46.202.167.130:9194",
    "46.202.167.130:9094",
    "46.202.167.130:9294"
]

SECURITY_PROTOCOL = "SASL_PLAINTEXT"
SASL_MECHANISM = "PLAIN"

USERNAME = os.getenv("KAFKA_USERNAME")
PASSWORD = os.getenv("KAFKA_PASSWORD")

SOURCE_TOPIC = "product_view"
TARGET_TOPIC = "giangqt_product_view"

API_VERSION = (2, 5, 0)

MONGO_URI = "mongodb://localhost:27017/"
DATABASE_NAME = "kafka_db"
COLLECTION_NAME = "product_view"

BATCH_SIZE = 100