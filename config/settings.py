import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_INPUT_TOPIC       = os.getenv("KAFKA_INPUT_TOPIC", "raw-events")
KAFKA_OUTPUT_TOPIC      = os.getenv("KAFKA_OUTPUT_TOPIC", "sentiment-results")
KAFKA_GROUP_ID          = os.getenv("KAFKA_GROUP_ID", "sentiment-pipeline")

SPARK_APP_NAME          = "SentimentStreamingPipeline"
SPARK_BATCH_INTERVAL_MS = int(os.getenv("SPARK_BATCH_INTERVAL_MS", "200"))
SPARK_CHECKPOINT_DIR    = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints")

SENTIMENT_MODEL         = os.getenv("SENTIMENT_MODEL", "distilbert-base-uncased-finetuned-sst-2-english")

POSTGRES_URL            = os.getenv("POSTGRES_URL", "postgresql://admin:secret@localhost:5432/sentiment_db")
REDIS_URL               = os.getenv("REDIS_URL", "redis://localhost:6379")

DASHBOARD_HOST          = os.getenv("DASHBOARD_HOST", "0.0.0.0")
DASHBOARD_PORT          = int(os.getenv("DASHBOARD_PORT", "8000"))
