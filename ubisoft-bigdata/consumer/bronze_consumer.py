import json
import logging
import os
import signal
import threading
import time as pytime
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import boto3
from botocore.client import Config
from botocore.exceptions import BotoCoreError, ClientError
from kafka import KafkaConsumer
from kafka.errors import KafkaError, KafkaTimeoutError

KAFKA_BOOTSTRAP_SERVERS = [
    s.strip()
    for s in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
    if s.strip()
]
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "ubisoft-bronze-writer")

TOPIC_TO_DATASET = {
    os.getenv("TOPIC_PLAYERS_HISTORY", "ubisoft.players.history"): "players_history",
    os.getenv("TOPIC_PLAYERS_LIVE", "ubisoft.players.live"): "players_live",
    os.getenv("TOPIC_STORE_METADATA", "ubisoft.store.metadata"): "store_metadata",
}

S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://rustfs:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "ubisoftadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "ubisoftsecret123")
S3_REGION = os.getenv("S3_REGION", "us-east-1")
BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze")
REQUIRED_BUCKETS = [BRONZE_BUCKET, "silver", "gold"]

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "1000"))
FLUSH_INTERVAL_SECONDS = int(os.getenv("FLUSH_INTERVAL_SECONDS", "15"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("bronze-consumer")

stop_event = threading.Event()


def handle_stop(signum, _frame) -> None:
    logger.info("Otrzymano sygnał %s — zapisywanie bufora i zamykanie konsumenta...", signum)
    stop_event.set()


def build_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name=S3_REGION,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=5,
            read_timeout=20,
            retries={"max_attempts": 3},
        ),
    )


def ensure_buckets_ready(s3_client) -> bool:
    delay = 2.0
    while not stop_event.is_set():
        try:
            existing = {b["Name"] for b in s3_client.list_buckets().get("Buckets", [])}
            for bucket in REQUIRED_BUCKETS:
                if bucket not in existing:
                    s3_client.create_bucket(Bucket=bucket)
                    logger.info("Utworzono bucket S3 w RustFS: '%s'", bucket)
            logger.info("Połączono z RustFS (%s). Kubełki gotowe: %s", S3_ENDPOINT_URL, REQUIRED_BUCKETS)
            return True
        except (BotoCoreError, ClientError, OSError) as exc:
            logger.warning("RustFS niedostępny (%s). Ponowna próba za %.0f s...", exc, delay)
            stop_event.wait(delay)
            delay = min(delay * 2, 30.0)
    return False


def connect_kafka_consumer() -> KafkaConsumer | None:
    delay = 2.0
    topics = list(TOPIC_TO_DATASET.keys())
    while not stop_event.is_set():
        try:
            logger.info("Łączenie konsumenta z Kafką (%s), topiki=%s", KAFKA_BOOTSTRAP_SERVERS, topics)
            consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=KAFKA_GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                bootstrap_timeout_ms=15000,
                session_timeout_ms=30000,
                max_poll_records=500,
                value_deserializer=lambda raw: raw.decode("utf-8"),
            )
            logger.info("Konsument połączony z Apache Kafka (grupa: %s).", KAFKA_GROUP_ID)
            return consumer
        except (KafkaTimeoutError, KafkaError, OSError) as exc:
            logger.warning("Brak połączenia z Kafką (%s). Ponowna próba za %.0f s...", exc, delay)
            stop_event.wait(delay)
            delay = min(delay * 2, 30.0)
    return None


def flush_buffers_to_s3(s3_client, buffers: dict[str, list[str]]) -> bool:
    now = datetime.now(timezone.utc)
    ingest_date = now.strftime("%Y-%m-%d")
    ts_part = now.strftime("%Y%m%dT%H%M%SZ")

    for topic, lines in list(buffers.items()):
        if not lines:
            continue

        dataset = TOPIC_TO_DATASET.get(topic, topic.replace(".", "_"))
        object_key = f"{dataset}/ingest_date={ingest_date}/part-{ts_part}-{uuid.uuid4().hex[:8]}.jsonl"
        payload = ("\n".join(lines) + "\n").encode("utf-8")

        try:
            s3_client.put_object(
                Bucket=BRONZE_BUCKET,
                Key=object_key,
                Body=payload,
                ContentType="application/x-ndjson",
            )
            logger.info(
                "Zapisano do Bronze | s3://%s/%s | rekordy=%d | rozmiar=%.1f KB",
                BRONZE_BUCKET,
                object_key,
                len(lines),
                len(payload) / 1024.0,
            )
            buffers[topic].clear()
        except (BotoCoreError, ClientError, OSError) as exc:
            logger.error("Błąd zapisu do RustFS (%s): %s — offsety NIE zostaną zatwierdzone.", object_key, exc)
            return False

    return True


def main() -> None:
    signal.signal(signal.SIGTERM, handle_stop)
    signal.signal(signal.SIGINT, handle_stop)

    s3_client = build_s3_client()
    if not ensure_buckets_ready(s3_client):
        return

    consumer = connect_kafka_consumer()
    if consumer is None:
        return

    buffers: dict[str, list[str]] = defaultdict(list)
    last_flush = pytime.monotonic()

    try:
        while not stop_event.is_set():
            try:
                polled = consumer.poll(timeout_ms=2000, max_records=500)
            except (KafkaTimeoutError, KafkaError, OSError) as exc:
                logger.warning("Błąd odczytu z Kafki (%s). Odtwarzanie połączenia...", exc)
                try:
                    consumer.close()
                except Exception:
                    pass
                consumer = connect_kafka_consumer()
                if consumer is None:
                    break
                continue

            for topic_partition, messages in polled.items():
                topic = topic_partition.topic
                for msg in messages:
                    # Walidacja podstawowa, czy wiadomość to poprawny JSON, bez modyfikacji treści Bronze
                    try:
                        json.loads(msg.value)
                        buffers[topic].append(msg.value)
                    except json.JSONDecodeError:
                        logger.warning("Pominięto niepoprawny JSON z topicu %s (offset=%s)", topic, msg.offset)

            buffered_total = sum(len(v) for v in buffers.values())
            max_topic_buf = max((len(v) for v in buffers.values()), default=0)
            elapsed = pytime.monotonic() - last_flush

            if buffered_total > 0 and (max_topic_buf >= BATCH_SIZE or elapsed >= FLUSH_INTERVAL_SECONDS):
                if flush_buffers_to_s3(s3_client, buffers):
                    consumer.commit()
                    last_flush = pytime.monotonic()
                else:
                    stop_event.wait(5.0)
    finally:
        if sum(len(v) for v in buffers.values()) > 0:
            if flush_buffers_to_s3(s3_client, buffers):
                try:
                    consumer.commit()
                except Exception:
                    pass
        try:
            consumer.close()
        except Exception:
            pass
        logger.info("Konsument Bronze zatrzymany poprawnie.")


if __name__ == "__main__":
    main()
