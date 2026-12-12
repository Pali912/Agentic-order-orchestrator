
import asyncio
import json
import logging
import os

from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import OffsetAndMetadata, TopicPartition

from dotenv import load_dotenv
from elasticsearch import AsyncElasticsearch


# =========================================================
# CONFIGURATION
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP",
    "localhost:9092",
)

ELASTICSEARCH_URL = os.getenv(
    "ELASTICSEARCH_URL",
    "http://localhost:9200",
)

INDEX_NAME = os.getenv(
    "ELASTICSEARCH_INDEX",
    "orders",
)

CONSUMER_GROUP = os.getenv(
    "INDEXER_CONSUMER_GROUP",
    "order-indexer",
)

REQUEST_TIMEOUT = int(
    os.getenv("INDEXER_REQUEST_TIMEOUT", "30")
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("elasticsearch-indexer")


# =========================================================
# CUSTOM EXCEPTION
# =========================================================

class InvalidEvent(Exception):
    """Invalid event that cannot be indexed."""


# =========================================================
# INDEXER
# =========================================================

class OrderIndexer:

    def __init__(self):

        self.elasticsearch = None
        self.consumer = None
        self.producer = None

    # -----------------------------------------------------
    # Elasticsearch initialization
    # -----------------------------------------------------

    async def initialize_elasticsearch(self):

        self.elasticsearch = AsyncElasticsearch(
            ELASTICSEARCH_URL,
            request_timeout=REQUEST_TIMEOUT,
            max_retries=3,
            retry_on_timeout=True,
        )

        # Verify Elasticsearch connectivity.
        info = await self.elasticsearch.info()

        logger.info(
            "Connected to Elasticsearch version %s",
            info["version"]["number"],
        )

        # Create index if it doesn't exist.
        exists = await self.elasticsearch.indices.exists(
            index=INDEX_NAME
        )

        if not exists:

            await self.elasticsearch.indices.create(
                index=INDEX_NAME,

                settings={
                    "number_of_shards": 1,
                    "number_of_replicas": 0,
                },

                mappings={
                    "properties": {

                        "event_id": {
                            "type": "keyword"
                        },

                        "order_id": {
                            "type": "keyword"
                        },

                        "type": {
                            "type": "keyword"
                        },

                        "status": {
                            "type": "keyword"
                        },

                        "step": {
                            "type": "keyword"
                        },

                        "attempt": {
                            "type": "integer"
                        },

                        "error": {
                            "type": "text",
                            "fields": {
                                "keyword": {
                                    "type": "keyword",
                                    "ignore_above": 512,
                                }
                            },
                        },

                        "sku": {
                            "type": "keyword"
                        },

                        "quantity": {
                            "type": "integer"
                        },

                        "ts": {
                            "type": "date"
                        },

                        "not_before": {
                            "type": "date"
                        },

                        "kafka_topic": {
                            "type": "keyword"
                        },

                        "kafka_partition": {
                            "type": "integer"
                        },

                        "kafka_offset": {
                            "type": "long"
                        },

                        "indexed_at": {
                            "type": "date"
                        },
                    }
                },
            )

            logger.info(
                "Elasticsearch index '%s' created",
                INDEX_NAME,
            )

        else:

            logger.info(
                "Elasticsearch index '%s' already exists",
                INDEX_NAME,
            )

    # -----------------------------------------------------
    # Service startup
    # -----------------------------------------------------

    async def start(self):

        await self.initialize_elasticsearch()

        self.consumer = AIOKafkaConsumer(
            "order.updated",

            bootstrap_servers=KAFKA_BOOTSTRAP,

            group_id=CONSUMER_GROUP,

            enable_auto_commit=False,

            auto_offset_reset="earliest",
        )

        self.producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            acks="all",
            enable_idempotence=True,
        )

        await self.consumer.start()
        await self.producer.start()

        logger.info("Kafka consumer connected")
        logger.info("Subscribed to order.updated")
        logger.info(
            "Indexer started | group=%s | index=%s",
            CONSUMER_GROUP,
            INDEX_NAME,
        )

    # -----------------------------------------------------
    # Event validation
    # -----------------------------------------------------

    @staticmethod
    def validate_event(raw_value: bytes) -> dict:

        try:

            payload = json.loads(
                raw_value.decode("utf-8")
            )

            if not isinstance(payload, dict):
                raise ValueError("Event must be a JSON object")

            if payload.get("type") != "order.updated":
                raise ValueError("Unsupported event type")

            UUID(payload["event_id"])
            UUID(payload["order_id"])

            required_fields = [
                "status",
                "step",
                "sku",
                "quantity",
                "ts",
            ]

            for field in required_fields:

                if field not in payload:
                    raise ValueError(
                        f"Missing field: {field}"
                    )

            if not isinstance(payload["status"], str):
                raise ValueError("Invalid status")

            if not isinstance(payload["step"], str):
                raise ValueError("Invalid step")

            if not isinstance(payload["sku"], str):
                raise ValueError("Invalid SKU")

            quantity = payload["quantity"]

            if (
                isinstance(quantity, bool)
                or not isinstance(quantity, int)
                or quantity <= 0
            ):
                raise ValueError("Invalid quantity")

            attempt = payload.get("attempt", 0)

            if (
                isinstance(attempt, bool)
                or not isinstance(attempt, int)
                or attempt < 0
            ):
                raise ValueError("Invalid attempt")

            datetime.fromisoformat(
                payload["ts"].replace("Z", "+00:00")
            )

            return payload

        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            KeyError,
            TypeError,
            ValueError,
            AttributeError,
        ) as exc:

            raise InvalidEvent(str(exc)) from exc

    # -----------------------------------------------------
    # Prepare Elasticsearch document
    # -----------------------------------------------------

    @staticmethod
    def prepare_document(
        payload: dict,
        kafka_topic: str,
        partition: int,
        offset: int,
    ) -> dict:

        return {
            "event_id": payload["event_id"],

            "order_id": payload["order_id"],

            "type": payload["type"],

            "status": payload["status"],

            "step": payload["step"],

            "attempt": payload.get("attempt", 0),

            "error": payload.get("error"),

            "not_before": payload.get("not_before"),

            "ts": payload["ts"],

            "sku": payload["sku"],

            "quantity": payload["quantity"],

            "kafka_topic": kafka_topic,

            "kafka_partition": partition,

            "kafka_offset": offset,

            "indexed_at": datetime.now(
                timezone.utc
            ).isoformat(),
        }

    # -----------------------------------------------------
    # Index event
    # -----------------------------------------------------

    async def index_event(self, message, payload: dict):

        document = self.prepare_document(
            payload,
            message.topic,
            message.partition,
            message.offset,
        )

        # event_id becomes the document ID.
        # Repeated Kafka deliveries overwrite the same
        # document instead of creating duplicates.
        response = await self.elasticsearch.index(
            index=INDEX_NAME,
            id=payload["event_id"],
            document=document,
        )

        logger.info(
            "Indexed event | event_id=%s order_id=%s "
            "status=%s result=%s",
            payload["event_id"],
            payload["order_id"],
            payload["status"],
            response["result"],
        )

    # -----------------------------------------------------
    # Invalid event -> Dead-letter queue
    # -----------------------------------------------------

    async def send_to_dlq(self, message, error):

        dlq_payload = {

            "type": "order.dlq",

            "source": "elasticsearch-indexer",

            "original_topic": message.topic,

            "original_partition": message.partition,

            "original_offset": message.offset,

            "error": str(error),

            "raw_payload": message.value.decode(
                "utf-8",
                errors="replace",
            ),

            "ts": datetime.now(
                timezone.utc
            ).isoformat(),
        }

        await self.producer.send_and_wait(
            "order.dlq",

            key=message.key,

            value=json.dumps(
                dlq_payload
            ).encode("utf-8"),
        )

        logger.error(
            "Invalid event sent to DLQ | partition=%s offset=%s",
            message.partition,
            message.offset,
        )

    # -----------------------------------------------------
    # Kafka offset management
    # -----------------------------------------------------

    async def commit_message(self, message):

        partition = TopicPartition(
            message.topic,
            message.partition,
        )

        await self.consumer.commit({
            partition: OffsetAndMetadata(
                message.offset + 1,
                "",
            )
        })

    async def retry_message(self, message):

        partition = TopicPartition(
            message.topic,
            message.partition,
        )

        self.consumer.seek(
            partition,
            message.offset,
        )

        await asyncio.sleep(2)

    # -----------------------------------------------------
    # Main indexing loop
    # -----------------------------------------------------

    async def run(self):

        await self.start()

        logger.info(
            "Listening for order.updated events..."
        )

        try:

            while True:

                message = await self.consumer.getone()

                try:

                    payload = self.validate_event(
                        message.value
                    )

                    await self.index_event(
                        message,
                        payload,
                    )

                except InvalidEvent as exc:

                    try:

                        await self.send_to_dlq(
                            message,
                            exc,
                        )

                    except Exception:

                        logger.exception(
                            "DLQ publication failed"
                        )

                        await self.retry_message(
                            message
                        )

                        continue

                except Exception:

                    logger.exception(
                        "Elasticsearch indexing failed; "
                        "retrying original Kafka message"
                    )

                    await self.retry_message(
                        message
                    )

                    continue

                # Commit Kafka offset only after successful
                # indexing or successful DLQ publication.
                await self.commit_message(message)

        finally:

            await self.close()

    # -----------------------------------------------------
    # Shutdown
    # -----------------------------------------------------

    async def close(self):

        logger.info("Stopping Elasticsearch Indexer")

        if self.consumer is not None:
            await self.consumer.stop()

        if self.producer is not None:
            await self.producer.stop()

        if self.elasticsearch is not None:
            await self.elasticsearch.close()

        logger.info("Indexer stopped")


# =========================================================
# ENTRY POINT
# =========================================================

async def main():

    indexer = OrderIndexer()

    await indexer.run()


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        logger.info("Indexer interrupted")
