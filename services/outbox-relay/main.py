
import asyncio
import json
import logging
import os
from pathlib import Path

import asyncpg
from aiokafka import AIOKafkaProducer
from dotenv import load_dotenv


# Load the root project environment file.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


DATABASE_URL = os.getenv("DATABASE_URL")
KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP",
    "localhost:9092",
)

POLL_INTERVAL = float(
    os.getenv("OUTBOX_POLL_INTERVAL", "1")
)

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL is missing from .env")


# asyncpg expects postgresql:// rather than
# SQLAlchemy's postgresql+asyncpg://.
DATABASE_DSN = DATABASE_URL.replace(
    "postgresql+asyncpg://",
    "postgresql://",
    1,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("outbox-relay")


class OutboxRelay:
    def __init__(self):
        self.pool = None
        self.producer = None

    async def start(self):
        logger.info("Starting Outbox Relay...")

        self.pool = await asyncpg.create_pool(
            dsn=DATABASE_DSN,
            min_size=1,
            max_size=5,
            command_timeout=30,
        )

        self.producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            client_id="outbox-relay",
            acks="all",
            enable_idempotence=True,
        )

        await self.producer.start()

        logger.info("PostgreSQL connection established")
        logger.info(
            "Kafka producer connected to %s",
            KAFKA_BOOTSTRAP,
        )

    async def publish_one(self) -> bool:
        """
        Lock one unpublished record, publish it to Kafka,
        and mark it as published.

        The PostgreSQL transaction holds the row lock during
        publishing so another relay instance skips that row.
        """

        async with self.pool.acquire() as connection:
            async with connection.transaction():

                row = await connection.fetchrow(
                    """
                    SELECT id, event_id, topic, key, payload
                    FROM outbox
                    WHERE published_at IS NULL
                    ORDER BY id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """
                )

                if row is None:
                    return False

                payload = row["payload"]

                if isinstance(payload, str):
                    payload = json.loads(payload)

                message_key = str(row["key"]).encode("utf-8")

                message_value = json.dumps(
                    payload,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ).encode("utf-8")

                # Publish and wait for broker acknowledgement.
                metadata = await self.producer.send_and_wait(
                    row["topic"],
                    key=message_key,
                    value=message_value,
                )

                # Mark as published only after Kafka acknowledges.
                await connection.execute(
                    """
                    UPDATE outbox
                    SET published_at = NOW()
                    WHERE id = $1
                    """,
                    row["id"],
                )

                logger.info(
                    "Published event_id=%s order_key=%s "
                    "topic=%s partition=%s offset=%s",
                    row["event_id"],
                    row["key"],
                    row["topic"],
                    metadata.partition,
                    metadata.offset,
                )

        return True

    async def run(self):
        await self.start()

        logger.info("Outbox polling loop started")

        try:
            while True:
                try:
                    processed = await self.publish_one()

                    if not processed:
                        await asyncio.sleep(POLL_INTERVAL)

                except asyncio.CancelledError:
                    raise

                except Exception:
                    logger.exception(
                        "Outbox processing failed; "
                        "will retry on next poll"
                    )

                    await asyncio.sleep(2)

        finally:
            await self.close()

    async def close(self):
        logger.info("Shutting down Outbox Relay...")

        if self.producer is not None:
            await self.producer.stop()

        if self.pool is not None:
            await self.pool.close()

        logger.info("Outbox Relay stopped")


async def main():
    relay = OutboxRelay()
    await relay.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
