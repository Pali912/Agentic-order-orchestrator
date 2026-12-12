
import asyncio
import json
import logging
import os
from pathlib import Path

import asyncpg
from dotenv import load_dotenv


# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")

POLL_INTERVAL = float(
    os.getenv("RETRY_POLL_INTERVAL", "1")
)

BATCH_SIZE = int(
    os.getenv("RETRY_BATCH_SIZE", "100")
)

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL missing from .env")

if POLL_INTERVAL <= 0:
    raise ValueError("RETRY_POLL_INTERVAL must be positive")

if BATCH_SIZE < 1:
    raise ValueError("RETRY_BATCH_SIZE must be positive")

DATABASE_DSN = DATABASE_URL.replace(
    "postgresql+asyncpg://",
    "postgresql://",
    1,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("retry-scheduler")


class RetryScheduler:

    def __init__(self):
        self.pool = None

    async def start(self):

        self.pool = await asyncpg.create_pool(
            dsn=DATABASE_DSN,
            min_size=1,
            max_size=5,
        )

        logger.info("Retry scheduler started")
        logger.info("PostgreSQL connection established")
        logger.info("Polling interval: %s seconds", POLL_INTERVAL)

    async def dispatch_due_jobs(self) -> int:
        """
        Find due retry jobs and transfer them into the
        transactional outbox.

        The job update and outbox insertion happen in
        the same PostgreSQL transaction.
        """

        dispatched = 0

        async with self.pool.acquire() as connection:

            async with connection.transaction():

                rows = await connection.fetch(
                    """
                    SELECT
                        event_id,
                        order_id,
                        payload
                    FROM retry_jobs
                    WHERE status = 'scheduled'
                      AND not_before <= NOW()
                    ORDER BY not_before, created_at
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
                    """,
                    BATCH_SIZE,
                )

                for row in rows:

                    payload = row["payload"]

                    if isinstance(payload, str):
                        payload = json.loads(payload)

                    if not isinstance(payload, dict):
                        raise ValueError(
                            f"Invalid retry payload: {row['event_id']}"
                        )

                    if (
                        payload.get("order_id")
                        != str(row["order_id"])
                    ):
                        raise ValueError(
                            f"Order ID mismatch: {row['event_id']}"
                        )

                    # Ensure the retry event uses its persisted ID.
                    payload["event_id"] = str(row["event_id"])
                    payload["order_id"] = str(row["order_id"])
                    payload["type"] = "order.retry"

                    if not payload.get("failed_step"):
                        raise ValueError(
                            f"Missing failed_step: {row['event_id']}"
                        )

                    event_json = json.dumps(payload)

                    # Insert into outbox before marking the job dispatched.
                    await connection.execute(
                        """
                        INSERT INTO outbox (
                            event_id,
                            topic,
                            "key",
                            payload
                        )
                        VALUES ($1, 'order.retry', $2, $3::json)
                        ON CONFLICT (event_id) DO NOTHING
                        """,
                        row["event_id"],
                        str(row["order_id"]),
                        event_json,
                    )

                    await connection.execute(
                        """
                        UPDATE retry_jobs
                        SET status = 'dispatched',
                            dispatched_at = NOW()
                        WHERE event_id = $1
                          AND status = 'scheduled'
                        """,
                        row["event_id"],
                    )

                    logger.info(
                        "Retry dispatched | order_id=%s event_id=%s",
                        row["order_id"],
                        row["event_id"],
                    )

                    dispatched += 1

        return dispatched

    async def run(self):

        await self.start()

        logger.info("Retry polling loop active")

        try:

            while True:

                try:

                    count = await self.dispatch_due_jobs()

                    if count:
                        logger.info(
                            "Dispatched %s retry jobs",
                            count,
                        )

                except Exception:

                    logger.exception(
                        "Retry dispatch failed; "
                        "scheduled jobs remain available"
                    )

                await asyncio.sleep(POLL_INTERVAL)

        finally:
            await self.close()

    async def close(self):

        if self.pool is not None:
            await self.pool.close()

        logger.info("Retry scheduler stopped")


async def main():

    scheduler = RetryScheduler()

    await scheduler.run()


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        logger.info("Interrupted by user")
