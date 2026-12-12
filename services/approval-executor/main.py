import asyncio
import json
import logging
import os

from datetime import datetime, timezone, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
from aiokafka import AIOKafkaConsumer
from aiokafka.structs import OffsetAndMetadata, TopicPartition
from dotenv import load_dotenv


# =========================================================
# CONFIGURATION
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")
KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP",
    "localhost:9092",
)

CONSUMER_GROUP = os.getenv(
    "APPROVAL_EXECUTOR_GROUP",
    "approval-executor-v1",
)

APPROVAL_TOPIC = "approval.approved"
CONSUMER_NAME = CONSUMER_GROUP

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL missing from .env")

DATABASE_DSN = DATABASE_URL.replace(
    "postgresql+asyncpg://",
    "postgresql://",
    1,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("approval-executor")


class ActionRejected(Exception):
    """A valid approval request cannot be executed in the current order state."""


# =========================================================
# APPROVAL EXECUTOR
# =========================================================

class ApprovalExecutor:

    def __init__(self):
        self.pool = None
        self.consumer = None

    # -----------------------------------------------------
    # Startup and shutdown
    # -----------------------------------------------------

    async def start(self):

        self.pool = await asyncpg.create_pool(
            dsn=DATABASE_DSN,
            min_size=1,
            max_size=5,
        )

        self.consumer = AIOKafkaConsumer(
            APPROVAL_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=CONSUMER_GROUP,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )

        await self.consumer.start()

        logger.info("Approval executor started")
        logger.info("PostgreSQL connection established")
        logger.info("Subscribed to %s", APPROVAL_TOPIC)
        logger.info("Consumer group: %s", CONSUMER_GROUP)

    async def close(self):

        if self.consumer is not None:
            await self.consumer.stop()

        if self.pool is not None:
            await self.pool.close()

        logger.info("Approval executor stopped")

    # -----------------------------------------------------
    # Approval result helpers
    # -----------------------------------------------------

    async def mark_failed(
        self,
        connection,
        approval_id: UUID,
        error: str,
        now: datetime,
    ):

        result = {
            "success": False,
            "error": error,
        }

        await connection.execute(
            """
            UPDATE approvals
            SET status = 'failed',
                executed_at = $2,
                execution_error = $3,
                execution_result = $4::json
            WHERE id = $1
              AND status = 'approved'
            """,
            approval_id,
            now,
            error,
            json.dumps(result),
        )

    async def mark_executed(
        self,
        connection,
        approval_id: UUID,
        result: dict,
        now: datetime,
    ):

        await connection.execute(
            """
            UPDATE approvals
            SET status = 'executed',
                executed_at = $2,
                execution_result = $3::json,
                execution_error = NULL
            WHERE id = $1
              AND status = 'approved'
            """,
            approval_id,
            now,
            json.dumps(result),
        )

    # -----------------------------------------------------
    # Order event and outbox helper
    # -----------------------------------------------------

    async def insert_order_updated(
        self,
        connection,
        order,
        new_status: str,
        step: str,
        now: datetime,
        error=None,
        attempt=None,
    ):

        event_id = uuid4()

        event_payload = {
            "event_id": str(event_id),
            "order_id": str(order["id"]),
            "type": "order.updated",
            "status": new_status,
            "step": step,
            "attempt": (
                order["attempts"]
                if attempt is None
                else attempt
            ),
            "error": error,
            "not_before": None,
            "ts": now.isoformat(),
            "sku": order["sku"],
            "quantity": order["quantity"],
        }

        # Persist the order history event.
        await connection.execute(
            """
            INSERT INTO order_events (
                id,
                order_id,
                type,
                payload,
                created_at
            )
            VALUES ($1, $2, 'order.updated', $3::json, $4)
            """,
            event_id,
            order["id"],
            json.dumps(event_payload),
            now,
        )

        # Publish through the existing transactional outbox.
        await connection.execute(
            """
            INSERT INTO outbox (
                event_id,
                topic,
                "key",
                payload,
                created_at
            )
            VALUES ($1, 'order.updated', $2, $3::json, $4)
            """,
            event_id,
            str(order["id"]),
            json.dumps(event_payload),
            now,
        )

    # -----------------------------------------------------
    # RETRY ORDER
    # -----------------------------------------------------

    async def execute_retry(
        self,
        connection,
        approval,
        order,
        now: datetime,
    ):

        if order["status"] != "dlq":
            raise ActionRejected(
                "Manual retry is currently permitted only for DLQ orders"
            )

        # Exhausted retries trigger saga compensation in the
        # existing worker. Therefore, restart at inventory
        # reservation instead of resuming a compensated step.
        step = "reserve_inventory"
        attempt = 1

        retry_event_id = uuid4()

        retry_payload = {
            "event_id": str(retry_event_id),
            "order_id": str(order["id"]),
            "type": "order.retry",
            "status": "retrying",
            "failed_step": step,
            "attempt": attempt,
            "resume_status": order["status"],
            "sku": order["sku"],
            "quantity": order["quantity"],
            "error": "manual_retry_approved",
            "not_before": now.isoformat(),
            "ts": now.isoformat(),
        }

        # The retry job and order state are written in the
        # same transaction as the approval execution.
        await connection.execute(
            """
            INSERT INTO retry_jobs (
                event_id,
                order_id,
                failed_step,
                resume_status,
                attempt,
                not_before,
                payload,
                status
            )
            VALUES (
                $1, $2, $3, $4, $5, $6, $7::json, 'scheduled'
            )
            """,
            retry_event_id,
            order["id"],
            step,
            order["status"],
            attempt,
            now,
            json.dumps(retry_payload),
        )

        await connection.execute(
            """
            UPDATE orders
            SET status = 'retrying',
                failed_step = $2,
                error = $3,
                attempts = $4,
                updated_at = $5
            WHERE id = $1
            """,
            order["id"],
            step,
            "manual_retry_approved",
            attempt,
            now,
        )

        await self.insert_order_updated(
            connection,
            order,
            new_status="retrying",
            step="manual_retry_approved",
            now=now,
            error="manual_retry_approved",
            attempt=attempt,
        )

        result = {
            "success": True,
            "action": "retry_order",
            "retry_event_id": str(retry_event_id),
            "failed_step": step,
            "attempt": attempt,
            "order_status": "retrying",
            "scheduled_at": now.isoformat(),
            "note": (
                "Retry job created. Fulfillment completion "
                "is handled separately by the saga worker."
            ),
        }

        await self.mark_executed(
            connection,
            approval["id"],
            result,
            now,
        )

        logger.info(
            "Approved retry scheduled | approval=%s order=%s retry_event=%s",
            approval["id"],
            order["id"],
            retry_event_id,
        )

        return result

    # -----------------------------------------------------
    # CANCEL ORDER
    # -----------------------------------------------------

    async def execute_cancel(
        self,
        connection,
        approval,
        order,
        now: datetime,
    ):

        current_status = order["status"]
        failed_step = order["failed_step"]

        inventory_expected = False
        carrier_expected = False

        # Determine which resources this order currently owns.
        if current_status == "created":
            pass

        elif current_status == "inventory_reserved":
            inventory_expected = True

        elif current_status == "carrier_allocated":
            inventory_expected = True
            carrier_expected = True

        elif current_status == "retrying":

            if failed_step == "reserve_inventory":
                pass

            elif failed_step == "allocate_carrier":
                inventory_expected = True

            elif failed_step == "ship_order":
                inventory_expected = True
                carrier_expected = True

            else:
                raise ActionRejected(
                    f"Unsupported retry state: {failed_step}"
                )

        elif current_status == "dlq":
            # Retry exhaustion already invokes compensation.
            # The DLQ order should no longer own reserved stock
            # or an active carrier allocation.
            pass

        else:
            raise ActionRejected(
                f"Cannot automatically cancel an order "
                f"with status '{current_status}'. "
                "Shipped and fulfilled orders require manual handling."
            )

        # -------------------------------------------------
        # Validate resources before changing anything.
        # -------------------------------------------------

        if inventory_expected:

            inventory = await connection.fetchrow(
                """
                SELECT sku, available, reserved
                FROM inventory
                WHERE sku = $1
                FOR UPDATE
                """,
                order["sku"],
            )

            if (
                inventory is None
                or inventory["reserved"] < order["quantity"]
            ):
                raise ActionRejected(
                    "Inventory reservation is missing or inconsistent"
                )

        allocation = None
        carrier = None

        if carrier_expected:

            allocation = await connection.fetchrow(
                """
                SELECT id, carrier_code
                FROM carrier_allocations
                WHERE order_id = $1
                  AND status = 'allocated'
                FOR UPDATE
                """,
                order["id"],
            )

            if allocation is None:
                raise ActionRejected(
                    "Active carrier allocation was not found"
                )

            carrier = await connection.fetchrow(
                """
                SELECT code, allocated
                FROM carriers
                WHERE code = $1
                FOR UPDATE
                """,
                allocation["carrier_code"],
            )

            if carrier is None or carrier["allocated"] < 1:
                raise ActionRejected(
                    "Carrier allocation counter is inconsistent"
                )

        # -------------------------------------------------
        # Release carrier allocation.
        # -------------------------------------------------

        if carrier_expected:

            result = await connection.execute(
                """
                UPDATE carriers
                SET allocated = allocated - 1
                WHERE code = $1
                  AND allocated > 0
                """,
                allocation["carrier_code"],
            )

            if result != "UPDATE 1":
                raise RuntimeError(
                    "Failed to release carrier capacity"
                )

            await connection.execute(
                """
                UPDATE carrier_allocations
                SET status = 'released'
                WHERE id = $1
                """,
                allocation["id"],
            )

        # -------------------------------------------------
        # Release reserved inventory.
        # -------------------------------------------------

        if inventory_expected:

            released = await connection.fetchval(
                """
                UPDATE inventory
                SET available = available + $2,
                    reserved = reserved - $2,
                    updated_at = NOW()
                WHERE sku = $1
                  AND reserved >= $2
                RETURNING sku
                """,
                order["sku"],
                order["quantity"],
            )

            if released is None:
                raise RuntimeError(
                    "Failed to release reserved inventory"
                )
                    # Cancel retry jobs that have not yet been dispatched.
        # This prevents the scheduler from restarting a
        # cancelled order.
        cancelled_jobs = await connection.execute(
            """
            UPDATE retry_jobs
            SET status = 'cancelled'
            WHERE order_id = $1
              AND status = 'scheduled'
            """,
            order["id"],
        )

        logger.info(
            "Pending retry jobs cancelled | order=%s result=%s",
            order["id"],
            cancelled_jobs,
        )

        # -------------------------------------------------
        # Persist cancellation.
        # -------------------------------------------------

        await connection.execute(
            """
            UPDATE orders
            SET status = 'cancelled',
                failed_step = NULL,
                error = NULL,
                updated_at = $2
            WHERE id = $1
            """,
            order["id"],
            now,
        )

        await self.insert_order_updated(
            connection,
            order,
            new_status="cancelled",
            step="cancel_order",
            now=now,
            error=None,
        )

        result = {
            "success": True,
            "action": "cancel_order",
            "order_status": "cancelled",
            "inventory_released": inventory_expected,
            "carrier_released": carrier_expected,
            "cancelled_at": now.isoformat(),
        }

        await self.mark_executed(
            connection,
            approval["id"],
            result,
            now,
        )

        logger.info(
            "Approved cancellation completed | approval=%s order=%s",
            approval["id"],
            order["id"],
        )

        return result

    # -----------------------------------------------------
    # IDEMPOTENT APPROVAL EVENT PROCESSING
    # -----------------------------------------------------

    async def process_event(self, payload: dict):

        if not isinstance(payload, dict):
            raise ValueError("Approval event must be a JSON object")

        if payload.get("type") != "approval.approved":
            raise ValueError("Unsupported approval event type")

        event_id = UUID(str(payload["event_id"]))
        approval_id = UUID(str(payload["approval_id"]))
        event_order_id = UUID(str(payload["order_id"]))

        now = datetime.now(timezone.utc)

        async with self.pool.acquire() as connection:

            async with connection.transaction():

                # Deduplicate the Kafka event.
                inserted = await connection.fetchval(
                    """
                    INSERT INTO processed_events (
                        consumer,
                        event_id
                    )
                    VALUES ($1, $2)
                    ON CONFLICT DO NOTHING
                    RETURNING 1
                    """,
                    CONSUMER_NAME,
                    event_id,
                )

                if inserted is None:
                    logger.warning(
                        "Duplicate approval event ignored: %s",
                        event_id,
                    )
                    return "duplicate"

                # Lock the approval record.
                approval = await connection.fetchrow(
                    """
                    SELECT *
                    FROM approvals
                    WHERE id = $1
                    FOR UPDATE
                    """,
                    approval_id,
                )

                if approval is None:
                    logger.error(
                        "Approval record not found: %s",
                        approval_id,
                    )
                    return "orphan_approval"

                if approval["status"] != "approved":
                    logger.warning(
                        "Approval is not executable | id=%s status=%s",
                        approval_id,
                        approval["status"],
                    )
                    return "approval_not_pending_execution"

                # Never trust the Kafka payload over the
                # persisted approval record.
                if (
                    approval["order_id"] != event_order_id
                    or approval["action"] != payload.get("action")
                ):

                    await self.mark_failed(
                        connection,
                        approval_id,
                        "Approval event does not match the stored approval",
                        now,
                    )

                    return "approval_event_mismatch"

                order = await connection.fetchrow(
                    """
                    SELECT
                        id,
                        sku,
                        quantity,
                        status,
                        failed_step,
                        error,
                        attempts
                    FROM orders
                    WHERE id = $1
                    FOR UPDATE
                    """,
                    approval["order_id"],
                )

                if order is None:

                    await self.mark_failed(
                        connection,
                        approval_id,
                        "Associated order does not exist",
                        now,
                    )

                    return "order_not_found"

                try:

                    if approval["action"] == "retry_order":

                        return await self.execute_retry(
                            connection,
                            approval,
                            order,
                            now,
                        )

                    if approval["action"] == "cancel_order":

                        return await self.execute_cancel(
                            connection,
                            approval,
                            order,
                            now,
                        )

                    raise ActionRejected(
                        f"Unsupported action: {approval['action']}"
                    )

                except ActionRejected as exc:

                    await self.mark_failed(
                        connection,
                        approval_id,
                        str(exc),
                        now,
                    )

                    logger.error(
                        "Approval execution rejected | id=%s reason=%s",
                        approval_id,
                        exc,
                    )

                    return "execution_rejected"

    # -----------------------------------------------------
    # KAFKA CONSUMER LOOP
    # -----------------------------------------------------

    async def run(self):

        await self.start()

        logger.info("Approval event processing loop active")

        try:

            while True:

                message = await self.consumer.getone()

                partition = TopicPartition(
                    message.topic,
                    message.partition,
                )

                try:

                    payload = json.loads(message.value.decode("utf-8"))

                    result = await self.process_event(payload)

                    # Commit only after PostgreSQL has committed.
                    await self.consumer.commit({
                        partition: OffsetAndMetadata(
                            message.offset + 1,
                            "",
                        )
                    })

                    logger.info(
                        "Approval event processed | event_id=%s result=%s",
                        payload.get("event_id"),
                        result,
                    )

                except asyncio.CancelledError:
                    raise

                except Exception:

                    logger.exception(
                        "Approval event processing failed; "
                        "message will be retried | topic=%s partition=%s offset=%s",
                        message.topic,
                        message.partition,
                        message.offset,
                    )

                    # Re-read the failed message instead of
                    # committing its Kafka offset.
                    self.consumer.seek(
                        partition,
                        message.offset,
                    )

                    await asyncio.sleep(2)

        finally:
            await self.close()


# =========================================================
# MAIN
# =========================================================

async def main():

    executor = ApprovalExecutor()

    await executor.run()


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        logger.info("Interrupted by user")