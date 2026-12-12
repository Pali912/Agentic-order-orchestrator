
import asyncio
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter
from uuid import UUID, uuid4

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import OffsetAndMetadata, TopicPartition
from dotenv import load_dotenv

from failure_policy import (
    calculate_backoff,
    classify_failure,
    should_inject_failure,
)
from prometheus_client import (
    Counter,
    Gauge,
    Histogram,
    start_http_server,
)


# =========================================================
# CONFIGURATION
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")
KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP", "localhost:9092"
)

CONSUMER_GROUP = "fulfillment-workers"

MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
BACKOFF_BASE = int(os.getenv("BACKOFF_BASE_SECONDS", "5"))
BACKOFF_MAX = int(os.getenv("BACKOFF_MAX_SECONDS", "60"))

FAILURE_SEED = int(os.getenv("FAILURE_SEED", "42"))

FAILURE_RATES = {
    "reserve_inventory": float(
        os.getenv("FAIL_RATE_INVENTORY", "0.0")
    ),
    "allocate_carrier": float(
        os.getenv("FAIL_RATE_CARRIER", "0.0")
    ),
    "ship_order": float(
        os.getenv("FAIL_RATE_SHIPPING", "0.0")
    ),
}

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL missing from .env")

if MAX_ATTEMPTS < 1:
    raise ValueError("MAX_ATTEMPTS must be at least 1")

DATABASE_DSN = DATABASE_URL.replace(
    "postgresql+asyncpg://",
    "postgresql://",
    1,
)


logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | %(levelname)s | "
        "%(name)s | %(message)s"
    ),
)

logger = logging.getLogger("fulfillment-worker")

# =========================================================
# PROMETHEUS METRICS
# =========================================================

WORKER_METRICS_PORT = int(
    os.getenv("WORKER_METRICS_PORT", "9101")
)

WORKER_METRICS_HOST = os.getenv(
    "WORKER_METRICS_HOST",
    "0.0.0.0",
)

WORKER_EVENTS_PROCESSED = Counter(
    "fulfillment_worker_events_processed_total",
    "Kafka messages successfully handled and offset-committed, including messages published to the DLQ.",
    ["topic"],
)

WORKER_PROCESSING_ERRORS = Counter(
    "fulfillment_worker_processing_errors_total",
    "Kafka event processing errors.",
    ["topic", "error_type"],
)

WORKER_RETRIES_SCHEDULED = Counter(
    "fulfillment_worker_retries_scheduled_total",
    "Durable fulfillment retries scheduled.",
    ["step"],
)

WORKER_DLQ_MESSAGES = Counter(
    "fulfillment_worker_dlq_messages_total",
    "Messages successfully published to the dead-letter topic.",
    ["source_topic"],
)

WORKER_REDELIVERIES = Counter(
    "fulfillment_worker_redeliveries_total",
    "Kafka messages repositioned for another processing attempt.",
    ["topic"],
)

WORKER_PROCESSING_DURATION = Histogram(
    "fulfillment_worker_event_processing_duration_seconds",
    "Time spent handling a Kafka message, including successful DLQ publication and offset commit.",
    ["topic"],
)

WORKER_UP = Gauge(
    "fulfillment_worker_up",
    "Whether the fulfillment worker is running.",
)


# =========================================================
# EXCEPTIONS
# =========================================================

class PoisonMessage(Exception):
    """Invalid message that must be sent to the DLQ."""


class InjectedFailure(Exception):
    """A controlled, simulated service failure."""

    def __init__(self, error_code: str):
        super().__init__(error_code)
        self.error_code = error_code


# =========================================================
# FULFILLMENT WORKER
# =========================================================

class FulfillmentWorker:

    def __init__(self):
        self.pool = None
        self.consumer = None
        self.producer = None
        self.metrics_server = None

    # -----------------------------------------------------
    # Connection lifecycle
    # -----------------------------------------------------

    async def start(self):

        self.pool = await asyncpg.create_pool(
            dsn=DATABASE_DSN,
            min_size=1,
            max_size=10,
        )

        self.consumer = AIOKafkaConsumer(
            "order.created",
            "order.updated",
            "order.retry",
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

        # Start the Prometheus metrics HTTP server.
        self.metrics_server, _ = start_http_server(
            port=WORKER_METRICS_PORT,
            addr=WORKER_METRICS_HOST,
        )
        WORKER_UP.set(1)

        logger.info(
            "Worker metrics server started on %s:%s",
            WORKER_METRICS_HOST,
            WORKER_METRICS_PORT,
        )

        logger.info("Fulfillment worker started")
        logger.info(
            "Subscribed to order.created, order.updated, order.retry"
        )

    async def close(self):

        logger.info("Stopping fulfillment worker")

        # Mark the worker unavailable and stop the metrics endpoint.
        WORKER_UP.set(0)

        if self.metrics_server is not None:
            self.metrics_server.shutdown()
            self.metrics_server.server_close()
            self.metrics_server = None

        if self.consumer is not None:
            await self.consumer.stop()
            self.consumer = None

        if self.producer is not None:
            await self.producer.stop()
            self.producer = None

        if self.pool is not None:
            await self.pool.close()
            self.pool = None

        logger.info("Fulfillment worker stopped")

    # -----------------------------------------------------
    # Validation
    # -----------------------------------------------------

    @staticmethod
    def validate_message(raw_value: bytes) -> dict:

        try:
            payload = json.loads(raw_value.decode("utf-8"))

            if not isinstance(payload, dict):
                raise ValueError("Expected JSON object")

            allowed_types = {
                "order.created",
                "order.updated",
                "order.retry",
            }

            if payload.get("type") not in allowed_types:
                raise ValueError("Unsupported event type")

            UUID(payload["event_id"])
            UUID(payload["order_id"])

            sku = payload.get("sku")
            quantity = payload.get("quantity")

            if not isinstance(sku, str) or not sku.strip():
                raise ValueError("Invalid SKU")

            if (
                isinstance(quantity, bool)
                or not isinstance(quantity, int)
                or quantity <= 0
            ):
                raise ValueError("Invalid quantity")

            if payload["type"] == "order.retry":

                step = payload.get("failed_step")

                if step not in {
                    "reserve_inventory",
                    "allocate_carrier",
                    "ship_order",
                }:
                    raise ValueError("Invalid retry step")

                attempt = payload.get("attempt")

                if (
                    isinstance(attempt, bool)
                    or not isinstance(attempt, int)
                    or attempt < 1
                ):
                    raise ValueError("Invalid retry attempt")

            return payload

        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            KeyError,
            TypeError,
            ValueError,
        ) as exc:
            raise PoisonMessage(str(exc)) from exc

    # -----------------------------------------------------
    # Deterministic failure injection
    # -----------------------------------------------------

    def inject_failure(
        self,
        order_id: UUID,
        step: str,
        attempt: int,
    ):

        rate = FAILURE_RATES[step]

        error_codes = {
            "reserve_inventory": "inventory_timeout",
            "allocate_carrier": "carrier_api_5xx",
            "ship_order": "shipping_api_5xx",
        }

        if should_inject_failure(
            FAILURE_SEED,
            rate,
            str(order_id),
            step,
            attempt,
        ):
            raise InjectedFailure(error_codes[step])

    # -----------------------------------------------------
    # Outbox helper
    # -----------------------------------------------------

    async def insert_outbox(
        self,
        connection,
        event_id: UUID,
        topic: str,
        order_id: UUID,
        payload: dict,
    ):

        await connection.execute(
            """
            INSERT INTO outbox (
                event_id,
                topic,
                "key",
                payload
            )
            VALUES ($1, $2, $3, $4::json)
            """,
            event_id,
            topic,
            str(order_id),
            json.dumps(payload),
        )

    # -----------------------------------------------------
    # Status transition helper
    # -----------------------------------------------------


    async def transition(
        self,
        connection,
        order_id: UUID,
        sku: str,
        quantity: int,
        new_status: str,
        step: str,
        error=None,
        failed_step=None,
        attempts: int | None = None,
    ):

        event_id = uuid4()
        now = datetime.now(timezone.utc)

        # Preserve the existing attempt count when no new
        # attempt value is explicitly supplied.
        await connection.execute(
            """
            UPDATE orders
            SET status = $2,
                failed_step = $3,
                error = $4,
                attempts = COALESCE($5, attempts),
                updated_at = NOW()
            WHERE id = $1
            """,
            order_id,
            new_status,
            failed_step,
            error,
            attempts,
        )

        # Read the persisted attempt count for event history.
        current_attempt = await connection.fetchval(
            """
            SELECT attempts
            FROM orders
            WHERE id = $1
            """,
            order_id,
        )

        payload = {
            "event_id": str(event_id),
            "order_id": str(order_id),
            "type": "order.updated",
            "status": new_status,
            "step": step,
            "attempt": current_attempt,
            "error": error,
            "not_before": None,
            "ts": now.isoformat(),
            "sku": sku,
            "quantity": quantity,
        }

        await connection.execute(
            """
            INSERT INTO order_events (
                id,
                order_id,
                type,
                payload
            )
            VALUES ($1, $2, 'order.updated', $3::json)
            """,
            event_id,
            order_id,
            json.dumps(payload),
        )

        await self.insert_outbox(
            connection,
            event_id,
            "order.updated",
            order_id,
            payload,
        )

        logger.info(
            "Order %s transitioned to %s | retry_attempt=%s",
            order_id,
            new_status,
            current_attempt,
        )


        # -----------------------------------------------------
        # Durable retry scheduling
        # -----------------------------------------------------

    async def schedule_retry(
        self,
        connection,
        order,
        step: str,
        current_attempt: int,
        error_code: str,
    ):

        next_attempt = current_attempt + 1

        delay = calculate_backoff(
            next_attempt,
            base_seconds=BACKOFF_BASE,
            max_seconds=BACKOFF_MAX,
        )

        not_before = (
            datetime.now(timezone.utc)
            + timedelta(seconds=delay)
        )

        retry_event_id = uuid4()

        retry_payload = {
            "event_id": str(retry_event_id),
            "order_id": str(order["id"]),
            "type": "order.retry",
            "status": "retrying",
            "failed_step": step,
            "attempt": next_attempt,
            "resume_status": order["status"],
            "sku": order["sku"],
            "quantity": order["quantity"],
            "error": error_code,
            "not_before": not_before.isoformat(),
            "ts": datetime.now(timezone.utc).isoformat(),
        }

        # The retry record and status transition are committed
        # together in the caller's database transaction.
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
            next_attempt,
            not_before,
            json.dumps(retry_payload),
        )

        await self.transition(
            connection,
            order["id"],
            order["sku"],
            order["quantity"],
            "retrying",
            step,
            error=error_code,
            failed_step=step,
            attempts=next_attempt,
        )

        WORKER_RETRIES_SCHEDULED.labels(step=step).inc()

        logger.warning(
            "Retry scheduled | order=%s step=%s "
            "attempt=%s delay=%ss due=%s",
            order["id"],
            step,
            next_attempt,
            delay,
            not_before.isoformat(),
        )

        return "retry_scheduled"

    # -----------------------------------------------------
    # Saga compensation
    # -----------------------------------------------------

    async def compensate(
        self,
        connection,
        order,
        failed_step: str,
    ):

        order_id = order["id"]
        sku = order["sku"]
        quantity = order["quantity"]

        # Carrier allocation and shipping failures occur
        # after inventory has already been reserved.
        if failed_step in {
            "allocate_carrier",
            "ship_order",
        }:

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
                sku,
                quantity,
            )

            if released is None:
                raise RuntimeError(
                    f"Inventory compensation failed for {order_id}"
                )

            logger.info(
                "Inventory reservation compensated for %s",
                order_id,
            )

        # Shipping failure may leave a carrier allocation.
        if failed_step == "ship_order":

            allocation = await connection.fetchrow(
                """
                SELECT id, carrier_code
                FROM carrier_allocations
                WHERE order_id = $1
                  AND status IN ('allocated', 'shipped')
                FOR UPDATE
                """,
                order_id,
            )

            if allocation is not None:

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
                        "Carrier compensation failed"
                    )

                await connection.execute(
                    """
                    UPDATE carrier_allocations
                    SET status = 'released'
                    WHERE id = $1
                    """,
                    allocation["id"],
                )

                await connection.execute(
                    """
                    UPDATE shipments
                    SET status = 'cancelled'
                    WHERE order_id = $1
                      AND status = 'shipped'
                    """,
                    order_id,
                )

                logger.info(
                    "Carrier allocation compensated for %s",
                    order_id,
                )

    # -----------------------------------------------------
    # Retry exhaustion and DLQ
    # -----------------------------------------------------

    async def exhaust_retries(
        self,
        connection,
        order,
        step: str,
        attempt: int,
        error_code: str,
    ):

        await self.compensate(
            connection,
            order,
            step,
        )

        await self.transition(
            connection,
            order["id"],
            order["sku"],
            order["quantity"],
            "dlq",
            step,
            error=error_code,
            failed_step=step,
            attempts=attempt,
        )

        dlq_event_id = uuid4()

        dlq_payload = {
            "event_id": str(dlq_event_id),
            "order_id": str(order["id"]),
            "type": "order.dlq",
            "status": "dlq",
            "failed_step": step,
            "attempt": attempt,
            "error": error_code,
            "sku": order["sku"],
            "quantity": order["quantity"],
            "ts": datetime.now(timezone.utc).isoformat(),
        }

        # Use the outbox for durable DLQ publication as well.
        await self.insert_outbox(
            connection,
            dlq_event_id,
            "order.dlq",
            order["id"],
            dlq_payload,
        )

        logger.error(
            "Retry attempts exhausted | order=%s step=%s attempt=%s",
            order["id"],
            step,
            attempt,
        )

        return "dlq"

    async def handle_injected_failure(
        self,
        connection,
        order,
        step: str,
        attempt: int,
        error_code: str,
    ):

        policy = classify_failure(error_code)

        if policy.retryable and attempt < MAX_ATTEMPTS:

            return await self.schedule_retry(
                connection,
                order,
                step,
                attempt,
                error_code,
            )

        return await self.exhaust_retries(
            connection,
            order,
            step,
            attempt,
            error_code,
        )

    # -----------------------------------------------------
    # Inventory reservation
    # -----------------------------------------------------

    async def reserve_inventory(
        self,
        connection,
        order,
        attempt: int,
    ):

        self.inject_failure(
            order["id"],
            "reserve_inventory",
            attempt,
        )

        sku = order["sku"]
        quantity = order["quantity"]

        inventory = await connection.fetchrow(
            """
            SELECT sku, available, reserved
            FROM inventory
            WHERE sku = $1
            FOR UPDATE
            """,
            sku,
        )

        if inventory is None or inventory["available"] < quantity:

            await self.transition(
                connection,
                order["id"],
                sku,
                quantity,
                "cancelled",
                "reserve_inventory",
                error="out_of_stock",
                failed_step="reserve_inventory",
            )

            return "cancelled"

        await connection.execute(
            """
            UPDATE inventory
            SET available = available - $2,
                reserved = reserved + $2,
                updated_at = NOW()
            WHERE sku = $1
            """,
            sku,
            quantity,
        )

        await self.transition(
            connection,
            order["id"],
            sku,
            quantity,
            "inventory_reserved",
            "reserve_inventory",
        )

        return "inventory_reserved"

    # -----------------------------------------------------
    # Carrier allocation
    # -----------------------------------------------------

    async def allocate_carrier(
        self,
        connection,
        order,
        attempt: int,
    ):

        self.inject_failure(
            order["id"],
            "allocate_carrier",
            attempt,
        )

        carrier = await connection.fetchrow(
            """
            SELECT code, name
            FROM carriers
            WHERE active = TRUE
              AND allocated < capacity
            ORDER BY allocated ASC, code ASC
            LIMIT 1
            FOR UPDATE
            """
        )

        if carrier is None:

            # No carrier capacity is a permanent business failure
            # in this simulation. Release the reserved inventory.
            await self.compensate(
                connection,
                order,
                "allocate_carrier",
            )

            await self.transition(
                connection,
                order["id"],
                order["sku"],
                order["quantity"],
                "failed",
                "allocate_carrier",
                error="no_carrier_available",
                failed_step="allocate_carrier",
            )

            return "failed"

        allocation_id = uuid4()

        await connection.execute(
            """
            UPDATE carriers
            SET allocated = allocated + 1
            WHERE code = $1
            """,
            carrier["code"],
        )

        await connection.execute(
            """
            INSERT INTO carrier_allocations (
                id, order_id, carrier_code, status
            )
            VALUES ($1, $2, $3, 'allocated')
            """,
            allocation_id,
            order["id"],
            carrier["code"],
        )

        await self.transition(
            connection,
            order["id"],
            order["sku"],
            order["quantity"],
            "carrier_allocated",
            "allocate_carrier",
        )

        logger.info(
            "Carrier %s allocated to order %s",
            carrier["code"],
            order["id"],
        )

        return "carrier_allocated"

    # -----------------------------------------------------
    # Shipment creation
    # -----------------------------------------------------

    async def ship_order(
        self,
        connection,
        order,
        attempt: int,
    ):

        self.inject_failure(
            order["id"],
            "ship_order",
            attempt,
        )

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
            raise PoisonMessage(
                "Carrier allocation missing before shipping"
            )

        shipment_id = uuid4()
        tracking_number = f"DEMO-{uuid4().hex[:12].upper()}"

        await connection.execute(
            """
            INSERT INTO shipments (
                id, order_id, tracking_number, status
            )
            VALUES ($1, $2, $3, 'shipped')
            """,
            shipment_id,
            order["id"],
            tracking_number,
        )

        await connection.execute(
            """
            UPDATE carrier_allocations
            SET status = 'shipped'
            WHERE id = $1
            """,
            allocation["id"],
        )

        await self.transition(
            connection,
            order["id"],
            order["sku"],
            order["quantity"],
            "shipped",
            "ship_order",
        )

        logger.info(
            "Shipment created | order=%s tracking=%s",
            order["id"],
            tracking_number,
        )

        return "shipped"

    # -----------------------------------------------------
    # Fulfillment completion
    # -----------------------------------------------------

    async def complete_order(self, connection, order):

        allocation = await connection.fetchrow(
            """
            SELECT id, carrier_code
            FROM carrier_allocations
            WHERE order_id = $1
              AND status = 'shipped'
            FOR UPDATE
            """,
            order["id"],
        )

        shipment = await connection.fetchrow(
            """
            SELECT id
            FROM shipments
            WHERE order_id = $1
              AND status = 'shipped'
            FOR UPDATE
            """,
            order["id"],
        )

        if allocation is None or shipment is None:
            raise PoisonMessage(
                "Shipment or carrier allocation missing"
            )

        released = await connection.fetchval(
            """
            UPDATE inventory
            SET reserved = reserved - $2,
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
                "Inventory reservation accounting inconsistent"
            )

        carrier_result = await connection.execute(
            """
            UPDATE carriers
            SET allocated = allocated - 1
            WHERE code = $1
              AND allocated > 0
            """,
            allocation["carrier_code"],
        )

        if carrier_result != "UPDATE 1":
            raise RuntimeError(
                "Carrier capacity accounting inconsistent"
            )

        await connection.execute(
            """
            UPDATE carrier_allocations
            SET status = 'fulfilled'
            WHERE id = $1
            """,
            allocation["id"],
        )

        await connection.execute(
            """
            UPDATE shipments
            SET status = 'fulfilled'
            WHERE id = $1
            """,
            shipment["id"],
        )

        await self.transition(
            connection,
            order["id"],
            order["sku"],
            order["quantity"],
            "fulfilled",
            "complete_order",
        )

        return "fulfilled"

    # -----------------------------------------------------
    # Saga step dispatcher
    # -----------------------------------------------------

    async def execute_step(
        self,
        connection,
        order,
        step: str,
        attempt: int,
    ):

        try:

            if step == "reserve_inventory":
                return await self.reserve_inventory(
                    connection, order, attempt
                )

            if step == "allocate_carrier":
                return await self.allocate_carrier(
                    connection, order, attempt
                )

            if step == "ship_order":
                return await self.ship_order(
                    connection, order, attempt
                )

            if step == "complete_order":
                return await self.complete_order(
                    connection, order
                )

            raise PoisonMessage(f"Unknown saga step: {step}")

        except InjectedFailure as exc:

            logger.warning(
                "Injected failure | order=%s step=%s code=%s attempt=%s",
                order["id"],
                step,
                exc.error_code,
                attempt,
            )

            return await self.handle_injected_failure(
                connection,
                order,
                step,
                attempt,
                exc.error_code,
            )

    # -----------------------------------------------------
    # Idempotent event processing
    # -----------------------------------------------------

    async def process_event(self, payload: dict):

        event_id = UUID(payload["event_id"])
        order_id = UUID(payload["order_id"])

        async with self.pool.acquire() as connection:

            async with connection.transaction():

                inserted = await connection.fetchval(
                    """
                    INSERT INTO processed_events (
                        consumer, event_id
                    )
                    VALUES ($1, $2)
                    ON CONFLICT DO NOTHING
                    RETURNING 1
                    """,
                    CONSUMER_GROUP,
                    event_id,
                )

                if inserted is None:
                    logger.warning(
                        "Duplicate event ignored: %s",
                        event_id,
                    )
                    return "duplicate"

                order = await connection.fetchrow(
                    """
                    SELECT id, sku, quantity, status,
                           failed_step, attempts
                    FROM orders
                    WHERE id = $1
                    FOR UPDATE
                    """,
                    order_id,
                )

                if order is None:
                    raise PoisonMessage(
                        f"Order not found: {order_id}"
                    )

                if (
                    order["sku"] != payload["sku"]
                    or order["quantity"] != payload["quantity"]
                ):
                    raise PoisonMessage(
                        "Event does not match stored order"
                    )

                event_type = payload["type"]

                # New order: begin the saga.
                if event_type == "order.created":

                    if order["status"] != "created":
                        return "stale_event"

                    return await self.execute_step(
                        connection,
                        order,
                        "reserve_inventory",
                        0,
                    )

                # State transition events advance the saga.
                if event_type == "order.updated":

                    event_status = payload.get("status")

                    if order["status"] != event_status:
                        return "stale_event"

                    steps = {
                        "inventory_reserved": "allocate_carrier",
                        "carrier_allocated": "ship_order",
                        "shipped": "complete_order",
                    }

                    step = steps.get(event_status)

                    if step is None:
                        return "no_action_required"

                    return await self.execute_step(
                        connection,
                        order,
                        step,
                        0,
                    )

                # Retry events resume the exact failed step.
                if event_type == "order.retry":

                    step = payload["failed_step"]
                    attempt = payload["attempt"]

                    if order["status"] != "retrying":
                        return "stale_retry"

                    if order["failed_step"] != step:
                        return "stale_retry"

                    if order["attempts"] != attempt:
                        return "stale_retry"

                    return await self.execute_step(
                        connection,
                        order,
                        step,
                        attempt,
                    )

                raise PoisonMessage("Unsupported event")

    # -----------------------------------------------------
    # Poison-message DLQ
    # -----------------------------------------------------

    async def send_to_dlq(self, message, error):

        dlq_payload = {
            "original_topic": message.topic,
            "original_partition": message.partition,
            "original_offset": message.offset,
            "error": str(error),
            "raw_payload": message.value.decode(
                "utf-8",
                errors="replace",
            ),
            "ts": datetime.now(timezone.utc).isoformat(),
        }

        await self.producer.send_and_wait(
            "order.dlq",
            key=message.key,
            value=json.dumps(dlq_payload).encode("utf-8"),
        )

        WORKER_DLQ_MESSAGES.labels(
            source_topic=message.topic,
        ).inc()

        logger.error(
            "Poison message sent to DLQ | topic=%s partition=%s offset=%s",
            message.topic,
            message.partition,
            message.offset,
        )

    # -----------------------------------------------------
    # Kafka offset handling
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

        WORKER_REDELIVERIES.labels(
            topic=message.topic,
        ).inc()

        await asyncio.sleep(2)

    # -----------------------------------------------------
    # Main consumer loop
    # -----------------------------------------------------

    async def run(self):

        try:
            await self.start()

            logger.info(
                "Listening for created, updated and retry events"
            )

            while True:

                message = await self.consumer.getone()
                processing_started = perf_counter()

                try:

                    try:
                        payload = self.validate_message(
                            message.value
                        )

                        result = await self.process_event(payload)

                    except PoisonMessage as exc:

                        WORKER_PROCESSING_ERRORS.labels(
                            topic=message.topic,
                            error_type="poison_message",
                        ).inc()

                        try:
                            await self.send_to_dlq(message, exc)
                            result = "sent_to_dlq"

                        except Exception as dlq_exc:
                            WORKER_PROCESSING_ERRORS.labels(
                                topic=message.topic,
                                error_type="dlq_publish_error",
                            ).inc()

                            logger.exception(
                                "DLQ publication failed"
                            )

                            await self.retry_message(message)
                            continue

                    except Exception as exc:

                        WORKER_PROCESSING_ERRORS.labels(
                            topic=message.topic,
                            error_type=type(exc).__name__,
                        ).inc()

                        logger.exception(
                            "Transient processing failure; "
                            "original Kafka message will be retried"
                        )

                        await self.retry_message(message)
                        continue

                    # Commit only after successful DB processing
                    # or successful DLQ publication.
                    await self.commit_message(message)

                    WORKER_EVENTS_PROCESSED.labels(
                        topic=message.topic,
                    ).inc()

                    logger.info(
                        "Processed | topic=%s partition=%s "
                        "offset=%s result=%s",
                        message.topic,
                        message.partition,
                        message.offset,
                        result,
                    )

                finally:
                    WORKER_PROCESSING_DURATION.labels(
                        topic=message.topic,
                    ).observe(
                        perf_counter() - processing_started
                    )

        finally:
            await self.close()


async def main():

    worker = FulfillmentWorker()
    await worker.run()


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        logger.info("Worker interrupted")
