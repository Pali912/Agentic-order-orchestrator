
import asyncio
import logging
import os

from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

import httpx

from dotenv import load_dotenv
from mcp.server import MCPServer


# =========================================================
# CONFIGURATION
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

API_BASE_URL = os.getenv(
    "ORDER_API_URL",
    "http://127.0.0.1:8000",
).rstrip("/")

API_TIMEOUT = float(
    os.getenv("API_TIMEOUT", "15")
)

MCP_HOST = os.getenv(
    "MCP_HOST",
    "127.0.0.1",
)

MCP_PORT = int(
    os.getenv("MCP_PORT", "8010")
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("order-mcp-server")


# =========================================================
# MCP SERVER
# =========================================================

mcp = MCPServer(
    "Agentic Order Orchestrator",
    log_level="INFO",
)


# =========================================================
# API HELPER
# =========================================================

async def api_get(
    path: str,
    params: dict | None = None,
):
    """
    Communicate with the existing FastAPI service.

    MCP does not access PostgreSQL directly.
    The Order API remains the source of truth.
    """

    url = f"{API_BASE_URL}{path}"

    try:

        async with httpx.AsyncClient(
            timeout=API_TIMEOUT
        ) as client:

            response = await client.get(
                url,
                params=params,
            )

            if response.status_code == 404:
                return None

            response.raise_for_status()

            return response.json()

    except httpx.TimeoutException as exc:

        logger.error("Order API timed out: %s", url)

        raise RuntimeError(
            "Order API request timed out"
        ) from exc

    except httpx.RequestError as exc:

        logger.exception("Order API connection failed")

        raise RuntimeError(
            "Unable to connect to Order API"
        ) from exc

    except httpx.HTTPStatusError as exc:

        logger.error(
            "Order API returned HTTP %s",
            exc.response.status_code,
        )

        raise RuntimeError(
            f"Order API returned HTTP {exc.response.status_code}"
        ) from exc

async def api_post(
    path: str,
    payload: dict,
) -> dict:
    """
    Send a POST request to the Order API.

    The Order API remains responsible for validation,
    persistence and approval state management.
    """

    url = f"{API_BASE_URL}{path}"

    try:
        async with httpx.AsyncClient(
            timeout=API_TIMEOUT
        ) as client:

            response = await client.post(
                url,
                json=payload,
            )

            response.raise_for_status()

            return response.json()

    except httpx.TimeoutException as exc:
        logger.error("Order API timed out: %s", url)
        raise RuntimeError(
            "Order API request timed out"
        ) from exc

    except httpx.RequestError as exc:
        logger.exception("Order API connection failed")
        raise RuntimeError(
            "Unable to connect to Order API"
        ) from exc

    except httpx.HTTPStatusError as exc:
        try:
            body = exc.response.json()
            detail = body.get("detail", body)
        except ValueError:
            detail = exc.response.text

        logger.error(
            "Order API returned HTTP %s: %s",
            exc.response.status_code,
            detail,
        )

        raise RuntimeError(
            f"Order API returned HTTP {exc.response.status_code}: {detail}"
        ) from exc

# =========================================================
# APPROVAL REQUEST HELPER
# =========================================================

MCP_REQUESTED_BY = os.getenv(
    "MCP_REQUESTED_BY",
    "triage-agent",
)


async def request_order_approval(
    order_id: str,
    action: str,
    reason: str,
    idempotency_key: str,
) -> dict:
    """
    Create a pending approval request.

    This helper never executes an order action.
    Execution requires a separate human approval.
    """

    # Validate order UUID.
    try:
        validated_id = UUID(order_id)
    except ValueError as exc:
        raise ValueError("Invalid order UUID") from exc

    # Validate reason.
    if not reason or not reason.strip():
        raise ValueError("A reason is required")

    reason = reason.strip()

    if len(reason) > 2000:
        raise ValueError("Reason cannot exceed 2000 characters")

    # Validate idempotency key.
    if not idempotency_key or not idempotency_key.strip():
        raise ValueError("An idempotency key is required")

    idempotency_key = idempotency_key.strip()

    if not 8 <= len(idempotency_key) <= 128:
        raise ValueError(
            "Idempotency key must contain 8 to 128 characters"
        )

    # Confirm the order exists.
    order = await api_get(
        f"/orders/{validated_id}"
    )

    if order is None:
        return {
            "success": False,
            "message": "Order not found",
            "order_id": str(validated_id),
        }

    order_status = order.get("status")

    # Prevent clearly unsupported actions from becoming
    # unnecessary approval requests.
    if action == "retry_order":
        if order_status != "dlq":
            raise ValueError(
                "retry_order can only be requested for an order "
                "currently in DLQ status"
            )

    elif action == "cancel_order":

        cancellable_statuses = {
            "created",
            "inventory_reserved",
            "carrier_allocated",
            "retrying",
            "dlq",
        }

        if order_status not in cancellable_statuses:
            raise ValueError(
                f"Cannot request automatic cancellation "
                f"for order status '{order_status}'"
            )

        if (
            order_status == "retrying"
            and order.get("failed_step") not in {
                "reserve_inventory",
                "allocate_carrier",
                "ship_order",
            }
        ):
            raise ValueError(
                "Order has an unsupported retry state"
            )

    else:
        raise ValueError("Unsupported approval action")

    request_body = {
        "order_id": str(validated_id),
        "action": action,
        "requested_by": MCP_REQUESTED_BY,
        "idempotency_key": idempotency_key,
        "request_payload": {
            "reason": reason,
            "source": "mcp",
        },
    }

    approval = await api_post(
        "/approvals",
        request_body,
    )

    return {
        "success": True,
        "approval_required": True,
        "message": (
            "Approval request submitted. "
            "No order action has been executed. "
            "A human reviewer must approve the request."
        ),
        "order": {
            "id": str(validated_id),
            "current_status": order_status,
        },
        "approval": approval,
    }


# =========================================================
# TOOL 1: GET ORDER
# =========================================================

@mcp.tool()
async def get_order(order_id: str) -> dict:
    """
    Retrieve an order and its complete event history.

    Use this tool to investigate a particular order,
    inspect its current status and identify failed steps.
    """

    try:
        validated_id = UUID(order_id)

    except ValueError as exc:
        raise ValueError("Invalid order UUID") from exc

    result = await api_get(
        f"/orders/{validated_id}"
    )

    if result is None:

        return {
            "found": False,
            "order_id": order_id,
            "message": "Order not found",
        }

    return {
        "found": True,
        "order": result,
    }


# =========================================================
# TOOL 2: SEARCH ORDERS
# =========================================================

@mcp.tool()
async def search_orders(
    query: str | None = None,
    status: str | None = None,
    sku: str | None = None,
    limit: int = 20,
) -> dict:
    """
    Search orders and their indexed events.

    Supports full-text query, order status and SKU filtering.

    Example:
        query="inventory_timeout"
        status="fulfilled"
        sku="LAPTOP-001"
    """

    valid_statuses = {
        "created",
        "inventory_reserved",
        "carrier_allocated",
        "shipped",
        "fulfilled",
        "retrying",
        "failed",
        "cancelled",
        "dlq",
    }

    if status and status not in valid_statuses:
        raise ValueError("Unsupported order status")

    if not 1 <= limit <= 100:
        raise ValueError("Limit must be between 1 and 100")

    params = {
        "limit": limit,
    }

    if query:
        params["q"] = query

    if status:
        params["status"] = status

    if sku:
        params["sku"] = sku

    result = await api_get(
        "/search",
        params=params,
    )

    return result


# =========================================================
# TOOL 3: LIST FAILURES
# =========================================================

@mcp.tool()
async def list_failures(
    since: str | None = None,
    limit: int = 20,
) -> dict:
    """
    List failed and dead-letter orders.

    Optional since parameter accepts an ISO-8601 timestamp.

    Returns error details, failed steps and retry attempts.
    """

    if not 1 <= limit <= 100:
        raise ValueError("Limit must be between 1 and 100")

    since_dt = None

    if since:

        try:

            since_dt = datetime.fromisoformat(
                since.replace("Z", "+00:00")
            )

            if since_dt.tzinfo is None:
                since_dt = since_dt.replace(
                    tzinfo=timezone.utc
                )

        except ValueError as exc:

            raise ValueError(
                "since must be a valid ISO-8601 timestamp"
            ) from exc

    # Failed and DLQ statuses are queried independently.
    responses = await asyncio.gather(
        api_get(
            "/search",
            params={
                "status": "failed",
                "limit": 100,
            },
        ),
        api_get(
            "/search",
            params={
                "status": "dlq",
                "limit": 100,
            },
        ),
    )

    failures = []

    for response in responses:

        if not response:
            continue

        for item in response.get("items", []):

            if not item.get("error"):
                continue

            if since_dt:

                event_time = datetime.fromisoformat(
                    item["ts"].replace("Z", "+00:00")
                )

                if event_time < since_dt:
                    continue

            failures.append(item)

    failures.sort(
        key=lambda item: item.get("ts", ""),
        reverse=True,
    )

    failures = failures[:limit]

    return {
        "total": len(failures),
        "items": failures,
    }


# =========================================================
# TOOL 4: LIST APPROVALS
# =========================================================

@mcp.tool()
async def list_approvals(
    order_id: str,
    status: str | None = None,
    limit: int = 20,
) -> dict:
    """
    Retrieve human approval requests associated with an order.

    Returns action, approval status, requesting agent,
    human decision maker and execution information.
    """

    try:
        validated_id = UUID(order_id)
    except ValueError as exc:
        raise ValueError("Invalid order UUID") from exc

    if not 1 <= limit <= 100:
        raise ValueError("Limit must be between 1 and 100")

    valid_statuses = {
        "pending",
        "approved",
        "rejected",
        "executing",
        "executed",
        "failed",
        "expired",
    }

    if status and status not in valid_statuses:
        raise ValueError("Unsupported approval status")

    params = {
        "order_id": str(validated_id),
        "limit": limit,
    }

    if status:
        params["status"] = status

    result = await api_get(
        "/approvals",
        params=params,
    )

    return result

# =========================================================
# TOOL 4: RETRY ORDER
# =========================================================

@mcp.tool()
async def retry_order(
    order_id: str,
    reason: str,
    idempotency_key: str,
) -> dict:
    """
    Request human approval to retry an order in DLQ.

    This tool DOES NOT execute the retry.

    A human must approve the generated request through
    the Approval API before the Approval Executor
    schedules the retry.

    Reuse the same idempotency_key when retrying the
    same request after a timeout or uncertain response.
    """

    return await request_order_approval(
        order_id=order_id,
        action="retry_order",
        reason=reason,
        idempotency_key=idempotency_key,
    )



# =========================================================
# TOOL 5: CANCEL ORDER
# =========================================================

@mcp.tool()
async def cancel_order(
    order_id: str,
    reason: str,
    idempotency_key: str,
) -> dict:
    """
    Request human approval to cancel an order.

    This tool DOES NOT execute the cancellation.

    A human must approve the request through the
    Approval API before the Approval Executor performs
    cancellation and saga compensation.

    Reuse the same idempotency_key when retrying the
    same request after a timeout or uncertain response.
    """

    return await request_order_approval(
        order_id=order_id,
        action="cancel_order",
        reason=reason,
        idempotency_key=idempotency_key,
    )

# =========================================================
# ENTRY POINT
# =========================================================


def main():

    logger.info("Starting Agentic Order MCP Server")

    logger.info(
        "Order API: %s",
        API_BASE_URL,
    )

    # MCP manages its own event loop.
    mcp.run(
        transport="streamable-http",
        host=MCP_HOST,
        port=MCP_PORT,
    )


if __name__ == "__main__":

    try:
        main()

    except KeyboardInterrupt:
        logger.info("MCP Server interrupted")
