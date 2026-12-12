
from datetime import datetime, timezone
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from app.db.session import SessionDep
from app.models import Order, OrderEvent, Outbox
from app.schemas.orders import OrderCreate, OrderResponse, OrderStatus


router = APIRouter(prefix="/orders", tags=["Orders"])


@router.post(
    "",
    response_model=OrderResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_order(
    request: OrderCreate,
    db: SessionDep,
):
    now = datetime.now(timezone.utc)

    order_id = uuid4()
    event_id = uuid4()

    event_type = "order.created"

    event_payload = {
        "event_id": str(event_id),
        "order_id": str(order_id),
        "type": event_type,
        "status": "created",
        "step": "create_order",
        "attempt": 0,
        "error": None,
        "not_before": None,
        "ts": now.isoformat(),
        "sku": request.sku,
        "quantity": request.quantity,
    }

    order = Order(
        id=order_id,
        sku=request.sku,
        quantity=request.quantity,
        status="created",
        attempts=0,
        created_at=now,
        updated_at=now,
    )

    event = OrderEvent(
        id=event_id,
        order_id=order_id,
        type=event_type,
        payload=event_payload,
        created_at=now,
    )

    order.events.append(event)

    outbox_event = Outbox(
        event_id=event_id,
        topic="order.created",
        message_key=str(order_id),
        payload=event_payload,
        created_at=now,
    )

    # All three records are persisted atomically.
    async with db.begin():
        db.add(order)
        db.add(outbox_event)

    return OrderResponse.model_validate(order)


@router.get("", response_model=list[OrderResponse])
async def list_orders(
    db: SessionDep,
    status_filter: OrderStatus | None = Query(
        default=None,
        alias="status",
    ),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
):
    query = (
        select(Order)
        .options(selectinload(Order.events))
        .order_by(Order.created_at.desc())
        .limit(limit)
        .offset(offset)
    )

    if status_filter is not None:
        query = query.where(Order.status == status_filter.value)

    result = await db.execute(query)

    return result.scalars().all()


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: UUID,
    db: SessionDep,
):
    query = (
        select(Order)
        .options(selectinload(Order.events))
        .where(Order.id == order_id)
    )

    result = await db.execute(query)
    order = result.scalar_one_or_none()

    if order is None:
        raise HTTPException(
            status_code=404,
            detail="Order not found",
        )

    return order
