from datetime import datetime, timezone
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Query, Response, status
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from app.db.session import SessionDep
from app.models import Approval, Order, Outbox
from app.schemas.approval import (
    ApprovalCreate,
    ApprovalDecision,
    ApprovalListResponse,
    ApprovalResponse,
    ApprovalStatus,
)


router = APIRouter(prefix="/approvals", tags=["Approvals"])


def same_request(existing: Approval, request: ApprovalCreate) -> bool:
    """Check whether an idempotency key is being reused for the same request."""
    return (
        existing.order_id == request.order_id
        and existing.action == request.action
        and existing.requested_by == request.requested_by
        and existing.request_payload == request.request_payload
        and existing.expires_at == request.expires_at
    )


@router.post(
    "",
    response_model=ApprovalResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_approval(
    request: ApprovalCreate,
    db: SessionDep,
    response: Response,
):
    now = datetime.now(timezone.utc)

    if request.expires_at is not None:
        if (
            request.expires_at.tzinfo is None
            or request.expires_at.utcoffset() is None
        ):
            raise HTTPException(
                status_code=422,
                detail="expires_at must include a timezone",
            )

        if request.expires_at <= now:
            raise HTTPException(
                status_code=422,
                detail="expires_at must be in the future",
            )

    # Return an existing request when the same idempotency key
    # is used with exactly the same request data.
    existing = await db.scalar(
        select(Approval).where(
            Approval.idempotency_key == request.idempotency_key
        )
    )

    if existing is not None:
        if not same_request(existing, request):
            raise HTTPException(
                status_code=409,
                detail="Idempotency key was already used for a different request",
            )

        response.status_code = status.HTTP_200_OK
        return existing

    # Confirm that the requested order exists.
    order = await db.scalar(
        select(Order).where(Order.id == request.order_id)
    )

    if order is None:
        raise HTTPException(
            status_code=404,
            detail="Order not found",
        )

    approval = Approval(
        id=uuid4(),
        order_id=request.order_id,
        action=request.action,
        status="pending",
        requested_by=request.requested_by,
        idempotency_key=request.idempotency_key,
        request_payload=request.request_payload,
        expires_at=request.expires_at,
    )

    db.add(approval)

    try:
        await db.commit()
        await db.refresh(approval)

    except IntegrityError:
        await db.rollback()

        # Handle concurrent requests using the same idempotency key.
        existing = await db.scalar(
            select(Approval).where(
                Approval.idempotency_key == request.idempotency_key
            )
        )

        if existing is not None and same_request(existing, request):
            response.status_code = status.HTTP_200_OK
            return existing

        raise HTTPException(
            status_code=409,
            detail="Could not create approval; check the order and idempotency key",
        )

    return approval


@router.get(
    "",
    response_model=ApprovalListResponse,
)
async def list_approvals(
    db: SessionDep,
    status_filter: ApprovalStatus | None = Query(
        default=None,
        alias="status",
    ),
    order_id: UUID | None = None,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
):
    filters = []

    if status_filter is not None:
        filters.append(Approval.status == status_filter)

    if order_id is not None:
        filters.append(Approval.order_id == order_id)

    total = await db.scalar(
        select(func.count())
        .select_from(Approval)
        .where(*filters)
    )

    result = await db.scalars(
        select(Approval)
        .where(*filters)
        .order_by(Approval.created_at.desc())
        .limit(limit)
        .offset(offset)
    )

    return {
        "items": result.all(),
        "total": total or 0,
        "limit": limit,
        "offset": offset,
    }


@router.get(
    "/{approval_id}",
    response_model=ApprovalResponse,
)
async def get_approval(
    approval_id: UUID,
    db: SessionDep,
):
    approval = await db.scalar(
        select(Approval).where(Approval.id == approval_id)
    )

    if approval is None:
        raise HTTPException(
            status_code=404,
            detail="Approval request not found",
        )

    return approval


@router.post(
    "/{approval_id}/approve",
    response_model=ApprovalResponse,
)
async def approve_request(
    approval_id: UUID,
    decision: ApprovalDecision,
    db: SessionDep,
):
    # Lock the approval row so two concurrent decisions
    # cannot both approve the same request.
    approval = await db.scalar(
        select(Approval)
        .where(Approval.id == approval_id)
        .with_for_update()
    )

    if approval is None:
        raise HTTPException(
            status_code=404,
            detail="Approval request not found",
        )

    if approval.status != "pending":
        raise HTTPException(
            status_code=409,
            detail=f"Cannot approve a request with status '{approval.status}'",
        )

    now = datetime.now(timezone.utc)

    if approval.expires_at is not None and approval.expires_at <= now:
        approval.status = "expired"
        await db.commit()

        raise HTTPException(
            status_code=409,
            detail="Approval request has expired",
        )

    approval.status = "approved"
    approval.decided_by = decision.decided_by
    approval.decision_reason = decision.reason
    approval.decided_at = now

    # Publish an execution request through the transactional outbox.
    event_id = uuid4()

    event_payload = {
        "event_id": str(event_id),
        "type": "approval.approved",
        "approval_id": str(approval.id),
        "order_id": str(approval.order_id),
        "action": approval.action,
        "request_payload": approval.request_payload,
        "requested_by": approval.requested_by,
        "approved_by": decision.decided_by,
        "reason": decision.reason,
        "ts": now.isoformat(),
    }

    outbox_event = Outbox(
        event_id=event_id,
        topic="approval.approved",
        message_key=str(approval.order_id),
        payload=event_payload,
        created_at=now,
    )

    db.add(outbox_event)

    # Approval state and execution request are committed atomically.
    await db.commit()
    await db.refresh(approval)

    return approval


@router.post(
    "/{approval_id}/reject",
    response_model=ApprovalResponse,
)
async def reject_request(
    approval_id: UUID,
    decision: ApprovalDecision,
    db: SessionDep,
):
    approval = await db.scalar(
        select(Approval)
        .where(Approval.id == approval_id)
        .with_for_update()
    )

    if approval is None:
        raise HTTPException(
            status_code=404,
            detail="Approval request not found",
        )

    if approval.status != "pending":
        raise HTTPException(
            status_code=409,
            detail=f"Cannot reject a request with status '{approval.status}'",
        )

    now = datetime.now(timezone.utc)

    if approval.expires_at is not None and approval.expires_at <= now:
        approval.status = "expired"
        await db.commit()

        raise HTTPException(
            status_code=409,
            detail="Approval request has expired",
        )

    approval.status = "rejected"
    approval.decided_by = decision.decided_by
    approval.decision_reason = decision.reason
    approval.decided_at = now

    await db.commit()
    await db.refresh(approval)

    return approval