from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


ApprovalAction = Literal["retry_order", "cancel_order"]

ApprovalStatus = Literal[
    "pending",
    "approved",
    "rejected",
    "executing",
    "executed",
    "failed",
    "expired",
]


class ApprovalCreate(BaseModel):
    order_id: UUID
    action: ApprovalAction

    requested_by: str = Field(
        default="triage-agent",
        min_length=1,
        max_length=120,
    )

    idempotency_key: str = Field(
        min_length=8,
        max_length=128,
    )

    request_payload: dict[str, Any] = Field(
        default_factory=dict,
    )

    expires_at: datetime | None = None


class ApprovalDecision(BaseModel):
    decided_by: str = Field(
        min_length=1,
        max_length=120,
    )

    reason: str | None = Field(
        default=None,
        max_length=2000,
    )


class ApprovalResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    order_id: UUID
    action: ApprovalAction
    status: ApprovalStatus
    requested_by: str
    idempotency_key: str
    request_payload: dict[str, Any]

    decided_by: str | None
    decision_reason: str | None

    created_at: datetime
    decided_at: datetime | None
    expires_at: datetime | None

    executed_at: datetime | None
    execution_result: dict[str, Any] | None
    execution_error: str | None


class ApprovalListResponse(BaseModel):
    items: list[ApprovalResponse]
    total: int
    limit: int
    offset: int