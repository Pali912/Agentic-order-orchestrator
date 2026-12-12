from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    JSON,
    String,
    Text,
    Uuid,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class Approval(Base):
    __tablename__ = "approvals"

    id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
        default=uuid4,
    )

    order_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("orders.id", ondelete="RESTRICT"),
        nullable=False,
    )

    # Action requested by the agent.
    action: Mapped[str] = mapped_column(
        String(40),
        nullable=False,
    )

    # pending -> approved/rejected -> executing -> executed/failed
    status: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        default="pending",
    )

    requested_by: Mapped[str] = mapped_column(
        String(120),
        nullable=False,
        default="triage-agent",
    )

    # Unique key prevents duplicate approval requests.
    idempotency_key: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        unique=True,
    )

    request_payload: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    # Human decision information.
    decided_by: Mapped[str | None] = mapped_column(
        String(120),
        nullable=True,
    )

    decision_reason: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    decided_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    executed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    execution_result: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    execution_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    __table_args__ = (
        CheckConstraint(
            "action IN ('retry_order', 'cancel_order')",
            name="ck_approvals_action",
        ),
        CheckConstraint(
            "status IN "
            "('pending', 'approved', 'rejected', "
            "'executing', 'executed', 'failed', 'expired')",
            name="ck_approvals_status",
        ),
        Index(
            "ix_approvals_order_status_created",
            "order_id",
            "status",
            "created_at",
        ),
    )