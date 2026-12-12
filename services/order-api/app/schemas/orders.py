
from datetime import datetime
from enum import Enum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class OrderStatus(str, Enum):
    CREATED = "created"
    INVENTORY_RESERVED = "inventory_reserved"
    CARRIER_ALLOCATED = "carrier_allocated"
    SHIPPED = "shipped"
    FULFILLED = "fulfilled"
    RETRYING = "retrying"
    FAILED = "failed"
    CANCELLED = "cancelled"
    DLQ = "dlq"


class OrderCreate(BaseModel):
    sku: str = Field(min_length=1, max_length=100)
    quantity: int = Field(gt=0, le=100000)

    @field_validator("sku")
    @classmethod
    def normalize_sku(cls, value: str) -> str:
        value = value.strip()

        if not value:
            raise ValueError("SKU cannot be empty")

        return value


class OrderEventResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    type: str
    payload: dict[str, Any]
    created_at: datetime


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    sku: str
    quantity: int
    status: OrderStatus
    failed_step: str | None
    error: str | None
    attempts: int
    created_at: datetime
    updated_at: datetime
    events: list[OrderEventResponse] = Field(default_factory=list)
