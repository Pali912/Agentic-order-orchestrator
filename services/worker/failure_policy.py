
import hashlib
from dataclasses import dataclass


@dataclass(frozen=True)
class FailurePolicy:
    retryable: bool
    description: str


FAILURE_POLICIES = {
    "inventory_timeout": FailurePolicy(
        retryable=True,
        description="Inventory service timed out",
    ),
    "carrier_api_5xx": FailurePolicy(
        retryable=True,
        description="Carrier service returned a server error",
    ),
    "shipping_api_5xx": FailurePolicy(
        retryable=True,
        description="Shipping service returned a server error",
    ),
    "out_of_stock": FailurePolicy(
        retryable=False,
        description="Insufficient inventory",
    ),
    "invalid_sku": FailurePolicy(
        retryable=False,
        description="Invalid SKU",
    ),
    "invalid_payload": FailurePolicy(
        retryable=False,
        description="Invalid event payload",
    ),
}


def classify_failure(error_code: str) -> FailurePolicy:
    """
    Classify failures using explicit, deterministic policies.
    Unknown failures are not automatically retried.
    """
    return FAILURE_POLICIES.get(
        error_code,
        FailurePolicy(
            retryable=False,
            description="Unclassified permanent failure",
        ),
    )


def calculate_backoff(
    attempt: int,
    base_seconds: int = 5,
    max_seconds: int = 60,
) -> int:
    """
    Exponential backoff with a maximum delay.
    """
    if attempt < 1:
        raise ValueError("Attempt must be at least 1")

    if base_seconds < 1 or max_seconds < 1:
        raise ValueError("Backoff values must be positive")

    return min(
        max_seconds,
        base_seconds * (2 ** (attempt - 1)),
    )


def should_inject_failure(
    seed: int,
    failure_rate: float,
    order_id: str,
    step: str,
    attempt: int = 0,
) -> bool:
    """
    Deterministic failure injection.

    The same order, step, attempt and seed always produce
    the same result, making evaluations reproducible.
    """

    if not 0 <= failure_rate <= 1:
        raise ValueError("Failure rate must be between 0 and 1")

    if attempt < 0:
        raise ValueError("Attempt cannot be negative")

    if failure_rate == 0:
        return False

    if failure_rate == 1:
        return True

    key = f"{seed}:{order_id}:{step}:{attempt}"

    digest = hashlib.sha256(
        key.encode("utf-8")
    ).digest()

    sample = int.from_bytes(
        digest[:8],
        byteorder="big",
    ) / (2**64)

    return sample < failure_rate
