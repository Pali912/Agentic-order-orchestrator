
import pytest

from failure_policy import (
    calculate_backoff,
    classify_failure,
    should_inject_failure,
)


def test_inventory_timeout_is_retryable():
    policy = classify_failure("inventory_timeout")
    assert policy.retryable is True


def test_carrier_error_is_retryable():
    policy = classify_failure("carrier_api_5xx")
    assert policy.retryable is True


def test_out_of_stock_is_not_retryable():
    policy = classify_failure("out_of_stock")
    assert policy.retryable is False


def test_unknown_failure_is_not_retryable():
    policy = classify_failure("unknown_error")
    assert policy.retryable is False


def test_exponential_backoff():
    assert calculate_backoff(1) == 5
    assert calculate_backoff(2) == 10
    assert calculate_backoff(3) == 20
    assert calculate_backoff(4) == 40
    assert calculate_backoff(5) == 60
    assert calculate_backoff(6) == 60


def test_backoff_rejects_invalid_attempt():
    with pytest.raises(ValueError):
        calculate_backoff(0)


def test_failure_injection_is_deterministic():
    first = should_inject_failure(
        42, 0.5, "order-123", "inventory", 1
    )

    second = should_inject_failure(
        42, 0.5, "order-123", "inventory", 1
    )

    assert first == second


def test_failure_injection_disabled():
    assert should_inject_failure(
        42, 0.0, "order-123", "inventory", 1
    ) is False


def test_failure_injection_always_enabled():
    assert should_inject_failure(
        42, 1.0, "order-123", "inventory", 1
    ) is True


def test_invalid_failure_rate():
    with pytest.raises(ValueError):
        should_inject_failure(
            42, 1.5, "order-123", "inventory", 1
        )
