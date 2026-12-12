from __future__ import annotations

import asyncio
import json
import math
import os
import platform
import re
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
import httpx

ROOT = Path(__file__).resolve().parent
ENV_FILE = ROOT / ".env"
RESULTS_DIR = ROOT / "benchmark-results"
RUNTIME_LOG_DIR = Path(tempfile.gettempdir()) / "agentic-order-orchestrator-benchmark-logs"
API_BASE = "http://127.0.0.1:8000"
WORKER_METRICS_URL = "http://127.0.0.1:9101/metrics"
SKU = "LAPTOP-001"
TERMINAL = {"fulfilled", "failed", "cancelled", "dlq"}
README_START = "<!-- FINAL_BENCHMARK_RESULTS_START -->"
README_END = "<!-- FINAL_BENCHMARK_RESULTS_END -->"
WORKER_PATTERN = r"(?i)services[\\/]worker[\\/]main\.py"
RELAY_PATTERN = r"(?i)services[\\/]outbox-relay[\\/]main\.py"
SCHEDULER_PATTERN = r"(?i)services[\\/]retry-scheduler[\\/]main\.py"
API_PATTERN = r"(?i)uvicorn app\.main:app"


class BenchmarkError(RuntimeError):
    pass


def run_command(args: list[str], *, timeout: int = 60, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        args,
        cwd=ROOT,
        text=True,
        capture_output=True,
        timeout=timeout,
        encoding="utf-8",
        errors="replace",
    )
    if check and result.returncode != 0:
        raise BenchmarkError(
            f"Command failed ({result.returncode}): {' '.join(args)}\n"
            f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    return result


def read_env_file() -> dict[str, str]:
    values: dict[str, str] = {}
    if not ENV_FILE.exists():
        raise BenchmarkError(".env was not found in the project root.")
    for raw in ENV_FILE.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def get_database_url(env_values: dict[str, str]) -> str:
    url = env_values.get("DATABASE_URL")
    if not url:
        raise BenchmarkError("DATABASE_URL is missing from .env.")
    return url.replace("postgresql+asyncpg://", "postgresql://", 1)


def powershell_json(command: str) -> Any:
    result = run_command(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", command],
        timeout=30,
    )
    output = result.stdout.strip()
    if not output:
        return None
    return json.loads(output)


def machine_specs() -> dict[str, Any]:
    ps = r"""
$cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
$cs = Get-CimInstance Win32_ComputerSystem
$gpu = Get-CimInstance Win32_VideoController | Select-Object -ExpandProperty Name
[PSCustomObject]@{
  cpu = $cpu.Name
  physical_cores = $cpu.NumberOfCores
  logical_processors = $cpu.NumberOfLogicalProcessors
  ram_gb = [math]::Round($cs.TotalPhysicalMemory / 1GB, 2)
  gpu = @($gpu)
} | ConvertTo-Json -Compress
"""
    try:
        hw = powershell_json(ps) or {}
    except Exception as exc:
        hw = {"collection_error": str(exc)}
    return {
        "os": platform.platform(),
        "python": sys.version.split()[0],
        "python_executable": sys.executable,
        **hw,
    }


def docker_stats() -> dict[str, Any]:
    result = run_command(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}"],
        timeout=30,
        check=False,
    )
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    return {"returncode": result.returncode, "containers": lines, "error": result.stderr.strip() or None}


def docker_compose_ps() -> str:
    result = run_command(["docker", "compose", "ps"], timeout=60, check=False)
    return result.stdout.strip() or result.stderr.strip()


def tcp_open(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(1.0)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def wait_for_port(port: int, expected: bool, timeout: float = 45.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if tcp_open(port) == expected:
            return True
        time.sleep(0.5)
    return tcp_open(port) == expected


def process_roots(pattern: str) -> list[dict[str, Any]]:
    ps = rf"""
$all = @(Get-CimInstance Win32_Process)
$matchedProcesses = @($all | Where-Object {{ $_.CommandLine -and $_.CommandLine -match '{pattern}' }})
$ids = @($matchedProcesses | ForEach-Object {{ [int]$_.ProcessId }})
$roots = @($matchedProcesses | Where-Object {{ $ids -notcontains [int]$_.ParentProcessId }})
if ($roots.Count -eq 0) {{ '[]' }} else {{
  $roots | Select-Object @{{Name='ProcessId';Expression={{[int]$_.ProcessId}}}}, @{{Name='ParentProcessId';Expression={{[int]$_.ParentProcessId}}}}, CommandLine | ConvertTo-Json -Compress
}}
"""
    data = powershell_json(ps)
    if data is None:
        return []
    return data if isinstance(data, list) else [data]


def stop_process_tree(pid: int) -> None:
    run_command(["taskkill.exe", "/PID", str(pid), "/T", "/F"], timeout=30, check=False)


def start_background(args: list[str], cwd: Path, log_name: str, env: dict[str, str] | None = None) -> subprocess.Popen:
    log_path = RUNTIME_LOG_DIR / log_name
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(log_path, "ab", buffering=0)
    flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(subprocess, "DETACHED_PROCESS", 0)
    try:
        proc = subprocess.Popen(
            args,
            cwd=str(cwd),
            env=env or os.environ.copy(),
            stdin=subprocess.DEVNULL,
            stdout=handle,
            stderr=subprocess.STDOUT,
            creationflags=flags,
        )
    finally:
        handle.close()
    return proc


def ensure_api() -> subprocess.Popen | None:
    if tcp_open(8000):
        roots = process_roots(API_PATTERN)
        if len(roots) > 1:
            raise BenchmarkError(f"Multiple Order API process trees detected: {roots}")
        return None
    proc = start_background(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"],
        ROOT / "services" / "order-api",
        "order-api.log",
    )
    if not wait_for_port(8000, True, 60):
        raise BenchmarkError(f"Could not start Order API. Check {RUNTIME_LOG_DIR / 'order-api.log'}")
    return proc


def ensure_relay() -> subprocess.Popen | None:
    roots = process_roots(RELAY_PATTERN)
    if len(roots) > 1:
        raise BenchmarkError(f"Multiple Outbox Relay process trees detected: {roots}")
    if len(roots) == 1:
        return None
    proc = start_background(
        [sys.executable, "services/outbox-relay/main.py"],
        ROOT,
        "outbox-relay.log",
    )
    time.sleep(3)
    if len(process_roots(RELAY_PATTERN)) != 1:
        raise BenchmarkError(f"Could not confirm a single Outbox Relay process. Check {RUNTIME_LOG_DIR / 'outbox-relay.log'}")
    return proc


def ensure_worker(env: dict[str, str] | None = None) -> subprocess.Popen | None:
    roots = process_roots(WORKER_PATTERN)
    if len(roots) > 1:
        raise BenchmarkError(f"Multiple Fulfillment Worker process trees detected: {roots}")
    if tcp_open(9101):
        if len(roots) != 1:
            raise BenchmarkError("Worker metrics port is open, but exactly one Worker process tree could not be identified.")
        return None
    if len(roots) == 1:
        if not wait_for_port(9101, True, 45):
            raise BenchmarkError("Worker process exists but metrics port 9101 did not become ready.")
        return None
    proc = start_background(
        [sys.executable, "services/worker/main.py"],
        ROOT,
        "fulfillment-worker.log",
        env=env,
    )
    if not wait_for_port(9101, True, 60):
        raise BenchmarkError(f"Could not start Fulfillment Worker. Check {RUNTIME_LOG_DIR / 'fulfillment-worker.log'}")
    return proc


def ensure_scheduler(env: dict[str, str] | None = None) -> tuple[subprocess.Popen | None, bool]:
    roots = process_roots(SCHEDULER_PATTERN)
    if len(roots) > 1:
        raise BenchmarkError(f"Multiple Retry Scheduler process trees detected: {roots}")
    if roots:
        return None, False
    proc = start_background(
        [sys.executable, "services/retry-scheduler/main.py"],
        ROOT,
        "retry-scheduler.log",
        env=env,
    )
    time.sleep(3)
    if len(process_roots(SCHEDULER_PATTERN)) != 1:
        raise BenchmarkError("Could not confirm Retry Scheduler startup; inspect the temporary runtime logs.")
    return proc, True


def scrape_metrics() -> dict[str, float]:
    try:
        response = httpx.get(WORKER_METRICS_URL, timeout=5)
        response.raise_for_status()
    except Exception as exc:
        return {"_scrape_error": 1.0}
    totals: dict[str, float] = {}
    wanted = (
        "fulfillment_worker_events_processed_total",
        "fulfillment_worker_processing_errors_total",
        "fulfillment_worker_retries_scheduled_total",
        "fulfillment_worker_dlq_messages_total",
        "fulfillment_worker_redeliveries_total",
        "fulfillment_worker_up",
    )
    for line in response.text.splitlines():
        if not line or line.startswith("#"):
            continue
        name = line.split("{", 1)[0].split(" ", 1)[0]
        if name not in wanted:
            continue
        try:
            value = float(line.rsplit(" ", 1)[1])
        except (ValueError, IndexError):
            continue
        totals[name] = totals.get(name, 0.0) + value
    return totals


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil((p / 100.0) * len(ordered)) - 1)
    return ordered[index]


def summarize_run(name: str, rate: float, duration: int, requested_count: int, accepted: list[dict[str, Any]], submit_errors: list[dict[str, Any]], rows: list[asyncpg.Record], wall: float, schedule_elapsed: float, metrics_before: dict[str, float], metrics_after: dict[str, float]) -> dict[str, Any]:
    by_id = {str(row["id"]): row for row in rows}
    statuses: Counter[str] = Counter()
    latencies: list[float] = []
    successful_latencies: list[float] = []
    attempts_total = 0
    attempts_orders = 0
    completed = 0
    fulfilled = 0
    for item in accepted:
        order_id = item.get("id")
        if not order_id:
            statuses[item.get("status", "submit_error")] += 1
            continue
        row = by_id.get(order_id)
        if row is None:
            statuses["not_found_or_timeout"] += 1
            continue
        status = row["status"]
        statuses[status] += 1
        if status in TERMINAL:
            completed += 1
            latency = max(0.0, (row["updated_at"] - row["created_at"]).total_seconds())
            latencies.append(latency)
            if status == "fulfilled":
                fulfilled += 1
                successful_latencies.append(latency)
        attempts = int(row["attempts"] or 0)
        attempts_total += attempts
        if attempts > 0:
            attempts_orders += 1
    accepted_count = len(accepted)
    total_requested = requested_count
    api_errors = len(submit_errors)
    for error in submit_errors:
        statuses[error.get("status", "submit_error")] += 1
    success_pct = fulfilled / total_requested * 100 if total_requested else 0.0
    delta_metrics = {
        key: round(metrics_after.get(key, 0.0) - metrics_before.get(key, 0.0), 3)
        for key in set(metrics_before) | set(metrics_after)
        if not key.startswith("_")
    }
    return {
        "name": name,
        "target_arrival_rate_per_second": rate,
        "scheduled_duration_seconds": duration,
        "actual_submission_window_seconds": round(schedule_elapsed, 3),
        "actual_accepted_arrival_rate_per_second": round(accepted_count / schedule_elapsed, 3) if schedule_elapsed else 0,
        "requested": total_requested,
        "submitted": total_requested,
        "accepted_by_api": accepted_count,
        "api_submission_errors": api_errors,
        "terminal_status_counts": dict(statuses),
        "terminal_orders": completed,
        "fulfilled": fulfilled,
        "fulfillment_success_percent": round(success_pct, 2),
        "end_to_end_wall_time_seconds": round(wall, 3),
        "fulfilled_orders_per_minute_including_drain": round(fulfilled / wall * 60, 2) if wall else 0,
        "db_latency_seconds": {
            "mean_all_terminal": round(statistics.mean(latencies), 3) if latencies else None,
            "p50_all_terminal": round(percentile(latencies, 50), 3) if latencies else None,
            "p95_all_terminal": round(percentile(latencies, 95), 3) if latencies else None,
            "p99_all_terminal": round(percentile(latencies, 99), 3) if latencies else None,
            "mean_fulfilled": round(statistics.mean(successful_latencies), 3) if successful_latencies else None,
            "p50_fulfilled": round(percentile(successful_latencies, 50), 3) if successful_latencies else None,
            "p95_fulfilled": round(percentile(successful_latencies, 95), 3) if successful_latencies else None,
            "p99_fulfilled": round(percentile(successful_latencies, 99), 3) if successful_latencies else None,
        },
        "orders_with_retry_scheduled_attempts": attempts_orders,
        "total_retry_attempts_scheduled_in_order_rows": attempts_total,
        "worker_metric_deltas": delta_metrics,
        "polling_method": "Direct PostgreSQL status and created_at/updated_at timestamps; no HTTP polling latency included.",
    }


async def run_rate_test(
    name: str,
    rate: float,
    duration: int,
    drain_timeout: int,
    client: httpx.AsyncClient,
    db: asyncpg.Pool,
) -> dict[str, Any]:
    requested = int(rate * duration)
    if requested < 1:
        raise BenchmarkError(f"Invalid workload size for {name}.")
    metrics_before = scrape_metrics()
    semaphore = asyncio.Semaphore(100)
    accepted: list[dict[str, Any]] = []
    submit_errors: list[dict[str, Any]] = []

    async def submit_one(index: int) -> None:
        async with semaphore:
            began = time.perf_counter()
            try:
                response = await client.post("/orders", json={"sku": SKU, "quantity": 1})
                elapsed_ms = (time.perf_counter() - began) * 1000
                if response.status_code not in (200, 201, 202):
                    submit_errors.append({"status": f"http_{response.status_code}", "accept_ms": elapsed_ms})
                    return
                body = response.json()
                accepted.append({
                    "id": str(body["id"]),
                    "status": str(body.get("status", "created")),
                    "accept_ms": elapsed_ms,
                })
            except Exception as exc:
                submit_errors.append({"status": "submit_error", "error": repr(exc)})

    start = time.perf_counter()
    loop = asyncio.get_running_loop()
    tasks: list[asyncio.Task] = []
    for index in range(requested):
        due = start + index / rate
        delay = due - time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)
        tasks.append(asyncio.create_task(submit_one(index)))
    await asyncio.gather(*tasks)
    submission_finished = time.perf_counter()
    schedule_elapsed = submission_finished - start

    ids = [UUID(item["id"]) for item in accepted]
    rows: list[asyncpg.Record] = []
    deadline = time.monotonic() + drain_timeout
    while ids and time.monotonic() < deadline:
        async with db.acquire() as conn:
            rows = await conn.fetch(
                """SELECT id, status, attempts, failed_step, error, created_at, updated_at
                   FROM orders WHERE id = ANY($1::uuid[])""",
                ids,
            )
        if len(rows) == len(ids) and all(row["status"] in TERMINAL for row in rows):
            break
        await asyncio.sleep(0.5)
    wall = time.perf_counter() - start
    metrics_after = scrape_metrics()
    result = summarize_run(name, rate, duration, requested, accepted, submit_errors, rows, wall, schedule_elapsed, metrics_before, metrics_after)
    result["submission_errors"] = submit_errors
    result["_order_ids"] = [item["id"] for item in accepted]
    result["incomplete_order_ids"] = [
        item["id"] for item in accepted
        if item["id"] not in {str(row["id"]) for row in rows if row["status"] in TERMINAL}
    ]
    result["api_accept_latency_ms"] = {
        "p50": round(percentile([x["accept_ms"] for x in accepted], 50), 2) if accepted else None,
        "p95": round(percentile([x["accept_ms"] for x in accepted], 95), 2) if accepted else None,
        "p99": round(percentile([x["accept_ms"] for x in accepted], 99), 2) if accepted else None,
    }
    return result


async def database_preflight(pool: asyncpg.Pool, required_stock: int) -> dict[str, Any]:
    async with pool.acquire() as conn:
        version = await conn.fetchval("SELECT version()")
        active = await conn.fetchval(
            "SELECT COUNT(*) FROM orders WHERE status <> ALL($1::text[])",
            list(TERMINAL),
        )
        inventory = await conn.fetchrow(
            "SELECT sku, available, reserved FROM inventory WHERE sku=$1 FOR UPDATE",
            SKU,
        )
        if inventory is None:
            raise BenchmarkError(f"SKU {SKU} does not exist in inventory.")
        scheduled_retries = await conn.fetchval(
            "SELECT COUNT(*) FROM retry_jobs WHERE status='scheduled'"
        )
        pending_outbox = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL"
        )
        carrier_capacity = await conn.fetchval(
            "SELECT COALESCE(SUM(capacity - allocated), 0) FROM carriers WHERE active=TRUE"
        )
        if active:
            raise BenchmarkError(f"There are {active} non-terminal existing orders. Let them finish before benchmarking.")
        if int(inventory["reserved"]) != 0:
            raise BenchmarkError(f"Inventory currently has {inventory['reserved']} reserved units. Resolve them before benchmarking.")
        if scheduled_retries:
            raise BenchmarkError(f"There are {scheduled_retries} scheduled retry jobs already in the database. Let the Retry Scheduler drain them before benchmarking.")
        if pending_outbox:
            raise BenchmarkError(f"There are {pending_outbox} unpublished outbox records. Let the Outbox Relay drain them before benchmarking.")
        if int(carrier_capacity or 0) < 1:
            raise BenchmarkError("No active carrier capacity is available.")
        await conn.execute(
            "UPDATE inventory SET available=GREATEST(available, $2), updated_at=NOW() WHERE sku=$1",
            SKU,
            required_stock,
        )
        new_inventory = await conn.fetchrow(
            "SELECT sku, available, reserved FROM inventory WHERE sku=$1",
            SKU,
        )
        db_size = await conn.fetchval("SELECT pg_size_pretty(pg_database_size(current_database()))")
    return {
        "postgres_version": version,
        "database_size": db_size,
        "existing_active_orders": int(active),
        "existing_scheduled_retry_jobs": int(scheduled_retries),
        "existing_unpublished_outbox_records": int(pending_outbox),
        "carrier_free_capacity_at_preflight": int(carrier_capacity),
        "inventory_after_local_test_stock_preparation": dict(new_inventory),
    }


async def failure_database_summary(pool: asyncpg.Pool, order_ids: list[UUID]) -> dict[str, Any]:
    if not order_ids:
        return {"error": "No failure-campaign orders were accepted."}
    async with pool.acquire() as conn:
        order_rows = await conn.fetch(
            "SELECT status, COUNT(*) AS count, SUM(attempts) AS attempts FROM orders WHERE id=ANY($1::uuid[]) GROUP BY status ORDER BY status",
            order_ids,
        )
        retry_rows = await conn.fetch(
            "SELECT failed_step, status, COUNT(*) AS count FROM retry_jobs WHERE order_id=ANY($1::uuid[]) GROUP BY failed_step, status ORDER BY failed_step, status",
            order_ids,
        )
        affected = await conn.fetchval(
            "SELECT COUNT(*) FROM orders WHERE id=ANY($1::uuid[]) AND attempts > 0",
            order_ids,
        )
        recovered = await conn.fetchval(
            "SELECT COUNT(*) FROM orders WHERE id=ANY($1::uuid[]) AND attempts > 0 AND status='fulfilled'",
            order_ids,
        )
        dlq = await conn.fetchval(
            "SELECT COUNT(*) FROM orders WHERE id=ANY($1::uuid[]) AND status='dlq'",
            order_ids,
        )
        reserved = await conn.fetchval(
            "SELECT reserved FROM inventory WHERE sku=$1",
            SKU,
        )
        allocation_rows = await conn.fetch(
            "SELECT status, COUNT(*) AS count FROM carrier_allocations WHERE order_id=ANY($1::uuid[]) GROUP BY status ORDER BY status",
            order_ids,
        )
        shipment_rows = await conn.fetch(
            "SELECT status, COUNT(*) AS count FROM shipments WHERE order_id=ANY($1::uuid[]) GROUP BY status ORDER BY status",
            order_ids,
        )
        failed_step_rows = await conn.fetch(
            "SELECT failed_step, status, COUNT(*) AS count FROM orders WHERE id=ANY($1::uuid[]) GROUP BY failed_step, status ORDER BY failed_step, status",
            order_ids,
        )
        pending = await conn.fetchval(
            "SELECT COUNT(*) FROM orders WHERE id=ANY($1::uuid[]) AND status <> ALL($2::text[])",
            order_ids,
            list(TERMINAL),
        )
    return {
        "orders_by_terminal_status": [dict(row) for row in order_rows],
        "retry_jobs_by_step_and_status": [dict(row) for row in retry_rows],
        "orders_with_at_least_one_retry_scheduled": int(affected),
        "orders_fulfilled_after_retry_was_scheduled": int(recovered),
        "retry_recovery_rate_percent_among_retry_affected_orders": round(int(recovered) / int(affected) * 100, 2) if affected else None,
        "orders_in_dead_letter_queue": int(dlq),
        "orders_by_failed_step_and_terminal_status": [dict(row) for row in failed_step_rows],
        "carrier_allocations_by_status": [dict(row) for row in allocation_rows],
        "shipments_by_status": [dict(row) for row in shipment_rows],
        "pending_orders_after_drain": int(pending),
        "inventory_reserved_after_failure_campaign": int(reserved or 0),
        "retry_semantics_note": "The orders.attempts field records retry scheduling attempts. A fulfilled order with attempts > 0 is counted as fulfilled after a retry was scheduled; no claim is made about individual retry execution without corroborating terminal order state.",
    }


def worker_metrics_total(metrics: dict[str, float], name: str) -> float:
    return float(metrics.get(name, 0.0))


def run_worker_failure_campaign_start(env: dict[str, str]) -> subprocess.Popen:
    roots = process_roots(WORKER_PATTERN)
    if len(roots) != 1:
        raise BenchmarkError(f"Cannot safely restart Worker: expected one process tree, found {len(roots)} ({roots}).")
    pid = int(roots[0]["ProcessId"])
    stop_process_tree(pid)
    if not wait_for_port(9101, False, 30):
        raise BenchmarkError("Worker metrics port 9101 did not close after stopping the current worker.")
    proc = start_background(
        [sys.executable, "services/worker/main.py"], ROOT,
        "failure-injection-worker.log", env=env,
    )
    if not wait_for_port(9101, True, 60):
        raise BenchmarkError("Failure-injection Worker did not start; inspect the temporary runtime log.")
    return proc


def stop_worker_safely() -> None:
    roots = process_roots(WORKER_PATTERN)
    if len(roots) == 1:
        stop_process_tree(int(roots[0]["ProcessId"]))
        wait_for_port(9101, False, 30)
    elif len(roots) > 1:
        raise BenchmarkError(f"Refusing to kill multiple Worker process trees: {roots}")


def restore_normal_worker(base_env: dict[str, str]) -> None:
    stop_worker_safely()
    proc = start_background(
        [sys.executable, "services/worker/main.py"], ROOT,
        "restored-normal-worker.log", env=base_env,
    )
    if not wait_for_port(9101, True, 60):
        raise BenchmarkError("Could not restore the normal Fulfillment Worker; inspect the temporary runtime log.")


def start_worker_with_config(env: dict[str, str], log_name: str) -> subprocess.Popen:
    roots = process_roots(WORKER_PATTERN)
    if len(roots) > 1:
        raise BenchmarkError(f"Refusing to restart multiple Worker process trees: {roots}")
    if len(roots) == 1:
        stop_process_tree(int(roots[0]["ProcessId"]))
        if not wait_for_port(9101, False, 30):
            raise BenchmarkError("Worker metrics port did not close during controlled restart.")
    elif tcp_open(9101):
        raise BenchmarkError("Worker port is open but its process tree cannot be identified; refusing to restart it.")
    try:
        proc = start_background([sys.executable, "services/worker/main.py"], ROOT, log_name, env=env)
        if not wait_for_port(9101, True, 60):
            raise BenchmarkError(f"Worker did not start. Inspect {RUNTIME_LOG_DIR / log_name}.")
        return proc
    except Exception:
        # Do not leave the user's normal worker stopped if the controlled restart fails.
        roots = process_roots(WORKER_PATTERN)
        if not roots and not tcp_open(9101):
            normal_env = worker_env_from_dotenv(read_env_file())
            start_background([sys.executable, "services/worker/main.py"], ROOT,
                             "recovered-normal-worker.log", env=normal_env)
            wait_for_port(9101, True, 60)
        raise


def worker_env_from_dotenv(env_values: dict[str, str], overrides: dict[str, str] | None = None) -> dict[str, str]:
    env = os.environ.copy()
    keys = (
        "DATABASE_URL", "KAFKA_BOOTSTRAP", "WORKER_METRICS_PORT", "WORKER_METRICS_HOST",
        "FAIL_RATE_INVENTORY", "FAIL_RATE_CARRIER", "FAIL_RATE_SHIPPING",
        "FAILURE_SEED", "MAX_ATTEMPTS", "BACKOFF_BASE_SECONDS", "BACKOFF_MAX_SECONDS",
    )
    for key in keys:
        if key in env_values:
            env[key] = env_values[key]
        else:
            env.pop(key, None)
    if overrides:
        env.update(overrides)
    return env


def start_retry_scheduler_if_needed(env: dict[str, str]) -> tuple[subprocess.Popen | None, bool]:
    return ensure_scheduler(env)


def render_report_markdown(report: dict[str, Any]) -> str:
    hw = report["machine"]
    lines = [
        "# Local Order Orchestrator Benchmark Report",
        "",
        f"**Run date (UTC):** {report['timestamp_utc']}",
        "",
        "## Test environment",
        f"- OS: {hw.get('os', 'unknown')}",
        f"- CPU: {hw.get('cpu', 'unknown')}",
        f"- Cores / logical processors: {hw.get('physical_cores', 'unknown')} / {hw.get('logical_processors', 'unknown')}",
        f"- RAM: {hw.get('ram_gb', 'unknown')} GB",
        f"- GPU: {', '.join(hw.get('gpu', [])) if isinstance(hw.get('gpu'), list) else hw.get('gpu', 'unknown')}",
        f"- Python: {hw.get('python', 'unknown')}",
        f"- Database: {report['database_preflight'].get('database_size', 'unknown')}",
        "",
        "## Automated tests",
        f"- Pytest exit code: {report['automated_test_suite']['returncode']}",
        f"- Result: `{report['automated_test_suite']['stdout']}`",
        "",
        "## Baseline sustained-arrival tests",
        "",
        "The load generator schedules order-creation requests at a fixed target arrival rate. It does not wait for one order to finish before submitting the next. Completion is checked directly in PostgreSQL; latency is calculated from the database `created_at` and terminal `updated_at` timestamps.",
        "",
        "| Run | Target arrival | Submitted | Fulfilled | Success | Full batch duration | Fulfilled/min incl. drain | Mean DB latency | P95 DB latency | P99 DB latency |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for item in report["baseline_runs"]:
        lat = item["db_latency_seconds"]
        lines.append(
            f"| {item['name']} | {item['target_arrival_rate_per_second']:.1f}/s | {item['requested']} | {item['fulfilled']} | {item['fulfillment_success_percent']:.1f}% | {item['end_to_end_wall_time_seconds']:.1f}s | {item['fulfilled_orders_per_minute_including_drain']:.1f} | {lat['mean_fulfilled'] if lat['mean_fulfilled'] is not None else 'n/a'}s | {lat['p95_fulfilled'] if lat['p95_fulfilled'] is not None else 'n/a'}s | {lat['p99_fulfilled'] if lat['p99_fulfilled'] is not None else 'n/a'}s |"
        )
    lines += ["", "## Controlled failure-injection test", ""]
    failure = report.get("failure_campaign")
    if failure and "summary" in failure:
        summary = failure["summary"]
        lines += [
            f"- Orders submitted: {summary.get('submitted', 'n/a')}",
            f"- Terminal status counts: `{json.dumps(summary.get('terminal_status_counts', {}), sort_keys=True)}`",
            f"- Orders with at least one retry scheduled: {failure['database_outcome'].get('orders_with_at_least_one_retry_scheduled', 'n/a')}",
            f"- Fulfilled after retry was scheduled: {failure['database_outcome'].get('orders_fulfilled_after_retry_was_scheduled', 'n/a')}",
            f"- Retry recovery rate among retry-affected orders: {failure['database_outcome'].get('retry_recovery_rate_percent_among_retry_affected_orders', 'n/a')}%",
            f"- DLQ orders: {failure['database_outcome'].get('orders_in_dead_letter_queue', 'n/a')}",
            f"- Carrier allocation states: `{json.dumps(failure['database_outcome'].get('carrier_allocations_by_status', []), sort_keys=True)}`",
            f"- Shipment states: `{json.dumps(failure['database_outcome'].get('shipments_by_status', []), sort_keys=True)}`",
            f"- Reserved inventory after drain: {failure['database_outcome'].get('inventory_reserved_after_failure_campaign', 'n/a')}",
            "- Injected failure rates: 20% independently configured for inventory reservation, carrier allocation and shipping, with the configured retry limit and backoff from `.env`.",
        ]
    else:
        lines.append(f"Failure campaign not completed: {failure.get('error', 'not run') if failure else 'not run'}")
    lines += [
        "",
        "## Measurement notes and limitations",
        "",
        "- These are local prototype measurements on the machine described above, not production capacity claims.",
        "- Baseline runs use zero configured failure-injection rates. The failure campaign is reported separately and must not be mixed with baseline throughput.",
        "- Throughput is calculated as fulfilled orders divided by full elapsed time from the first scheduled request until the batch drains, including the drain period.",
        "- Latency uses PostgreSQL order creation and final state-transition timestamps, not client polling detection time.",
        "- A short local benchmark is not a substitute for multi-hour soak tests, multi-node deployment tests, or independently repeated runs on production-like infrastructure.",
        "- Docker resource snapshots are included in the JSON artifact.",
        "",
        f"**Artifacts:** `{report['json_artifact']}` and `{report['markdown_artifact']}`",
        "",
    ]
    return "\n".join(lines)


def update_readme(section: str) -> None:
    readme = ROOT / "README.md"
    text = readme.read_text(encoding="utf-8") if readme.exists() else "# Agentic Supply Chain Order Orchestrator\n"
    block = f"{README_START}\n\n{section.strip()}\n\n{README_END}"
    if README_START in text and README_END in text:
        before, rest = text.split(README_START, 1)
        _, after = rest.split(README_END, 1)
        text = before.rstrip() + "\n\n" + block + after
    else:
        text = text.rstrip() + "\n\n" + block + "\n"
    readme.write_text(text, encoding="utf-8", newline="\n")


def preflight_github() -> None:
    branch = run_command(["git", "branch", "--show-current"]).stdout.strip()
    if branch != "main":
        raise BenchmarkError(f"Expected Git branch 'main', found '{branch}'.")
    remote = run_command(["git", "remote", "get-url", "origin"]).stdout.strip()
    if "Pali912/Agentic-order-orchestrator" not in remote:
        raise BenchmarkError(f"Unexpected origin remote: {remote}. Refusing to publish elsewhere.")
    staged = run_command(["git", "diff", "--cached", "--name-only"], check=False).stdout.strip()
    if staged:
        raise BenchmarkError("Git has already-staged changes. Commit or unstage them before running this final publisher.")
    tracked_changes = run_command(["git", "diff", "--name-only"], check=False).stdout.strip().splitlines()
    if tracked_changes:
        raise BenchmarkError(f"Tracked working-tree changes exist before benchmark: {tracked_changes}. Commit or stash first.")


def git_publish(files: list[Path]) -> str:
    branch = run_command(["git", "branch", "--show-current"]).stdout.strip()
    if branch != "main":
        raise BenchmarkError(f"Expected Git branch 'main', found '{branch}'. Switch to main before running this script.")
    remote = run_command(["git", "remote", "get-url", "origin"]).stdout.strip()
    if "Pali912/Agentic-order-orchestrator" not in remote:
        raise BenchmarkError(f"Unexpected origin remote: {remote}. Refusing to push benchmark results to this remote.")
    staged = run_command(["git", "diff", "--cached", "--name-only"], check=False).stdout.strip()
    if staged:
        raise BenchmarkError("There are already staged Git changes. Commit or unstage them before running; the script will not mix unrelated staged files into its commit.")
    tracked_changes = run_command(["git", "diff", "--name-only"], check=False).stdout.strip().splitlines()
    allowed_tracked = {"README.md"}
    unrelated = [name for name in tracked_changes if name not in allowed_tracked]
    if unrelated:
        raise BenchmarkError(f"Uncommitted tracked changes exist outside README.md: {unrelated}. Commit or stash them first.")
    stage_paths = [str(path.relative_to(ROOT)).replace("\\", "/") for path in files]
    run_command(["git", "add", *stage_paths], timeout=60)
    run_command(["git", "diff", "--cached", "--check"], timeout=30)
    staged_now = run_command(["git", "diff", "--cached", "--name-only"]).stdout.strip().splitlines()
    if not staged_now:
        raise BenchmarkError("No benchmark changes were staged; refusing to create an empty commit.")
    run_command(["git", "commit", "-m", "Add reproducible local performance and retry benchmarks"], timeout=120)
    run_command(["git", "push", "origin", "main"], timeout=180)
    commit = run_command(["git", "rev-parse", "--short", "HEAD"]).stdout.strip()
    return commit


async def run_all_benchmarks(env_values: dict[str, str], pool: asyncpg.Pool) -> tuple[list[dict[str, Any]], dict[str, Any], list[UUID]]:
    async with httpx.AsyncClient(
        base_url=API_BASE,
        timeout=httpx.Timeout(20.0),
        limits=httpx.Limits(max_connections=150, max_keepalive_connections=100),
    ) as client:
        health = (await client.get("/healthz")).json()
        ready = (await client.get("/readyz")).json()
        if health.get("status") != "ok" or ready.get("status") != "ready":
            raise BenchmarkError(f"API preflight failed: health={health}, readiness={ready}")

        baseline_runs: list[dict[str, Any]] = []
        all_ids: list[UUID] = []
        plans = [
            ("warmup_discarded", 5.0, 4, 20),
            ("sustained_5_rps", 5.0, 60, 300),
            ("sustained_8_rps_trial_1", 8.0, 60, 480),
            ("sustained_8_rps_trial_2", 8.0, 60, 480),
        ]
        for name, rate, duration, expected in plans:
            print(f"\n[BASELINE] {name}: target {rate:g} orders/s for {duration}s ({expected} orders)")
            result = await run_rate_test(name, rate, duration, 300, client, pool)
            if result["submitted"] != expected:
                print(f"WARNING: expected {expected} submitted, observed {result['submitted']}")
            result.pop("_order_ids", None)
            if name != "warmup_discarded":
                baseline_runs.append(result)
            print(json.dumps({k: v for k, v in result.items() if k not in {"submission_errors", "incomplete_order_ids"}}, indent=2))
        return baseline_runs, {"health": health, "readiness": ready}, all_ids


async def run_failure_campaign(pool: asyncpg.Pool, env_values: dict[str, str]) -> dict[str, Any]:
    retry_scheduler_proc: subprocess.Popen | None = None
    started_scheduler = False
    worker_failure_proc: subprocess.Popen | None = None
    worker_was_stopped = False
    failure_result: dict[str, Any] = {"status": "not_run"}
    failure_env = worker_env_from_dotenv(env_values, {
        "FAIL_RATE_INVENTORY": "0.20",
        "FAIL_RATE_CARRIER": "0.20",
        "FAIL_RATE_SHIPPING": "0.20",
        "FAILURE_SEED": env_values.get("FAILURE_SEED", "42"),
    })
    try:
        retry_scheduler_proc, started_scheduler = start_retry_scheduler_if_needed(worker_env_from_dotenv(env_values))
        worker_roots = process_roots(WORKER_PATTERN)
        if len(worker_roots) != 1:
            raise BenchmarkError(f"Cannot safely run failure injection: expected one Worker process tree, found {len(worker_roots)}.")
        stop_process_tree(int(worker_roots[0]["ProcessId"]))
        if not wait_for_port(9101, False, 30):
            raise BenchmarkError("Worker did not stop cleanly before failure injection.")
        worker_was_stopped = True
        worker_failure_proc = start_background(
            [sys.executable, "services/worker/main.py"], ROOT,
            "failure-injection-worker.log", env=failure_env,
        )
        if not wait_for_port(9101, True, 60):
            raise BenchmarkError("Failure-injection Worker did not start; inspect the temporary runtime log.")
        await asyncio.sleep(3)
        metrics_before = scrape_metrics()
        async with httpx.AsyncClient(
            base_url=API_BASE,
            timeout=httpx.Timeout(20.0),
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=60),
        ) as client:
            print("\n[FAILURE CAMPAIGN] 100 orders at 2 orders/s; 20% deterministic failure rate per saga step")
            run = await run_rate_test("failure_injection_20pct_each_step", 2.0, 50, 360, client, pool)
        ids = [UUID(order_id) for order_id in run.pop("_order_ids", [])]
        outcome = await failure_database_summary(pool, ids)
        metrics_after = scrape_metrics()
        failure_result = {
            "status": "completed_with_timeouts" if run.get("incomplete_order_ids") else "completed",
            "summary": run,
            "database_outcome": outcome,
            "worker_metric_deltas": {
                key: round(metrics_after.get(key, 0.0) - metrics_before.get(key, 0.0), 3)
                for key in set(metrics_before) | set(metrics_after)
                if not key.startswith("_")
            },
            "failure_rates": {
                "inventory": 0.20,
                "carrier": 0.20,
                "shipping": 0.20,
                "seed": env_values.get("FAILURE_SEED", "42"),
            },
        }
    except Exception as exc:
        failure_result = {"status": "failed_or_skipped", "error": str(exc)}
    finally:
        try:
            if worker_was_stopped:
                roots = process_roots(WORKER_PATTERN)
                if len(roots) == 1:
                    stop_process_tree(int(roots[0]["ProcessId"]))
                    wait_for_port(9101, False, 30)
                elif len(roots) > 1:
                    raise BenchmarkError(f"Multiple Worker process trees found during cleanup: {roots}")
                restore_env = worker_env_from_dotenv(env_values)
                start_background(
                    [sys.executable, "services/worker/main.py"], ROOT,
                    "restored-normal-worker.log", env=restore_env,
                )
                if not wait_for_port(9101, True, 60):
                    failure_result["worker_restore_error"] = "Normal Worker did not restore on port 9101; inspect the temporary runtime log."
        except Exception as restore_exc:
            failure_result["worker_restore_error"] = str(restore_exc)
        if started_scheduler:
            try:
                roots = process_roots(SCHEDULER_PATTERN)
                if len(roots) == 1:
                    stop_process_tree(int(roots[0]["ProcessId"]))
            except Exception as scheduler_exc:
                failure_result["scheduler_cleanup_warning"] = str(scheduler_exc)
    return failure_result


def main() -> int:
    if os.name != "nt":
        print("This final runner is designed for the project's Windows PowerShell/Docker Desktop setup.")
        return 2
    if not (ROOT / "docker-compose.yml").exists() or not ENV_FILE.exists():
        print("Run this file from the project root, beside docker-compose.yml and .env.")
        return 2
    if sys.prefix == sys.base_prefix:
        print(r"Please run with the project virtual environment: .\.venv\Scripts\python.exe run_final_benchmarks.py")
        return 2
    env_values = read_env_file()
    db_url = get_database_url(env_values)
    baseline_rates = {
        "FAIL_RATE_INVENTORY": float(env_values.get("FAIL_RATE_INVENTORY", "0")),
        "FAIL_RATE_CARRIER": float(env_values.get("FAIL_RATE_CARRIER", "0")),
        "FAIL_RATE_SHIPPING": float(env_values.get("FAIL_RATE_SHIPPING", "0")),
    }
    if any(value != 0 for value in baseline_rates.values()):
        print(f"Baseline failure rates must be zero. Found: {baseline_rates}")
        return 2

    try:
        preflight_github()
    except Exception as exc:
        print("GitHub publishing preflight failed:", exc)
        return 2
    RESULTS_DIR.mkdir(exist_ok=True)
    total_planned = 20 + 300 + 480 + 480 + 100
    stock_floor = total_planned + 500

    print("=" * 72)
    print("FINAL LOCAL BENCHMARK + RETRY VALIDATION + GITHUB PUBLISH")
    print("=" * 72)
    print(f"Planned orders: {total_planned} (including warm-up and failure campaign)")
    print("Baseline arrival tests: 5 orders/s for 60s; 8 orders/s for 60s, twice")
    print("Failure campaign: 100 orders, 20% deterministic injection at each saga step")
    print("Inventory prep: local LAPTOP-001 stock will be raised to at least", stock_floor)
    print("Results and README changes will be committed and pushed to origin/main.")
    confirmation = input("Type RUN to continue. Anything else exits without changing the database: ").strip()
    if confirmation != "RUN":
        print("Cancelled. No benchmark was run and no database changes were made.")
        return 0

    try:
        print("\n[1/9] Starting Docker Compose infrastructure...")
        run_command(["docker", "compose", "up", "-d"], timeout=240)
        if (ROOT / "docker-compose.monitoring.yml").exists():
            run_command([
                "docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.monitoring.yml",
                "up", "-d", "prometheus", "grafana",
            ], timeout=180, check=False)

        print("Waiting for PostgreSQL, Kafka and Elasticsearch ports...")
        for port in (5432, 9092, 9200):
            if not wait_for_port(port, True, 180):
                raise BenchmarkError(f"Infrastructure port {port} did not become ready after docker compose up.")

        print("[2/9] Ensuring API, Outbox Relay and Fulfillment Worker are running once...")
        ensure_api()
        ensure_relay()
        ensure_worker()
        with httpx.Client(timeout=10) as client:
            health = client.get(f"{API_BASE}/healthz")
            health.raise_for_status()
            ready = client.get(f"{API_BASE}/readyz")
            ready.raise_for_status()
        if not tcp_open(9101):
            raise BenchmarkError("Fulfillment Worker metrics endpoint is not reachable on port 9101.")

        print("[3/9] Running the automated test suite...")
        pytest_result = run_command([sys.executable, "-m", "pytest", "-q"], timeout=300, check=False)
        pytest_record = {
            "returncode": pytest_result.returncode,
            "stdout": pytest_result.stdout.strip(),
            "stderr": pytest_result.stderr.strip(),
        }
        if pytest_result.returncode != 0:
            raise BenchmarkError(
                f"Automated tests failed; benchmark aborted.\n"
                f"{pytest_record['stdout']}\n{pytest_record['stderr']}"
            )

        print("[4/9] Capturing machine and Docker environment...")
        machine = machine_specs()
        docker_before = docker_stats()
        compose_status = docker_compose_ps()

        print("[5/9] Preparing local test inventory and checking database state...")
        async def full_run() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
            pool = await asyncpg.create_pool(db_url, min_size=1, max_size=8, command_timeout=30)
            try:
                db_preflight = await database_preflight(pool, stock_floor)
                print(json.dumps(db_preflight, indent=2, default=str))
                print("Restarting the worker with explicit zero-failure baseline settings...")
                start_worker_with_config(worker_env_from_dotenv(env_values, {
                    "FAIL_RATE_INVENTORY": "0.0",
                    "FAIL_RATE_CARRIER": "0.0",
                    "FAIL_RATE_SHIPPING": "0.0",
                }), "baseline-worker.log")
                print("[6/9] Running warm-up and sustained baseline arrival-rate tests...")
                baseline, api_state, _ = await run_all_benchmarks(env_values, pool)
                print("[7/9] Running controlled retry/failure-injection campaign...")
                failure = await run_failure_campaign(pool, env_values)
                return {
                    "baseline_runs": baseline,
                    "api_state": api_state,
                    "database_preflight": db_preflight,
                    "failure_campaign": failure,
                }, await pool.fetch("SELECT sku, available, reserved FROM inventory WHERE sku=$1", SKU), await pool.fetch("SELECT status, COUNT(*) AS count FROM orders GROUP BY status ORDER BY status")
            finally:
                await pool.close()

        results, inventory_after, order_status_totals = asyncio.run(full_run())
        print("[8/9] Capturing final environment and generating report...")
        docker_after = docker_stats()
        metrics_after = scrape_metrics()
        timestamp = datetime.now(timezone.utc)
        stamp = timestamp.strftime("%Y%m%dT%H%M%SZ")
        json_path = RESULTS_DIR / f"final_benchmark_{stamp}.json"
        md_path = RESULTS_DIR / f"final_benchmark_{stamp}.md"
        report: dict[str, Any] = {
            "timestamp_utc": timestamp.isoformat(),
            "automated_test_suite": pytest_record,
            "repository": "https://github.com/Pali912/Agentic-order-orchestrator",
            "git_commit_before_benchmark": run_command(["git", "rev-parse", "--short", "HEAD"], check=False).stdout.strip() or None,
            "machine": machine,
            "docker_compose_status_before": compose_status,
            "docker_stats_before": docker_before,
            "docker_stats_after": docker_after,
            "database_preflight": results["database_preflight"],
            "baseline_failure_injection_rates": baseline_rates,
            "baseline_runs": results["baseline_runs"],
            "failure_campaign": results["failure_campaign"],
            "inventory_after": [dict(row) for row in inventory_after],
            "database_order_status_totals_after_all_tests": [dict(row) for row in order_status_totals],
            "worker_metrics_after": metrics_after,
            "measurement_definition": {
                "arrival_model": "Open-loop fixed arrival schedule; each POST is scheduled independently at the target rate.",
                "latency": "PostgreSQL updated_at minus created_at for the final terminal order state.",
                "throughput": "Fulfilled orders divided by batch wall time from the first scheduled submission until the batch drains.",
                "baseline": "Zero failure injection; failure-injection campaign reported separately.",
                "percentiles": "Nearest-rank P50/P95/P99.",
            },
        }
        report["json_artifact"] = json_path.relative_to(ROOT).as_posix()
        report["markdown_artifact"] = md_path.relative_to(ROOT).as_posix()
        section = render_report_markdown(report)
        json_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        md_path.write_text(section, encoding="utf-8")
        update_readme(section)

        print("[9/9] Publishing only benchmark script, report files and README to GitHub...")
        script_path = ROOT / Path(__file__).name
        commit = git_publish([script_path, ROOT / "README.md", json_path, md_path])
        print("\n" + "=" * 72)
        print("FINAL BENCHMARK COMPLETED AND PUSHED TO GITHUB")
        print("=" * 72)
        print("Commit:", commit)
        print("Repository: https://github.com/Pali912/Agentic-order-orchestrator")
        print("Report:", report["markdown_artifact"])
        print("JSON:", report["json_artifact"])
        print("README updated and pushed.")
        print("\nBaseline summary:")
        for run in report["baseline_runs"]:
            print(
                f"{run['name']}: submitted={run['submitted']}, fulfilled={run['fulfilled']}, "
                f"success={run['fulfillment_success_percent']}%, "
                f"throughput={run['fulfilled_orders_per_minute_including_drain']} fulfilled/min, "
                f"DB P95={run['db_latency_seconds']['p95_fulfilled']}s"
            )
        print("Failure campaign:", report["failure_campaign"].get("status"))
        if report["failure_campaign"].get("database_outcome"):
            print(json.dumps(report["failure_campaign"]["database_outcome"], indent=2))
        if report["failure_campaign"].get("worker_restore_error"):
            print("WARNING: normal Worker restoration needs attention:", report["failure_campaign"]["worker_restore_error"])
        else:
            print("The normal zero-failure Fulfillment Worker is running again.")
        print(f"Runtime logs: {RUNTIME_LOG_DIR}")
        return 0
    except Exception as exc:
        print("\nBENCHMARK STOPPED:", exc)
        print("No successful GitHub publication is claimed. Check local Git status if the failure happened during commit or push.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
