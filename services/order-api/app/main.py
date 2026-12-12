
import logging
from contextlib import asynccontextmanager
from time import perf_counter

from elasticsearch import AsyncElasticsearch
from fastapi import FastAPI, Request

from prometheus_client import Counter, Histogram
from prometheus_client.asgi import make_asgi_app

from app.api.routes import approvals, health, orders, search
from app.core.config import settings
from app.db.session import engine


logger = logging.getLogger("order-api")


# =========================================================
# PROMETHEUS METRICS
# =========================================================

HTTP_REQUESTS = Counter(
    "order_api_http_requests_total",
    "Total HTTP requests processed by the Order API.",
    ["method", "path", "status"],
)

HTTP_REQUEST_DURATION = Histogram(
    "order_api_http_request_duration_seconds",
    "HTTP request processing duration in seconds.",
    ["method", "path"],
)


# =========================================================
# APPLICATION LIFECYCLE
# =========================================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    # Initialize Elasticsearch client.
    elasticsearch = AsyncElasticsearch(
        settings.elasticsearch_url,
        request_timeout=10,
        max_retries=2,
        retry_on_timeout=True,
    )

    app.state.elasticsearch = elasticsearch

    logger.info("Order API started")

    try:
        yield

    finally:

        await elasticsearch.close()
        await engine.dispose()

        logger.info("Order API stopped")


# =========================================================
# FASTAPI APPLICATION
# =========================================================

app = FastAPI(
    title="Agentic Order Orchestrator API",

    description=(
        "Event-driven order fulfillment API "
        "with transactional outbox, saga orchestration "
        "and Elasticsearch-backed search."
    ),

    version="0.2.0",

    lifespan=lifespan,
)


# =========================================================
# HTTP REQUEST METRICS MIDDLEWARE
# =========================================================

@app.middleware("http")
async def collect_http_metrics(
    request: Request,
    call_next,
):

    # Exclude Prometheus scraping requests.
    if request.url.path.startswith("/metrics"):
        return await call_next(request)

    started = perf_counter()
    status_code = "500"

    try:

        response = await call_next(request)

        status_code = str(response.status_code)

        return response

    finally:

        # Use the route template instead of the raw URL.
        # This prevents high-cardinality metric labels.
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")

        HTTP_REQUESTS.labels(
            method=request.method,
            path=path,
            status=status_code,
        ).inc()

        HTTP_REQUEST_DURATION.labels(
            method=request.method,
            path=path,
        ).observe(
            perf_counter() - started
        )


# =========================================================
# API ROUTERS
# =========================================================

app.include_router(health.router)
app.include_router(orders.router)
app.include_router(search.router)
app.include_router(approvals.router)


# =========================================================
# PROMETHEUS METRICS ENDPOINT
# =========================================================

app.mount(
    "/metrics",
    make_asgi_app(),
)


# =========================================================
# ROOT ENDPOINT
# =========================================================

@app.get("/")
async def root():

    return {
        "service": settings.service_name,
        "message": "Agentic Order Orchestrator API",
        "docs": "/docs",
        "search": "/search",
        "metrics": "/metrics",
    }
