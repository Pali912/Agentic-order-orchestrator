
import logging
from typing import Any
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request

from app.core.config import settings
from app.schemas.orders import OrderStatus


logger = logging.getLogger("order-search")

router = APIRouter(tags=["Search"])


@router.get("/search")
async def search_orders(
    request: Request,

    q: str | None = Query(
        default=None,
        min_length=1,
        max_length=200,
    ),

    status_filter: OrderStatus | None = Query(
        default=None,
        alias="status",
    ),

    sku: str | None = Query(
        default=None,
        max_length=100,
    ),

    order_id: UUID | None = Query(
        default=None,
    ),

    limit: int = Query(
        default=20,
        ge=1,
        le=100,
    ),

    offset: int = Query(
        default=0,
        ge=0,
    ),
) -> dict[str, Any]:

    """
    Search order events using Elasticsearch.

    Supports:
    - Full-text search
    - Status filtering
    - SKU filtering
    - Order ID filtering
    - Pagination
    """

    elasticsearch = request.app.state.elasticsearch

    filters = []

    # Exact status filter
    if status_filter is not None:

        filters.append({
            "term": {
                "status": status_filter.value
            }
        })

    # Exact SKU filter
    if sku:

        filters.append({
            "term": {
                "sku": sku.strip()
            }
        })

    # Exact order ID filter
    if order_id:

        filters.append({
            "term": {
                "order_id": str(order_id)
            }
        })

    bool_query = {}

    if filters:
        bool_query["filter"] = filters

    # Full-text search
    if q:

        bool_query["must"] = [
            {
                "multi_match": {
                    "query": q,
                    "fields": [
                        "error^3",
                        "status^2",
                        "step^2",
                        "sku",
                        "order_id",
                    ],
                    "type": "best_fields",
                }
            }
        ]

    query = (
        {"bool": bool_query}
        if bool_query
        else {"match_all": {}}
    )

    try:

        response = await elasticsearch.search(
            index=settings.elasticsearch_index,

            query=query,

            from_=offset,

            size=limit,

            track_total_hits=True,

            sort=[
                {"ts": {"order": "desc"}},
                {"event_id": {"order": "asc"}},
            ],
        )

        hits = response["hits"]

        total_info = hits["total"]

        total = (
            total_info["value"]
            if isinstance(total_info, dict)
            else total_info
        )

        results = []

        for hit in hits["hits"]:

            document = hit["_source"]

            results.append({
                **document,
                "score": hit.get("_score"),
            })

        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "items": results,
        }

    except Exception as exc:

        logger.exception(
            "Elasticsearch search failed"
        )

        raise HTTPException(
            status_code=503,
            detail="Search service unavailable",
        ) from exc
