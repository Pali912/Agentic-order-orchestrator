
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.routes.search import router


@pytest.fixture
def client():

    app = FastAPI()

    mock_es = AsyncMock()

    app.state.elasticsearch = mock_es

    app.include_router(router)

    mock_es.search.return_value = {
        "hits": {
            "total": {
                "value": 2,
                "relation": "eq",
            },
            "hits": [
                {
                    "_score": 1.0,
                    "_source": {
                        "event_id": "event-1",
                        "status": "fulfilled",
                        "sku": "LAPTOP-001",
                    },
                },
                {
                    "_score": 1.0,
                    "_source": {
                        "event_id": "event-2",
                        "status": "fulfilled",
                        "sku": "LAPTOP-001",
                    },
                },
            ],
        },
    }

    return TestClient(app), mock_es


def test_search_returns_results(client):

    test_client, mock_es = client

    response = test_client.get(
        "/search?status=fulfilled"
    )

    assert response.status_code == 200

    body = response.json()

    assert body["total"] == 2
    assert len(body["items"]) == 2

    mock_es.search.assert_awaited_once()


def test_search_with_sku_filter(client):

    test_client, mock_es = client

    response = test_client.get(
        "/search?sku=LAPTOP-001"
    )

    assert response.status_code == 200

    call_args = mock_es.search.await_args

    assert call_args.kwargs["query"]["bool"]["filter"] == [
        {
            "term": {
                "sku": "LAPTOP-001"
            }
        }
    ]


def test_search_pagination(client):

    test_client, mock_es = client

    response = test_client.get(
        "/search?limit=10&offset=5"
    )

    assert response.status_code == 200

    call_args = mock_es.search.await_args

    assert call_args.kwargs["from_"] == 5
    assert call_args.kwargs["size"] == 10


def test_invalid_limit(client):

    test_client, _ = client

    response = test_client.get(
        "/search?limit=200"
    )

    assert response.status_code == 422
