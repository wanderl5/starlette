from __future__ import annotations

import pytest

from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.routing import Route, Router
from starlette.types import Receive, Scope, Send
from tests.types import TestClientFactory


def test_cleanup_callback_on_success(test_client_factory: TestClientFactory) -> None:
    cleanup_order: list[int] = []

    async def homepage(request: Request) -> PlainTextResponse:
        request.add_cleanup_callback(lambda: cleanup_order.append(1))
        request.add_cleanup_callback(lambda: cleanup_order.append(2))
        return PlainTextResponse("OK")

    app = Router(routes=[Route("/", homepage)])
    client = test_client_factory(app)
    response = client.get("/")
    assert response.status_code == 200
    assert cleanup_order == [2, 1]


def test_cleanup_callback_on_exception(test_client_factory: TestClientFactory) -> None:
    cleanup_order: list[int] = []

    async def homepage(request: Request) -> PlainTextResponse:
        request.add_cleanup_callback(lambda: cleanup_order.append(1))
        request.add_cleanup_callback(lambda: cleanup_order.append(2))
        raise RuntimeError("Test exception")

    app = Router(routes=[Route("/", homepage)])
    client = test_client_factory(app)
    with pytest.raises(RuntimeError, match="Test exception"):
        client.get("/")
    assert cleanup_order == [2, 1]


def test_cleanup_callback_with_exception(test_client_factory: TestClientFactory) -> None:
    cleanup_order: list[int] = []

    async def failing_callback() -> None:
        raise RuntimeError("Cleanup failed")

    async def homepage(request: Request) -> PlainTextResponse:
        request.add_cleanup_callback(lambda: cleanup_order.append(1))
        request.add_cleanup_callback(failing_callback)
        request.add_cleanup_callback(lambda: cleanup_order.append(2))
        return PlainTextResponse("OK")

    app = Router(routes=[Route("/", homepage)])
    client = test_client_factory(app)
    response = client.get("/")
    assert response.status_code == 200
    assert cleanup_order == [2, 1]


def test_async_cleanup_callback(test_client_factory: TestClientFactory) -> None:
    cleanup_order: list[int] = []

    async def async_callback() -> None:
        cleanup_order.append(1)

    async def homepage(request: Request) -> PlainTextResponse:
        request.add_cleanup_callback(async_callback)
        request.add_cleanup_callback(lambda: cleanup_order.append(2))
        return PlainTextResponse("OK")

    app = Router(routes=[Route("/", homepage)])
    client = test_client_factory(app)
    response = client.get("/")
    assert response.status_code == 200
    assert cleanup_order == [2, 1]


def test_cleanup_callback_with_database_connection(test_client_factory: TestClientFactory) -> None:
    connection_state: dict[str, bool] = {"connected": False, "closed": False}

    async def get_db(request: Request) -> dict[str, bool]:
        connection_state["connected"] = True

        def cleanup() -> None:
            connection_state["closed"] = True

        request.add_cleanup_callback(cleanup)
        return connection_state

    async def homepage(request: Request) -> PlainTextResponse:
        db = await get_db(request)
        assert db["connected"] is True
        return PlainTextResponse("OK")

    app = Router(routes=[Route("/", homepage)])
    client = test_client_factory(app)
    response = client.get("/")
    assert response.status_code == 200
    assert connection_state["connected"] is True
    assert connection_state["closed"] is True


def test_cleanup_callback_on_exception_handler(test_client_factory: TestClientFactory) -> None:
    from starlette.middleware.exceptions import ExceptionMiddleware

    cleanup_order: list[int] = []

    async def homepage(request: Request) -> PlainTextResponse:
        request.add_cleanup_callback(lambda: cleanup_order.append(1))
        raise ValueError("Handled exception")

    async def exception_handler(request: Request, exc: Exception) -> PlainTextResponse:
        return PlainTextResponse(f"Handled: {exc}", status_code=400)

    router = Router(routes=[Route("/", homepage)])
    app = ExceptionMiddleware(router, handlers={ValueError: exception_handler})

    client = test_client_factory(app)
    response = client.get("/")
    assert response.status_code == 400
    assert "Handled:" in response.text
    assert cleanup_order == [1]