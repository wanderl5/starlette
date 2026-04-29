import pytest
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.routing import Route, WebSocketRoute
from starlette.testclient import TestClient
from starlette.types import ASGIApp, Receive, Scope, Send


class CountingMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self.call_count = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        self.call_count += 1
        await self.app(scope, receive, send)


def test_exclude_paths_middleware() -> None:
    def homepage(request: Request) -> PlainTextResponse:
        return PlainTextResponse("home")

    def health(request: Request) -> PlainTextResponse:
        return PlainTextResponse("health")

    def health_check(request: Request) -> PlainTextResponse:
        return PlainTextResponse("health/check")

    routes = [
        Route("/", homepage),
        Route("/health", health),
        Route("/health/check", health_check),
    ]

    middleware = [
        Middleware(
            CountingMiddleware,
            exclude_paths=["/health"],
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/")
    assert response.status_code == 200
    assert response.text == "home"

    response = client.get("/health")
    assert response.status_code == 200
    assert response.text == "health"

    response = client.get("/health/check")
    assert response.status_code == 200
    assert response.text == "health/check"

    response = client.get("/api/users")
    assert response.status_code == 404


def test_condition_func_middleware() -> None:
    def homepage(request: Request) -> PlainTextResponse:
        return PlainTextResponse("home")

    def health(request: Request) -> PlainTextResponse:
        return PlainTextResponse("health")

    routes = [
        Route("/", homepage),
        Route("/health", health),
    ]

    def condition_func(scope: Scope) -> bool:
        path = scope.get("path", "")
        return not path.startswith("/health")

    middleware = [
        Middleware(
            CountingMiddleware,
            condition_func=condition_func,
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/")
    assert response.status_code == 200
    assert response.text == "home"

    response = client.get("/health")
    assert response.status_code == 200
    assert response.text == "health"


def test_exclude_paths_and_condition_func_combined() -> None:
    def homepage(request: Request) -> PlainTextResponse:
        return PlainTextResponse("home")

    def health(request: Request) -> PlainTextResponse:
        return PlainTextResponse("health")

    def admin(request: Request) -> PlainTextResponse:
        return PlainTextResponse("admin")

    routes = [
        Route("/", homepage),
        Route("/health", health),
        Route("/admin", admin, methods=["GET", "OPTIONS"]),
    ]

    def condition_func(scope: Scope) -> bool:
        http_method = scope.get("method", "")
        return http_method != "OPTIONS"

    middleware = [
        Middleware(
            CountingMiddleware,
            exclude_paths=["/health"],
            condition_func=condition_func,
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/")
    assert response.status_code == 200

    response = client.get("/health")
    assert response.status_code == 200

    response = client.options("/admin")
    assert response.status_code == 200


def test_exclude_paths_with_subpath() -> None:
    def api_users(request: Request) -> PlainTextResponse:
        return PlainTextResponse("api/users")

    def api_health(request: Request) -> PlainTextResponse:
        return PlainTextResponse("api/health")

    routes = [
        Route("/api/users", api_users),
        Route("/api/health", api_health),
    ]

    middleware = [
        Middleware(
            CountingMiddleware,
            exclude_paths=["/api/health"],
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/api/users")
    assert response.status_code == 200
    assert response.text == "api/users"

    response = client.get("/api/health")
    assert response.status_code == 200
    assert response.text == "api/health"


def test_condition_func_with_websocket() -> None:
    async def websocket_endpoint(session) -> None:
        await session.accept()
        await session.close()

    routes = [
        WebSocketRoute("/ws", websocket_endpoint),
    ]

    def condition_func(scope: Scope) -> bool:
        return scope.get("type") != "websocket"

    middleware = [
        Middleware(
            CountingMiddleware,
            condition_func=condition_func,
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    with client.websocket_connect("/ws") as websocket:
        pass