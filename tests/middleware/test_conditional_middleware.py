import pytest
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.routing import Route, WebSocketRoute
from starlette.testclient import TestClient
from starlette.types import ASGIApp, Receive, Scope, Send


_call_tracker: dict[str, int] = {}


def reset_call_tracker() -> None:
    _call_tracker.clear()


class CountingMiddleware:
    def __init__(self, app: ASGIApp, name: str = "default") -> None:
        self.app = app
        self.name = name
        self.call_count = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        self.call_count += 1
        _call_tracker[self.name] = _call_tracker.get(self.name, 0) + 1
        await self.app(scope, receive, send)


def test_exclude_paths_middleware() -> None:
    reset_call_tracker()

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
            name="counting",
            exclude_paths=["/health"],
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/")
    assert response.status_code == 200
    assert response.text == "home"
    assert _call_tracker.get("counting", 0) == 1

    response = client.get("/health")
    assert response.status_code == 200
    assert response.text == "health"
    assert _call_tracker.get("counting", 0) == 1

    response = client.get("/health/check")
    assert response.status_code == 200
    assert response.text == "health/check"
    assert _call_tracker.get("counting", 0) == 1


def test_condition_func_middleware() -> None:
    reset_call_tracker()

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
            name="condition",
            condition_func=condition_func,
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/")
    assert response.status_code == 200
    assert response.text == "home"
    assert _call_tracker.get("condition", 0) == 1

    response = client.get("/health")
    assert response.status_code == 200
    assert response.text == "health"
    assert _call_tracker.get("condition", 0) == 1


def test_exclude_paths_and_condition_func_combined() -> None:
    reset_call_tracker()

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
            name="combined",
            exclude_paths=["/health"],
            condition_func=condition_func,
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/")
    assert response.status_code == 200
    assert _call_tracker.get("combined", 0) == 1

    response = client.get("/health")
    assert response.status_code == 200
    assert _call_tracker.get("combined", 0) == 1

    response = client.options("/admin")
    assert response.status_code == 200
    assert _call_tracker.get("combined", 0) == 1

    response = client.get("/admin")
    assert response.status_code == 200
    assert _call_tracker.get("combined", 0) == 2


def test_exclude_paths_with_subpath() -> None:
    reset_call_tracker()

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
            name="subpath",
            exclude_paths=["/api/health"],
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/api/users")
    assert response.status_code == 200
    assert response.text == "api/users"
    assert _call_tracker.get("subpath", 0) == 1

    response = client.get("/api/health")
    assert response.status_code == 200
    assert response.text == "api/health"
    assert _call_tracker.get("subpath", 0) == 1


def test_condition_func_with_websocket() -> None:
    reset_call_tracker()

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
            name="websocket",
            condition_func=condition_func,
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    with client.websocket_connect("/ws") as websocket:
        pass

    assert _call_tracker.get("websocket", 0) == 0


def test_condition_func_receives_all_scope_types() -> None:
    reset_call_tracker()
    received_types: list[str] = []

    def condition_func(scope: Scope) -> bool:
        received_types.append(scope.get("type", "unknown"))
        return True

    def homepage(request: Request) -> PlainTextResponse:
        return PlainTextResponse("home")

    routes = [
        Route("/", homepage),
    ]

    middleware = [
        Middleware(
            CountingMiddleware,
            name="all_types",
            condition_func=condition_func,
        )
    ]

    app = Starlette(routes=routes, middleware=middleware)

    import asyncio

    async def test_lifespan():
        scope = {"type": "lifespan", "state": {}}

        async def receive():
            return {"type": "lifespan.startup"}

        async def send(message):
            pass

        await app(scope, receive, send)

    asyncio.run(test_lifespan())

    assert "lifespan" in received_types


def test_multiple_middleware_with_different_exclusions() -> None:
    reset_call_tracker()

    def homepage(request: Request) -> PlainTextResponse:
        return PlainTextResponse("home")

    def health(request: Request) -> PlainTextResponse:
        return PlainTextResponse("health")

    def metrics(request: Request) -> PlainTextResponse:
        return PlainTextResponse("metrics")

    routes = [
        Route("/", homepage),
        Route("/health", health),
        Route("/metrics", metrics),
    ]

    middleware = [
        Middleware(
            CountingMiddleware,
            name="mw1",
            exclude_paths=["/health"],
        ),
        Middleware(
            CountingMiddleware,
            name="mw2",
            exclude_paths=["/metrics"],
        ),
    ]

    app = Starlette(routes=routes, middleware=middleware)
    client = TestClient(app)

    response = client.get("/")
    assert response.status_code == 200
    assert _call_tracker.get("mw1", 0) == 1
    assert _call_tracker.get("mw2", 0) == 1

    response = client.get("/health")
    assert response.status_code == 200
    assert _call_tracker.get("mw1", 0) == 1
    assert _call_tracker.get("mw2", 0) == 2

    response = client.get("/metrics")
    assert response.status_code == 200
    assert _call_tracker.get("mw1", 0) == 2
    assert _call_tracker.get("mw2", 0) == 2