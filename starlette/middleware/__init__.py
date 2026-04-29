from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection, Iterator
from typing import Any, ParamSpec, Protocol

from starlette._utils import get_route_path
from starlette.types import ASGIApp, Receive, Scope, Send

P = ParamSpec("P")


_Scope = Any
_Receive = Callable[[], Awaitable[Any]]
_Send = Callable[[Any], Awaitable[None]]
# Since `starlette.types.ASGIApp` type differs from `ASGIApplication` from `asgiref`
# we need to define a more permissive version of ASGIApp that doesn't cause type errors.
_ASGIApp = Callable[[_Scope, _Receive, _Send], Awaitable[None]]


class _MiddlewareFactory(Protocol[P]):
    def __call__(self, app: _ASGIApp, /, *args: P.args, **kwargs: P.kwargs) -> _ASGIApp: ...  # pragma: no cover


class _ConditionalMiddlewareWrapper:
    def __init__(
        self,
        app: ASGIApp,
        middleware_cls: type,
        args: tuple,
        kwargs: dict[str, Any],
        exclude_paths: Collection[str],
        condition_func: Callable[[Scope], bool] | None,
    ) -> None:
        self.app = app
        self.middleware = middleware_cls(app, *args, **kwargs)
        self.exclude_paths = exclude_paths
        self.condition_func = condition_func

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self._should_skip(scope):
            await self.app(scope, receive, send)
        else:
            await self.middleware(scope, receive, send)

    def _should_skip(self, scope: Scope) -> bool:
        if scope["type"] not in ("http", "websocket"):
            return False

        path = get_route_path(scope)

        if self.exclude_paths:
            for exclude_path in self.exclude_paths:
                if path.startswith(exclude_path):
                    return True

        if self.condition_func is not None:
            if not self.condition_func(scope):
                return True

        return False


class Middleware:
    def __init__(
        self,
        cls: _MiddlewareFactory[P],
        *args: P.args,
        exclude_paths: Collection[str] | None = None,
        condition_func: Callable[[Scope], bool] | None = None,
        **kwargs: P.kwargs,
    ) -> None:
        self.cls = cls
        self.args = args
        self.kwargs = kwargs
        self.exclude_paths = exclude_paths or []
        self.condition_func = condition_func

    def __iter__(self) -> Iterator[Any]:
        as_tuple = (self.cls, self.args, self.kwargs)
        return iter(as_tuple)

    def __repr__(self) -> str:
        class_name = self.__class__.__name__
        args_strings = [f"{value!r}" for value in self.args]
        option_strings = [f"{key}={value!r}" for key, value in self.kwargs.items()]
        name = getattr(self.cls, "__name__", "")
        args_repr = ", ".join([name] + args_strings + option_strings)
        return f"{class_name}({args_repr})"
