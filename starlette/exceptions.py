from __future__ import annotations

import http
from collections.abc import Mapping
from typing import Any


class HTTPException(Exception):
    def __init__(self, status_code: int, detail: str | None = None, headers: Mapping[str, str] | None = None) -> None:
        if detail is None:
            detail = http.HTTPStatus(status_code).phrase
        self.status_code = status_code
        self.detail = detail
        self.headers = headers

    def __str__(self) -> str:
        return f"{self.status_code}: {self.detail}"

    def __repr__(self) -> str:
        class_name = self.__class__.__name__
        return f"{class_name}(status_code={self.status_code!r}, detail={self.detail!r})"


class RequestValidationError(HTTPException):
    def __init__(
        self,
        param_name: str,
        expected_type: str,
        actual_value: str,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        detail = f"Parameter '{param_name}' expected type '{expected_type}', received '{actual_value}'"
        super().__init__(status_code=422, detail=detail, headers=headers)
        self.param_name = param_name
        self.expected_type = expected_type
        self.actual_value = actual_value

    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__}("
            f"param_name={self.param_name!r}, "
            f"expected_type={self.expected_type!r}, "
            f"actual_value={self.actual_value!r})"
        )


class WebSocketException(Exception):
    def __init__(self, code: int, reason: str | None = None) -> None:
        self.code = code
        self.reason = reason or ""

    def __str__(self) -> str:
        return f"{self.code}: {self.reason}"

    def __repr__(self) -> str:
        class_name = self.__class__.__name__
        return f"{class_name}(code={self.code!r}, reason={self.reason!r})"
