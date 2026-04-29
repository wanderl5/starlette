from __future__ import annotations

import asyncio
import enum
import json
from collections.abc import AsyncIterator, Callable, Iterable
from typing import Any, cast

import anyio
from starlette.requests import HTTPConnection, StateT
from starlette.responses import Response
from starlette.types import Message, Receive, Scope, Send


class WebSocketState(enum.Enum):
    CONNECTING = 0
    CONNECTED = 1
    DISCONNECTED = 2
    RESPONSE = 3


class WebSocketDisconnect(Exception):
    def __init__(self, code: int = 1000, reason: str | None = None) -> None:
        self.code = code
        self.reason = reason or ""


class WebSocket(HTTPConnection[StateT]):
    def __init__(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
        ping_interval: float = 0,
        ping_timeout: float = 0,
        max_ping_fails: int = 3,
        on_disconnect: Callable[["WebSocket"], Any] | None = None,
    ) -> None:
        super().__init__(scope)
        assert scope["type"] == "websocket"
        self._receive = receive
        self._send = send
        self.client_state = WebSocketState.CONNECTING
        self.application_state = WebSocketState.CONNECTING
        self.ping_interval = ping_interval
        self.ping_timeout = ping_timeout
        self.max_ping_fails = max_ping_fails
        self.on_disconnect = on_disconnect
        self._ping_task: asyncio.Task[None] | None = None
        self._pong_received = True
        self._ping_fail_count = 0
        self._pending_messages: asyncio.Queue[Message] = asyncio.Queue()
        self._closed = False
        self._consumer_task: asyncio.Task[None] | None = None

    async def _consumer_loop(self) -> None:
        while self.application_state == WebSocketState.CONNECTED and self.client_state == WebSocketState.CONNECTED:
            try:
                message = await self._receive()
                message_type = message["type"]
                if message_type == "websocket.pong":
                    self._pong_received = True
                    self._ping_fail_count = 0
                elif message_type == "websocket.disconnect":
                    self.client_state = WebSocketState.DISCONNECTED
                    await self._pending_messages.put(message)
                    break
                else:
                    await self._pending_messages.put(message)
            except Exception:
                break

    async def receive(self) -> Message:
        if self.client_state == WebSocketState.CONNECTING:
            message = await self._receive()
            message_type = message["type"]
            if message_type != "websocket.connect":
                raise RuntimeError(f'Expected ASGI message "websocket.connect", but got {message_type!r}')
            self.client_state = WebSocketState.CONNECTED
            return message
        elif self.client_state == WebSocketState.CONNECTED:
            message = await self._pending_messages.get()
            message_type = message["type"]
            if message_type not in {"websocket.receive", "websocket.disconnect"}:
                raise RuntimeError(
                    f'Expected ASGI message "websocket.receive" or "websocket.disconnect", but got {message_type!r}'
                )
            if message_type == "websocket.disconnect":
                self.client_state = WebSocketState.DISCONNECTED
            return message
        else:
            raise RuntimeError('Cannot call "receive" once a disconnect message has been received.')

    async def send(self, message: Message) -> None:
        if self.application_state == WebSocketState.CONNECTING:
            message_type = message["type"]
            if message_type not in {"websocket.accept", "websocket.close", "websocket.http.response.start"}:
                raise RuntimeError(
                    'Expected ASGI message "websocket.accept", "websocket.close" or "websocket.http.response.start", '
                    f"but got {message_type!r}"
                )
            if message_type == "websocket.close":
                self.application_state = WebSocketState.DISCONNECTED
            elif message_type == "websocket.http.response.start":
                self.application_state = WebSocketState.RESPONSE
            else:
                self.application_state = WebSocketState.CONNECTED
            await self._send(message)
        elif self.application_state == WebSocketState.CONNECTED:
            message_type = message["type"]
            if message_type not in {"websocket.send", "websocket.close", "websocket.ping"}:
                raise RuntimeError(
                    f'Expected ASGI message "websocket.send", "websocket.close" or "websocket.ping", but got {message_type!r}'
                )
            if message_type == "websocket.close":
                self.application_state = WebSocketState.DISCONNECTED
            try:
                await self._send(message)
            except OSError:
                self.application_state = WebSocketState.DISCONNECTED
                raise WebSocketDisconnect(code=1006)
        elif self.application_state == WebSocketState.RESPONSE:
            message_type = message["type"]
            if message_type != "websocket.http.response.body":
                raise RuntimeError(f'Expected ASGI message "websocket.http.response.body", but got {message_type!r}')
            if not message.get("more_body", False):
                self.application_state = WebSocketState.DISCONNECTED
            await self._send(message)
        else:
            raise RuntimeError('Cannot call "send" once a close message has been sent.')

    async def accept(
        self,
        subprotocol: str | None = None,
        headers: Iterable[tuple[bytes, bytes]] | None = None,
    ) -> None:
        headers = headers or []

        if self.client_state == WebSocketState.CONNECTING:  # pragma: no branch
            await self.receive()
        await self.send({"type": "websocket.accept", "subprotocol": subprotocol, "headers": headers})
        self._consumer_task = asyncio.create_task(self._consumer_loop())
        if self.ping_interval > 0:
            self._start_ping_task()

    async def _ping_loop(self) -> None:
        while self.application_state == WebSocketState.CONNECTED and self.client_state == WebSocketState.CONNECTED:
            await anyio.sleep(self.ping_interval)
            if self.application_state != WebSocketState.CONNECTED or self.client_state != WebSocketState.CONNECTED:
                break
            if not self._pong_received:
                self._ping_fail_count += 1
                if self._ping_fail_count >= self.max_ping_fails:
                    await self._close_with_callback(code=1011, reason="Ping timeout")
                    return
            self._pong_received = False
            await self.send({"type": "websocket.ping", "bytes": b""})
            if self.ping_timeout > 0:
                import time
                start_time = time.time()
                while not self._pong_received:
                    if time.time() - start_time >= self.ping_timeout:
                        self._ping_fail_count += 1
                        if self._ping_fail_count >= self.max_ping_fails:
                            await self._close_with_callback(code=1011, reason="Ping timeout")
                            return
                        break
                    if self.application_state != WebSocketState.CONNECTED or self.client_state != WebSocketState.CONNECTED:
                        return
                    await anyio.sleep(0.01)

    async def _wait_for_pong(self) -> None:
        while not self._pong_received:
            if self.application_state != WebSocketState.CONNECTED or self.client_state != WebSocketState.CONNECTED:
                return
            await anyio.sleep(0.05)

    async def _close_with_callback(self, code: int = 1000, reason: str | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            await self.send({"type": "websocket.close", "code": code, "reason": reason or ""})
        except Exception:
            pass
        if self.on_disconnect is not None:
            try:
                if hasattr(self.on_disconnect, "__await__"):
                    await self.on_disconnect(self)
                else:
                    self.on_disconnect(self)
            except Exception:
                pass

    def _start_ping_task(self) -> None:
        if self._ping_task is None or self._ping_task.done():
            self._ping_task = asyncio.create_task(self._ping_loop())

    def _raise_on_disconnect(self, message: Message) -> None:
        if message["type"] == "websocket.disconnect":
            raise WebSocketDisconnect(message["code"], message.get("reason"))

    async def receive_text(self) -> str:
        if self.application_state != WebSocketState.CONNECTED:
            raise RuntimeError('WebSocket is not connected. Need to call "accept" first.')
        message = await self.receive()
        self._raise_on_disconnect(message)
        return cast(str, message["text"])

    async def receive_bytes(self) -> bytes:
        if self.application_state != WebSocketState.CONNECTED:
            raise RuntimeError('WebSocket is not connected. Need to call "accept" first.')
        message = await self.receive()
        self._raise_on_disconnect(message)
        return cast(bytes, message["bytes"])

    async def receive_json(self, mode: str = "text") -> Any:
        if mode not in {"text", "binary"}:
            raise RuntimeError('The "mode" argument should be "text" or "binary".')
        if self.application_state != WebSocketState.CONNECTED:
            raise RuntimeError('WebSocket is not connected. Need to call "accept" first.')
        message = await self.receive()
        self._raise_on_disconnect(message)

        if mode == "text":
            text = message["text"]
        else:
            text = message["bytes"].decode("utf-8")
        return json.loads(text)

    async def iter_text(self) -> AsyncIterator[str]:
        try:
            while True:
                yield await self.receive_text()
        except WebSocketDisconnect:
            pass

    async def iter_bytes(self) -> AsyncIterator[bytes]:
        try:
            while True:
                yield await self.receive_bytes()
        except WebSocketDisconnect:
            pass

    async def iter_json(self) -> AsyncIterator[Any]:
        try:
            while True:
                yield await self.receive_json()
        except WebSocketDisconnect:
            pass

    async def send_text(self, data: str) -> None:
        await self.send({"type": "websocket.send", "text": data})

    async def send_bytes(self, data: bytes) -> None:
        await self.send({"type": "websocket.send", "bytes": data})

    async def send_json(self, data: Any, mode: str = "text") -> None:
        if mode not in {"text", "binary"}:
            raise RuntimeError('The "mode" argument should be "text" or "binary".')
        text = json.dumps(data, separators=(",", ":"), ensure_ascii=False)
        if mode == "text":
            await self.send({"type": "websocket.send", "text": text})
        else:
            await self.send({"type": "websocket.send", "bytes": text.encode("utf-8")})

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        if self._ping_task is not None and not self._ping_task.done():
            self._ping_task.cancel()
        if self._consumer_task is not None and not self._consumer_task.done():
            self._consumer_task.cancel()
        await self.send({"type": "websocket.close", "code": code, "reason": reason or ""})

    async def send_denial_response(self, response: Response) -> None:
        if "websocket.http.response" in self.scope.get("extensions", {}):
            await response(self.scope, self.receive, self.send)
        else:
            raise RuntimeError("The server doesn't support the Websocket Denial Response extension.")


class WebSocketClose:
    def __init__(self, code: int = 1000, reason: str | None = None) -> None:
        self.code = code
        self.reason = reason or ""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        await send({"type": "websocket.close", "code": self.code, "reason": self.reason})
