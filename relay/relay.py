"""Retransmissor do Remoto.

So encaminha bytes entre o Anfitriao e o Tecnico da mesma sala. Nao le,
nao guarda e nao altera o conteudo: tudo vai criptografado ponta a ponta.

Rodar:
    pip install "websockets>=14,<16"
    python relay/relay.py

Variaveis de ambiente:
    RELAY_HOST   endereco de escuta (padrao 0.0.0.0)
    RELAY_PORT   porta (padrao 8787; se vazia, usa PORT, que o Render informa)
    RELAY_TOKEN  se definido, os clientes precisam enviar ?token=... na URL

Acesso HTTP normal (GET /) responde 200 com um texto curto. Serve para
verificar se o retransmissor esta no ar (teste de saude do Render).

Protocolo:
    Cliente -> retransmissor (texto JSON):
        {"t": "host", "room": "ABCDEFGHIJKL", "token": "..."}   (Anfitriao)
        {"t": "join", "room": "ABCDEFGHIJKL", "token": "..."}   (Tecnico)
    Retransmissor -> cliente (texto JSON):
        {"t": "waiting"}  Anfitriao registrado, aguardando Tecnico
        {"t": "paired"}   os dois foram ligados; a partir daqui so passam bytes
        {"t": "error", "reason": "sem_anfitriao" | "token_invalido" | "pedido_invalido" | "sala_ocupada"}
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from http import HTTPStatus
from typing import Any

from websockets.asyncio.server import serve

ROOM_PATTERN = re.compile(r"^[A-Z2-7]{12}$")
MAX_MESSAGE_SIZE = 4 * 1024 * 1024


def _process_request(connection: Any, request: Any) -> Any:
    """Responde a visitas HTTP normais (GET /) sem ser WebSocket."""
    upgrade = request.headers.get("Upgrade", "")
    if upgrade.lower() != "websocket":
        return connection.respond(HTTPStatus.OK, "Retransmissor Remoto ativo.\n")
    return None


def _encode(message: dict[str, Any]) -> str:
    return json.dumps(message, separators=(",", ":"))


class Relay:
    def __init__(self, token: str | None = None) -> None:
        self._token = token
        self._waiting: dict[str, Any] = {}
        self._host_done: dict[Any, asyncio.Event] = {}

    async def _error(self, ws: Any, reason: str) -> None:
        try:
            await ws.send(_encode({"t": "error", "reason": reason}))
        except Exception:
            pass

    async def handler(self, ws: Any) -> None:
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=10)
            if not isinstance(raw, str):
                await self._error(ws, "pedido_invalido")
                return
            try:
                request = json.loads(raw)
            except ValueError:
                await self._error(ws, "pedido_invalido")
                return
            if not isinstance(request, dict):
                await self._error(ws, "pedido_invalido")
                return
            role = request.get("t")
            room = request.get("room")
            token = request.get("token")
            if role not in ("host", "join") or not isinstance(room, str) or not ROOM_PATTERN.match(room):
                await self._error(ws, "pedido_invalido")
                return
            if self._token is not None and token != self._token:
                await self._error(ws, "token_invalido")
                return
            if role == "host":
                await self._run_host(ws, room)
            else:
                await self._run_join(ws, room)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        finally:
            try:
                await ws.close()
            except Exception:
                pass

    async def _run_host(self, ws: Any, room: str) -> None:
        if room in self._waiting:
            await self._error(ws, "sala_ocupada")
            return
        done = asyncio.Event()
        self._waiting[room] = ws
        self._host_done[ws] = done
        try:
            await ws.send(_encode({"t": "waiting"}))
            await done.wait()
        finally:
            if self._waiting.get(room) is ws:
                self._waiting.pop(room, None)
            self._host_done.pop(ws, None)

    async def _run_join(self, ws: Any, room: str) -> None:
        host = self._waiting.pop(room, None)
        if host is None:
            await self._error(ws, "sem_anfitriao")
            return
        done = self._host_done.get(host)
        try:
            await host.send(_encode({"t": "paired"}))
            await ws.send(_encode({"t": "paired"}))
        except Exception:
            if done is not None:
                done.set()
            await self._error(ws, "sem_anfitriao")
            return
        try:
            await self._bridge(host, ws)
        finally:
            if done is not None:
                done.set()

    async def _bridge(self, first: Any, second: Any) -> None:
        async def pipe(source: Any, target: Any) -> None:
            try:
                async for message in source:
                    if isinstance(message, (bytes, bytearray)):
                        await target.send(message)
                    # Texto dos clientes e ignorado: depois do pareamento so passam bytes.
            except Exception:
                pass
            finally:
                try:
                    await target.close()
                except Exception:
                    pass

        forward = asyncio.create_task(pipe(first, second))
        backward = asyncio.create_task(pipe(second, first))
        await asyncio.wait({forward, backward}, return_when=asyncio.FIRST_COMPLETED)
        for task in (forward, backward):
            if not task.done():
                task.cancel()
        await asyncio.gather(forward, backward, return_exceptions=True)


async def serve_relay(host: str, port: int, token: str | None = None) -> Any:
    relay = Relay(token)
    return await serve(
        relay.handler,
        host,
        port,
        ping_interval=20,
        ping_timeout=20,
        max_size=MAX_MESSAGE_SIZE,
        process_request=_process_request,
    )


async def _main() -> None:
    host = os.environ.get("RELAY_HOST") or "0.0.0.0"
    port = int(os.environ.get("RELAY_PORT") or os.environ.get("PORT") or "8787")
    token = os.environ.get("RELAY_TOKEN") or None
    server = await serve_relay(host, port, token)
    print(
        f"Retransmissor Remoto ouvindo em {host}:{port} "
        f"(token: {'sim' if token else 'nao'})",
        flush=True,
    )
    try:
        await asyncio.Future()
    finally:
        server.close()
        await server.wait_closed()


if __name__ == "__main__":
    try:
        asyncio.run(_main())
    except KeyboardInterrupt:
        pass
