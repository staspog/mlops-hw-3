from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from uuid import uuid4

import httpx
from psycopg import sql

from .common import db, namespace, setup
from .domain import app as domain
from .search import seed


@asynccontextmanager
async def isolated() -> AsyncGenerator[None, None]:
    name = "run_" + uuid4().hex
    async with db() as conn:
        await conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
    token = namespace.set(name)
    try:
        async with db() as conn:
            await setup(conn)
            await seed(conn)
        yield
    finally:
        namespace.reset(token)
        async with db() as conn:
            await conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))


class DomainTransport(httpx.ASGITransport):
    def __init__(self, lose_write: bool = False) -> None:
        super().__init__(app=domain)
        self.lose_write = lose_write

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await super().handle_async_request(request)
        if self.lose_write and request.method == "POST" and response.is_success:
            self.lose_write = False
            await response.aclose()
            raise httpx.ReadError("Ответ после записи потерян", request=request)
        return response
