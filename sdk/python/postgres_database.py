import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

import asyncpg


async def run_on_server(dsn: str, statement: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(statement)
    finally:
        await connection.close()


def database_dsn(server_dsn: str, database: str) -> str:
    return urlsplit(server_dsn)._replace(path=f"/{database}").geturl()


async def create_database(server_dsn: str, prefix: str) -> str:
    database = f"{prefix}_{uuid.uuid4().hex}"
    await run_on_server(server_dsn, f'CREATE DATABASE "{database}"')
    return database


async def drop_database(server_dsn: str, database: str) -> None:
    await run_on_server(server_dsn, f'DROP DATABASE "{database}" WITH (FORCE)')


@asynccontextmanager
async def temporary_database(server_dsn: str, prefix: str) -> AsyncIterator[str]:
    database = await create_database(server_dsn, prefix)
    try:
        yield database_dsn(server_dsn, database)
    finally:
        await drop_database(server_dsn, database)
