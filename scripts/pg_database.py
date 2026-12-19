import argparse
import asyncio
import os
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit

import asyncpg

DATABASE_NAME = re.compile(r"[a-z_][a-z0-9_]{0,62}")


class DatabaseCommandError(Exception):
    pass


def database_name(value: str) -> str:
    if DATABASE_NAME.fullmatch(value) is None:
        raise argparse.ArgumentTypeError(
            f"{value!r} is not a lowercase SQL identifier of at most 63 characters"
        )
    return value


def server_dsn(variable: str) -> str:
    dsn = os.environ.get(variable, "")
    if not dsn:
        raise DatabaseCommandError(f"environment variable {variable} is unset or empty")
    return dsn


def database_dsn(server: str, database: str) -> str:
    return urlsplit(server)._replace(path=f"/{database}").geturl()


async def execute(dsn: str, sql: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(sql)
    finally:
        await connection.close()


async def create(server: str, database: str, load: Path | None) -> None:
    await execute(server, f'CREATE DATABASE "{database}"')
    if load is not None:
        await execute(database_dsn(server, database), load.read_text(encoding="utf-8"))


async def drop(server: str, database: str) -> None:
    await execute(server, f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')


def parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Create, load or drop a database on the Postgres server whose"
        " DSN an environment variable holds."
    )
    parser.add_argument("--server-env", metavar="VAR", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    create_command = commands.add_parser("create")
    create_command.add_argument("database", type=database_name)
    create_command.add_argument("--load", type=Path, metavar="SQL_FILE")
    drop_command = commands.add_parser("drop")
    drop_command.add_argument("database", type=database_name)
    return parser


def main(argv: list[str]) -> int:
    arguments = parser().parse_args(argv)
    try:
        server = server_dsn(arguments.server_env)
        if arguments.command == "create":
            asyncio.run(create(server, arguments.database, arguments.load))
        else:
            asyncio.run(drop(server, arguments.database))
    except DatabaseCommandError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
