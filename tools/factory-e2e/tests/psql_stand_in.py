"""A stand-in for psql that runs one -c command the way psql does.

The reset wrapper (c4_admitted_kind.RESET_WITH_BREAKER) runs in the Postgres
pod, where psql exists; the test environment has no psql binary. This takes
psql's argument shape, applies PGOPTIONS "-c name=value" settings at
connection start, sends the -c text as one simple query, prints a server
error as psql does with VERBOSITY=verbose ("ERROR:  <SQLSTATE>: <message>"),
and exits 1 on an error. It connects to DATABASE_URL and keeps its socket
open until the command ends, as psql does.
"""

from __future__ import annotations

import asyncio
import os
import re
import sys

import asyncpg
from sqlalchemy import make_url


def server_settings(options: str) -> dict[str, str]:
    return dict(re.findall(r"-c\s+([a-z_]+)=(\S+)", options))


async def run(command: str) -> int:
    url = make_url(os.environ["DATABASE_URL"])
    connection = await asyncpg.connect(
        user=url.username,
        password=url.password,
        host=url.host,
        port=url.port,
        database=url.database,
        server_settings=server_settings(os.environ.get("PGOPTIONS", "")),
    )
    try:
        await connection.execute(command)
    except asyncpg.PostgresError as exc:
        print(f"ERROR:  {exc.sqlstate}: {exc}", file=sys.stderr)
        return 1
    finally:
        await connection.close()
    return 0


def main(argv: list[str]) -> int:
    return asyncio.run(run(argv[argv.index("-c") + 1]))


if __name__ == "__main__":
    sys.exit(main(sys.argv))
