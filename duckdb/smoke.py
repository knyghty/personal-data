"""Check the connector end to end, the way Claude uses it: an MCP session that calls `tables` and `query`.

The deploy workflow runs this on the machine (`flyctl ssh console`), so the token never leaves it. Exits 1 with the
reason when a call fails, errors or takes too long.
"""

import asyncio
import os
import sys

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

URL = f"http://127.0.0.1:{os.environ.get('PORT', '8080')}/{os.environ['MCP_TOKEN']}/mcp"
TIMEOUT = 60  # seconds per call; a cold catalog answers in a few


def text(result) -> str:
    return "".join(getattr(part, "text", "") for part in result.content)


async def check() -> None:
    async with streamable_http_client(URL) as (read, write, *_):
        async with ClientSession(read, write) as session:
            await asyncio.wait_for(session.initialize(), TIMEOUT)
            tables = await session.call_tool("tables", {}, read_timeout_seconds=TIMEOUT)
            listing = text(tables)
            if tables.is_error or "screen_time_device" not in listing:
                raise RuntimeError(f"tables: {listing[:500]}")
            sql = "SELECT (SELECT count(*) FROM screen_time_device) + (SELECT count(*) FROM withings_sleep_night) AS n"
            query = await session.call_tool("query", {"sql": sql}, read_timeout_seconds=TIMEOUT)
            answer = text(query)
            if query.is_error or answer.startswith("Error") or not answer.strip().splitlines()[-1].isdigit():
                raise RuntimeError(f"query: {answer[:500]}")
            print(f"connector ok: {len(listing.splitlines())} lines from tables, query answered {answer.split()[-1]}")


if __name__ == "__main__":
    try:
        asyncio.run(asyncio.wait_for(check(), 3 * TIMEOUT))
    except BaseException as e:  # TimeoutError and ExceptionGroup included
        print(f"connector broken: {e!r}", file=sys.stderr)
        sys.exit(1)
