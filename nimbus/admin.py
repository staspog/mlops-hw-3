import asyncio
import sys

from .common import db, setup
from .search import seed


async def main(action: str) -> None:
    async with db() as conn:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        await setup(conn)
        if action == "seed":
            await seed(conn)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
