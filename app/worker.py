import asyncio
import logging

from core.db import close_db, init_db
from services.outbox_worker import run_outbox_worker
from services.rabbit import close_producer, get_producer

logging.basicConfig(level=logging.INFO)


async def main() -> None:
    try:
        await init_db()
        await get_producer().connect()
        await run_outbox_worker()
    finally:
        try:
            await close_producer()
        finally:
            await close_db()


if __name__ == "__main__":
    asyncio.run(main())
