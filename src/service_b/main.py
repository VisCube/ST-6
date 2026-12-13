import asyncio
import logging
import os
from functools import partial

from pydantic import ValidationError

from common.database import Database
from common.messaging import connect, relay
from common.models import JobTask
from service_b.store import SCHEMA, complete_task

logger = logging.getLogger(__name__)


async def handle_task(message, database, ack_delay=0, work_delay=3):
    try:
        task = JobTask.model_validate_json(message.body)
    except ValidationError:
        await message.reject(requeue=False)
        return False

    async with message.process(requeue=True):
        logger.info("id=%s redelivered=%s", task.id, message.redelivered)
        message_id = message.message_id or f"JobTask:{task.id}"
        completed = await complete_task(database, message_id, task, work_delay)
        if completed:
            logger.info("id=%s result committed to outbox, before ack", task.id)
            if ack_delay:
                await asyncio.sleep(ack_delay)
        return completed


async def main():
    ack_delay = float(os.getenv("ACK_DELAY_SECONDS", "0"))
    database = Database(os.environ["DATABASE_URL"])
    await database.initialize(SCHEMA)
    connection = await connect()
    async with connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await channel.set_qos(prefetch_count=1)
        tasks = await channel.declare_queue("tasks", durable=True)
        await channel.declare_queue("results", durable=True)
        await tasks.consume(partial(handle_task, database=database, ack_delay=ack_delay))
        async with relay(database, channel):
            await asyncio.Future()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
