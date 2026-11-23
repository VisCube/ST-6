import asyncio
import logging
import os
from datetime import UTC, datetime

from common.messaging import connect, publish
from common.models import JobCompleted, JobTask


async def main():
    ack_delay = float(os.getenv("ACK_DELAY_SECONDS", "0"))
    connection = await connect()
    async with connection:
        channel = await connection.channel(on_return_raises=True)
        await channel.set_qos(prefetch_count=1)
        tasks = await channel.declare_queue("tasks", durable=True)
        await channel.declare_queue("results", durable=True)

        async def handle(message):
            async with message.process(requeue=True):
                task = JobTask.model_validate_json(message.body)
                logging.info("id=%s redelivered=%s", task.id, message.redelivered)
                await asyncio.sleep(3)
                event = JobCompleted(
                    id=task.id,
                    result={"words": len(task.text.split()), "characters": len(task.text)},
                    completedAt=datetime.now(UTC),
                )
                await publish(channel, "results", event)
                logging.info("id=%s result published, before ack", task.id)
                if ack_delay:
                    await asyncio.sleep(ack_delay)

        await tasks.consume(handle)
        await asyncio.Future()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
