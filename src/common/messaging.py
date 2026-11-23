import os

import aio_pika


async def connect():
    return await aio_pika.connect_robust(os.environ["AMQP_URL"])


async def publish(channel, queue, event):
    await channel.default_exchange.publish(
        aio_pika.Message(event.model_dump_json().encode(), content_type="application/json"),
        routing_key=queue,
    )
