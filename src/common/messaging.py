import asyncio
import json
import os
from contextlib import asynccontextmanager, suppress
from functools import partial

import aio_pika
from pamqp.commands import Basic

from common.outbox import run_relay

ROUTES = {"JobTask": "tasks", "JobCompleted": "results"}


async def connect():
    return await aio_pika.connect_robust(
        os.environ["AMQP_URL"], fail_fast=False, reconnect_interval=2, timeout=5
    )


async def publish(channel, message_id, event_type, payload):
    confirmation = await channel.default_exchange.publish(
        aio_pika.Message(
            json.dumps(payload).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=message_id,
            type=event_type,
        ),
        routing_key=ROUTES[event_type],
        mandatory=True,
        timeout=10,
    )
    if isinstance(confirmation, Basic.Ack):
        return
    raise RuntimeError(f"RabbitMQ did not confirm {message_id}")


@asynccontextmanager
async def relay(database, channel):
    task = asyncio.create_task(run_relay(database, partial(publish, channel)))
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
