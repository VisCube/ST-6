import os
from contextlib import asynccontextmanager
from functools import partial
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Request
from pydantic import ValidationError

from common.database import Database
from common.messaging import connect, relay
from common.models import JobCompleted, JobRequest, JobTask
from service_a.store import SCHEMA, accept_job, apply_result, get_job


async def save_result(message, database):
    try:
        event = JobCompleted.model_validate_json(message.body)
    except ValidationError:
        await message.reject(requeue=False)
        return False

    async with message.process(requeue=True):
        message_id = message.message_id or f"JobCompleted:{event.id}"
        return await apply_result(database, message_id, event)


@asynccontextmanager
async def lifespan(app):
    database = Database(os.environ["DATABASE_URL"])
    await database.initialize(SCHEMA)
    connection = await connect()
    async with connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await channel.declare_queue("tasks", durable=True)
        results = await channel.declare_queue("results", durable=True)
        await results.consume(partial(save_result, database=database))
        app.state.database = database
        app.state.broker = connection
        async with relay(database, channel):
            yield


app = FastAPI(lifespan=lifespan)


@app.post("/jobs", status_code=202)
async def create_job(job: JobRequest, request: Request):
    job_id = uuid4()
    await accept_job(request.app.state.database, JobTask(id=job_id, text=job.text))
    return {"id": job_id, "status": "ACCEPTED"}


@app.get("/jobs/{job_id}")
async def read_job(job_id: UUID, request: Request):
    job = await get_job(request.app.state.database, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.get("/ready")
async def readiness(request: Request):
    if not request.app.state.broker.connected.is_set():
        raise HTTPException(status_code=503, detail="RabbitMQ disconnected")
    async with await request.app.state.database.connect() as connection:
        await connection.execute("SELECT 1")
    return {"status": "ready"}
