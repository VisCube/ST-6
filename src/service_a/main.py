from contextlib import asynccontextmanager
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException

from common.messaging import connect, publish
from common.models import JobCompleted, JobRequest, JobTask

jobs = {}


async def save_result(message):
    async with message.process():
        event = JobCompleted.model_validate_json(message.body)
        if jobs.get(event.id, {}).get("status") != "DONE":
            jobs[event.id] = {**event.model_dump(), "status": "DONE"}


@asynccontextmanager
async def lifespan(app):
    connection = await connect()
    async with connection:
        channel = await connection.channel(on_return_raises=True)
        await channel.declare_queue("tasks", durable=True)
        results = await channel.declare_queue("results", durable=True)
        await results.consume(save_result)
        app.state.channel = channel
        yield


app = FastAPI(lifespan=lifespan)


@app.post("/jobs", status_code=202)
async def create_job(request: JobRequest):
    job_id = uuid4()
    accepted = {"id": job_id, "status": "ACCEPTED"}
    jobs[job_id] = accepted
    await publish(app.state.channel, "tasks", JobTask(id=job_id, text=request.text))
    return accepted


@app.get("/jobs/{job_id}")
async def get_job(job_id: UUID):
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    return jobs[job_id]
