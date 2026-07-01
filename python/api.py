from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import redis
from rq import Queue
from rq.job import Job
from jobs import etl_pipeline, model_training, data_ingestion

app = FastAPI(title="Distributed Job Scheduler API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

r = redis.Redis(host='localhost', port=6379)
high_queue = Queue('high', connection=r)
medium_queue = Queue('medium', connection=r)
low_queue = Queue('low', connection=r)

QUEUE_MAP = {
    'high': high_queue,
    'medium': medium_queue,
    'low': low_queue
}

JOB_MAP = {
    'etl_pipeline': etl_pipeline,
    'model_training': model_training,
    'data_ingestion': data_ingestion
}

class JobRequest(BaseModel):
    job_type: str
    priority: str = 'medium'
    params: dict

@app.get("/")
def root():
    return {"message": "Distributed Job Scheduler API", "status": "running"}

@app.post("/jobs/submit")
def submit_job(request: JobRequest):
    if request.job_type not in JOB_MAP:
        raise HTTPException(status_code=400, detail=f"Unknown job type: {request.job_type}")
    if request.priority not in QUEUE_MAP:
        raise HTTPException(status_code=400, detail=f"Invalid priority: {request.priority}")
    queue = QUEUE_MAP[request.priority]
    func = JOB_MAP[request.job_type]
    job = queue.enqueue(func, **request.params, job_timeout=60)
    return {
        "job_id": job.id,
        "job_type": request.job_type,
        "priority": request.priority,
        "status": job.get_status().value,
        "params": request.params
    }

@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    try:
        job = Job.fetch(job_id, connection=r)
        return {
            "job_id": job.id,
            "status": job.get_status().value,
            "result": job.result,
            "created_at": str(job.created_at),
            "ended_at": str(job.ended_at)
        }
    except Exception:
        raise HTTPException(status_code=404, detail="Job not found")

@app.get("/queues/status")
def queue_status():
    return {
        "high": len(high_queue),
        "medium": len(medium_queue),
        "low": len(low_queue),
        "total_pending": len(high_queue) + len(medium_queue) + len(low_queue)
    }

@app.delete("/jobs/{job_id}")
def cancel_job(job_id: str):
    try:
        job = Job.fetch(job_id, connection=r)
        job.cancel()
        return {"job_id": job_id, "status": "cancelled"}
    except Exception:
        raise HTTPException(status_code=404, detail="Job not found")