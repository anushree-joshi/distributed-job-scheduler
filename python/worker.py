import redis
from rq import Queue
from jobs import etl_pipeline, model_training, data_ingestion

r = redis.Redis(host='localhost', port=6379)

high_queue = Queue('high', connection=r)
medium_queue = Queue('medium', connection=r)
low_queue = Queue('low', connection=r)

print("[Queue] Submitting jobs to Redis queues...")

high_queue.enqueue(etl_pipeline, "NYSE-Daily-Load", 500, job_timeout=30)
high_queue.enqueue(model_training, "XGBoost-v2", 3, job_timeout=60)
medium_queue.enqueue(data_ingestion, "S3-Bucket-Alpha", 1000, job_timeout=30)
medium_queue.enqueue(etl_pipeline, "NASDAQ-Weekly", 200, job_timeout=30)
low_queue.enqueue(data_ingestion, "CSV-Archive", 50, job_timeout=30)

print(f"[Queue] High priority jobs: {len(high_queue)}")
print(f"[Queue] Medium priority jobs: {len(medium_queue)}")
print(f"[Queue] Low priority jobs: {len(low_queue)}")
print("\n[Queue] Now run: rq worker high medium low")