import redis
import time
import random

def etl_pipeline(job_name: str, data_size: int):
    """Simulates an ETL data pipeline job"""
    print(f"[ETL] Starting pipeline: {job_name}")
    time.sleep(1)
    records_processed = data_size * random.randint(100, 500)
    print(f"[ETL] Processed {records_processed} records")
    return {"status": "success", "records": records_processed}

def model_training(model_name: str, epochs: int):
    """Simulates an ML model training job"""
    print(f"[ML] Training model: {model_name}")
    for epoch in range(epochs):
        time.sleep(0.3)
        accuracy = random.uniform(0.85, 0.99)
        print(f"[ML] Epoch {epoch+1}/{epochs} - accuracy: {accuracy:.4f}")
    return {"status": "success", "final_accuracy": accuracy}

def data_ingestion(source: str, records: int):
    """Simulates a data ingestion job"""
    print(f"[Ingest] Ingesting from: {source}")
    time.sleep(0.5)
    success = random.random() > 0.3
    if not success:
        raise Exception(f"Failed to ingest from {source}")
    print(f"[Ingest] Successfully ingested {records} records")
    return {"status": "success", "ingested": records}