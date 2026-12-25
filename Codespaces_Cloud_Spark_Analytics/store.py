"""Persist dataset/job histories in MongoDB and artifacts in object storage."""
from datetime import datetime, timezone
from config import MONGO_URL
from storage import save_json, load_json
from pymongo import MongoClient, ASCENDING, DESCENDING, ReturnDocument

client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000)
db = client["spark_analytics"]
datasets = db["datasets"]
jobs = db["jobs"]

def utc():
    return datetime.now(timezone.utc).isoformat()

def init():
    client.admin.command("ping")
    datasets.create_index([("created_at", DESCENDING)])
    jobs.create_index([("status", ASCENDING), ("created_at", ASCENDING)])
    jobs.create_index([("dataset_id", ASCENDING), ("created_at", DESCENDING)])
    # Single app process; any job interrupted by restart is recorded as failed.
    jobs.update_many({"status":"running"}, {"$set":{"status":"failed","finished_at":utc(),
                        "error":"Service restarted before the job could complete."}})

def new_job(job_id, req):
    doc = {"_id": job_id, **req, "status":"queued", "created_at":utc(),
            "started_at":None, "finished_at":None, "error":None}
    jobs.insert_one(doc)
    return doc

def claim_job():
    return jobs.find_one_and_update({"status":"queued"}, {"$set":{"status":"running","started_at":utc()}},
                                   sort=[("created_at", ASCENDING)], return_document=ReturnDocument.AFTER)

