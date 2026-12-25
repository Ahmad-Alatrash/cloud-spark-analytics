"""Cloud Analytics API and user interface."""
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
import re, threading, time, uuid
from fastapi import FastAPI, File, UploadFile, HTTPException
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from config import BASE, FORMATS, MAX_BYTES, TASKS
from storage import verify, upload_stream, list_files, open_object
from models import JobRequest
from store import datasets, jobs, init, new_job, utc, load_json
from runner import run_loop, cluster_info

@asynccontextmanager
async def lifespan(app):
    for attempt in range(30):
        try: verify(); init(); break
        except Exception:
            if attempt == 29: raise
            time.sleep(2)
    stop=threading.Event()
    worker=threading.Thread(target=run_loop,args=(stop,),daemon=True)
    worker.start()
    yield
    stop.set()

app=FastAPI(title="Cloud Spark Analytics",lifespan=lifespan)
app.mount("/static",StaticFiles(directory=BASE/"web"),name="static")

@app.get("/",response_class=HTMLResponse)
def index():
    return (BASE/"web"/"index.html").read_text(encoding="utf8")

def clean_id(value):
    if not re.fullmatch(r"[0-9a-f]{32}",value):
        raise HTTPException(404,"Not found")
    return value

@app.get("/api/cluster")
def cluster():
    return cluster_info()

@app.get("/api/datasets")
def list_datasets():
    return list(datasets.find().sort("created_at",-1).limit(100))

@app.post("/api/datasets",status_code=201)
def upload(file: UploadFile=File(...)):
    name=Path((file.filename or "").replace("\\","/")).name
    fmt=Path(name).suffix.lower().lstrip(".")
    if fmt not in FORMATS:
        raise HTTPException(400,"Choose a CSV, JSON or Parquet dataset.")
    file.file.seek(0,2); size=file.file.tell(); file.file.seek(0)
    if size==0: raise HTTPException(400,"The dataset is empty.")
    sample=file.file.read(4096).lstrip();file.file.seek(0)
    multiline_json=fmt=="json" and (sample.startswith(b"[") or sample.splitlines()[0].strip()==b"{" if sample else False)
    if size>MAX_BYTES: raise HTTPException(413,f"File exceeds {MAX_BYTES//1024//1024} MB.")
    did=uuid.uuid4().hex
    key=f"datasets/{did}/source.{fmt}"
    try:
        upload_stream(file.file,key)
        doc={"_id":did,"name":name,"format":fmt,"size_bytes":size,"object_key":key,
             "created_at":utc(),"validation":"pending","profile_job":None,"columns":[],"multiline_json":multiline_json}
        datasets.insert_one(doc)
        jid=uuid.uuid4().hex
        new_job(jid,JobRequest(dataset_id=did,task="inspect").model_dump())
        return {"dataset":doc,"job_id":jid}
    except Exception as exc:
        raise HTTPException(503,"Upload or queue unavailable. Check storage and metadata services.") from exc
    finally: file.file.close()

@app.post("/api/jobs",status_code=202)
def submit(req: JobRequest):
    dataset=datasets.find_one({"_id":req.dataset_id})
    if not dataset: raise HTTPException(404,"Dataset not found.")
    if req.task!="inspect" and dataset["validation"]!="valid":
        raise HTTPException(409,"Wait for successful dataset inspection before continuing.")
    # Validate names against the observed schema, never accept arbitrary expressions.
    names={c["name"] for c in dataset.get("columns",[])}
    numeric={c["name"] for c in dataset.get("columns",[]) if c.get("numeric")}
    selected=set(req.features+[x for x in [req.target, req.group, req.metric] if x])
    if selected-names: raise HTTPException(422,"A selected column does not exist.")
    if set(req.features)-numeric or (req.target and req.target not in numeric) or (req.metric and req.metric not in numeric):
        raise HTTPException(422,"Select numeric columns for features, target and aggregation metric.")
    job=new_job(uuid.uuid4().hex,req.model_dump())
    return job

@app.get("/api/jobs")
def history(dataset_id: str|None=None):
    query={"dataset_id":clean_id(dataset_id)} if dataset_id else {}
    return list(jobs.find(query).sort("created_at",-1).limit(200))

@app.get("/api/jobs/{job_id}")
def detail(job_id: str):
    job=jobs.find_one({"_id":clean_id(job_id)})
    if not job: raise HTTPException(404,"Job not found.")
    return job

@app.get("/api/jobs/{job_id}/summary")
def summary(job_id: str):
    job=detail(job_id)
    if job["status"]!="completed": raise HTTPException(409,"The job is not completed.")
    return load_json(job["summary_key"])

@app.get("/api/jobs/{job_id}/files")
def files(job_id: str):
    job=detail(job_id)
    if job["status"] not in ("completed","failed"): return []
    prefix=f"jobs/{job_id}/"
    return [f for f in list_files(prefix) if f["name"] and not f["name"].split("/")[-1].startswith(("_","."))]

@app.get("/api/jobs/{job_id}/download")
def download(job_id: str, name: str="summary.json"):
    job=detail(job_id)
    if job["status"] not in ("completed","failed"): raise HTTPException(409,"Job has not finished.")
    if not name or any(p in ("",".","..") for p in name.split("/")) or "\\" in name:
        raise HTTPException(400,"Invalid file name.")
    try:
        obj=open_object(f"jobs/{job_id}/{name}")
    except Exception as exc: raise HTTPException(404,"File not found.") from exc
    def chunks():
        try:
            while chunk:=obj.read(1024*1024): yield chunk
        finally: obj.close()
    safe=re.sub(r"[^A-Za-z0-9_.-]","_",name.replace("/","_"))
    return StreamingResponse(chunks(),media_type="application/octet-stream",
                             headers={"Content-Disposition":f'attachment; filename="{safe}"'})
