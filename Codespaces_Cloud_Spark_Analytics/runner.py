"""Single queued job dispatcher. Each job runs as a separate Spark application."""
import json, os, subprocess, tempfile, threading, time
from urllib.request import urlopen
from config import BASE, MASTER, MASTER_HTTP, PROVIDER, CLOUD_PLATFORM, CODESPACE_NAME
from storage import upload_file, load_json
from store import jobs, datasets, claim_job, utc

def cluster_info():
    if MASTER.startswith("local"):
        return {"mode":"local-test", "workers":0, "message":"Local testing is not cloud execution."}
    try:
        with urlopen(MASTER_HTTP, timeout=4) as response:
            state=json.load(response)
        live=[w for w in state.get("workers", []) if w.get("state")=="ALIVE"]
        cores=sum(int(w.get("cores",0))-int(w.get("coresused",0)) for w in live)
        return {"mode":"standalone", "workers":len(live),"free_cores":cores,"master":MASTER,"cloud_platform":CLOUD_PLATFORM,"storage_provider":PROVIDER}
    except Exception:
        return {"mode":"standalone","workers":0,"free_cores":0,"message":"Spark master is not reachable."}

def command(specfile, n, jid):
    master = f"local[{n}]" if MASTER.startswith("local") else MASTER
    cmd = ["spark-submit","--master",master,"--deploy-mode","client","--name",f"analytics-{jid[:12]}",
           "--driver-memory",os.getenv("SPARK_DRIVER_MEMORY","2g"),"--conf","spark.dynamicAllocation.enabled=false",
           "--conf","spark.sql.shuffle.partitions=32","--conf","spark.ui.showConsoleProgress=false",
           "--conf","spark.sql.adaptive.enabled=false"]
    if not master.startswith("local"):
        cmd += ["--executor-memory",os.getenv("SPARK_EXECUTOR_MEMORY","2g"),
                "--executor-cores","1","--total-executor-cores",str(n),
                "--conf","spark.cores.max="+str(n),"--conf","spark.executor.instances="+str(n),
                "--conf","spark.scheduler.minRegisteredResourcesRatio=1.0",
                "--conf","spark.scheduler.maxRegisteredResourcesWaitingTime=120s",
                "--conf","spark.driver.bindAddress=0.0.0.0",
                "--conf","spark.driver.host="+os.getenv("SPARK_DRIVER_HOST","app")]
    return cmd+[str(BASE/"spark_job.py"),str(specfile)]

def execute(job):
    jid=job["_id"]
    prefix=f"jobs/{jid}"
    started=time.monotonic()
    dataset=datasets.find_one({"_id":job["dataset_id"]})
    if not dataset: raise ValueError("Dataset is missing.")
    if not MASTER.startswith("local"):
        # Allow workers to register after a deployment, but never silently reduce resources.
        deadline=time.monotonic()+120
        while True:
            info=cluster_info()
            if info.get("free_cores",0)>=job["workers"] and info.get("workers",0)>=job["workers"]: break
            if time.monotonic()>=deadline: raise RuntimeError(f"Requested {job['workers']} worker(s); available cluster: {info}")
            time.sleep(3)
    spec={**job,"dataset":dataset,"prefix":prefix,"cloud_platform":CLOUD_PLATFORM,"execution_mode":"local-test" if MASTER.startswith("local") else "standalone"}
    with tempfile.TemporaryDirectory() as td:
        specfile=os.path.join(td,"spec.json")
        log=os.path.join(td,"spark.log")
        with open(specfile,"w",encoding="utf8") as f: json.dump(spec,f,default=str)
        error=None
        t0=time.monotonic()
        with open(log,"wb") as out:
            proc=subprocess.Popen(command(specfile,job["workers"],jid),stdout=out,stderr=subprocess.STDOUT)
            try: rc=proc.wait(timeout=int(os.getenv("JOB_TIMEOUT_SECONDS","7200")))
            except subprocess.TimeoutExpired:
                proc.terminate()
                try: proc.wait(timeout=15)
                except subprocess.TimeoutExpired: proc.kill(); proc.wait()
                rc=-1; error="Spark job exceeded its time limit."
        wall=round(time.monotonic()-t0,3)
        upload_file(log,f"{prefix}/spark.log")
        if rc:
            with open(log,"rb") as f:
                f.seek(max(0,os.path.getsize(log)-8000)); tail=f.read().decode(errors="replace")
            # Return useful diagnostics; full log is saved separately.
            raise RuntimeError(error or ("Spark process failed: "+tail[-2200:]))
        report=load_json(f"{prefix}/summary.json")
        actual=report.get("executors")
        # A completed run with insufficient allocated resources is not a valid benchmark.
        valid=PROVIDER=="s3" and CLOUD_PLATFORM=="github-codespaces" and bool(CODESPACE_NAME) and spec["execution_mode"]=="standalone" and actual==job["workers"] and report.get("initial_executors")==job["workers"]
        jobs.update_one({"_id":jid},{"$set":{"status":"completed","finished_at":utc(),
             "wall_seconds":wall,"compute_seconds":report["processing_seconds"],
             "actual_executors":actual,"execution_mode":spec["execution_mode"],
             "benchmark_valid":valid,"cloud_platform":CLOUD_PLATFORM,"summary_key":f"{prefix}/summary.json","log_key":f"{prefix}/spark.log"}})
        if job["task"]=="inspect":
            datasets.update_one({"_id":dataset["_id"]},{"$set":{"profile_job":jid,"validation":"valid",
                                "columns":report["profile"]["columns"]}})
    return time.monotonic()-started

def run_loop(stop: threading.Event):
    while not stop.is_set():
        try:
            job=claim_job()
            if not job:
                stop.wait(0.8); continue
            try: execute(job)
            except Exception as exc:
                jobs.update_one({"_id":job["_id"]},{"$set":{"status":"failed","finished_at":utc(),
                    "error":str(exc)[-2400:],"log_key":f"jobs/{job['_id']}/spark.log"}})
                if job["task"]=="inspect":
                    datasets.update_one({"_id":job["dataset_id"]},{"$set":{"validation":"invalid"}})
        except Exception:
            stop.wait(2)
