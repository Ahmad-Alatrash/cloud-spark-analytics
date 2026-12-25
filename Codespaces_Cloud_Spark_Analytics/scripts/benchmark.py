"""Run the requirement's real cloud jobs. No estimated/example timings."""
import argparse, csv, html, json, statistics, time
from pathlib import Path
from urllib.request import Request, urlopen

WORKERS=(1,2,4,8)
def api(url, data=None):
    req=Request(url,data=json.dumps(data).encode() if data is not None else None,
                headers={"Content-Type":"application/json"})
    with urlopen(req,timeout=120) as r:return json.load(r)

def wait(base,jid):
    start=time.monotonic()
    while time.monotonic()-start<7500:
        job=api(base+"/api/jobs/"+jid)
        if job["status"]=="completed":return job
        if job["status"]=="failed":raise RuntimeError(job.get("error","Cloud job failed"))
        time.sleep(5)
    raise TimeoutError(jid)

def write_csv(path, rows):
    with path.open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

def chart(rows, metric, label, path):
    # Actual measured means only; SVG renders in a browser and can be inserted in a report.
    width,height=760,400;left,right,top,bottom=85,720,45,330
    ymax=max(r[metric] for r in rows)*1.18 or 1
    def x(n):return left+(WORKERS.index(n))*(right-left)/max(1,len(WORKERS)-1)
    def y(v):return bottom-v/ymax*(bottom-top)
    parts=[f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
           '<rect width="100%" height="100%" fill="white"/>',
           f'<text x="380" y="24" font-family="Arial" font-size="18" text-anchor="middle">{label}</text>']
    for i in range(6):
        val=ymax*i/5;pos=y(val)
        parts += [f'<path d="M{left} {pos} H{right}" stroke="#ddd"/>',
                  f'<text x="{left-10}" y="{pos+4}" text-anchor="end" font-family="Arial" font-size="12">{val:.2f}</text>']
    for n in WORKERS:
        parts.append(f'<text x="{x(n)}" y="{bottom+24}" font-family="Arial" text-anchor="middle">{n}</text>')
    parts.append(f'<path d="M{left} {top} V{bottom} H{right}" fill="none" stroke="#111"/>')
    tasks=list(dict.fromkeys(r["task"] for r in rows)); colors=["#1765A6","#C55A11"]
    for i, task in enumerate(tasks):
        rr=[r for r in rows if r["task"]==task];color=colors[i]
        pts=" ".join(f'{x(r["workers"])},{y(r[metric])}' for r in rr)
        parts.append(f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="3"/>')
        for r in rr:parts.append(f'<circle cx="{x(r["workers"])}" cy="{y(r[metric])}" r="5" fill="{color}"/>')
        parts.append(f'<text x="{130+i*290}" y="386" fill="{color}" font-family="Arial" font-size="14">{html.escape(task)}</text>')
    parts.append('<text x="402" y="373" text-anchor="middle" font-family="Arial" font-size="13">Worker containers (1 executor each)</text></svg>')
    path.write_text("\n".join(parts),encoding="utf8")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--base",default="http://localhost:8000")
    p.add_argument("--config",required=True)
    p.add_argument("--out",default="results")
    p.add_argument("--workers",default="1,2,4,8",help="Use the closest available configuration only if necessary")
    global WORKERS
    a=p.parse_args();base=a.base.rstrip("/")
    WORKERS=tuple(int(n) for n in a.workers.split(","))
    if WORKERS not in ((1,2),(1,2,4),(1,2,4,8)):raise SystemExit("Workers must be 1,2; 1,2,4; or 1,2,4,8.")
    cfg=json.loads(Path(a.config).read_text())
    out=Path(a.out);out.mkdir(parents=True,exist_ok=True)
    if (out/"measurements.csv").exists():raise SystemExit("Use a new output directory to preserve original evidence.")
    tasks=cfg["tasks"]
    if len(tasks)!=2 or len({t["task"] for t in tasks})!=2:raise SystemExit("Specify exactly two distinct analytic tasks.")
    dataset_id=cfg["dataset_id"]
    ds=next((d for d in api(base+"/api/datasets") if d["_id"]==dataset_id),None)
    if not ds or ds["validation"]!="valid":raise SystemExit("Upload and inspect the selected dataset first.")
    (out/"configuration.json").write_text(json.dumps({"dataset":ds,"tasks":tasks,"workers":WORKERS,"repetitions":3},indent=2))
    cluster=api(base+"/api/cluster")
    if cluster.get("mode")!="standalone" or cluster.get("cloud_platform")!="github-codespaces" or cluster.get("storage_provider")!="s3" or cluster.get("workers",0)<max(WORKERS):raise SystemExit("Requested live Spark workers in GitHub Codespaces with S3 storage are required.")
    raw=[]
    for rep in range(1,4):
        # Alternate worker order across repetitions, mitigating order bias.
        order=WORKERS if rep%2 else WORKERS[::-1]
        for task in tasks:
            for n in order:
                req={**task,"dataset_id":dataset_id,"workers":n,"benchmark":True}
                job=api(base+"/api/jobs",req)
                print(f'{task["task"]}: {n} workers, run {rep} | {job["_id"]}',flush=True)
                done=wait(base,job["_id"])
                if not done.get("benchmark_valid") or done.get("actual_executors")!=n or done.get("execution_mode")!="standalone":
                    raise RuntimeError("Run invalid: not verified Codespaces + S3 storage + standalone with requested executors")
                result=api(base+"/api/jobs/"+job["_id"]+"/summary")
                (out/f'{job["_id"]}.json').write_text(json.dumps(result,indent=2))
                raw.append({"task":task["task"],"workers":n,"repeat":rep,"job_id":job["_id"],
                    "spark_application_id":result["spark_application_id"],"cloud_platform":result.get("cloud_platform"),
                    "compute_seconds":done["compute_seconds"],"wall_seconds":done["wall_seconds"],
                    "actual_executors":done["actual_executors"]})
                write_csv(out/"measurements.csv",raw)
    summary=[]
    for t in tasks:
        name=t["task"];times={n:[r["compute_seconds"] for r in raw if r["task"]==name and r["workers"]==n] for n in WORKERS}
        if any(len(v)!=3 or min(v)<=0 for v in times.values()):raise RuntimeError("Incomplete benchmark.")
        t1=statistics.mean(times[1])
        for n in WORKERS:
            mean=statistics.mean(times[n]);s=t1/mean
            summary.append({"task":name,"workers":n,"runs":3,"mean_seconds":round(mean,4),
                "std_seconds":round(statistics.stdev(times[n]),4),"speedup":round(s,4),"efficiency":round(s/n,4),
                "mean_wall_seconds":round(statistics.mean(r["wall_seconds"] for r in raw if r["task"]==name and r["workers"]==n),4)})
    write_csv(out/"summary.csv",summary)
    for metric,label in [("mean_seconds","Mean processing time (seconds)"),("speedup","Speedup (T1 / Tn)"),("efficiency","Efficiency (speedup / n)")]:
        chart(summary,metric,label,out/f"{metric}.svg")
    print("Completed and verified:",out.resolve())
if __name__=="__main__":main()
