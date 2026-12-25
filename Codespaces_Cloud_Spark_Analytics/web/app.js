"use strict";
const $=id=>document.getElementById(id);
const titles={inspect:"Dataset inspection",prepare:"Data preparation",regression:"Linear regression",kmeans:"K-means clustering",correlation:"Feature correlation",aggregate:"Grouped aggregation"};
let datasets=[], selected="", activeJob="", selectedStatus="", profileKey="";
function el(tag,txt,cls){const e=document.createElement(tag);if(txt!==undefined)e.textContent=String(txt);if(cls)e.className=cls;return e}
function notice(message,ok=false){$("notice").textContent=message;$("notice").className=ok?"success":"error"}
async function api(path,options){const r=await fetch(path,options);if(!r.ok){let data;try{data=await r.json()}catch{data={detail:r.statusText}}const d=data.detail;throw Error(Array.isArray(d)?d.map(x=>x.msg).join("; "):d||"Request failed")}return r.json()}
function statusBadge(status){return el("span",status,"badge "+status)}
function fmt(v){if(v===null||v===undefined)return "—";if(typeof v==="number")return Number.isInteger(v)?String(v):v.toFixed(3);if(typeof v==="object")return JSON.stringify(v);return String(v)}
function size(n){return n>=1048576?(n/1048576).toFixed(2)+" MB":(n/1024).toFixed(2)+" KB"}
function timeStr(s){return s?new Date(s).toLocaleString():"—"}
function option(sel,val,text){const x=el("option",text);x.value=val;sel.append(x)}
function selectOptions(id,cols,empty="Select a column"){const s=$(id),v=s.value;s.replaceChildren();option(s,"",empty);cols.forEach(c=>option(s,c.name,c.name+" ("+c.type+")"));if(cols.some(c=>c.name===v))s.value=v}
function datasetSelected(){return datasets.find(d=>d._id===selected)}
async function reloadDatasets(){
 datasets=await api("/api/datasets");let previous=selected;
 $("dataset").replaceChildren();option($("dataset"),"","Choose a dataset");
 datasets.forEach(d=>option($("dataset"),d._id,d.name+" · "+d.validation));
 if(!datasets.some(d=>d._id===previous))selected=datasets[0]?datasets[0]._id:"";
 $("dataset").value=selected;
 const d=datasetSelected();$("datasetInfo").textContent=d?size(d.size_bytes)+" · "+d.format.toUpperCase()+" · "+d.validation+" · ID: "+d._id:"";
 $("profileBtn").disabled=!d||!d.profile_job;$("submitBtn").disabled=!d||d.validation!=="valid";
 const schemaKey=d?d._id+JSON.stringify(d.columns):"";
 if(schemaKey!==profileKey){
  profileKey=schemaKey;const cols=d?.columns||[], numeric=cols.filter(c=>c.numeric);
  const features=$("features");features.replaceChildren();numeric.forEach((c,i)=>{const label=el("label");const cb=el("input");cb.type="checkbox";cb.value=c.name;cb.checked=i<3;label.append(cb,document.createTextNode(c.name));features.append(label)});
  selectOptions("target",numeric);selectOptions("group",cols);selectOptions("metric",numeric,"Count only");
 }
}
function mode(){const t=$("task").value;$("featureBox").hidden=!["regression","kmeans","correlation"].includes(t);$("targetBox").hidden=t!=="regression";$("kBox").hidden=t!=="kmeans";$("groupBox").hidden=t!=="aggregate"}
async function reloadHistory(){
 const jobs=await api("/api/jobs");const body=$("history");body.replaceChildren();
 if(!jobs.length){const row=el("tr");const td=el("td","No submitted jobs yet.");td.colSpan=6;row.append(td);body.append(row);return}
 for(const j of jobs){const tr=el("tr");[titles[j.task]||j.task,j.workers].forEach(v=>tr.append(el("td",v)));const st=el("td");st.append(statusBadge(j.status));tr.append(st,el("td",j.compute_seconds==null?"—":fmt(j.compute_seconds)+" s"),el("td",timeStr(j.created_at)));const td=el("td"),b=el("button","View","secondary");b.onclick=()=>showJob(j._id).catch(e=>notice(e.message));td.append(b);tr.append(td);body.append(tr)}
}
function table(parent,rows,columns){if(!rows?.length){parent.append(el("p","No records.","muted"));return}const wrap=el("div",undefined,"scroll"),tab=el("table"),thead=el("thead"),head=el("tr"),body=el("tbody");columns.forEach(([key,name])=>head.append(el("th",name)));thead.append(head);tab.append(thead);rows.forEach(row=>{const tr=el("tr");columns.forEach(([key])=>{const value=fmt(row[key]);const td=el("td",value);td.title=value;tr.append(td)});body.append(tr)});tab.append(body);wrap.append(tab);parent.append(wrap)}
function stats(parent,items){const row=el("div",undefined,"stats");for(const [label,value] of items){const item=el("div",undefined,"stat");item.append(el("strong",value),el("small",label));row.append(item)}parent.append(row)}
function profile(parent,p){stats(parent,[["Rows",p.row_count.toLocaleString()],["Columns",p.column_count],["Source size",size(p.source_size_bytes)],["Partitions",p.partition_count]]);parent.append(el("h3","Column statistics"));table(parent,p.columns,[["name","Column"],["type","Type"],["missing","Missing"],["missing_percent","Missing %"],["distinct_estimate","Distinct (approx.)"],["min","Min"],["max","Max"],["mean","Mean"]]);parent.append(el("h3","Data preview (first 10 rows)"));table(parent,p.preview,p.columns.map(c=>[c.name,c.name]))}
function files(parent,job,items){if(!items?.length)return;parent.append(el("h3","Download outputs"));const box=el("div",undefined,"files");items.forEach(f=>{const a=el("a",f.name+" · "+size(f.size_bytes),"download");a.href="/api/jobs/"+job+"/download?name="+encodeURIComponent(f.name);a.download="";box.append(a)});parent.append(box)}
function renderSummary(parent,s){
 if(s.profile){if(s.before)stats(parent,[["Original rows",s.before.row_count],["Rows removed",s.removed_rows],["Prepared rows",s.profile.row_count]]);profile(parent,s.profile)}
 if(s.task==="regression"){const r=s.results;stats(parent,[["RMSE",fmt(r.rmse)],["MAE",fmt(r.mae)],["R²",fmt(r.r2)],["Test rows",r.test_rows]]);parent.append(el("h3","Prediction preview"));table(parent,r.preview,[["actual","Actual"],["prediction","Predicted"]]);parent.append(el("h3","Model coefficients"));table(parent,Object.entries(r.coefficients).map(([name,value])=>({name,value})),[["name","Feature"],["value","Coefficient"]])}
 if(s.task==="kmeans"){const r=s.results;stats(parent,[["Clusters",r.k],["Silhouette",fmt(r.silhouette)],["Training cost",fmt(r.training_cost)],["Usable rows",r.usable_rows]]);parent.append(el("h3","Cluster distribution"));table(parent,r.cluster_sizes,[["prediction","Cluster"],["count","Rows"]]);parent.append(el("h3","Standardized cluster centers"));table(parent,r.standardized_centers.map((c,i)=>Object.fromEntries([["cluster",i],...r.features.map((f,j)=>[f,c[j]])])),[["cluster","Cluster"],...r.features.map(f=>[f,f])])}
 if(s.task==="correlation"){const r=s.results;stats(parent,[["Usable rows",r.usable_rows],["Features",r.features.length]]);parent.append(el("h3","Pearson correlation pairs"));table(parent,r.pairs,[["feature_a","Feature A"],["feature_b","Feature B"],["pearson","Correlation"]])}
 if(s.task==="aggregate"){const r=s.results;stats(parent,[["Groups",r.number_of_groups],["Group column",r.group]]);parent.append(el("h3","Top groups"));table(parent,r.top_groups,[["group","Group"],["count","Count"],...(r.metric?[["mean","Mean"],["sum","Sum"]]:[])])}
}
async function showJob(id,force=false){
 const j=await api("/api/jobs/"+id);if(!force&&activeJob===id&&selectedStatus===j.status&&["completed","failed"].includes(j.status))return;
 activeJob=id;selectedStatus=j.status;
 const parent=$("results");parent.replaceChildren();$("resultState").className="badge "+j.status;$("resultState").textContent=j.status;
 parent.append(el("h3",titles[j.task]||j.task));const info=el("div",undefined,"details");
 ["Requested workers: "+j.workers,"Started: "+timeStr(j.started_at),"Finished: "+timeStr(j.finished_at),"Spark processing: "+(j.compute_seconds??"—")+" seconds","Process execution: "+(j.wall_seconds??"—")+" seconds"].forEach(x=>info.append(el("div",x)));parent.append(info);
 if(j.status==="failed"){parent.append(el("p",j.error||"Job failed.","error"));files(parent,id,await api("/api/jobs/"+id+"/files"));return}
 if(j.status!=="completed"){parent.append(el("p","The job is "+j.status+". Results will appear here automatically.","empty"));return}
 const s=await api("/api/jobs/"+id+"/summary");parent.append(el("p","Spark application: "+s.spark_application_id+" · allocated executors: "+s.executors+" · "+s.execution_mode+" · storage: "+s.storage_provider,"muted"));
 renderSummary(parent,s);files(parent,id,await api("/api/jobs/"+id+"/files"));
}
$("upload").onsubmit=async e=>{e.preventDefault();const f=$("file").files[0];if(!f)return;$("uploadBtn").disabled=true;$("uploadBtn").textContent="Uploading…";try{const form=new FormData();form.append("file",f);const r=await api("/api/datasets",{method:"POST",body:form});selected=r.dataset._id;await reloadDatasets();await showJob(r.job_id,true);await reloadHistory();notice("Dataset uploaded. Spark inspection has been queued.",true)}catch(e){notice(e.message)}finally{$("uploadBtn").disabled=false;$("uploadBtn").textContent="Upload and inspect"}};
$("dataset").onchange=async()=>{selected=$("dataset").value;profileKey="";await reloadDatasets()};$("profileBtn").onclick=()=>{const d=datasetSelected();if(d?.profile_job)showJob(d.profile_job,true).catch(e=>notice(e.message))};$("task").onchange=mode;
$("submitJob").onsubmit=async e=>{e.preventDefault();const d=datasetSelected(),task=$("task").value;if(!d)return;const body={dataset_id:d._id,task,workers:Number($("workers").value),missing:$("missing").value,duplicates:$("duplicates").checked,features:["regression","kmeans","correlation"].includes(task)?Array.from($("features").querySelectorAll("input:checked")).map(e=>e.value):[],target:task==="regression"?$("target").value||null:null,k:Number($("k").value),group:task==="aggregate"?$("group").value||null:null,metric:task==="aggregate"?$("metric").value||null:null};try{if(body.target)body.features=body.features.filter(x=>x!==body.target);const j=await api("/api/jobs",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body)});await showJob(j._id,true);await reloadHistory();notice("Spark job queued.",true)}catch(e){notice(e.message)}};
async function refresh(){try{await reloadDatasets();await reloadHistory();const c=await api("/api/cluster");$("cluster").textContent=c.mode==="local-test"?"Local test only":c.workers+" Spark workers registered";if(c.cloud_platform==="github-codespaces"&&c.workers>0){for(const opt of $("workers").options)opt.disabled=Number(opt.value)>c.workers;if(Number($("workers").value)>c.workers)$("workers").value="1";}if(activeJob)await showJob(activeJob)}catch(e){notice(e.message)}}
$("refresh").onclick=refresh;mode();refresh();setInterval(refresh,5000);
