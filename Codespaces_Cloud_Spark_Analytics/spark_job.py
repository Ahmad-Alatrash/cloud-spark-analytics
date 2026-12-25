"""PySpark job entrypoint. Reads and writes cloud object URIs, not web-server copies."""
import json, math, os, sys, time
from functools import reduce
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import RegressionEvaluator, ClusteringEvaluator
from pyspark.ml.stat import Correlation
from pyspark import StorageLevel
from config import storage_uri, apply_storage, PROVIDER
from storage import save_json

SEED=42
INTERNAL="__analytics_"
def col(name):
    return F.col("`"+name.replace("`","``")+"`")

def json_safe(value):
    if isinstance(value,float) and not math.isfinite(value):return None
    if isinstance(value,dict):return {str(k):json_safe(v) for k,v in value.items()}
    if hasattr(value,"asDict"):return json_safe(value.asDict(recursive=True))
    if isinstance(value,(list,tuple)):return [json_safe(v) for v in value]
    if hasattr(value,"tolist"):return json_safe(value.tolist())
    if isinstance(value,(str,int,float,bool)) or value is None:return value
    return str(value)

def missing_expr(field):
    c=col(field.name)
    expr=c.isNull()
    if isinstance(field.dataType,(T.DoubleType,T.FloatType)): expr=expr|F.isnan(c)
    if isinstance(field.dataType,T.StringType): expr=expr|(F.trim(c)=="")
    return expr

def load(spark,dataset):
    uri=storage_uri(dataset["object_key"])
    fmt=dataset["format"]
    if fmt=="csv": df=spark.read.option("header",True).option("inferSchema",True).option("mode","FAILFAST").csv(uri)
    elif fmt=="json":
        df=spark.read.option("mode","FAILFAST").option("multiLine",bool(dataset.get("multiline_json"))).json(uri)
    elif fmt=="parquet":df=spark.read.parquet(uri)
    else:raise ValueError("Unsupported format")
    if not df.columns:raise ValueError("The dataset has no columns")
    if len(set(n.lower() for n in df.columns))!=len(df.columns):raise ValueError("Duplicate or case-conflicting column names")
    if any(n.startswith(INTERNAL) for n in df.columns):raise ValueError("Column names starting with __analytics_ are reserved")
    # Cloud object-storage Parquet is splittable. Repartition tiny inputs so parallel operations can use the cluster.
    return df

def profile(df,size_bytes):
    total=df.count(); fields=df.schema.fields; rows=[]
    # Batched aggregations avoid constructing an excessively wide aggregation plan.
    for start in range(0,len(fields),24):
        batch=fields[start:start+24]; metrics=[]
        for i,f in enumerate(batch):
            c=col(f.name); m=missing_expr(f)
            metrics.append(F.sum(F.when(m,1).otherwise(0)).alias(f"m{i}"))
            if not isinstance(f.dataType,(T.ArrayType,T.MapType,T.StructType)):
                metrics.append(F.approx_count_distinct(F.when(~m,c)).alias(f"d{i}"))
            if isinstance(f.dataType,T.NumericType):
                v=F.when(~m,c.cast("double"))
                metrics.extend([F.min(v).alias(f"min{i}"),F.max(v).alias(f"max{i}"),F.avg(v).alias(f"mean{i}")])
        values=df.agg(*metrics).first().asDict()
        for i,f in enumerate(batch):
            missing=int(values.get(f"m{i}") or 0)
            rows.append({"name":f.name,"type":f.dataType.simpleString(),"numeric":isinstance(f.dataType,T.NumericType),
                         "missing":missing,"missing_percent":round(100*missing/total,3) if total else 0,
                         "distinct_estimate":values.get(f"d{i}"),"min":values.get(f"min{i}"),
                         "max":values.get(f"max{i}"),"mean":values.get(f"mean{i}")})
    return {"row_count":total,"column_count":len(fields),"source_size_bytes":size_bytes,
            "partition_count":df.rdd.getNumPartitions(),"columns":json_safe(rows),
            "preview":json_safe(df.limit(10).collect()),"distinct_method":"approx_count_distinct"}

def prepare(df,missing,duplicates):
    before=None
    if missing=="drop":
        predicate=reduce(lambda x,y:x|y,(missing_expr(f) for f in df.schema.fields))
        df=df.filter(~predicate)
    elif missing=="fill":
        numeric=[f for f in df.schema.fields if isinstance(f.dataType,T.NumericType)]
        means=df.agg(*[F.avg(F.when(~missing_expr(f),col(f.name).cast("double"))).alias(f"m{i}")
                       for i,f in enumerate(numeric)]).first().asDict() if numeric else {}
        replacements={f.name:means[f"m{i}"] for i,f in enumerate(numeric)}
        new=[]
        for f in df.schema.fields:
            v=col(f.name)
            if f.name in replacements and replacements[f.name] is not None:
                # Use a double for fractional mean imputation, not an integer-truncated mean.
                v=F.when(missing_expr(f),F.lit(replacements[f.name])).otherwise(v.cast("double"))
            elif isinstance(f.dataType,T.StringType):
                v=F.when(missing_expr(f),F.lit("Unknown")).otherwise(v)
            new.append(v.alias(f.name))
        df=df.select(*new)
    if duplicates:df=df.dropDuplicates()
    return df

def numeric_data(df,names):
    numeric_names={f.name for f in df.schema.fields if isinstance(f.dataType,T.NumericType)}
    if not set(names)<=numeric_names:raise ValueError("ML columns must be numeric")
    aliases=[f"{INTERNAL}c{i}" for i in range(len(names))]
    frame=df.select(*[col(n).cast("double").alias(a) for n,a in zip(names,aliases)])
    frame=frame.dropna()
    for a in aliases: frame=frame.filter((F.col(a)!=float("inf"))&(F.col(a)!=float("-inf")))
    return frame,aliases

def write_frame(df,prefix,filename):
    key=f"{prefix}/{filename}"
    df.write.mode("overwrite").parquet(storage_uri(key))
    return key+"/"

def regression(df,features,target,prefix):
    data,alias=numeric_data(df,features+[target]); labels=alias[-1]; columns=alias[:-1]
    data=data.persist(StorageLevel.MEMORY_AND_DISK);count=data.count()
    if count<20: raise ValueError("Regression requires at least 20 complete numeric observations.")
    train,test=data.randomSplit([0.8,0.2],seed=SEED)
    train=train.persist();test=test.persist()
    tr,te=train.count(),test.count()
    if tr<2 or te<2:raise ValueError("Insufficient training or test observations")
    model=Pipeline(stages=[VectorAssembler(inputCols=columns,outputCol="features"),
                           LinearRegression(labelCol=labels,featuresCol="features",maxIter=50,regParam=0.01)]).fit(train)
    pred=model.transform(test)
    result={m:RegressionEvaluator(labelCol=labels,predictionCol="prediction",metricName=m).evaluate(pred)
            for m in ["rmse","mae","r2"]}
    result.update({"target":target,"features":features,"usable_rows":count,"train_rows":tr,"test_rows":te,
                   "coefficients":dict(zip(features,model.stages[-1].coefficients.tolist())),
                   "intercept":model.stages[-1].intercept,"seed":SEED,
                   "preview":json_safe(pred.select(F.col(labels).alias("actual"),"prediction").limit(20).collect())})
    artifacts=[write_frame(pred.select(F.col(labels).alias("actual"),"prediction"),prefix,"predictions.parquet")]
    model.write().overwrite().save(storage_uri(prefix+"/model"))
    artifacts.append(prefix+"/model/")
    data.unpersist();train.unpersist();test.unpersist()
    return result,artifacts

def kmeans(df,features,k,prefix):
    data,aliases=numeric_data(df,features);data=data.persist(StorageLevel.MEMORY_AND_DISK)
    n=data.count()
    if n<max(k+1,10):raise ValueError("Not enough complete rows for the selected k")
    model=Pipeline(stages=[VectorAssembler(inputCols=aliases,outputCol="raw_features"),
         StandardScaler(inputCol="raw_features",outputCol="features",withStd=True,withMean=True),
         KMeans(featuresCol="features",k=k,seed=SEED,maxIter=30)]).fit(data)
    pred=model.transform(data).persist()
    sizes=pred.groupBy("prediction").count().orderBy("prediction").collect()
    if len(sizes)<2:raise ValueError("K-means produced fewer than two nonempty clusters; select different features")
    silhouette=ClusteringEvaluator().evaluate(pred)
    result={"features":features,"k":k,"usable_rows":n,"silhouette":silhouette,
            "training_cost":model.stages[-1].summary.trainingCost,
            "cluster_sizes":json_safe(sizes),"standardized_centers":[x.tolist() for x in model.stages[-1].clusterCenters()],
            "seed":SEED}
    out=pred.select(*[F.col(a).alias(n) for n,a in zip(features,aliases)],F.col("prediction").alias("cluster"))
    artifacts=[write_frame(out,prefix,"clusters.parquet")]
    model.write().overwrite().save(storage_uri(prefix+"/model"));artifacts.append(prefix+"/model/")
    pred.unpersist();data.unpersist()
    return result,artifacts

def correlate(df,features,prefix):
    data,aliases=numeric_data(df,features);data=data.persist(StorageLevel.MEMORY_AND_DISK);n=data.count()
    if n<3:raise ValueError("Correlation requires at least three complete rows")
    vector=VectorAssembler(inputCols=aliases,outputCol="features").transform(data)
    matrix=Correlation.corr(vector,"features","pearson").first()[0].toArray().tolist()
    results=[{"feature_a":features[i],"feature_b":features[j],"pearson":json_safe(matrix[i][j])}
             for i in range(len(features)) for j in range(i+1,len(features))]
    if not results:raise ValueError("Choose at least two features")
    pair_df=df.sparkSession.createDataFrame([(r["feature_a"],r["feature_b"],r["pearson"]) for r in results],
                     "feature_a string, feature_b string, pearson double")
    artifacts=[write_frame(pair_df,prefix,"correlations.parquet")]
    data.unpersist()
    return {"features":features,"usable_rows":n,"matrix":json_safe(matrix),"pairs":results},artifacts

def aggregate(df,group,metric,prefix):
    # Rename working columns to avoid ambiguity with arbitrary user-provided names.
    src=df.select(col(group).alias("group"),*( [col(metric).cast("double").alias("metric")] if metric else []))
    counts=[F.count("*").alias("count")]
    if metric:counts.extend([F.avg("metric").alias("mean"),F.sum("metric").alias("sum")])
    grouped=src.groupBy("group").agg(*counts)
    preview=json_safe(grouped.orderBy(F.desc("count")).limit(25).collect())
    artifacts=[write_frame(grouped,prefix,"groups.parquet")]
    return {"group":group,"metric":metric,"number_of_groups":grouped.count(),"top_groups":preview},artifacts

def executor_count(spark):
    if spark.sparkContext.master.startswith("local"):return 0
    return int(spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size())-1

def run(spec):
    builder=SparkSession.builder.appName(f"Cloud analytics {spec['_id'][:12]}").config("spark.sql.caseSensitive","true")
    spark=apply_storage(builder).getOrCreate();spark.sparkContext.setLogLevel("WARN")
    raw=None;clean=None
    try:
        # Wait until the requested worker slots are actually registered. Local test is explicitly marked.
        if not spark.sparkContext.master.startswith("local"):
            until=time.monotonic()+120
            while executor_count(spark)<spec["workers"] and time.monotonic()<until:
                time.sleep(2)
        initial_executors=executor_count(spark)
        if not spark.sparkContext.master.startswith("local") and initial_executors!=spec["workers"]:
            raise RuntimeError(f"Expected {spec['workers']} executors, found {initial_executors}.")
        started=time.monotonic();raw=load(spark,spec["dataset"]).repartition(32).persist(StorageLevel.MEMORY_AND_DISK)
        task=spec["task"]; prefix=spec["prefix"]; size=spec["dataset"]["size_bytes"]
        result={"task":task,"dataset_name":spec["dataset"]["name"],"requested_workers":spec["workers"],
                "execution_mode":spec["execution_mode"],"cloud_platform":spec.get("cloud_platform","local"),"storage_provider":PROVIDER,"initial_executors":initial_executors,
                "parameters":{k:spec.get(k) for k in ["missing","duplicates","features","target","group","metric","k"]}}
        artifacts=[]
        if task=="inspect":
            result["profile"]=profile(raw,size)
            if not result["profile"]["row_count"]:raise ValueError("No data rows were found")
        else:
            clean=prepare(raw,spec["missing"],spec["duplicates"]).persist(StorageLevel.MEMORY_AND_DISK)
            if task=="prepare":
                result["before"]=profile(raw,size);result["profile"]=profile(clean,size)
                result["removed_rows"]=result["before"]["row_count"]-result["profile"]["row_count"]
                artifacts.append(write_frame(clean,prefix,"prepared.parquet"))
            elif task=="regression":result["results"],artifacts=regression(clean,spec["features"],spec["target"],prefix)
            elif task=="kmeans":result["results"],artifacts=kmeans(clean,spec["features"],spec["k"],prefix)
            elif task=="correlation":result["results"],artifacts=correlate(clean,spec["features"],prefix)
            elif task=="aggregate":result["results"],artifacts=aggregate(clean,spec["group"],spec["metric"],prefix)
            else:raise ValueError("Unrecognized task")
        result["executors"]=executor_count(spark)
        result["spark_application_id"]=spark.sparkContext.applicationId
        result["processing_seconds"]=round(time.monotonic()-started,3)
        result["artifacts"]=artifacts
        save_json(prefix+"/summary.json",json_safe(result))
        print("COMPLETED",json.dumps({"task":task,"seconds":result["processing_seconds"],"executors":result["executors"]}))
    finally:
        if clean is not None:clean.unpersist()
        if raw is not None:raw.unpersist()
        spark.stop()

if __name__=="__main__":
    with open(sys.argv[1],encoding="utf8") as f:run(json.load(f))
