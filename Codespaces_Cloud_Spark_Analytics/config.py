"""Configuration for private S3-compatible storage on a cloud VM."""
import os
from pathlib import Path

BASE=Path(__file__).resolve().parent
BUCKET=os.getenv("S3_BUCKET","spark-analytics")
PROVIDER=os.getenv("STORAGE_PROVIDER","local")
S3_ENDPOINT=os.getenv("S3_ENDPOINT","http://seaweedfs:8333")
S3_REGION=os.getenv("AWS_DEFAULT_REGION","us-east-1")
CLOUD_PLATFORM=os.getenv("CLOUD_PLATFORM","local")
CODESPACE_NAME=os.getenv("CODESPACE_NAME","")
LOCAL_ROOT=Path(os.getenv("LOCAL_DATA_DIR",str(BASE/"data"))).resolve()
MONGO_URL=os.getenv("MONGO_URL","mongodb://localhost:27017")
MASTER=os.getenv("SPARK_MASTER","local[2]")
MASTER_HTTP=os.getenv("SPARK_MASTER_HTTP","")
MAX_BYTES=int(os.getenv("MAX_UPLOAD_MB","1024"))*1024*1024
WORKERS=(1,2,4,8)
FORMATS={"csv","json","parquet"}
TASKS={"inspect":"Dataset inspection","prepare":"Data preparation","regression":"Linear regression",
       "kmeans":"K-means clustering","correlation":"Feature correlation","aggregate":"Grouped aggregation"}
ANALYTICS={"regression","kmeans","correlation","aggregate"}

def storage_uri(key):
    if PROVIDER=="s3":return f"s3a://{BUCKET}/{key}"
    if PROVIDER=="local":return str(LOCAL_ROOT/key)
    raise ValueError("Unsupported storage provider")

def apply_storage(builder):
    if PROVIDER=="s3":
        # Worker and driver containers receive credentials through their environment.
        options={
            "spark.hadoop.fs.s3a.impl":"org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.endpoint":S3_ENDPOINT,
            "spark.hadoop.fs.s3a.path.style.access":"true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled":str(S3_ENDPOINT.startswith("https://")).lower(),
            "spark.hadoop.fs.s3a.aws.credentials.provider":"com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
            "spark.hadoop.fs.s3a.endpoint.region":S3_REGION,
            "spark.hadoop.fs.s3a.connection.maximum":"32",
            "spark.hadoop.fs.s3a.fast.upload":"true",
        }
        for k,v in options.items():builder=builder.config(k,v)
    return builder
