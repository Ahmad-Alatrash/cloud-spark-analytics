"""Private S3-compatible cloud object store, and a local adapter for tests only."""
import json, shutil
from functools import lru_cache
from config import PROVIDER, BUCKET, LOCAL_ROOT, S3_ENDPOINT, S3_REGION

@lru_cache(maxsize=1)
def client():
    import boto3
    from botocore.config import Config
    return boto3.client("s3",endpoint_url=S3_ENDPOINT,region_name=S3_REGION,
                        config=Config(signature_version="s3v4",
                                      s3={"addressing_style":"path"},
                                      retries={"max_attempts":3,"mode":"standard"}))

def validate_key(key):
    if not key or any(x in ("",".","..") for x in key.split("/")) or "\\" in key:
        raise ValueError("Invalid object key")
    return key

def local(key):
    return LOCAL_ROOT/validate_key(key)

def verify():
    if PROVIDER=="s3":
        from botocore.exceptions import ClientError
        if not BUCKET:raise RuntimeError("S3_BUCKET is required")
        try:client().head_bucket(Bucket=BUCKET)
        except ClientError as e:
            if str(e.response.get("Error",{}).get("Code")) not in ("404","NoSuchBucket","NotFound"):
                raise
            params={"Bucket":BUCKET}
            if S3_REGION!="us-east-1":
                params["CreateBucketConfiguration"]={"LocationConstraint":S3_REGION}
            client().create_bucket(**params)
        # Ensure credentials also permit listing the dataset and result objects.
        client().list_objects_v2(Bucket=BUCKET,MaxKeys=1)
    elif PROVIDER=="local":LOCAL_ROOT.mkdir(exist_ok=True,parents=True)
    else:raise ValueError("Unsupported storage provider")

def upload_stream(file,key):
    validate_key(key)
    if PROVIDER=="s3":client().upload_fileobj(file,BUCKET,key)
    else:
        dest=local(key);dest.parent.mkdir(parents=True,exist_ok=True)
        with dest.open("wb") as out:shutil.copyfileobj(file,out)

def upload_file(path,key):
    with open(path,"rb") as file:upload_stream(file,key)

def save_json(key,data):
    body=json.dumps(data,allow_nan=False,ensure_ascii=False,default=str).encode()
    validate_key(key)
    if PROVIDER=="s3":client().put_object(Bucket=BUCKET,Key=key,Body=body,ContentType="application/json")
    else:
        dest=local(key);dest.parent.mkdir(parents=True,exist_ok=True);dest.write_bytes(body)

def load_json(key):
    validate_key(key)
    if PROVIDER=="s3":
        obj=client().get_object(Bucket=BUCKET,Key=key)["Body"]
        try:raw=obj.read()
        finally:obj.close()
    else:raw=local(key).read_bytes()
    return json.loads(raw)

def list_files(prefix,limit=500):
    if PROVIDER=="s3":
        objects=client().get_paginator("list_objects_v2").paginate(
            Bucket=BUCKET,Prefix=prefix,PaginationConfig={"MaxItems":limit,"PageSize":min(1000,limit)})
        result=[]
        for page in objects:
            result.extend({"name":obj["Key"][len(prefix):],"size_bytes":obj["Size"]}
                          for obj in page.get("Contents",[]) if obj["Key"]!=prefix)
        return result[:limit]
    root=LOCAL_ROOT/prefix
    return [{"name":str(p.relative_to(root)),"size_bytes":p.stat().st_size}
            for p in sorted(root.rglob("*")) if p.is_file()][:limit]

def open_object(key):
    validate_key(key)
    if PROVIDER=="s3":return client().get_object(Bucket=BUCKET,Key=key)["Body"]
    return local(key).open("rb")
