"""Mock S3 API adapter test (no network; not a MinIO or cloud benchmark)."""
import os,sys,io,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
os.environ.update({"STORAGE_PROVIDER":"s3","S3_ENDPOINT":"https://s3.amazonaws.com",
                   "S3_BUCKET":"spark-analytics-test","AWS_DEFAULT_REGION":"us-east-1",
                   "AWS_ACCESS_KEY_ID":"testing","AWS_SECRET_ACCESS_KEY":"testing",
                   "AWS_EC2_METADATA_DISABLED":"true"})
from moto import mock_aws
from config import storage_uri
import storage
class StorageTest(unittest.TestCase):
    @mock_aws
    def test_round_trip(self):
        storage.client.cache_clear()
        storage.verify()
        storage.upload_stream(io.BytesIO(b"x,y\n1,2\n"),"datasets/test/source.csv")
        storage.save_json("jobs/test/summary.json",{"rows":1})
        self.assertEqual(storage.load_json("jobs/test/summary.json"),{"rows":1})
        self.assertEqual(storage_uri("datasets/test/source.csv"),"s3a://spark-analytics-test/datasets/test/source.csv")
        obj=storage.open_object("datasets/test/source.csv")
        self.assertEqual(obj.read(),b"x,y\n1,2\n");obj.close()
        self.assertEqual(storage.list_files("jobs/test/"),[{"name":"summary.json","size_bytes":11}])
        with self.assertRaises(ValueError):storage.save_json("../secret",{})
        storage.verify() # idempotent
        storage.client.cache_clear()
if __name__=="__main__":unittest.main(verbosity=2)
