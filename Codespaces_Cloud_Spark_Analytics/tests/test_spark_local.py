"""Real Spark smoke tests, with synthetic test rows. Not benchmark evidence."""
import os, sys, tempfile, unittest, csv, random
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
tmp=tempfile.TemporaryDirectory()
os.environ["STORAGE_PROVIDER"]="local"
os.environ["LOCAL_DATA_DIR"]=tmp.name
os.environ["SPARK_LOCAL_IP"]="127.0.0.1"
from pyspark.sql import SparkSession
from spark_job import load, profile, prepare, regression, kmeans, correlate, aggregate
from config import storage_uri
from storage import save_json, load_json, list_files

class SparkSmoke(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        random.seed(42)
        cls.spark=(SparkSession.builder.master("local[2]").appName("Test only")
                   .config("spark.sql.shuffle.partitions","4").config("spark.ui.enabled","false")
                   .config("spark.driver.bindAddress","127.0.0.1").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        path=Path(tmp.name)/"datasets/smoke.csv";path.parent.mkdir()
        with path.open("w") as f:
            w=csv.writer(f);w.writerow(["distance","duration","fare","zone"])
            for i in range(300):
                a=(i%71)/10+1;b=(i%13)+a*2
                w.writerow([a,b,10+3*a+.6*b+random.random(),["A","B","C"][i%3]])
            w.writerow(["",4,25,"A"]);w.writerow([1,2,19,"Z"]);w.writerow([1,2,19,"Z"])
        cls.data=load(cls.spark,{"format":"csv","object_key":"datasets/smoke.csv"}).cache()
    @classmethod
    def tearDownClass(cls):
        cls.data.unpersist();cls.spark.stop();tmp.cleanup()
    def test_1_profile_cleanup(self):
        p=profile(self.data,100)
        self.assertEqual(p["row_count"],303)
        self.assertEqual(p["column_count"],4)
        self.assertEqual(p["columns"][0]["missing"],1)
        self.assertEqual(prepare(self.data,"drop",True).count(),301)
        self.assertEqual(prepare(self.data,"fill",False).filter("distance is null").count(),0)
    def test_2_regression(self):
        r,paths=regression(self.data,["distance","duration"],"fare","jobs/reg")
        self.assertGreater(r["r2"],0.8);self.assertGreater(r["test_rows"],0)
        self.assertTrue(Path(storage_uri(paths[0])).is_dir())
    def test_3_kmeans(self):
        r,paths=kmeans(self.data,["distance","duration"],3,"jobs/km")
        self.assertEqual(sum(x["count"] for x in r["cluster_sizes"]),302)
        self.assertEqual(len(r["cluster_sizes"]),3)
    def test_4_correlation(self):
        r,_=correlate(self.data,["distance","duration","fare"],"jobs/corr")
        self.assertEqual(len(r["pairs"]),3);self.assertEqual(len(r["matrix"]),3)
    def test_5_aggregation(self):
        r,_=aggregate(self.data,"zone","fare","jobs/agg")
        self.assertEqual(r["number_of_groups"],4)
        self.assertEqual(sum(x["count"] for x in r["top_groups"]),303)
    def test_6_formats(self):
        self.data.write.mode("overwrite").parquet(storage_uri("datasets/sample.parquet"))
        self.assertEqual(load(self.spark,{"format":"parquet","object_key":"datasets/sample.parquet"}).count(),303)
        p=Path(tmp.name)/"datasets/sample.json";p.write_text('[\n {"name":"A","score":1},\n {"name":"B","score":2}\n]')
        self.assertEqual(load(self.spark,{"format":"json","object_key":"datasets/sample.json","multiline_json":True}).count(),2)
    def test_7_storage(self):
        save_json("jobs/result/summary.json",{"ok":True})
        self.assertTrue(load_json("jobs/result/summary.json")["ok"])
        self.assertEqual(list_files("jobs/result/")[0]["name"],"summary.json")

if __name__=="__main__":unittest.main(verbosity=2)
