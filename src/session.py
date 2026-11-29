"""Configuration commune des trois parties du jalon 1."""
import os
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = Path(os.environ.get("EVIDENCE_DIR", ROOT / "preuves"))
LAKE = os.environ.get("LAKE_URI", "s3a://lake").rstrip("/")
HISTORY = LAKE + "/bronze/history/orders_history.jsonl"
REFERENCE = LAKE + "/reference/restaurants.json"
SILVER = LAKE + "/silver/orders_history"

def start(name):
    builder = (SparkSession.builder.appName(name)
               .master(os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.executor.memory", "640m")
               .config("spark.sql.warehouse.dir", os.environ.get("WAREHOUSE_DIR", "/tmp/jalon-warehouse")))
    if os.environ.get("DRIVER_HOST"):
        builder = builder.config("spark.driver.host", os.environ["DRIVER_HOST"])
    if LAKE.startswith("s3a://"):
        for key, value in {
            "fs.s3a.endpoint": os.environ.get("S3_ENDPOINT", "http://minio:9000"),
            "fs.s3a.path.style.access": "true",
            "fs.s3a.fast.upload.buffer": "bytebuffer",
            "fs.s3a.connection.ssl.enabled": "false",
            "fs.s3a.access.key": os.environ["MINIO_ROOT_USER"],
            "fs.s3a.secret.key": os.environ["MINIO_ROOT_PASSWORD"],
            "fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        }.items():
            builder = builder.config("spark.hadoop." + key, value)
    EVIDENCE.mkdir(exist_ok=True, parents=True)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def save_json(name, payload):
    import json
    (EVIDENCE / name).write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

