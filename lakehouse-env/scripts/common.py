"""Tạo SparkSession dùng Delta Lake và kho S3 (SILO) cho các script kiểm tra."""
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://silo:9000")
S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY = os.environ["S3_SECRET_KEY"]
S3_BUCKET = os.environ.get("S3_BUCKET", "lakehouse")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

# Phiên bản phải khớp với Dockerfile (Spark 4.0.1, Hadoop 3.4.1)
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.4.1"
SPARK_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


def get_spark(app_name: str, with_kafka: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        # Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # S3A trỏ tới kho SILO
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    packages = [HADOOP_AWS]
    if with_kafka:
        packages.append(SPARK_KAFKA)
    # Lần chạy đầu sẽ tải các file JAR (vài trăm MB); các lần sau dùng cache trong volume ivy_cache.
    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()


def s3a(path: str) -> str:
    return f"s3a://{S3_BUCKET}/{path.lstrip('/')}"
