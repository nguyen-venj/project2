"""Khởi tạo SparkSession với Delta Lake 4.0.1 và S3A (SILO)."""
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://silo:9000")
S3_BUCKET = os.environ.get("S3_BUCKET", "lakehouse")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.4.1"
SPARK_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


def get_spark(
    app_name: str,
    with_kafka: bool = False,
    master: str | None = None,
    driver_memory: str | None = None,
) -> SparkSession:
    """Tạo SparkSession với cấu hình Delta Lake và S3A (SILO)."""
    access_key = os.environ.get("S3_ACCESS_KEY")
    secret_key = os.environ.get("S3_SECRET_KEY")
    if not access_key or not secret_key:
        raise ValueError("Thiếu biến môi trường S3_ACCESS_KEY hoặc S3_SECRET_KEY để kết nối S3A.")

    spark_master = master or os.environ.get("SPARK_MASTER", "local[2]")
    spark_mem = driver_memory or os.environ.get("SPARK_DRIVER_MEMORY", "2g")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(spark_master)
        .config("spark.driver.memory", spark_mem)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    packages = [HADOOP_AWS]
    if with_kafka:
        packages.append(SPARK_KAFKA)
    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()


def s3a(path: str) -> str:
    return f"s3a://{S3_BUCKET}/{path.lstrip('/')}"
