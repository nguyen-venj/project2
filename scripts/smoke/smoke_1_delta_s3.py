"""Kiểm tra 1: Spark ghi và đọc bảng Delta Lake trên kho S3 (SILO).

Chạy:  docker compose exec spark python scripts/smoke/smoke_1_delta_s3.py
Kết quả mong đợi: in ra 4 dòng dữ liệu (3 dòng ghi đầu, 1 dòng nối thêm) và lịch sử có 2 phiên bản.
"""
from common import get_spark, s3a

spark = get_spark("smoke-1-delta-s3")
spark.sparkContext.setLogLevel("WARN")

path = s3a("smoke/hello_delta")

df = spark.createDataFrame(
    [("ST01", 12.5), ("ST02", 30.1), ("ST03", 8.7)],
    ["station_id", "pm25"],
)
df.write.format("delta").mode("overwrite").save(path)

# Ghi nối thêm để có phiên bản thứ hai (kiểm tra nhật ký giao dịch)
spark.createDataFrame([("ST04", 21.0)], ["station_id", "pm25"]) \
    .write.format("delta").mode("append").save(path)

result = spark.read.format("delta").load(path)
result.show()
count = result.count()
print("So dong:", count)
assert count == 4, f"Ky vong 4 dong, nhan duoc {count}"

history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
history.select("version", "operation").show()
assert history.count() == 2, "Ky vong 2 phien ban trong nhat ky Delta"

print("KIEM TRA 1 THANH CONG: Spark + Delta Lake + S3 hoat dong.")
spark.stop()
