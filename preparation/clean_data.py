import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType,
    StringType, LongType
)
from pyspark import StorageLevel

bucket = sys.argv[1]
base = f"s3://{bucket}"

spark = SparkSession.builder \
    .appName("TaobaoDataPreparation") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Asia/Shanghai")
spark.conf.set("spark.sql.shuffle.partitions", "96")

# 1. Define the dataset schema
schema = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("category_id", IntegerType(), True),
    StructField("behavior", StringType(), True),
    StructField("event_epoch", LongType(), True)
])

# 2. Read the raw CSV from Amazon S3
raw = spark.read \
    .option("header", "false") \
    .schema(schema) \
    .csv(f"{base}/raw/UserBehavior.csv")

raw.persist(StorageLevel.MEMORY_AND_DISK)

raw_count = raw.count()

print("=== RAW DATA EXPLORATION ===")
print(f"Raw records: {raw_count}")

raw.printSchema()
raw.show(10, truncate=False)

# 3. Inspect missing values
print("=== MISSING VALUES ===")

raw.select([
    F.sum(F.col(c).isNull().cast("long")).alias(c)
    for c in raw.columns
]).show()

# 4. Inspect behavior types
print("=== BEHAVIOR DISTRIBUTION ===")

raw.groupBy("behavior").count() \
    .orderBy(F.desc("count")).show()

# 5. Convert Unix timestamps
prepared = raw.withColumn(
    "event_timestamp",
    F.to_timestamp(F.from_unixtime("event_epoch"))
).withColumn(
    "event_date",
    F.to_date("event_timestamp")
).withColumn(
    "event_hour",
    F.hour("event_timestamp")
)

# 6. Validate records
valid = prepared.dropna().filter(
    (F.col("user_id") > 0) &
    (F.col("product_id") > 0) &
    (F.col("category_id") > 0) &
    (F.col("behavior").isin("pv", "cart", "fav", "buy")) &
    (F.col("event_date").between("2017-11-25", "2017-12-03"))
)

valid_count = valid.count()

# 7. Remove exact duplicate records
clean = valid.dropDuplicates()

clean.persist(StorageLevel.MEMORY_AND_DISK)

clean_count = clean.count()

print("=== DATA QUALITY RESULTS ===")
print(f"Raw records: {raw_count}")
print(f"Invalid records: {raw_count - valid_count}")
print(f"Exact duplicates: {valid_count - clean_count}")
print(f"Clean records: {clean_count}")

# 8. Explore the cleaned dataset
clean.select(
    F.countDistinct("user_id").alias("unique_users"),
    F.countDistinct("product_id").alias("unique_products"),
    F.countDistinct("category_id").alias("unique_categories"),
    F.min("event_timestamp").alias("first_event"),
    F.max("event_timestamp").alias("last_event")
).show(truncate=False)

# 9. Store curated data in Parquet
clean.repartition(36, "event_date") \
    .write.mode("overwrite") \
    .partitionBy("event_date") \
    .parquet(f"{base}/curated/events/")

# 10. Save data quality metrics
metrics = [
    ("raw_records", raw_count),
    ("invalid_records", raw_count - valid_count),
    ("exact_duplicates", valid_count - clean_count),
    ("clean_records", clean_count)
]

spark.createDataFrame(metrics, ["metric", "value"]) \
    .coalesce(1).write.mode("overwrite") \
    .option("header", "true") \
    .csv(f"{base}/analytics/data_quality/")

raw.unpersist()
clean.unpersist()

print("DATA PREPARATION COMPLETED")

spark.stop()
