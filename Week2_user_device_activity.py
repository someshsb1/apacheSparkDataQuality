from pyspark.sql import SparkSession
from pyspark.sql import Row

# 1. Start Spark session
spark = SparkSession.builder.appName("User Device Activity Job").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 2. Load input DataFrame
# Option A: Read from CSV file (uncomment if available)
# events = spark.read.option("header", True).option("inferSchema", True).csv("data/events.csv")

# Option B: Use mock data for testing
data = [
    Row(user_id="u1", device_id="d1", event_time="2024-01-01 08:00:00"),
    Row(user_id="u1", device_id="d1", event_time="2024-01-01 10:00:00"),  # duplicate
    Row(user_id="u2", device_id="d2", event_time="2024-01-02 09:00:00"),
    Row(user_id=None, device_id="d3", event_time="2024-01-03 10:00:00"),   # null user_id
    Row(user_id="u3", device_id=None, event_time="2024-01-03 11:00:00"),   # null device_id
]
events = spark.createDataFrame(data)
events.createOrReplaceTempView("events")

# 3. Run SQL logic
spark.sql("""
CREATE OR REPLACE TEMP VIEW user_devices_cumulated AS
  SELECT DISTINCT user_id, device_id, CAST(CAST(event_time AS DATE) AS DATE) AS activity_date
  FROM events
  WHERE user_id IS NOT NULL AND device_id IS NOT NULL
""")

# 4. Show results
result_df = spark.sql("SELECT * FROM user_devices_cumulated ORDER BY activity_date")
result_df.show(truncate=False)

# Optional: Save output
# result_df.write.mode("overwrite").parquet("output/user_devices_cumulated")
