import pytest
from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql.functions import col

@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.master("local[*]").appName("test").getOrCreate()

def test_user_device_cumulated(spark):
    input_data = [
        Row(user_id='u1', device_id='d1', event_time='2024-01-01 10:00:00'),
        Row(user_id='u1', device_id='d1', event_time='2024-01-01 12:00:00'),
        Row(user_id='u2', device_id='d2', event_time='2024-01-02 09:00:00'),
        Row(user_id=None, device_id='d3', event_time='2024-01-03 11:00:00'),
        Row(user_id='u4', device_id=None, event_time='2024-01-03 14:00:00'),
    ]
    df = spark.createDataFrame(input_data)
    df.createOrReplaceTempView("events")

    result_df = spark.sql("""
      SELECT DISTINCT user_id, device_id, CAST(CAST(event_time AS DATE) AS DATE) AS activity_date
      FROM events
      WHERE user_id IS NOT NULL AND device_id IS NOT NULL
    """)

    expected = {
        ('u1', 'd1', '2024-01-01'),
        ('u2', 'd2', '2024-01-02')
    }

    actual = set((r['user_id'], r['device_id'], str(r['activity_date'])) for r in result_df.collect())
    assert actual == expected
