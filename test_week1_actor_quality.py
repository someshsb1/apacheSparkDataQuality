import pytest
from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql.functions import col

@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.master("local[*]").appName("test").getOrCreate()

def test_actor_quality_logic(spark):
    input_data = [
        Row(actorid='a1', actor='Actor One', film='Film A', votes=100, rating=8.5, filmid=1, year=2024),
        Row(actorid='a1', actor='Actor One', film='Film B', votes=100, rating=7.5, filmid=2, year=2023),
        Row(actorid='a2', actor='Actor Two', film='Film C', votes=80, rating=6.5, filmid=3, year=2023),
        Row(actorid='a3', actor='Actor Three', film='Film D', votes=50, rating=5.0, filmid=4, year=2024)
    ]
    df = spark.createDataFrame(input_data)
    df.createOrReplaceTempView("actor_films")

    spark.sql("""
      CREATE OR REPLACE TEMP VIEW latest_year_per_actor AS
      SELECT actorid, MAX(year) AS latest_year
      FROM actor_films
      GROUP BY actorid
    """)

    spark.sql("""
      CREATE OR REPLACE TEMP VIEW quality_class_calc AS
      SELECT af.actorid, AVG(af.rating) AS avg_rating
      FROM actor_films af
      JOIN latest_year_per_actor l ON af.actorid = l.actorid AND af.year = l.latest_year
      GROUP BY af.actorid
    """)

    spark.sql("""
      CREATE OR REPLACE TEMP VIEW is_active_calc AS
      SELECT actorid, TRUE AS is_active
      FROM actor_films
      WHERE year = YEAR(CURRENT_DATE())
      GROUP BY actorid
    """)

    result_df = spark.sql("""
      SELECT
        af.actorid,
        af.actor,
        CASE
          WHEN qc.avg_rating > 8 THEN 'star'
          WHEN qc.avg_rating > 7 THEN 'good'
          WHEN qc.avg_rating > 6 THEN 'average'
          ELSE 'bad'
        END AS quality_class,
        COALESCE(ia.is_active, FALSE) AS is_active
      FROM (SELECT DISTINCT actorid, actor FROM actor_films) af
      LEFT JOIN quality_class_calc qc USING (actorid)
      LEFT JOIN is_active_calc ia USING (actorid)
    """)

    expected = {
        ('a1', 'Actor One', 'star', True),
        ('a2', 'Actor Two', 'average', False),
        ('a3', 'Actor Three', 'bad', True)
    }

    actual = set(result_df.select("actorid", "actor", "quality_class", "is_active").rdd.map(tuple).collect())
    assert actual == expected
