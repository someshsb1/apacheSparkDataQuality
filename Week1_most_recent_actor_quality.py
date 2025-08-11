from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import current_date, expr

# 1. Spark session
spark = SparkSession.builder.appName("Week1ActorQualitySCD").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 2. Simulated input data (actor_films)
films = [
    Row(actorid='a1', actor='A One', film='Film X', votes=100, rating=8.6, filmid=1, year=2024),
    Row(actorid='a1', actor='A One', film='Film Y', votes=80, rating=7.8, filmid=2, year=2023),
    Row(actorid='a2', actor='A Two', film='Film Z', votes=60, rating=6.8, filmid=3, year=2023),
    Row(actorid='a3', actor='A Three', film='Film W', votes=50, rating=5.5, filmid=4, year=2024)
]
actor_films = spark.createDataFrame(films)
actor_films.createOrReplaceTempView("actor_films")

# 3. SQL logic for latest year, quality, activity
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
JOIN latest_year_per_actor lypa ON af.actorid = lypa.actorid AND af.year = lypa.latest_year
GROUP BY af.actorid
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW is_active_calc AS
SELECT actorid, TRUE AS is_active
FROM actor_films
WHERE year = YEAR(CURRENT_DATE())
GROUP BY actorid
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW actors AS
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
FROM (
  SELECT DISTINCT actorid, actor FROM actor_films
) af
LEFT JOIN quality_class_calc qc USING (actorid)
LEFT JOIN is_active_calc ia USING (actorid)
""")

actors_df = spark.sql("SELECT * FROM actors")
actors_df.show(truncate=False)

# 4. Initial population of SCD table
actors_history_scd = actors_df.withColumn("start_date", current_date()) \
    .withColumn("end_date", expr("NULL")) \
    .withColumn("is_current", expr("TRUE"))

actors_history_scd.createOrReplaceTempView("actors_history_scd")
print("Initial SCD history:")
actors_history_scd.show(truncate=False)

# 5. Simulate a change in actor quality or activity for incremental SCD update
# For example, say A Two's rating drops next day
updated_data = [
    Row(actorid='a1', actor='A One', quality_class='star', is_active=True),
    Row(actorid='a2', actor='A Two', quality_class='bad', is_active=False),  # changed
    Row(actorid='a3', actor='A Three', quality_class='bad', is_active=True)
]
updated_actors_df = spark.createDataFrame(updated_data)
updated_actors_df.createOrReplaceTempView("actors")

# 6. Close old records in SCD
scd_closed = spark.sql("""
SELECT
  scd.actorid,
  scd.actor,
  scd.quality_class,
  scd.is_active,
  scd.start_date,
  CASE
    WHEN a.actorid IS NOT NULL AND (
        scd.quality_class != a.quality_class OR scd.is_active != a.is_active
    ) THEN DATE_SUB(CURRENT_DATE(), 1)
    ELSE scd.end_date
  END AS end_date,
  CASE
    WHEN a.actorid IS NOT NULL AND (
        scd.quality_class != a.quality_class OR scd.is_active != a.is_active
    ) THEN FALSE
    ELSE scd.is_current
  END AS is_current
FROM actors_history_scd scd
LEFT JOIN actors a ON scd.actorid = a.actorid
""")


# 7. Add new versioned rows
new_versions = spark.sql("""
SELECT a.*, CURRENT_DATE() AS start_date, NULL AS end_date, TRUE AS is_current
FROM actors a
LEFT JOIN actors_history_scd scd ON a.actorid = scd.actorid AND scd.is_current = TRUE
WHERE scd.actorid IS NULL
   OR (scd.quality_class != a.quality_class OR scd.is_active != a.is_active)
""")

# 8. Combine for final SCD table
final_scd = scd_closed.unionByName(new_versions)
print("Final SCD with changes:")
final_scd.orderBy("actorid", "start_date").show(truncate=False)
