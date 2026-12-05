# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "4e2ecbec-4240-484a-8911-17a9f79e6e04",
# META       "default_lakehouse_name": "lh_nyc_taxi",
# META       "default_lakehouse_workspace_id": "9d45f741-cd26-4f6e-98e7-bc144549bf28",
# META       "known_lakehouses": [
# META         {
# META           "id": "4e2ecbec-4240-484a-8911-17a9f79e6e04"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import datetime as dt
from pyspark.sql import functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Gold layer runs SQL against the silver Delta tables throughout.
#
# Schema evolution is deliberately OFF in gold. Silver writes with mergeSchema on so it
# can absorb upstream change; gold must not, because a published semantic model reads
# these tables. An unexpected column should fail this notebook, not widen a table quietly.
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "false")

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

display(spark.sql("""
    SHOW TABLES IN gold
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# The one step in this notebook that cannot be pure SQL: the zone lookup is a CSV with a
# header row, and a SQL-only read of it will not honour the header. Read it once into a
# temp view here, and everything downstream stays SQL.
zone_lookup_path = "Files/Mapping/taxi_zone_lookup.csv"

(spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(zone_lookup_path)
      .createOrReplaceTempView("vw_taxi_zone_lookup"))

display(spark.sql("""
    SELECT COUNT(*)                AS zone_rows,
           MIN(LocationID)         AS min_location_id,
           MAX(LocationID)         AS max_location_id,
           COUNT(DISTINCT Borough) AS boroughs
    FROM vw_taxi_zone_lookup
"""))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dates = (
                        spark.sql("""
                        SELECT cast(min(tpep_pickup_datetime) as DATE) min_date,
                            CAST(max(tpep_dropoff_datetime) as DATE) max_date
                        FROM silver.yellow_taxi_trips;
                                """)
        ).first()



min_date, max_date = dates['min_date'], dates['max_date']

min_date = dt.date(min_date.year, 1, 1)
max_date = dt.date(max_date.year, 12, 31)

print(min_date, max_date)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    CREATE TABLE IF NOT EXISTS gold.dim_date (
        date_key        INT     NOT NULL,
        full_date       DATE    NOT NULL,
        day_of_month    INT     NOT NULL,
        day_name        STRING  NOT NULL,
        day_of_week     INT     NOT NULL,
        week_of_year    INT     NOT NULL,
        month_number    INT     NOT NULL,
        month_name      STRING  NOT NULL,
        year_month      INT     NOT NULL,
        quarter_number  INT     NOT NULL,
        quarter_name    STRING  NOT NULL,
        year_number     INT     NOT NULL,
        is_weekend      BOOLEAN NOT NULL
    )
    USING DELTA
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(f"""
    INSERT OVERWRITE gold.dim_date
    SELECT
        CAST(DATE_FORMAT(d, 'yyyyMMdd') AS INT)  AS date_key,
        d                                        AS full_date,
        DAY(d)                                   AS day_of_month,
        DATE_FORMAT(d, 'EEEE')                   AS day_name,
        DAYOFWEEK(d)                             AS day_of_week,
        WEEKOFYEAR(d)                            AS week_of_year,
        MONTH(d)                                 AS month_number,
        DATE_FORMAT(d, 'MMMM')                   AS month_name,
        CAST(DATE_FORMAT(d, 'yyyyMM') AS INT)    AS year_month,
        QUARTER(d)                               AS quarter_number,
        CONCAT('Q', QUARTER(d))                  AS quarter_name,
        YEAR(d)                                  AS year_number,
        DAYOFWEEK(d) IN (1, 7)                   AS is_weekend
    FROM (
        SELECT EXPLODE(
            SEQUENCE(DATE'{min_date}', DATE'{max_date}', INTERVAL 1 DAY)
        ) AS d
    )
""")

display(spark.sql("""
    SELECT COUNT(*) AS date_rows, MIN(full_date) AS from_date,
           MAX(full_date) AS to_date, COUNT(DISTINCT date_key) AS distinct_keys
    FROM gold.dim_date
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql('SELECT * FROM gold.dim_date LIMIT 5'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("""
    (SELECT 'Yellow' AS taxi_type, VendorID, tpep_pickup_datetime AS pickup_datetime,
            tpep_dropoff_datetime AS dropoff_datetime, PULocationID, DOLocationID,
            trip_distance, fare_amount, tip_amount, total_amount, payment_type
     FROM silver.yellow_taxi_trips LIMIT 2)
    UNION ALL
    (SELECT 'Green' AS taxi_type, VendorID, lpep_pickup_datetime,
            lpep_dropoff_datetime, PULocationID, DOLocationID,
            trip_distance, fare_amount, tip_amount, total_amount, payment_type
     FROM silver.green_taxi_trips LIMIT 2)
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("""
    SELECT * FROM silver.yellow_taxi_trips limit 2
"""))

display(spark.sql("""
    SELECT * FROM silver.green_taxi_trips limit 2
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT COUNT(*)                  AS date_rows,
# MAGIC        COUNT(DISTINCT date_key)  AS distinct_keys,
# MAGIC        MIN(full_date)            AS from_date,
# MAGIC        MAX(full_date)            AS to_date
# MAGIC FROM gold.dim_date

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT *
# MAGIC FROM silver.yellow_taxi_trips limit 1;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

zones_sql = """
    SELECT CAST(PULocationID AS INT) AS location_id, pickup_borough AS borough,
           pickup_zone AS zone, pickup_service_zone AS service_zone
    FROM silver.yellow_taxi_trips
    UNION ALL
    SELECT CAST(DOLocationID AS INT), dropoff_borough, dropoff_zone, dropoff_service_zone
    FROM silver.yellow_taxi_trips
    UNION ALL
    SELECT CAST(PULocationID AS INT), pickup_borough, pickup_zone, pickup_service_zone
    FROM silver.green_taxi_trips
    UNION ALL
    SELECT CAST(DOLocationID AS INT), dropoff_borough, dropoff_zone, dropoff_service_zone
    FROM silver.green_taxi_trips
"""
print("zones_sql defined")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT CAST(PULocationID AS INT) AS location_id, pickup_borough AS borough,
# MAGIC            pickup_zone AS zone, pickup_service_zone AS service_zone
# MAGIC     FROM silver.yellow_taxi_trips
# MAGIC     UNION ALL
# MAGIC     SELECT CAST(DOLocationID AS INT), dropoff_borough, dropoff_zone, dropoff_service_zone
# MAGIC     FROM silver.yellow_taxi_trips
# MAGIC     UNION ALL
# MAGIC     SELECT CAST(PULocationID AS INT), pickup_borough, pickup_zone, pickup_service_zone
# MAGIC     FROM silver.green_taxi_trips
# MAGIC     UNION ALL
# MAGIC     SELECT CAST(DOLocationID AS INT), dropoff_borough, dropoff_zone, dropoff_service_zone
# MAGIC     FROM silver.green_taxi_trips

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#check one location never has two different names
display(
    spark.sql(f"""
    SELECT location_id,
           COUNT(DISTINCT zone)    AS zone_variants,
           COUNT(DISTINCT borough) AS borough_variants
    FROM ({zones_sql})
    GROUP BY location_id
    HAVING COUNT(DISTINCT zone) > 1 OR COUNT(DISTINCT borough) > 1
    ORDER BY location_id
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    CREATE TABLE IF NOT EXISTS gold.dim_pickup_location (
        pickup_location_key   INT     NOT NULL,
        pickup_borough        STRING  NOT NULL,
        pickup_zone           STRING  NOT NULL,
        pickup_service_zone   STRING  NOT NULL
    )
    USING DELTA
""")

display(spark.sql("DESCRIBE gold.dim_pickup_location"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
spark.sql(f"""
    SELECT location_id,
           COALESCE(MAX(borough),      'Unknown'),
           COALESCE(MAX(zone),         'Unknown'),
           COALESCE(MAX(service_zone), 'Unknown')
    FROM ({zones_sql})
    GROUP BY location_id
""")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(f"""
    INSERT OVERWRITE gold.dim_pickup_location(pickup_location_key, pickup_borough, pickup_zone, pickup_service_zone)
    SELECT -1, 'Not provided', 'Not provided', 'Not provided'
    UNION ALL
    SELECT location_id,
           COALESCE(MAX(borough),      'Unknown'),
           COALESCE(MAX(zone),         'Unknown'),
           COALESCE(MAX(service_zone), 'Unknown')
    FROM ({zones_sql})
    GROUP BY location_id
""")

print("dim_pickup_location loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT * FROM gold.dim_pickup_location;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    CREATE TABLE IF NOT EXISTS gold.dim_dropoff_location (
        dropoff_location_key   INT     NOT NULL,
        dropoff_borough        STRING  NOT NULL,
        dropoff_zone           STRING  NOT NULL,
        dropoff_service_zone   STRING  NOT NULL
    )
    USING DELTA
""")

display(spark.sql("DESCRIBE gold.dim_dropoff_location"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(f"""
    INSERT OVERWRITE gold.dim_dropoff_location
    SELECT -1, 'Not provided', 'Not provided', 'Not provided'
    UNION ALL
    SELECT location_id,
           COALESCE(MAX(borough),      'Unknown'),
           COALESCE(MAX(zone),         'Unknown'),
           COALESCE(MAX(service_zone), 'Unknown')
    FROM ({zones_sql})
    GROUP BY location_id
""")

print("dim_dropoff_location loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("""
    SELECT COUNT(*)                             AS rows,
           COUNT(DISTINCT dropoff_location_key) AS distinct_keys,
           MIN(dropoff_location_key)            AS min_key,
           MAX(dropoff_location_key)            AS max_key
    FROM gold.dim_dropoff_location
"""))

# the two dimensions must hold exactly the same set of keys
display(spark.sql("""
    SELECT
        (SELECT COUNT(*) FROM gold.dim_pickup_location)  AS pickup_rows,
        (SELECT COUNT(*) FROM gold.dim_dropoff_location) AS dropoff_rows,
        (SELECT COUNT(*) FROM (
            SELECT pickup_location_key AS k FROM gold.dim_pickup_location
            EXCEPT
            SELECT dropoff_location_key FROM gold.dim_dropoff_location
        )) AS in_pickup_not_dropoff
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    CREATE TABLE IF NOT EXISTS gold.dim_payment_type (
        payment_type_key    INT     NOT NULL,
        payment_type_name   STRING  NOT NULL
    )
    USING DELTA
""")

display(spark.sql("DESCRIBE gold.dim_payment_type"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Members come from the TLC data dictionary, not from silver's payment_type_desc.
# 0 is a real TLC value meaning 'Flex Fare trip' — it is NOT the unknown member,
# which is why green's nulls map to -1 and not to 0.

spark.sql("""
    INSERT OVERWRITE gold.dim_payment_type VALUES
        (-1, 'Not provided'),
        ( 0, 'Flex Fare trip'),
        ( 1, 'Credit card'),
        ( 2, 'Cash'),
        ( 3, 'No charge'),
        ( 4, 'Dispute'),
        ( 5, 'Unknown'),
        ( 6, 'Voided trip')
""")

print("dim_payment_type loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("""
    SELECT COUNT(*) AS rows,
           COUNT(DISTINCT payment_type_key) AS distinct_keys
    FROM gold.dim_payment_type
"""))

# any payment_type in silver that has no row in the dimension
display(spark.sql("""
    SELECT s.payment_type, COUNT(*) AS rows
    FROM (
        SELECT payment_type FROM silver.yellow_taxi_trips
        UNION ALL
        SELECT payment_type FROM silver.green_taxi_trips
    ) s
    LEFT JOIN gold.dim_payment_type d
           ON CAST(s.payment_type AS INT) = d.payment_type_key
    WHERE d.payment_type_key IS NULL
    GROUP BY s.payment_type
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    CREATE TABLE IF NOT EXISTS gold.dim_vendor (
        vendor_key    INT     NOT NULL,
        vendor_name   STRING  NOT NULL
    )
    USING DELTA
""")

display(spark.sql("DESCRIBE gold.dim_vendor"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Names come from the TLC data dictionary (yellow, March 2025), not from silver's
# vendor_type_desc, which has VendorID 6 as 'CashMyle Technologies Inc'.
# VendorID 2 is 'Curb Mobility, LLC' in the current dictionary; older editions
# say 'VeriFone Inc.' — the current name is the one carried here.

spark.sql("""
    INSERT OVERWRITE gold.dim_vendor VALUES
        (-1, 'Not provided'),
        ( 1, 'Creative Mobile Technologies, LLC'),
        ( 2, 'Curb Mobility, LLC'),
        ( 6, 'Myle Technologies Inc'),
        ( 7, 'Helix')
""")

print("dim_vendor loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#alidate, and check silver has nothing outside this list
display(spark.sql("""
    SELECT COUNT(*) AS rows, COUNT(DISTINCT vendor_key) AS distinct_keys
    FROM gold.dim_vendor
"""))

display(spark.sql("""
    SELECT s.VendorID, COUNT(*) AS rows
    FROM (
        SELECT VendorID FROM silver.yellow_taxi_trips
        UNION ALL
        SELECT VendorID FROM silver.green_taxi_trips
    ) s
    LEFT JOIN gold.dim_vendor d
           ON CAST(s.VendorID AS INT) = d.vendor_key
    WHERE d.vendor_key IS NULL
    GROUP BY s.VendorID
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("""
    SELECT taxi_type, COUNT(*) AS rows
    FROM (
        SELECT taxi_type FROM silver.yellow_taxi_trips
        UNION ALL
        SELECT taxi_type FROM silver.green_taxi_trips
    )
    GROUP BY taxi_type
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    CREATE TABLE IF NOT EXISTS gold.dim_taxi_type (
        taxi_type_key    INT     NOT NULL,
        taxi_type_name   STRING  NOT NULL
    )
    USING DELTA
""")

display(spark.sql("DESCRIBE gold.dim_taxi_type"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Unlike vendor and payment_type, silver carries taxi_type as a string rather
# than a code, so the key is assigned here. taxi_type_name must match silver's
# values exactly — the conform step joins on this text to resolve the key.
# Verified against silver in cell 15.

spark.sql("""
    INSERT OVERWRITE gold.dim_taxi_type VALUES
        (-1, 'Not provided'),
        ( 1, 'Yellow Taxi'),
        ( 2, 'Green Taxi')
""")

print("dim_taxi_type loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    CREATE TABLE IF NOT EXISTS gold.dim_trip_type (
        trip_type_key    INT     NOT NULL,
        trip_type_name   STRING  NOT NULL
    )
    USING DELTA
""")

display(spark.sql("DESCRIBE gold.dim_trip_type"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Codes and names from the TLC green (LPEP) data dictionary, March 2025.
# trip_type exists only on green. Yellow trips carry -1 'Not applicable' —
# the attribute does not apply to a yellow medallion trip, which is different
# from it being missing.

spark.sql("""
    INSERT OVERWRITE gold.dim_trip_type VALUES
        (-1, 'Not applicable'),
        ( 1, 'Street-hail'),
        ( 2, 'Dispatch')
""")

print("dim_trip_type loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#creating fact table
spark.sql("""
CREATE TABLE IF NOT EXISTS gold.fact_taxi_trips (
    trip_id                 BIGINT     NOT NULL,
    pickup_date_key         INT        NOT NULL,
    dropoff_date_key        INT        NOT NULL,
    pickup_location_key     INT        NOT NULL,
    dropoff_location_key    INT        NOT NULL,
    vendor_key              INT        NOT NULL,
    payment_type_key        INT        NOT NULL,
    taxi_type_key           INT        NOT NULL,
    trip_type_key           INT        NOT NULL,
    pickup_datetime         TIMESTAMP,
    dropoff_datetime        TIMESTAMP,
    ratecode_id             INT,
    store_and_fwd_flag      STRING,
    passenger_count         INT,
    trip_distance           DOUBLE,
    trip_duration_minutes   DOUBLE,
    fare_amount             DOUBLE,
    extra                   DOUBLE,
    mta_tax                 DOUBLE,
    tip_amount              DOUBLE,
    tolls_amount            DOUBLE,
    improvement_surcharge   DOUBLE,
    congestion_surcharge    DOUBLE,
    cbd_congestion_fee      DOUBLE,
    airport_fee             DOUBLE,
    ehail_fee               DOUBLE,
    total_amount            DOUBLE,
    file_id                 STRING,
    load_ts                 TIMESTAMP
)
USING DELTA
""")

display(spark.sql("DESCRIBE gold.fact_taxi_trips"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
INSERT OVERWRITE gold.fact_taxi_trips
WITH trips AS (

    -- Yellow: trip_type does not apply to a medallion trip, so -1 is correct,
    -- not a missing value. ehail_fee does not exist on yellow at all.
    SELECT
        CAST(1 AS INT)                      AS taxi_type_key,
        CAST(-1 AS INT)                     AS trip_type_raw,
        VendorID,
        tpep_pickup_datetime                AS pickup_datetime,
        tpep_dropoff_datetime               AS dropoff_datetime,
        PULocationID, DOLocationID, payment_type, RatecodeID,
        store_and_fwd_flag, passenger_count, trip_distance,
        fare_amount, extra, mta_tax, tip_amount, tolls_amount,
        improvement_surcharge, congestion_surcharge, cbd_congestion_fee,
        Airport_fee                         AS airport_fee,
        CAST(NULL AS DOUBLE)                AS ehail_fee,
        total_amount, file_id, load_ts
    FROM silver.yellow_taxi_trips

    UNION ALL

    SELECT
        CAST(2 AS INT)                      AS taxi_type_key,
        CAST(trip_type AS INT)              AS trip_type_raw,
        VendorID,
        lpep_pickup_datetime                AS pickup_datetime,
        lpep_dropoff_datetime               AS dropoff_datetime,
        PULocationID, DOLocationID, payment_type, RatecodeID,
        store_and_fwd_flag, passenger_count, trip_distance,
        fare_amount, extra, mta_tax, tip_amount, tolls_amount,
        improvement_surcharge, congestion_surcharge, cbd_congestion_fee,
        CAST(NULL AS DOUBLE)                AS airport_fee,
        ehail_fee,
        total_amount, file_id, load_ts
    FROM silver.green_taxi_trips
)
SELECT
    MONOTONICALLY_INCREASING_ID()                           AS trip_id,

    CAST(DATE_FORMAT(pickup_datetime,  'yyyyMMdd') AS INT)  AS pickup_date_key,
    CAST(DATE_FORMAT(dropoff_datetime, 'yyyyMMdd') AS INT)  AS dropoff_date_key,

    COALESCE(CAST(PULocationID AS INT), -1)                 AS pickup_location_key,
    COALESCE(CAST(DOLocationID AS INT), -1)                 AS dropoff_location_key,
    COALESCE(CAST(VendorID     AS INT), -1)                 AS vendor_key,
    COALESCE(CAST(payment_type AS INT), -1)                 AS payment_type_key,
    taxi_type_key,
    COALESCE(trip_type_raw,             -1)                 AS trip_type_key,

    pickup_datetime,
    dropoff_datetime,
    COALESCE(CAST(RatecodeID AS INT), -1)                   AS ratecode_id,
    store_and_fwd_flag,

    CAST(passenger_count AS INT)                            AS passenger_count,
    CAST(trip_distance   AS DOUBLE)                         AS trip_distance,
    ROUND(
        (UNIX_TIMESTAMP(dropoff_datetime)
       - UNIX_TIMESTAMP(pickup_datetime)) / 60.0, 2)        AS trip_duration_minutes,

    CAST(fare_amount           AS DOUBLE)                   AS fare_amount,
    CAST(extra                 AS DOUBLE)                   AS extra,
    CAST(mta_tax               AS DOUBLE)                   AS mta_tax,
    CAST(tip_amount            AS DOUBLE)                   AS tip_amount,
    CAST(tolls_amount          AS DOUBLE)                   AS tolls_amount,
    CAST(improvement_surcharge AS DOUBLE)                   AS improvement_surcharge,
    CAST(congestion_surcharge  AS DOUBLE)                   AS congestion_surcharge,
    CAST(cbd_congestion_fee    AS DOUBLE)                   AS cbd_congestion_fee,
    CAST(airport_fee           AS DOUBLE)                   AS airport_fee,
    CAST(ehail_fee             AS DOUBLE)                   AS ehail_fee,
    CAST(total_amount          AS DOUBLE)                   AS total_amount,

    file_id,
    load_ts

FROM trips
""")

print("fact_taxi_trips loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
