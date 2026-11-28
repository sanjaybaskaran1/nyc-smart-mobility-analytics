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

# Imports for the silver layer notebook

# ---- Standard Python ----
import json                                   # build the output returned to the pipeline
import uuid                                   # generate a unique run id
from datetime import datetime, timezone       # timestamps in UTC

# ---- Spark ----
from pyspark.sql import DataFrame             # type name used in function signatures
from pyspark.sql import functions as F        # column functions: F.col, F.lit, F.when, F.to_timestamp ...
from pyspark.sql import types as T            # data types for casting: T.IntegerType, T.DoubleType ...
from pyspark.sql.window import Window         # window functions, used for de-duplicating rows
from pyspark.sql.functions import col, lit, count, current_timestamp

# ---- Delta Lake ----
from delta.tables import DeltaTable           # MERGE into silver Delta tables

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

files_to_load=(
                spark.sql('''
                        SELECT file_id,
                                file_name,
                                landing_path,
                                ingestion_status,
                                transformation_status
                        FROM metadata_and_confg_details.file_control
                        WHERE ingestion_status = 'SUCCEEDED'
                        AND transformation_status IN('READY TO TRANSFORM','FAILED')
                        AND file_name LIKE 'yellow_tripdata%'
                        '''
                        )
        )

display(files_to_load)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

files_to_load_arr = files_to_load.collect()
files_to_load_arr

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

file_paths_and_ids = []

for row in files_to_load_arr:
    file_paths_and_ids.append((row["landing_path"],row["file_id"]))
    
print("file paths and ids: \n", file_paths_and_ids)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def df_row_count_before_join_with_mapping_lookup(df_name):
    count_before_join_mappig_df = df_name.agg(count('*').alias('count_before_join'))
    count_before_join_mappig_df = count_before_join_mappig_df.collect()[0]['count_before_join']
    return count_before_join_mappig_df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mapping_yellow_df = spark.read.csv(
    'Files/Mapping/taxi_zone_lookup.csv',
    header = True,
    inferSchema=True)
    
display(mapping_yellow_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def join_yellow_df_with_mapping_df(yellow_df, mapping_yellow_df):
    join_yellow_df_with_mapping_df =(
                                          yellow_df.alias('y').\
                                          join(
                                            F.broadcast(mapping_yellow_df.alias('pu')), 
                                            col('y.PULocationID') == col('pu.LocationID'), 
                                            'left'
                                              ).\
                                          join(
                                            F.broadcast(mapping_yellow_df.alias('do')), 
                                            col('y.DOLocationID') == col('do.LocationID'), 
                                            'left'
                                              ).\
                                          select(
                                                col('y.*'),
                                                col('pu.Borough').alias('pickup_borough'),
                                                col('pu.Zone').alias('pickup_zone'),
                                                col('pu.service_zone').alias('pickup_service_zone'),
                                                col('do.Borough').alias('dropoff_borough'),
                                                col('do.Zone').alias('dropoff_zone'),
                                                col('do.service_zone').alias('dropoff_service_zone'),
                                                )
                                 )                
    #adding few customfields and mapping payment type with its values mentioned in fsd
    yellow_final_df = (
    join_yellow_df_with_mapping_df  # or join_yellow_df_with_mapping_df, whatever your joined df is called
    .withColumn(
        'payment_type_desc',
         F.when(F.col('payment_type') == 0, 'Flex Fare trip')
          .when(F.col('payment_type') == 1, 'Credit card')
          .when(F.col('payment_type') == 2, 'Cash')
          .when(F.col('payment_type') == 3, 'No charge')
          .when(F.col('payment_type') == 4, 'Dispute')
          .when(F.col('payment_type') == 5, 'Unknown')
          .when(F.col('payment_type') == 6, 'Voided trip')
          .otherwise('Unknown')
    )
    .withColumn('taxi_type', F.lit('Yellow Taxi'))
    )

    #mapping payment type with its values mentioned in fsd
    yellow_final_df = (
    yellow_final_df  # or join_yellow_df_with_mapping_df, whatever your joined df is called
    .withColumn(
        'vendor_type_desc',
         F.when(F.col('VendorID') == 1, 'Creative Mobile Technologies, LLC')
          .when(F.col('VendorID') == 2, 'Curb Mobility, LLC')
          .when(F.col('VendorID') == 6, 'CashMyle Technologies Inc')
          .when(F.col('VendorID') == 7, 'Helix')
          .otherwise('Unknown')
    )
    .withColumn('taxi_type', F.lit('Yellow Taxi'))
    )
                                

    return yellow_final_df
                                             


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def df_row_count_after_join_with_mapping_lookup(df_name):
    count_after_join_mappig_df = df_name.agg(count('*').alias('count_after_join'))
    count_after_join_mappig_df = count_after_join_mappig_df.collect()[0]['count_after_join']
    return count_after_join_mappig_df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def data_validation_before_and_after_join(count_before_join, count_after_join):
    if count_before_join == count_after_join:
        print("Data validation passed")
    else:
        raise Exception(
            f"Data validation failed: row count mismatch "
            f"(before join: {count_before_join}, after join: {count_after_join})"
        )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def load_to_silver(df, file_id, table_name="silver.yellow_taxi_trips"):
    df_final = (df.withColumn("file_id", lit(file_id))
                  .withColumn("load_ts", current_timestamp()))

    (
      df_final.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"file_id = '{file_id}'")
        .option("mergeSchema", "true")
        .saveAsTable(table_name)
    )

    return (f"{file_id}: loaded into {table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def main():

    results = []
    failed_files = []

    for landing_path, file_id in file_paths_and_ids:

        print(f"processing {file_id} from {landing_path}")

        try:

            yellow_df = spark.read.parquet(landing_path)

            count_before_join = df_row_count_before_join_with_mapping_lookup(yellow_df)

            yellow_final_df = join_yellow_df_with_mapping_df(yellow_df, mapping_yellow_df)

            count_after_join = df_row_count_after_join_with_mapping_lookup(yellow_final_df)

            data_validation_before_and_after_join(count_before_join, count_after_join)

            results.append(load_to_silver(yellow_final_df, file_id))

            spark.sql(f"""
                UPDATE metadata_and_confg_details.file_control
                SET transformation_status = 'TRANSFORMED'
                WHERE file_id = '{file_id}'
                """)

        except Exception as e:

            print(f"{file_id}: failed - {e}")

            failed_files.append(file_id)

            spark.sql(f"""
                UPDATE metadata_and_confg_details.file_control
                SET transformation_status = 'FAILED'
                WHERE file_id = '{file_id}'
                """)

    for r in results:
        print(r)

    if failed_files:
        raise Exception(f"transformation failed for these files: {failed_files}")

    return results


main()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
