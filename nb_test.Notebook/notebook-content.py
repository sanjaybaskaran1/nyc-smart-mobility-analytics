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

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
        spark.sql('''
            SELECT * FROM silver.yellow_taxi_trips 
          ''')
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
        spark.sql('''
            SELECT DISTINCT(file_id) FROM silver.yellow_taxi_trips 
          ''')
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
        spark.sql('''
            SELECT COUNT(*) FROM silver.yellow_taxi_trips 
          ''')
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
        spark.sql('''
            SELECT COUNT(*) FROM silver.yellow_taxi_trips 
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
        spark.sql('''
            SELECT COUNT(*) FROM silver.green_taxi_trips 
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
        spark.sql('''
            SELECT * FROM metadata_and_confg_details.file_control
            WHERE dataset_id IN ('DS001','DS002')
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
        spark.sql('''
            SELECT SUM(record_count) FROM
            (
            SELECT * FROM metadata_and_confg_details.file_control
            WHERE dataset_id = 'DS001'
            AND transformation_status = 'FAILED'
            ) AS CTE
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

##33579399
display(
        spark.sql('''
            SELECT SUM(record_count) FROM
            (
            SELECT * FROM metadata_and_confg_details.file_control
            WHERE dataset_id = 'DS001'
            AND ingestion_status ='SUCCEEDED'
            ) AS CTE
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

##33579399
display(
        spark.sql('''
            SELECT SUM(record_count) FROM
            (
            SELECT * FROM metadata_and_confg_details.file_control
            WHERE dataset_id = 'DS001'
            AND ingestion_status ='SUCCEEDED'
            ) AS CTE
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

##33579399
display(
        spark.sql('''
            SELECT * FROM
            (
            SELECT * FROM metadata_and_confg_details.file_control
            WHERE dataset_id = 'DS001'
            AND ingestion_status = 'SUCCEEDED'
            AND transformation_status != 'FAILED'
            AND transformation_status IS NOT NULL
            ) AS CTE
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

##33579399
display(
        spark.sql('''
            SELECT SUM(record_count) FROM
            (
            SELECT * FROM metadata_and_confg_details.file_control
            WHERE dataset_id = 'DS001'
            AND ingestion_status = 'SUCCEEDED'
            AND transformation_status != 'FAILED'
            AND transformation_status IS NOT NULL
            ) AS CTE
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

##33579399
display(
        spark.sql('''
            SELECT SUM(record_count) FROM
            (
            SELECT * FROM metadata_and_confg_details.file_control
            WHERE dataset_id = 'DS001'
            AND ingestion_status = 'SUCCEEDED'
            AND transformation_status != 'FAILED'
            AND transformation_status IS NOT NULL
            ) AS CTE
          ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
