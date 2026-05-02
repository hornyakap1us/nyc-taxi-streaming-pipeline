from google.cloud import bigquery
import os

client = bigquery.Client(project=os.environ['GCP_PROJECT_ID'])
sql = """
    SELECT pickup_datetime 
    FROM `bigquery-public-data.new_york_taxi_trips.tlc_yellow_trips_2022` 
    WHERE data_file_year=2022 AND data_file_month=1 
    LIMIT 1
"""
result = client.query(sql).result()
for row in result:
    print("Type:", type(row['pickup_datetime']))
    print("Value:", row['pickup_datetime'])