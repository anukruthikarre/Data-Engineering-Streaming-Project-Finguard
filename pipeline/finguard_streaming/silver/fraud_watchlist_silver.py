from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import json
from pyspark.sql import functions as F

#@dp acts as a decorator, we need to specify the name of he target table we want to create
@dp.table(
    name = 'finguard.silver.fraud_watchlist'
    ,comment="Fraud watchlist transformed data from bronze layer"
)

#we are defining a function and also defining what it will return, the arrow mark is used to define the return type which is a dataframe in this case
#create input stream, format cloudFiles is standard for auto loader,
#option cloudFiles.format is used to specify the format of the files, ours is json, so we specify json
# option cloudFiles.inferColumnTypes is used to infer the datatypes of the column and assign a datatype based on the value
#we dont have to specify schemalocation as it is automatically maintained by the scd pipeline
#for write part: we simply need to return the dataframe we created. We need not write any writeStream code for this like we did in our notebook. How this works is that the function will return the dataframe into the table 'finguard.bronze.fraud_watchlist' in dp.table as a streaming auto-loader table automatically. Databricks will take care of the checkpoint location and schemalocation and maintain it.
#for trigger type can be set in settings > pipeline settings > pipeline mode
def fraud_watchlist_silver() -> DataFrame:
    
    input_streaming_df = spark.readStream.table('finguard.bronze.fraud_watchlist')
                
     
    transformed_df = input_streaming_df.select(
        F.upper(F.col('watchlist_id')).alias('watchlist_id')
        ,F.col('watch_type')
        ,F.col('entity_id')
        ,F.upper(F.col('risk_level')).alias('risk_level')
        ,F.upper(F.col('action')).alias('action')
        ,F.col('reason_code')
        ,F.col('reason_description')
        ,F.col('status')
        ,F.to_timestamp(F.col('effective_from'), 'dd-MMM-yyyy HH:mm:ss').alias('effective_from')
        ,F.col('reported_by')
        ,F.col('reported_source')
        ,F.col('country')
        ,F.col('city')
        ,F.col('source_file')
        ,F.col('ingestion_timestamp').alias('bronze_ingestion_timestamp')
        ,F.current_timestamp().alias('silver_ingestion_timestamp')
        
        )
    
    return transformed_df
    


