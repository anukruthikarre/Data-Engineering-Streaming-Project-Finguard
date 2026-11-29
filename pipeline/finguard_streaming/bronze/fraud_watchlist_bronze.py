from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import json
from pyspark.sql import functions as F

#@dp acts as a decorator, we need to specify the name of he target table we want to create
@dp.table(
    name = 'finguard.bronze.fraud_watchlist'
    ,comment="Fraud watchlist streaming data from volume autoloader"
)

#we are defining a function and also defining what it will return, the arrow mark is used to define the return type which is a dataframe in this case
#create input stream, format cloudFiles is standard for auto loader,
#option cloudFiles.format is used to specify the format of the files, ours is json, so we specify json
# option cloudFiles.inferColumnTypes is used to infer the datatypes of the column and assign a datatype based on the value
#we dont have to specify schemalocation as it is automatically maintained by the scd pipeline
#for write part: we simply need to return the dataframe we created. We need not write any writeStream code for this like we did in our notebook. How this works is that the function will return the dataframe into the table 'finguard.bronze.fraud_watchlist' in dp.table as a streaming auto-loader table automatically. Databricks will take care of the checkpoint location and schemalocation and maintain it.
#for trigger type can be set in settings > pipeline settings > pipeline mode
def fraud_watchlist_bronze() -> DataFrame:
    
    input_streaming_df = (spark.readStream
                .format('cloudFiles')
                .option('cloudFiles.format', 'json')
                .option('inferColumnTypes', 'true')
                .load('/Volumes/finguard/source/fraud_watchlist/source_file/')                
                )
     
    transformed_df = input_streaming_df.select(
        F.col('watchlist_id')
        ,F.col('watch_type')
        ,F.col('entity_id')
        ,F.col('risk_level')
        ,F.col('action')
        ,F.col('reason_code')
        ,F.col('reason_description')
        ,F.col('status')
        ,F.col('effective_from')
        ,F.col('reported_by')
        ,F.col('reported_source')
        ,F.col('country')
        ,F.col('city')
        ,F.col('_rescued_data')
        ,F.col('_metadata.file_path').alias('source_file')
        ,F.current_timestamp().alias('ingestion_timestamp')
        
        )
    
    return transformed_df
    


