from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import json
from pyspark.sql import functions as F

#@dp acts as a decorator, we need to specify the name of he target table we want to create
@dp.table(
    name = 'finguard.bronze.transactions'
    ,comment="Transactions raw stream data ingested from kafka"
)

#we are defining a function and also defining what it will return, the arrow mark is used to define the return type which is a dataframe in this case
#After defining function name, we will start our code to write streaming data, first we bring the secrets info we used in our notebook.
#next we bring in jaas config, from the notebook
#next we bring in streaming piece, the steps - reading the stream, cast key, value to string and write to stream
#in parsed_streaming_df, we add a new column for current_timestamp
#for write part: we simply need to return the dataframe we created. We need not write any writeStream code for this like we did in our notebook. How this works is that the function will return the dataframe into the table 'finguard.bronze.transactions' in dp.table as a streaming table automatically. Databricks will take care of the checkpoint location and maintain it.
#for trigger type can be set in settings > pipeline settings > pipeline mode
def transactions_bronze() -> DataFrame:
    kafka_connection_json = dbutils.secrets.get(scope='finguard-scope', key= 'kafka_connection_details')
    kafka_config = json.loads(kafka_connection_json)
    bootstrap_server = kafka_config['bootstrap_servers']
    api_key = kafka_config['api_key']
    api_secret = kafka_config['api_secret']
    topic = kafka_config['topic']

    jaas_config = f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{api_key}\" password=\"{api_secret}\";'

    streaming_df = (spark.readStream.format('kafka')
                .option("kafka.bootstrap.servers", bootstrap_server)
                .option("subscribe", topic)
                .option("kafka.security.protocol", "SASL_SSL")
                .option("kafka.sasl.mechanism", "PLAIN")
                .option("kafka.sasl.jaas.config", jaas_config)                
                .option("startingOffsets", "earliest")#we are bringing the data from the beginning of the topic
                .load()                
                )
     
    parsed_streaming_df = streaming_df.select(
        F.col('key').cast('string'),
        F.col('value').cast('string'),
        F.col('topic'),
        F.col('partition'),
        F.col('offset'),
        F.col('timestamp'),
        F.col('timestampType'),
        F.current_timestamp().alias('ingestion_timestamp')
        )
    
    return parsed_streaming_df
    


