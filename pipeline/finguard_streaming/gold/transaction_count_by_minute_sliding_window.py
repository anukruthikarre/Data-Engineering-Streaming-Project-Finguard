#import the libraries
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import json
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

#@dp acts as a decorator, we need to specify the name of he target table we want to create
@dp.table(
    name = 'finguard.gold.transaction_count_by_minute_sliding_window'
    ,comment="Transaction count at every passing minute for the last 5 minutes"
)
#tumbling window
#we import libraries, and define the function. We create a dataframe for transactions streaming table.
#Before adding a window, we first add a watermark to out df to avoid late data. We then add a window to our df.
#F.window("transaction_timestamp","5 minutes", "1 minute") - this is a sliding window syntax example. The window size is 5 minutes and the sliding size is 1 minute meaning every minute, it will perform the aggregation on the data for the last minute and the cycle continues over the sliding window period. Example: At 4:00, it will perform the aggregation on the data for the last 5 minutes (3:55 to 4:00). At 4:01, it will perform the aggregation on the data again for the last 5 minutes (3:56 to 4:01) and so on for every minute, there will be an overlap of 4 minutes between the two windows
#after performing the agg, we want to select the columns we want in out output table such as the window start, end and transaction count.
#we return the df to the table we initialized at the beginning - finguard.gold.transaction_count_by_minute



def transaction_count_by_minute_sliding_window() -> DataFrame:
    transactions = spark.readStream.table('finguard.silver.transactions')
    transactions_watermark = transactions.withWatermark("transaction_timestamp", "5 minutes")
    transaction_count_df = transactions_watermark.groupBy(F.window("transaction_timestamp","5 minutes", "1 minute")).agg(
        F.count('*').alias('transaction_count')
    ).select(
        F.col('window.start').alias('window_start'),
        F.col('window.end').alias('window_end'),
        F.col('transaction_count')
    )
    return transaction_count_df
    