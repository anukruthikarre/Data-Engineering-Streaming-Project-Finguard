#import the libraries
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import json
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

#@dp acts as a decorator, we need to specify the name of he target table we want to create
@dp.table(
    name = 'finguard.gold.fraud_card_alert'
    ,comment="Card watchlist details for all high value transactions"
)

#transactions is a streaming table so we use readStream. The customers table is a static/batch table so we use read only.
#we also bring in the fraud_watchlist streaming table.
#we add watermarks for transaction and fraud_watchlist streaming tables. This way the data that comes in and joins within the 5 min timeframe, if there's a value it will be added to our table and the rest will be skipped.
#we do inner join of transactions and fraud watchlist tables because we want to alert the records that are in the watchlist.
#we do left join of transactions and customers tables to show customer info, if present. That's why we do a left join, we don't want to lose any transactions that do not have customer data.


#after running, we run the pipeline again but the output records are 0 as there are no fraud transactions
#we go to vs code to generate it

def fraud_card_alert() -> DataFrame:
    transactions = spark.readStream.table('finguard.silver.transactions')
    fraud_watchlist = spark.readStream.table('finguard.silver.fraud_watchlist')
    customers = spark.read.table('finguard.silver.customers')

    transactions_watermark = transactions.withWatermark("transaction_timestamp", "5 minutes")
    fraud_watchlist_watermark = fraud_watchlist.withWatermark("effective_from", "5 minutes")
    
    fraud_detected = (
        transactions_watermark.alias("t")
        .join(
            fraud_watchlist_watermark.alias("f"),
            #the watchlist table stores the card number in the entity_id column
            F.col("t.card_number") == F.col("f.entity_id"),
            "inner")
        .join(
            customers.alias("c"),
            F.col("t.customer_id") == F.col("c.customer_id"),
            "left")
        .select(
            #Alert identification
            F.concat_ws("-", F.lit('FRAUD'), F.col("t.transaction_id"), F.col('watchlist_id')).alias("alert_id"),
            F.lit("FRAUD_WATCHLIST_MATCH").alias("alert_type"),
            F.current_timestamp().alias("alert_timestamp"),
            #Alert details - Transactions
            F.col("t.transaction_id"),
            F.col("t.customer_id"),
            F.col('c.email').alias('customer_email'),
            F.concat_ws(' ', F.col('c.first_name'), F.col('c.last_name')).alias('customer_name'),
            F.col("t.transaction_timestamp"),
            F.col("t.card_number"),
            F.col("t.amount"),
            F.col("t.currency"),
            F.col("t.merchant_id"),
            F.col("t.merchant_name"),
            F.col("t.merchant_category"),
            F.col('t.transaction_type'),
            F.col('t.payment_channel'),
            F.col('t.device_id'),
            F.col('t.city').alias('transaction_city'),
            F.col('t.country').alias('transaction_country'),
            F.col('t.is_international'),
            F.col('t.status').alias('transaction_status'),
            

            #watchlist details
            F.col("f.watchlist_id"),
            F.col("f.watch_type"),
            F.col("f.risk_level"),
            F.col("f.action"),
            F.col("f.reason_code"),
            F.col("f.reason_description"),
            F.col("f.status").alias("watchlist_status"),
            F.col("f.effective_from").alias('watchlist_effective_from'),
            F.col("f.reported_by"),
            F.col("f.reported_source"),
            F.col("f.country").alias("watchlist_country"),
            F.col("f.city").alias("watchlist_city")
            
        )
    )

    return fraud_detected

