#import the libraries
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import json
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

#@dp acts as a decorator, we need to specify the name of he target table we want to create
@dp.table(
    name = 'finguard.gold.high_value_transactions_alert'
    ,comment="Alert details for all high value transactions"
)

#transactions is a streaming table so we use readStream. The customers table although is a streaming table, we read it as a static/batch table so we use spark.read only. This is important as joining two streaming tables requires additional details such as a window duration.
#We will be joining the streaming table with the customers table to bring in the customer data for every transaction, so we need to use a left join and not inner to get all the transaction data
#We are adding a filter to select the transactions which are more than the transaction limit. We add some additional columns regarding alert and alter details like alert_id
#after running, we run the pipeline again but the output records are 0 as there are no fraud transactions
#we go to vs code to generate it

def high_value_transactions_alert() -> DataFrame:
    transactions = spark.readStream.table('finguard.silver.transactions')
    customers = spark.read.table('finguard.silver.customers')

    joined_df = transactions.join(customers, on='customer_id', how = 'left')\
        .filter(F.col('amount') > F.col('transaction_limit'))\
        .select(
            F.concat_ws('-',F.lit('ALERT'), F.col('transaction_id')).alias('alert_id'),
            F.lit('High Value Transaction').alias('alert_type'),
            F.current_timestamp().alias('alert_timestamp'),
            F.col('transactions.transaction_id'),
            F.col('transactions.customer_id'),
            F.col('customers.email').alias('customer_email'),
            F.concat_ws(" ", F.col('customers.first_name'), F.col('customers.last_name')).alias('customer_name'),
            F.col('transactions.amount'),            
            F.col('customers.transaction_limit'),
            F.col('transactions.currency'),
            F.col('transactions.merchant_name'),
            F.col('transactions.merchant_category'),
            F.col('transactions.payment_channel'),
            F.col('transactions.city'),
            F.col('transactions.country'),
            F.col('transactions.is_international'),
            F.col('transactions.transaction_timestamp'),
            F.col('transactions.status')
        )
    return joined_df
           
    
    
    