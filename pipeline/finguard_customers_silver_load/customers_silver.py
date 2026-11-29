#import the libraries
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame


#@dp acts as a decorator, we need to specify the name of he target table we want to create
@dp.table(
    name = 'finguard.silver.customers'
    ,comment="Parsed and cleaned customers data"
)

@dp.expect_or_drop("valid_customer", "customer_id IS NOT NULL")

#the above code is the same as transactions_silver.
#we readt the bronze customers table as a streaming table for databricks to automatically handle the updated data even though it's batch data
#we use genie code to select coolumns from the bronze table. Prompt: "in this file, read all columns from finguard.bronze.customers
# 1. cast the column account_open_date to date type
# 2. add a new column with current_timestamp and name it silver_ingestion_timestamp
# 3. keep rest of all columns as is"
#we also edit the account_open_date using genie code, give it a sample calue from bronze table for the porper format
#we can perform a dry run to see our code is working properly - there will not be any changes to the tables

def customers_silver() -> DataFrame:
    bronze_df = spark.readStream.table("finguard.bronze.customers")
    transformed_df = bronze_df.select(
        F.col("customer_id"),
        F.col("first_name"),
        F.col("last_name"),
        F.col("gender"),
        F.col("age"),
        F.col("city"),
        F.col("state"),
        F.col("country"),
        F.col("annual_income"),
        F.col("customer_segment"),
        F.to_date(F.col("account_open_date"), "yyyy-MM-dd").alias("account_open_date"),
        F.col("risk_score"),
        F.col("preferred_spending_min"),
        F.col("preferred_spending_max"),
        F.col("preferred_city"),
        F.col("preferred_country"),
        F.col("trusted_device_id"),
        F.col("card_number"),
        F.col("card_type"),
        F.col("email"),
        F.col("transaction_limit"),
        F.col("update_timestamp"),
        F.current_timestamp().alias("silver_ingestion_timestamp"),
    )

    return transformed_df
