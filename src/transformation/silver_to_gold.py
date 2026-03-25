
from pyspark.sql.functions import sum

def silver_to_gold(df):
    return df.groupBy("customer_id") \
             .agg(sum("balance").alias("total_balance"))
