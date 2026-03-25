
from pyspark.sql.functions import *

def bronze_to_silver(df):
    return df.dropDuplicates(["account_id"]) \
             .withWatermark("updated_at", "10 minutes") \
             .filter(col("balance").isNotNull())
