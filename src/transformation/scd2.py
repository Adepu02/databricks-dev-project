
from pyspark.sql.functions import current_timestamp

def apply_scd2(df):
    return df.withColumn("effective_date", current_timestamp())
