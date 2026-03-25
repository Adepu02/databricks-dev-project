
import sys
from utils.spark_session import get_spark
from utils.config_loader import load_config
from ingestion.ingest_s3 import load_stream
from transformation.bronze_to_silver import bronze_to_silver
from transformation.silver_to_gold import silver_to_gold

def main(layer):
    config = load_config()
    spark = get_spark("FinanceETL")
    s3 = config['aws']['s3_bucket']

    if layer == "bronze":
        df, checkpoint = load_stream(spark, config)

        df.writeStream.format("delta") \
            .option("checkpointLocation", checkpoint) \
            .outputMode("append") \
            .start(s3 + config['paths']['bronze']) \
            .awaitTermination()

    elif layer == "silver":
        df = spark.readStream.format("delta") \
            .load(s3 + config['paths']['bronze'])

        df = bronze_to_silver(df)

        df.writeStream.format("delta") \
            .option("checkpointLocation", s3 + "checkpoints/silver/") \
            .outputMode("append") \
            .start(s3 + config['paths']['silver']) \
            .awaitTermination()

    elif layer == "gold":
        df = spark.readStream.format("delta") \
            .load(s3 + config['paths']['silver'])

        df = silver_to_gold(df)

        df.writeStream.format("delta") \
            .option("checkpointLocation", s3 + "checkpoints/gold/") \
            .outputMode("complete") \
            .start(s3 + config['paths']['gold']) \
            .awaitTermination()

if __name__ == "__main__":
    main(sys.argv[1])
