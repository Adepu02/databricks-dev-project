
from pyspark.sql import SparkSession

def get_spark(name):
    return SparkSession.builder.appName(name).getOrCreate()
