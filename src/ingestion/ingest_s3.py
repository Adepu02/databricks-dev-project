
def load_stream(spark, config):

    path = config['aws']['s3_bucket'] + config['paths']['raw']

    df = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format", "csv") \
        .option("cloudFiles.schemaLocation",
                config['aws']['s3_bucket'] + config['autoloader']['schema_location']) \
        .load(path)

    checkpoint = config['aws']['s3_bucket'] + config['autoloader']['checkpoint']

    return df, checkpoint
