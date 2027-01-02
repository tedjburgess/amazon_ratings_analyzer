from pyspark.sql import SparkSession
from pyspark.sql import functions as F

class SparkUtils:

    def __init__(self):
        self.spark = None
    
    def start_spark_session (self):
        self.spark = (
            SparkSession.builder
            .appName("AmazonReviewChecker")
            .master("local[2]")
            .getOrCreate()
        )

    def stop_spark_session (self):
        if self.spark is None:
            return False
        else:
            self.spark.stop()
            self.spark = None
            return True

    def create_data_frame_from_file(self, file_location): #example: hdfs://localhost:9000/experiments/books.jsonl
        df = self.spark.read.json(file_location)
        return df

    def create_data_frame(self, data, columns):
        df = self.spark.createDataFrame(data, columns)
        return df

    def create_data_frame_from_parquet(self, file_location):
        df = self.spark.read.parquet(file_location)
        return df

    def search_products(self, products, search_term, limit=20):
        search_term = search_term.strip().lower()

        if not search_term:
            return products.limit(0)

        results = products.filter(
            F.lower(F.col("title")).contains(search_term)
        )

        return results.limit(limit)

    
