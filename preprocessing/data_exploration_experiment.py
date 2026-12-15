from backend.SparkUtils import SparkUtils
from pyspark.sql import SparkSession

spark = SparkUtils()
spark.start_spark_session()

data = [
    (101, "Book A", 350, "History", 3),
    (102, "Book B", None, "Science", 2),
    (103, "Book C", 400, None, 1),
    (104, "Book D", 150, "Science", 5),
    (105, "Book E", -200, "Mathematics", 2),
    (106, "Book F", 250, "History", 4),
    (107, "Book G", 300, "history", 3),
    (108, "Book H", 15000, "Science", 1),
    (104, "Book D", 150, "Science", 5),
    (109, "Book I", 200, "", 0),
    (110, "Book J", None, "Mathematics", 2),
    (111, "Book K", 450, "History", None)
]

columns = ["sale_id", "title", "price", "subject", "quantity"]

df = spark.create_data_frame(data, columns)

df.show() #Shows first 20 entries
df.printSchema() # Display the schema
df.count() # Count the total number of rows
number_of_columns = len(df.columns) # Count the total number of columns

spark.stop_spark_session()