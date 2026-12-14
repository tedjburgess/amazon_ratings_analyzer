from pyspark.sql import SparkSession

#Starting spark
spark = (
    SparkSession.builder #Starts spark session
    .appName("SparkExperiment") #Names spark application
    .master("local[2]") #Runs spark locally with 2 worker threads
    .getOrCreate() # Retrieves an existing session or creates a new one
)

print(spark.version)

#Creating a data frame
data = [
    ("Computer Science", 350),
    ("History", 200),
    ("Mathematics", 400),
    ("History", 250),
    ("Mathematics", 300)
]

columns = ["subject", "price"]

df = spark.createDataFrame(data, columns) #Creates a dataframe using the data as data and organizing by columns
df.show() #Shows the dataframe

df = spark.read.json("hdfs://localhost:9000/experiments/books.jsonl") #Reads the file and creates a dataframe
df.show()
df.printSchema()

spark.stop()