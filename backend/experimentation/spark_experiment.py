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

# CLEANING EXERCISE 1 filtering: 
data1 = (
    ("Book A", 350, "History"),
    ("Book B", None, "Science"),
    ("Book C", 400, None),
    ("Book D", 150, "Science"),
    ("Book E", None, "Mathematics"),
    ("Book F", 250, "History")
)
columns1 = ["title", "price", "subject"]

original_df = spark.createDataFrame(data1, columns1)

cleaned_new = original_df.filter(original_df["price"].isNotNull()) #filters the price column by null of the dataframe.
cleaned_new.show()
#cleaned_df_updated = spark.createDataFrame(cleaned, columns1)

#original_df.filter(df1["price"].isNotNull()).show() #Opposite filters by non null.
original_length = original_df.count()
cleaned_length = cleaned_new.count()

# Calculate how many recods were removed
total_removed = original_length - cleaned_length
print("Total removed: " + str(total_removed))

# CLEANING EXERCISE 2 Replacing missing values

# 1. Replace missing subjects with unknown
updated_book_df = original_df.fillna("Unknown", subset=["country"])
updated_book_df.show() #Displays the first 20 rows

spark.stop()