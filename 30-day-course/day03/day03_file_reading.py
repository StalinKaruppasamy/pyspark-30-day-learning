import os
# import json
os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day03FileReading")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = (
    spark.read
    .option("header", "true")
    .option("inferschema", "true")
    .csv("input/employees.csv")
)
# json_df = spark.read.json("input/employees.json")

# print("#### Display the DataFrame #### ")
# json_df.show()

# print("#### Display the Schema of the DataFrame #### ")
# json_df.printSchema()

df.write.mode("overwrite").parquet("output/employees_parquet")

print("#### Parquet file written successfully ####")

# Read Parquet back
parquet_df = spark.read.parquet("output/employees_parquet")
print("#### Read Parquet Data ####")
parquet_df.show()

print("#### Parquet Schema ####")
parquet_df.printSchema()

spark.stop()