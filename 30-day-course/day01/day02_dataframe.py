import os
from pyspark.sql.functions import col


os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql.session import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day01PySpark")
    .getOrCreate()
)   

data = [
    (101, "Arun", "IT", 60000),
    (102, "John", "HR", 45000),
    (103, "Kumar", "IT", 75000),
    (104, "David", "Finance", 55000),
    (105, "Raj", "IT", 80000),
    (106, "Sam", "Finance", 70000),
    (107, "Ravi", "HR", 50000)
]


schema = StructType([
    StructField("employee_id", IntegerType(), True),
    StructField("employee_name", StringType(), True),
    StructField("department", StringType(), True),
    StructField("salary", IntegerType(), True)
])

df = spark.createDataFrame(data, schema)

print("#### Display the DataFrame #### ")
df.show()   

print("#### Display the Schema of the DataFrame #### ")   
df.printSchema()

print("#### Display the employee_name & salary #### ")   
df.select(col("employee_name"), col("salary")).show()

print("#####Display only IT employees.#####")
df.filter(col("department") == "IT").show()

print("#####Display employees with salary >= 70000.#####")
df.filter(col("salary") >= 70000).show()

print("#####Display employees with salary >= 70000 and show only employee_name and salary.#####")
df.filter(col("salary") >= 70000).select (col("employee_name"), col("salary")).show()

print("#####Display only employee_name and rename it as name.#####")
df.select (col("employee_name")).alias("name").show()

print("#####Print the total employee count#####")
print(df.count())

spark.stop()






