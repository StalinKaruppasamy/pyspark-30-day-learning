import os
from pyspark.sql.functions import col


os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql.session import SparkSession

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day01PySpark")
    .getOrCreate()
)

print("Spark started successfully")
print("Spark version:", spark.version)

data = [
    (101, "Arun", "IT", 60000),
    (102, "John", "HR", 45000),
    (103, "Kumar", "IT", 75000)
]

columns = ["employee_id", "employee_name", "department", "salary"]

df = spark.createDataFrame(data, columns)

df.show()

df.printSchema()

print(df.columns)

#  df.filter(df.salary > 60000).show()

df.filter(col("salary") > 60000).show()

spark.stop()