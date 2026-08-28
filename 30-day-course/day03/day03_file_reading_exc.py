import os

os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day03FileReadingExercise")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ---------------------------------------------------
# Explicit Schema
# ---------------------------------------------------

schema = StructType([
    StructField("employee_id", IntegerType(), True),
    StructField("employee_name", StringType(), True),
    StructField("department", StringType(), True),
    StructField("salary", IntegerType(), True)
])


# ---------------------------------------------------
# 1. Read CSV WITHOUT inferSchema
# ---------------------------------------------------

df = (
    spark.read
    .option("header", "true")
    .csv("input/employees.csv")
)

print("##### Schema WITHOUT inferSchema #####")
df.printSchema()


# ---------------------------------------------------
# 2. Read CSV WITH inferSchema
# ---------------------------------------------------

df_inferred = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("input/employees.csv")
)

print("##### Schema WITH inferSchema #####")
df_inferred.printSchema()


# ---------------------------------------------------
# 3. Read CSV using explicit schema
# ---------------------------------------------------

df_struct = (
    spark.read
    .option("header", "true")
    .schema(schema)
    .csv("input/employees.csv")
)

print("##### Explicit Schema #####")
df_struct.printSchema()


# ---------------------------------------------------
# 4. Display all records
# ---------------------------------------------------

print("##### All Employees #####")
df_struct.show()


# ---------------------------------------------------
# 5. IT employees
# ---------------------------------------------------

print("##### IT Employees #####")

df_struct.filter(
    col("department") == "IT"
).show()


# ---------------------------------------------------
# 6. Salary >= 70000
# ---------------------------------------------------

print("##### Salary >= 70000 #####")

df_struct.filter(
    col("salary") >= 70000
).show()


# ---------------------------------------------------
# 7. Select required columns
# ---------------------------------------------------

print("##### Employee Name, Department, Salary #####")

df_struct.select(
    "employee_name",
    "department",
    "salary"
).show()


# ---------------------------------------------------
# 8. Write Parquet
# ---------------------------------------------------

df_struct.write \
    .mode("overwrite") \
    .parquet("output/employees_parquet")

print("##### Parquet written successfully #####")


# ---------------------------------------------------
# 9. Read Parquet
# ---------------------------------------------------

df_parquet = spark.read.parquet(
    "output/employees_parquet"
)

print("##### Parquet Data #####")
df_parquet.show()

print("##### Parquet Schema #####")
df_parquet.printSchema()


# ---------------------------------------------------
# 10. Bonus
# ---------------------------------------------------

high_salary_df = df_struct.filter(
    col("salary") >= 70000
)

high_salary_df.write \
    .mode("overwrite") \
    .parquet("output/high_salary_employees")

print("##### High Salary Parquet written successfully #####")


spark.stop()