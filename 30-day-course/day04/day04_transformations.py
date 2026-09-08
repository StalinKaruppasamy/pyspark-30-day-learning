import os

from zmq import select

os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day04Transformations")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("input/employees.csv")
)
df.printSchema()
df.show(truncate=False)

# option 1 select 

df.select("employee_name", "salary").show(truncate=False)

# option 2 select with col 

df.select(col("employee_name"), col("salary")).show(truncate=False)


print("##### Filter employees from IT department with salary >= 70000 #####")
 
df.filter((col("department") == "IT") & (col("salary") >=70000)).show(truncate=False)

print("##### Adding a new column 'bonus' which is 10% of the salary #####")
df_bonus = df.withColumn("bonus",col("salary")*0.10)

df_bonus.show(truncate=False)


print("##### Adding 5000 to the salary column #####")
df_updated = df.withColumn("salary",col("salary")+5000)

df_updated.show(truncate=False) 


print("##### Adding a new column 'total_salary' which is the sum of salary and bonus #####" )
df_bonus_updated = df_bonus.withColumn("total_salary", col("salary") + col("bonus"))
df_bonus_updated.show(truncate=False)

print("##### Dropping the employee_id column #####")
df_drop = df.drop("employee_id")
df_drop.show(truncate=False)

print("##### Renaming the employee_name column to name and salary column to monthly_salary #####")
df.select(col("employee_name").alias("name"), col("salary").alias("monthly_salary")).show(truncate=False)

print("##### Combining multiple transformations #####")

df_combined_transformations = (
    df
    .filter(
        (col("department") == "IT") &
        (col("salary") >= 70000)
    )
    .withColumn(
        "bonus",
        col("salary") * 0.10
    )
    .select(
        col("employee_name"),
        col("salary"),
        col("bonus")
    )
)

df_combined_transformations.show(truncate=False)


spark.stop()

