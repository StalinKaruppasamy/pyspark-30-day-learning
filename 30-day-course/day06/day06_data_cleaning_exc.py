import os

os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day06DataCleaning")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("input/employees_dirty.csv")
)

df.show()
df.printSchema()

clean_df = (
    df.filter(col("salary").isNull())
)

clean_df.show()

print("Show all records where department is NULL.")

dep_df = df.filter(col("department").isNull())

dep_df.show()

print("#### Show records where employee_name is NOT NULL.#### ")
emp_df = df.filter(col("employee_name").isNotNull())
emp_df.show()

print("#### Remove records where employee_name is NULL ####")

df_no_empname_null = df.dropna(subset=["employee_name"])
df_no_empname_null.show()

print("#### Replace NULL department with Not Assigned & NULL salary with 0 #### ")
df_filled = df.fillna({
    "department":"Not Assginged",
    "salary":0
    })
df_filled.show()

print("#### Remove exact duplicate records. #####")

df.dropDuplicates().show()

print(" #### Create a DataFrame containing only distinct departments and display it.#### ")


print("##### distinct department #### ")
df.select("department").distinct().show()

print(" #### Cast salary to double.#### ")
df_cast = df.withColumn("salary",col("salary").cast("double"))
df_cast.show()

print("#### bonus ####")

df_bonus = df.withColumn("bonus",col("salary")*1.0)

df_bonus.show()

df_final = df_bonus.select(col("employee_id"),col("employee_name"),col("department"),col("salary"),col("bonus"))
df_final.show()



spark.stop()