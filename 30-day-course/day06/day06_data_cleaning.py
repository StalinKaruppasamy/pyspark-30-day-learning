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

print("#### Find NULL values#### ")

df.filter(col("salary").isNull()).show()

print("#### where salary is not NULL #### ")

df.filter(col("salary").isNotNull()).show()


print("#### remove null records in the row ##### """)
df_no_null = df.dropna()

df_no_null.show()

print("#### check only employee_name is missing ##### """)

df_no_empname_null = df.dropna(subset=["employee_name"])
df_no_empname_null.show()



print("#### Multiple mandatory columns #### ")

df_clean = df.dropna(subset=["employee_id","employee_name"])
df_clean.show()


print("#### Fill na Replace NULL values ####")
df_filled = df.fillna({"department":"unknown"})
df_filled.show()

print("#### Fill na Replace NULL values for multiple columns ####")

df_filled_multi = df.fillna({
    "department":"unknown",
    "salary":0,
    "employee_name":"unknown"
})
df_filled_multi.show()

print("#### drop duplicates ####")
df_unique = df.dropDuplicates()
df_unique.show()


print("#### distinct #### ")
df.distinct().show()


print("##### distinct department #### ")
df.select("department").distinct().show()

print("#### cast ##### ")
df_cast = df.withColumn("salary",col("salary").cast("integer"))
df_cast.printSchema()







spark.stop()