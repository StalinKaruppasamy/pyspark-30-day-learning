import os

os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"   

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day04TransformationsExercise")    
    .getOrCreate()
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("input/employees.csv")
)

print("#### Display only employees from IT ####")

df.filter(col("department")=="IT").show(truncate=False)

print(" ##### Display mployees whose salary is >= 60000 #### ")

df.filter(col("salary")>=60000).show(truncate=False)

print("##### Display employees who are IT AND salary >= 70000 #####")

df.filter((col("department")=="IT") & (col("salary")>=70000)).show(truncate=False)

print("##### Select only employee_name, department, and salary #####")

df.select(col("employee_name"),col("department"),col("salary")).show(truncate=False)

print("##### Create a new column called bonus equal to 15% of salary #####")

df_bonus = df.withColumn("bonus",col("salary")*0.15)    

df_bonus.show(truncate=False)

print("##### Create a new column called total_salary which is the sum of salary and bonus #####")



df_bonus_updated = df_bonus.withColumn(
    "total_salary",
    col("salary") + col("bonus")
)

df_bonus_updated.show(truncate=False)


df.drop("employee_id").show(truncate=False)

print("##### Display employee_name as name using alias().") 

df.select(col("employee_name").alias("name")).show(truncate=False)

print("##### Finally create high_salary_df containing employees where total_salary >= 80000 #####")

df_high_salary = df_bonus_updated.filter(col("total_salary")>=80000).show(truncate=False)


spark.stop()
          




