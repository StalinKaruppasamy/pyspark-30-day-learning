import os

os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    when,
    concat,
    substring
)

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day05Functions_exc")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("input/employees.csv")
)

df_result = (
    df
    .withColumn(
        "company",
        lit("ABC Technologies")
    )
    .withColumn(
        "bonus",
        col("salary") * 0.10
    )
    .withColumn(
        "salary_level",
        when(col("salary") >= 75000,"High")
        .when(col("salary") >= 60000,"Medium")
        .otherwise("low")  
                            
    )
    .withColumn(
        "employee_info",
        concat(col("employee_name"),lit("-"),col("department"))                

    )
    .withColumn("short_name",substring(col("employee_name"),1,3)

    )
    .withColumn( "eligibility",
        when(
        (col("department") == "IT") &
        (col("salary") >= 70000),
        "Eligible"
        ).otherwise("Not Eligible")
)


    )


df_result = df_result.select(
    col("employee_name"),
    col("department"),
    col("salary"),
    col("bonus"),
    col("salary_level"),
    col("company"),
    col("employee_info"),
    col("short_name"),
    col("eligibility")
)
             
df_result.show(truncate=False)

spark.stop()
