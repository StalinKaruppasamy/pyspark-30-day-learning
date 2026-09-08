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
    .appName("Day05Functions")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("input/employees.csv")
)

df.show()
df.printSchema()

df.select(col("employee_name"),col("salary")).show(truncate=False)
df.filter((col("salary")>=70000)).show(truncate=False)  

df_country = df.withColumn("country",lit("India"))
df_country.show(truncate=False) 

df_allowance = df_country.withColumn("allowance",lit(5000))
df_allowance.show(truncate=False)

df_salary_category = df_allowance.withColumn("salary_category",
when(col("salary")>=70000,"High").otherwise("Low"))

df_salary_category.show(truncate=False)


df_grade = df.withColumn("salary_grade",
                         when(col("salary")>=75000 ,"A")
                         .when(col("salary")>=6000 , "B")
                         .otherwise("C")
                         )
df_grade.show()

df_concat = df.withColumn("employee_details",
                          concat(
                              col("employee_name"),
                              lit('-'),
                              col("department")
                              
                          )
)
df_concat.show(truncate=False)

df_short_name = df.withColumn("short_name" ,substring(col("employee_name"),1,3))

df_short_name.show(truncate=False)


result_df = (
    df
    .filter(
        (col("department") == "IT") &
        (col("salary") >= 60000)
    )
    .withColumn(
        "bonus",
        col("salary") * 0.10
    )
    .withColumn(
        "total_salary",
        col("salary") + col("bonus")
    )
    .withColumn(
        "salary_category",
        when(
            col("total_salary") >= 75000,
            "High"
        ).otherwise("Normal")
    )
    .withColumn(
        "country",
        lit("India")
    )
)

print("#### Final output ####")
result_df.show(truncate=False)

spark.stop()
