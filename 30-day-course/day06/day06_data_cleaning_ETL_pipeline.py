import os

os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day06DataCleaning_ETL_pipeline")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("input/employees_dirty.csv")
)

clean_df = (
    df
    .withColumn(
        "data_quality",
        when(
            col("department").isNull() |
            col("salary").isNull(),
            "Incomplete"
        ).otherwise("Complete")
    )
    .dropna(
        subset=["employee_name"]
    )
    .fillna(
        {
            "department": "Not Assigned",
            "salary": 0
        }
    )
    .dropDuplicates()
    .withColumn(
        "salary",
        col("salary").cast("double")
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
        "salary_level",
        when(
            col("salary") >= 75000,
            "High"
        )
        .when(
            col("salary") >= 60000,
            "Medium"
        )
        .otherwise("Low")
    )
)

clean_final = clean_df.select(
    col("employee_id"),
    col("employee_name"),
    col("department"),
    col("salary"),
    col("bonus"),
    col("total_salary"),
    col("salary_level"),
    col("data_quality")
)

clean_final.show(truncate=False)

clean_final.printSchema()

clean_final.write.mode("overwrite").parquet(
    "output/employees_cleaned"
)

spark.stop()