import os

os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Day07employee_ETL_pipeline")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("input/employees.csv")
)

clean_df = (
    df
    .withColumn(
        "data_quality",
        when(
            col("salary").isNull() |
            col("department").isNull() |
            col("employee_name").isNull(),
            "Incomplete"
        ).otherwise("Complete")
    )
    .dropna(subset=["employee_name"])
    .fillna({
            "department":"Not Assigned",
             })
    .fillna({"salary":0})
    .dropDuplicates()
    .withColumn("salary",col("salary").cast("double"))
    .withColumn("bonus",col("salary")*0.10)
    .withColumn("total_salary",col("salary")+col("bonus"))
    .withColumn("salary_level",
                when(col("salary")>=80000,"High")
                .when(col("salary")>=60000,"Medium")
                .otherwise("low")
                )
    .withColumn("experience_level",
                when(col("experience")>=10,"Senior")
                .when(col("experience")>=5,"Experienced")
                .otherwise("junior")
                )
    
)

clean_final_df = clean_df.select(col("employee_id"),
col("employee_name"),
col("department"),
col("salary"),
col("experience"),
col("bonus"),
col("total_salary"),
col("salary_level"),
col("experience_level"),
col("data_quality")
)

clean_final_df.show()
clean_final_df.printSchema()

clean_final_df.write.mode("overwrite").parquet(
    "output/employees_cleaned"
)


spark.stop()