import os
from pyspark.sql.functions import col


os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql.session import SparkSession

spark = (
            SparkSession.builder
            .master("local[*]")
            .appName("day1execise")
            .getOrCreate()
        )
data = [
    (101, "Arun", "IT", 60000),
    (102, "John", "HR", 45000),
    (103, "Kumar", "IT", 75000),
    (104, "David", "Finance", 55000),
    (105, "Raj", "IT", 80000),
    (106, "Sam", "Finance", 70000),
    (107, "Ravi", "HR", 50000)
]
columns = ["employee_id", "employee_name", "department", "salary"]

df = spark.createDataFrame(data,columns)
# print("#### Display all employees #### ")

df.show ()

# print("#### Schema Details #### ")
df.printSchema()

# print("#### Total Employee count #### ")

print(df.count())


print("#### IT Employees ####")
df.filter(col("department")=="IT").show()

print("#### Employees with Salary > 60000 ####")

df.filter(col("salary")>60000).show()

print("#### Employees with Salary >= 70000 ####")
df.filter(col("salary") >70000).show()

spark.stop()



