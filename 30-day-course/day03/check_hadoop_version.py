import os

os.environ["PYSPARK_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\pyspark-learning\.venv\Scripts\python.exe"

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("CheckHadoopVersion")
    .getOrCreate()
)

print("Spark Version :", spark.version)

hadoop_version = spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
print("Hadoop Version:", hadoop_version)

spark.stop()