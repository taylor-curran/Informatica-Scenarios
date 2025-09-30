from pyspark.sql import SparkSession
from pyspark.sql.functions import monotonically_increasing_id, col, lit
import logging

spark = SparkSession.builder \
    .appName("Process Employee XML") \
    .config("spark.jars.packages", "com.databricks:spark-xml_2.12:0.16.0") \
    .getOrCreate()

try:
    SOURCE_DIR = dbutils.widgets.get("source_dir")
except:
    SOURCE_DIR = "/dbfs/target/"

try:
    TARGET_DIR = dbutils.widgets.get("target_dir")
except:
    TARGET_DIR = "/dbfs/output/"

SOURCE_FILE = "employees.xml"
TARGET_FILE = "emp_poc.csv"

df_employees = spark.read \
    .format("xml") \
    .option("rowTag", "employee") \
    .option("rootTag", "employees") \
    .load(f"{SOURCE_DIR}{SOURCE_FILE}")

print("Source XML Schema:")
df_employees.printSchema()

df_transformed = df_employees \
    .withColumn("XPK_employee", monotonically_increasing_id()) \
    .withColumn("FK_employees", lit(1)) \
    .select(
        "XPK_employee",
        "FK_employees", 
        "EMPLOYEE_ID",
        "FIRST_NAME",
        "LAST_NAME",
        "SALARY",
        "DEPARTMENT_ID"
    )

print("Transformed DataFrame:")
df_transformed.show(10, truncate=False)

output_path = f"{TARGET_DIR}{TARGET_FILE}"

df_transformed.coalesce(1) \
    .write \
    .mode("overwrite") \
    .option("header", "true") \
    .option("delimiter", ",") \
    .csv(output_path)

print(f"Successfully wrote output to {output_path}")

source_count = df_employees.count()
target_count = df_transformed.count()

print(f"Source rows: {source_count}")
print(f"Target rows: {target_count}")

if source_count == target_count:
    print("✓ Row count validation passed")
else:
    print("✗ Row count mismatch - please investigate")
