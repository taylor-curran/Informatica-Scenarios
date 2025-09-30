from pyspark.sql import SparkSession
from pyspark.sql.functions import monotonically_increasing_id, col, explode
import logging

spark = SparkSession.builder \
    .appName("Process HR XML") \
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

SOURCE_FILE = "hr.xml"
TARGET_FILE = "hr.csv"

df_hr_raw = spark.read \
    .format("xml") \
    .option("rowTag", "Department") \
    .option("rootTag", "Departments") \
    .load(f"{SOURCE_DIR}{SOURCE_FILE}")

print("Source XML Schema:")
df_hr_raw.printSchema()

df_department = df_hr_raw \
    .select(
        "DEPT_ID",
        "DEPT_NAME"
    ) \
    .withColumn("XPK_Department", monotonically_increasing_id())

print("Department DataFrame:")
df_department.show(10, truncate=False)

df_employee = df_hr_raw \
    .select(
        "DEPT_ID",
        explode("Employees.Employee").alias("employee")
    ) \
    .select(
        "DEPT_ID",
        "employee.EMP_ID",
        "employee.FIRST_NAME",
        "employee.LAST_NAME",
        "employee.SALARY"
    )

df_employee = df_employee.withColumn("XPK_Employee", monotonically_increasing_id())

print("Employee DataFrame:")
df_employee.show(10, truncate=False)

df_dept_mapping = df_department.select(
    col("DEPT_ID").alias("dept_id_map"),
    col("XPK_Department")
)

df_employee_with_fk = df_employee.join(
    df_dept_mapping,
    df_employee["DEPT_ID"] == df_dept_mapping["dept_id_map"],
    "left"
).select(
    "XPK_Employee",
    col("XPK_Department").alias("FK_Department"),
    "EMP_ID",
    "FIRST_NAME",
    "LAST_NAME",
    "SALARY"
)

print("Employee DataFrame with FK:")
df_employee_with_fk.show(10, truncate=False)

df_joined = df_employee_with_fk.join(
    df_department,
    df_employee_with_fk["FK_Department"] == df_department["XPK_Department"],
    "left_outer"
)

df_output = df_joined.select(
    "XPK_Department",
    "DEPT_ID",
    "DEPT_NAME",
    "XPK_Employee",
    "FK_Department",
    "EMP_ID",
    "FIRST_NAME",
    "LAST_NAME",
    "SALARY"
)

print("Joined DataFrame:")
df_output.show(10, truncate=False)

output_path = f"{TARGET_DIR}{TARGET_FILE}"

df_output.coalesce(1) \
    .write \
    .mode("overwrite") \
    .option("header", "true") \
    .option("delimiter", ",") \
    .csv(output_path)

print(f"Successfully wrote output to {output_path}")

employee_count = df_employee.count()
output_count = df_output.count()

print(f"Employee records: {employee_count}")
print(f"Output records: {output_count}")

if employee_count == output_count:
    print("✓ Row count validation passed (Master Outer Join preserved all employees)")
else:
    print("✗ Row count mismatch - please investigate")
