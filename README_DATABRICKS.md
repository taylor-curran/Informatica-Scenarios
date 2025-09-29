# HR Data Pipeline - Databricks Setup Guide

This guide provides step-by-step instructions to run the PySpark HR data pipeline on Databricks, converted from the Informatica PowerCenter workflow `wf_m_poc_xml_hr.XML`.

## Table of Contents
1. [Prerequisites](#prerequisites)
2. [Setup Instructions](#setup-instructions)
3. [Configuration](#configuration)
4. [Running the Pipeline](#running-the-pipeline)
5. [Verification](#verification)
6. [Troubleshooting](#troubleshooting)

## Prerequisites

### Databricks Environment
- Databricks Runtime 11.0 or higher (includes Delta Lake)
- Cluster with at least 2 worker nodes (or single-node cluster for testing)
- Python 3.8 or higher

### Required Libraries
The pipeline requires the `spark-xml` library for XML parsing.

### Permissions
- Read access to input data location
- Write access to Delta Lake storage locations
- Write access to output CSV location

## Setup Instructions

### Step 1: Create a Databricks Cluster

1. Navigate to **Compute** in Databricks workspace
2. Click **Create Cluster**
3. Configure the cluster:
   - **Cluster Name**: `hr-data-pipeline`
   - **Databricks Runtime Version**: 11.3 LTS or higher
   - **Worker Type**: Standard_DS3_v2 (or similar)
   - **Workers**: 2 (for small datasets, can use 1 for testing)
   - **Driver Type**: Same as worker

4. Click **Create Cluster**

### Step 2: Install Required Libraries

#### Option A: Install via Cluster UI
1. Go to your cluster's **Libraries** tab
2. Click **Install New**
3. Select **Maven**
4. Enter coordinate: `com.databricks:spark-xml_2.12:0.16.0`
5. Click **Install**

#### Option B: Install via Notebook
```python
%pip install spark-xml
```

**Note:** After installation, restart the Python kernel.

### Step 3: Upload Files to Databricks

#### Upload Sample Data
1. Create a directory in DBFS:
```python
dbutils.fs.mkdirs("/mnt/raw/")
```

2. Upload `sample_data/hr.xml` to `/dbfs/mnt/raw/hr.xml`
   - Use Databricks UI: Data → Upload File
   - Or use dbutils: `dbutils.fs.cp("file:/path/to/hr.xml", "/mnt/raw/hr.xml")`

#### Upload Scripts
1. Create notebooks or upload Python files to Databricks workspace:
   - `bronze_ingestion.py`
   - `silver_transformation.py`
   - `run_pipeline.py`

### Step 4: Create Delta Lake Directories

Run in a Databricks notebook:
```python
dbutils.fs.mkdirs("/mnt/delta/bronze")
dbutils.fs.mkdirs("/mnt/delta/silver")
dbutils.fs.mkdirs("/mnt/output")
```

### Step 5: Create Delta Lake Tables (Optional)

If you want to create managed tables, run the SQL script:
```sql
%sql
-- Create schemas
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;

-- Run the full table_definitions.sql script
```

## Configuration

### Default Configuration
The pipeline uses the following default paths:

```python
config = {
    'input_path': '/dbfs/mnt/raw/hr.xml',
    'bronze_base_path': '/mnt/delta/bronze',
    'silver_base_path': '/mnt/delta/silver',
    'csv_output_path': '/dbfs/mnt/output/hr.csv'
}
```

### Custom Configuration
To use custom paths, pass them as arguments:

```python
%run ./run_pipeline.py \
    /dbfs/mnt/custom/input.xml \
    /mnt/delta/custom_bronze \
    /mnt/delta/custom_silver \
    /dbfs/mnt/custom/output.csv
```

## Running the Pipeline

### Method 1: Run Complete Pipeline (Recommended)

Create a new notebook and run:

```python
%run ./run_pipeline
```

This will execute both bronze ingestion and silver transformation in sequence.

### Method 2: Run Stages Separately

**Stage 1: Bronze Ingestion**
```python
%run ./bronze_ingestion
```

**Stage 2: Silver Transformation**
```python
%run ./silver_transformation
```

### Method 3: Run as Databricks Job

1. Navigate to **Workflows** → **Jobs**
2. Click **Create Job**
3. Configure:
   - **Task Name**: HR Data Pipeline
   - **Type**: Python script
   - **Source**: Upload `run_pipeline.py`
   - **Cluster**: Select your cluster
4. Add parameters if needed
5. Click **Create**
6. Click **Run Now**

### Method 4: Run Programmatically

```python
from bronze_ingestion import BronzeIngestion
from silver_transformation import SilverTransformation

spark = spark

input_path = "/dbfs/mnt/raw/hr.xml"
bronze_base_path = "/mnt/delta/bronze"
silver_base_path = "/mnt/delta/silver"
csv_output_path = "/dbfs/mnt/output/hr.csv"

bronze = BronzeIngestion(spark, input_path, bronze_base_path)
bronze.run()

silver = SilverTransformation(spark, bronze_base_path, silver_base_path, csv_output_path)
silver.run()
```

## Verification

### Check Bronze Layer

```python
bronze_dept = spark.read.format("delta").load("/mnt/delta/bronze/departments")
bronze_emp = spark.read.format("delta").load("/mnt/delta/bronze/employees")

print(f"Departments count: {bronze_dept.count()}")
print(f"Employees count: {bronze_emp.count()}")

display(bronze_dept)
display(bronze_emp)
```

Expected results with sample data:
- Departments: 4 records
- Employees: 6 records

### Check Silver Layer

```python
silver_hr = spark.read.format("delta").load("/mnt/delta/silver/hr_denormalized")

print(f"Denormalized HR records: {silver_hr.count()}")
display(silver_hr)
```

Expected results with sample data:
- HR records: 6 records (one per employee with joined department info)

### Check CSV Output

```python
csv_output = spark.read.format("csv") \
    .option("header", "true") \
    .load("/dbfs/mnt/output/hr.csv")

display(csv_output)
```

### View Delta Lake History

```python
from delta.tables import DeltaTable

bronze_dept_table = DeltaTable.forPath(spark, "/mnt/delta/bronze/departments")
display(bronze_dept_table.history())

silver_hr_table = DeltaTable.forPath(spark, "/mnt/delta/silver/hr_denormalized")
display(silver_hr_table.history())
```

### Download CSV Output

```python
dbutils.fs.cp("/dbfs/mnt/output/hr.csv", "file:/tmp/hr.csv", recurse=True)
```

Then download from the **Files** section in Databricks.

## Expected Output Schema

The final CSV output should have the following columns:

| Column | Type | Description |
|--------|------|-------------|
| XPK_Department | bigint | Department primary key |
| DEPT_ID | int | Department ID |
| DEPT_NAME | string | Department name |
| XPK_Employee | bigint | Employee primary key |
| FK_Department | bigint | Foreign key to department |
| EMP_ID | int | Employee ID |
| FIRST_NAME | string | Employee first name |
| LAST_NAME | string | Employee last name |
| SALARY | int | Employee salary |

## Troubleshooting

### Issue: spark-xml library not found

**Error Message:**
```
java.lang.ClassNotFoundException: com.databricks.spark.xml.DefaultSource
```

**Solution:**
1. Verify library installation in cluster Libraries tab
2. If using notebook command, ensure you restarted Python kernel after `%pip install`
3. Try Maven coordinate instead: `com.databricks:spark-xml_2.12:0.16.0`

### Issue: Delta table not found

**Error Message:**
```
AnalysisException: Path does not exist: /mnt/delta/bronze/departments
```

**Solution:**
1. Ensure bronze ingestion completed successfully before running silver transformation
2. Check that directories exist: `dbutils.fs.ls("/mnt/delta/bronze")`
3. Verify write permissions to Delta Lake locations

### Issue: XML parsing errors

**Error Message:**
```
org.apache.spark.SparkException: Job aborted due to stage failure
```

**Solution:**
1. Verify XML file is valid and well-formed
2. Check XML structure matches expected schema
3. Ensure rowTag option matches your XML structure: `option("rowTag", "HR")`
4. View detailed error in Spark UI → Stages → Failed Stage → Task Details

### Issue: Memory errors

**Error Message:**
```
OutOfMemoryError: Java heap space
```

**Solution:**
1. Increase cluster size or worker memory
2. Add partitioning if processing large XML files
3. Consider using streaming/Auto Loader for large datasets

### Issue: Join produces unexpected results

**Problem:** Row count in silver layer doesn't match expectations

**Solution:**
1. Verify data in bronze layer is correct:
   ```python
   display(spark.read.format("delta").load("/mnt/delta/bronze/departments"))
   display(spark.read.format("delta").load("/mnt/delta/bronze/employees"))
   ```

2. Check FK_Department values match XPK_Department:
   ```python
   employees = spark.read.format("delta").load("/mnt/delta/bronze/employees")
   departments = spark.read.format("delta").load("/mnt/delta/bronze/departments")
   
   orphaned = employees.join(
       departments, 
       employees.FK_Department == departments.XPK_Department,
       "left_anti"
   )
   
   print(f"Employees without matching department: {orphaned.count()}")
   ```

3. Review join logic in `silver_transformation.py`

### Issue: Permission denied

**Error Message:**
```
AccessDeniedException: Access Denied
```

**Solution:**
1. Verify cluster has appropriate instance profile/service principal
2. Check IAM/Azure permissions for storage locations
3. Ensure mount points are properly configured
4. Try writing to DBFS first: `/dbfs/user/your_username/test/`

## Performance Optimization

### For Small Datasets (< 100K records)
- Use single-node cluster
- Default configuration should work well

### For Medium Datasets (100K - 10M records)
- Use multi-worker cluster (2-4 workers)
- Consider partitioning bronze tables:
  ```python
  df.write.format("delta") \
      .partitionBy("partition_column") \
      .save(path)
  ```

### For Large Datasets (> 10M records)
- Use larger cluster (4+ workers)
- Implement incremental processing
- Use Auto Loader instead of batch read
- Add Z-ordering for faster reads:
  ```sql
  OPTIMIZE bronze.employees ZORDER BY (FK_Department)
  ```

## Monitoring

### Check Job Progress

```python
spark.sparkContext.statusTracker().getJobIdsForGroup()
```

### View Execution Plan

```python
df.explain(mode="extended")
```

### Monitor Cluster Metrics
- Navigate to **Compute** → Select your cluster → **Metrics**
- Monitor CPU, memory, disk usage

### View Spark UI
- Navigate to **Compute** → Select your cluster → **Spark UI**
- Review stages, tasks, and execution times

## Next Steps

1. **Add Incremental Processing**: Modify to use Auto Loader for new files
2. **Schedule Regular Runs**: Create Databricks Job with schedule
3. **Add Data Quality Checks**: Implement Great Expectations or custom checks
4. **Monitor Data Quality**: Set up alerts for anomalies
5. **Implement Airflow Orchestration**: Connect with external Airflow instance (future phase)

## Support

For questions or issues:
1. Check the `docs/implementation_notes.md` for detailed documentation
2. Review the sample data and expected output
3. Contact the data engineering team
4. File an issue in the repository

## Appendix

### Quick Reference Commands

```python
dbutils.fs.ls("/mnt/delta/bronze")

dbutils.fs.rm("/mnt/delta/bronze", recurse=True)

spark.read.format("delta").load("/mnt/delta/silver/hr_denormalized").show()

from delta.tables import DeltaTable
DeltaTable.forPath(spark, "/mnt/delta/bronze/departments").vacuum()
```

### Sample Testing Script

```python
def test_pipeline():
    
    expected_dept_count = 4
    expected_emp_count = 6
    expected_output_count = 6
    
    bronze_dept = spark.read.format("delta").load("/mnt/delta/bronze/departments")
    bronze_emp = spark.read.format("delta").load("/mnt/delta/bronze/employees")
    silver_hr = spark.read.format("delta").load("/mnt/delta/silver/hr_denormalized")
    
    assert bronze_dept.count() == expected_dept_count, "Department count mismatch"
    assert bronze_emp.count() == expected_emp_count, "Employee count mismatch"
    assert silver_hr.count() == expected_output_count, "Output count mismatch"
    
    print("✓ All tests passed!")

test_pipeline()
```
