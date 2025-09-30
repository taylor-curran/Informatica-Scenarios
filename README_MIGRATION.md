# HR Pipeline Migration - Airflow & Databricks

This directory contains the migrated HR data pipeline from Informatica PowerCenter to Apache Airflow and Databricks.

## Overview

The migration replicates two Informatica workflows:
1. **Simple Employee Workflow** (`wf_m_poc_xml_emp`) - Processes `employees.xml` → `emp_poc.csv`
2. **Hierarchical HR Workflow** (`wf_m_poc_xml_hr`) - Processes `hr.xml` → `hr.csv` with department-employee joins

## Directory Structure

```
.
├── airflow/
│   └── dags/
│       └── hr_pipeline_dag.py          # Data ingestion DAG
├── databricks/
│   └── notebooks/
│       ├── process_employee_xml.py     # Simple employee transformation
│       └── process_hr_xml.py           # Hierarchical HR transformation
├── wf_m_poc_xml_emp.XML               # Original Informatica workflow (simple)
├── wf_m_poc_xml_hr.XML                # Original Informatica workflow (hierarchical)
└── README_MIGRATION.md                # This file
```

## Setup Instructions

### Airflow Configuration

1. **Install Airflow** (if not already installed):
   ```bash
   pip install apache-airflow
   ```

2. **Set Airflow Variables**:
   Configure the source and target directories (replaces Informatica's `$PMSourceFileDir` and `$PMTargetFileDir`):
   ```bash
   airflow variables set source_file_dir "/path/to/source/files/"
   airflow variables set target_file_dir "/dbfs/target/"
   ```

3. **Copy DAG to Airflow**:
   ```bash
   cp airflow/dags/hr_pipeline_dag.py $AIRFLOW_HOME/dags/
   ```

4. **Verify DAG**:
   ```bash
   airflow dags list | grep hr_pipeline_ingestion
   ```

### Databricks Configuration

1. **Upload Notebooks**:
   - Upload `databricks/notebooks/process_employee_xml.py` to your Databricks workspace
   - Upload `databricks/notebooks/process_hr_xml.py` to your Databricks workspace

2. **Install spark-xml Library**:
   Add the following library to your Databricks cluster:
   ```
   com.databricks:spark-xml_2.12:0.16.0
   ```

3. **Configure Notebook Widgets** (optional):
   Each notebook accepts the following parameters:
   - `source_dir`: Source directory path (default: `/dbfs/target/`)
   - `target_dir`: Target directory path (default: `/dbfs/output/`)

## Usage

### Running the Pipeline

1. **Trigger Data Ingestion**:
   ```bash
   airflow dags trigger hr_pipeline_ingestion
   ```
   This transfers `employees.xml` and `hr.xml` to DBFS.

2. **Run Simple Employee Transformation**:
   Execute the `process_employee_xml` notebook in Databricks.
   
3. **Run Hierarchical HR Transformation**:
   Execute the `process_hr_xml` notebook in Databricks.

## Workflow Mappings

### Simple Employee Workflow
- **Input**: `employees.xml`
- **Output**: `emp_poc.csv`
- **Transformations**:
  - XML Source Qualifier (replaced by spark-xml reader)
  - Expression Transformation (simple field pass-through)
- **Output Schema**: XPK_employee, FK_employees, EMPLOYEE_ID, FIRST_NAME, LAST_NAME, SALARY, DEPARTMENT_ID

### Hierarchical HR Workflow
- **Input**: `hr.xml`
- **Output**: `hr.csv`
- **Transformations**:
  - XML Source Qualifier for hierarchical structure (replaced by spark-xml reader with explode)
  - Expression Transformations for Department and Employee
  - Joiner Transformation: `FK_Department = XPK_Department`, Master Outer Join with Employee as master
- **Output Schema**: XPK_Department, DEPT_ID, DEPT_NAME, XPK_Employee, FK_Department, EMP_ID, FIRST_NAME, LAST_NAME, SALARY

## Key Implementation Details

### Parameter-Driven Configuration
The original Informatica workflows used parameters:
- `$PMSourceFileDir` → Airflow Variable: `source_file_dir`
- `$PMTargetFileDir` → Airflow Variable: `target_file_dir`

### Generated Keys
- `XPK_employee` / `XPK_Department` / `XPK_Employee`: Generated using Spark's `monotonically_increasing_id()`
- These replace Informatica's sequence generator values

### Join Implementation
The Joiner transformation in `wf_m_poc_xml_hr`:
- **Join Condition**: `FK_Department = XPK_Department`
- **Join Type**: Master Outer Join (Employee is master)
- **Spark Translation**: LEFT OUTER JOIN with Employee as left table
- This ensures all employees are preserved in the output

## Notes

- The Airflow DAG is configured for on-demand execution (matching Informatica's `ONDEMAND` schedule)
- CSV outputs include headers (matching Informatica's "Output Field Names" setting)
- The implementation preserves the exact field order and data types from the original workflows
- Error handling and logging are built into both the Airflow DAG and Databricks notebooks

## Troubleshooting

### Common Issues

1. **XML parsing errors**
   - Verify XML file structure matches expected schema
   - Check that XML element names are case-sensitive matches

2. **Missing columns in output**
   - Verify XML element names match field names in the code
   - Check that all expected elements are present in the input XML

3. **Join mismatches**
   - Verify FK_Department values match XPK_Department values
   - Check that the department hierarchy is correctly preserved

4. **Airflow Variable not found**
   - Ensure variables are set: `airflow variables list`
   - Set missing variables using `airflow variables set`

5. **Spark-xml library not found**
   - Verify the library is installed on the Databricks cluster
   - Check the library version matches: `com.databricks:spark-xml_2.12:0.16.0`

## Migration Checklist

- [x] Replicate XML Source Qualifier with spark-xml
- [x] Implement Expression transformations
- [x] Implement Joiner transformation with correct join condition
- [x] Preserve output schemas (field names and order)
- [x] Implement parameter-driven file paths
- [x] Add error handling and logging
- [x] Add data validation steps
- [ ] Test with sample XML files
- [ ] Deploy to production Airflow instance
- [ ] Deploy notebooks to production Databricks workspace
- [ ] Configure production Airflow Variables
- [ ] Run end-to-end integration test

## Contact

For questions or issues with this migration, please contact:
- GitHub: @taylor-curran
- Devin Run: https://app.devin.ai/sessions/0dcece33abfc43468a5f89543e3d23b1
