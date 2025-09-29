# Informatica to Spark/Databricks Migration Guide

## Overview

This document provides a comprehensive guide for migrating HR data pipelines from Informatica PowerCenter to Spark/Databricks. The migration covers two main workflows:

1. **Employee XML Processing** (`wf_m_poc_xml_emp.XML`) - Simple XML processing
2. **HR XML Processing** (`wf_m_poc_xml_hr.XML`) - Hierarchical XML with joins

## Architecture Comparison

### Original Informatica Architecture

```
XML Files → XML Source Qualifier → Expression Transformations → Joiner → CSV Output
```

### New Spark/Databricks Architecture

```
XML Files → Spark XML Reader → DataFrame Transformations → DataFrame Joins → CSV/Delta Output
```

## Migration Mapping

### Phase 1: Data Ingestion Layer

| Informatica Component | Spark Equivalent | Implementation |
|----------------------|------------------|----------------|
| XML Source Qualifier | `spark.read.format("xml")` | Uses spark-xml library |
| Source Definition | DataFrame Schema | Automatic schema inference |
| Generated Keys | `row_number().over(window)` | Window functions for surrogate keys |

### Phase 2: Data Transformation Layer

| Informatica Component | Spark Equivalent | Implementation |
|----------------------|------------------|----------------|
| Expression Transformation | `df.select()`, `df.withColumn()` | DataFrame operations |
| Data Type Conversion | `.cast(DataType())` | Explicit type casting |
| Field Mapping | Column aliasing | Direct column selection |

### Phase 3: Data Processing Logic

| Informatica Component | Spark Equivalent | Implementation |
|----------------------|------------------|----------------|
| Joiner Transformation | `df.join()` | DataFrame join operations |
| Master Outer Join | `right_outer` join | Preserves all master records |
| Join Condition | `on` parameter | FK_Department = XPK_Department |
| Sorted Input | `orderBy()` | Pre-sort for performance |

### Phase 4: Data Output Layer

| Informatica Component | Spark Equivalent | Implementation |
|----------------------|------------------|----------------|
| Target Definition | `df.write.format()` | CSV and Delta writers |
| Commit Intervals | Spark auto-commit | Automatic transaction management |
| Error Handling | Try-catch blocks | Structured error handling |

### Phase 5: Workflow Orchestration

| Informatica Component | Spark Equivalent | Implementation |
|----------------------|------------------|----------------|
| Workflow | Databricks Job | JSON job definitions |
| Session | Notebook execution | Parameterized notebooks |
| Scheduler | Cron expressions | Quartz cron scheduling |
| Error Notifications | Email alerts | Job failure notifications |

### Phase 6: Performance and Monitoring

| Informatica Component | Spark Equivalent | Implementation |
|----------------------|------------------|----------------|
| Cache Directory | DataFrame caching | `.cache()` operations |
| Partitioning | Spark partitioning | Automatic and manual partitioning |
| Session Logs | Spark logs | Structured logging |
| Performance Stats | Spark UI | Built-in monitoring |

## Data Type Mappings

| Informatica Type | Spark Type | Notes |
|------------------|------------|-------|
| byte | IntegerType | Small integer values |
| short | IntegerType | Short integer values |
| bigint | LongType | 64-bit integers |
| string(10000) | StringType | Variable length strings |
| number(19) | LongType | High precision numbers |
| number(5) | IntegerType | Small precision numbers |

## Key Implementation Details

### XML Schema Handling

**Employee XML Structure:**
```xml
<employees>
  <employee>
    <EMPLOYEE_ID>1</EMPLOYEE_ID>
    <FIRST_NAME>John</FIRST_NAME>
    <LAST_NAME>Doe</LAST_NAME>
    <SALARY>50000</SALARY>
    <DEPARTMENT_ID>10</DEPARTMENT_ID>
  </employee>
</employees>
```

**HR XML Structure (Hierarchical):**
```xml
<HR>
  <Departments>
    <Department>
      <DEPT_ID>10</DEPT_ID>
      <DEPT_NAME>Engineering</DEPT_NAME>
      <Employees>
        <Employee>
          <EMP_ID>101</EMP_ID>
          <FIRST_NAME>John</FIRST_NAME>
          <LAST_NAME>Doe</LAST_NAME>
          <SALARY>75000</SALARY>
        </Employee>
      </Employees>
    </Department>
  </Departments>
</HR>
```

### Join Logic Implementation

The Master Outer Join from Informatica is implemented as a right outer join in Spark:

```python
df_joined = df_departments.join(
    df_employees,
    df_employees.FK_Department == df_departments.XPK_Department,
    "right_outer"  # Preserves all employees (master table)
)
```

### Performance Optimizations

1. **Broadcast Joins**: Small dimension tables (departments) are broadcast
2. **Caching**: Frequently accessed DataFrames are cached
3. **Partitioning**: Delta tables are partitioned by department
4. **Adaptive Query Execution**: Enabled for automatic optimization

## Deployment Instructions

### Prerequisites

1. Databricks workspace with Spark 3.x
2. Access to XML input files
3. Permissions for Delta Lake storage
4. Email configuration for job notifications

### Step 1: Upload Files

1. Upload XML files to DBFS:
   ```bash
   databricks fs cp sample_data/employees.xml dbfs:/FileStore/shared_uploads/
   databricks fs cp sample_data/HR.xml dbfs:/FileStore/shared_uploads/
   ```

### Step 2: Create Cluster

1. Use the provided cluster configuration:
   ```bash
   databricks clusters create --json-file databricks/config/cluster_config.json
   ```

### Step 3: Import Notebooks

1. Import the processing notebooks:
   ```bash
   databricks workspace import databricks/notebooks/employee_xml_processing.py /databricks/notebooks/employee_xml_processing --language PYTHON
   databricks workspace import databricks/notebooks/hr_xml_processing.py /databricks/notebooks/hr_xml_processing --language PYTHON
   ```

### Step 4: Create Jobs

1. Create the employee processing job:
   ```bash
   databricks jobs create --json-file databricks/config/job_employee_processing.json
   ```

2. Create the HR processing job:
   ```bash
   databricks jobs create --json-file databricks/config/job_hr_processing.json
   ```

### Step 5: Test Execution

1. Run the employee processing notebook manually first
2. Verify CSV and Delta outputs
3. Run the HR processing notebook
4. Validate join results and data quality

## Testing Strategy

### Unit Tests

Run the provided unit tests:

```bash
cd databricks/tests
python -m pytest test_employee_processing.py -v
python -m pytest test_hr_processing.py -v
```

### Integration Tests

1. **Data Validation**: Compare output schemas and record counts
2. **Join Validation**: Verify FK_Department = XPK_Department relationships
3. **Performance Testing**: Benchmark against Informatica execution times
4. **Error Handling**: Test with malformed XML and missing files

### Data Quality Checks

The notebooks include built-in data quality validation:

- Null value detection
- Data type validation
- Referential integrity checks
- Range validation for numeric fields

## Monitoring and Alerting

### Job Monitoring

- Databricks Jobs UI provides execution history
- Email notifications on job success/failure
- Spark UI for performance analysis
- Delta Lake transaction logs for data lineage

### Performance Metrics

- Execution time comparison with Informatica
- Resource utilization (CPU, memory, I/O)
- Data throughput (records per second)
- Error rates and data quality metrics

## Troubleshooting

### Common Issues

1. **XML Parsing Errors**
   - Verify XML structure matches expected schema
   - Check for encoding issues (UTF-8 vs MS1252)
   - Validate XML against DTD/XSD if available

2. **Join Result Discrepancies**
   - Verify join condition: FK_Department = XPK_Department
   - Check for data type mismatches in join keys
   - Validate Master Outer Join behavior (right outer join)

3. **Performance Issues**
   - Increase cluster size for large XML files
   - Enable broadcast joins for small dimension tables
   - Optimize Spark configuration parameters

4. **Delta Lake Issues**
   - Ensure proper permissions for Delta storage location
   - Check for schema evolution conflicts
   - Verify partition strategy effectiveness

## Rollback Strategy

If issues arise during migration:

1. **Immediate Rollback**: Continue using Informatica workflows
2. **Partial Migration**: Run both systems in parallel
3. **Data Validation**: Compare outputs between systems
4. **Gradual Cutover**: Migrate one workflow at a time

## Success Criteria

- [ ] All XML files processed successfully
- [ ] Output CSV format matches Informatica exactly
- [ ] Join logic preserves data relationships
- [ ] Performance meets or exceeds Informatica benchmarks
- [ ] Error handling equivalent to Informatica sessions
- [ ] Monitoring and alerting operational
- [ ] Unit and integration tests passing
- [ ] Documentation complete and accurate

## Support and Maintenance

### Code Maintenance

- Regular updates to spark-xml library
- Spark version compatibility testing
- Delta Lake feature adoption
- Performance optimization reviews

### Operational Support

- Monitor job execution schedules
- Review error logs and notifications
- Capacity planning for data growth
- Backup and recovery procedures

## Conclusion

This migration successfully replaces Informatica PowerCenter workflows with modern Spark/Databricks processing while maintaining functional equivalence and improving scalability, performance, and maintainability.
