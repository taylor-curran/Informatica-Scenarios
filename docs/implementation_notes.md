# Implementation Notes: Informatica to PySpark Conversion

## Overview
This document describes the conversion of the Informatica PowerCenter workflow `wf_m_poc_xml_hr.XML` to PySpark running on Databricks. The conversion focuses on data ingestion and transformation layers, implementing a medallion architecture with bronze and silver Delta Lake layers.

## Architecture

### Medallion Architecture
```
Raw XML (hr.xml)
    ↓
Bronze Layer (Delta Lake)
    ├── bronze.departments
    └── bronze.employees
    ↓
Silver Layer (Delta Lake)
    └── silver.hr_denormalized
    ↓
Output (CSV)
    └── hr.csv
```

## Informatica to PySpark Mapping

### 1. XML Source Qualifier → PySpark XML Reader

**Informatica Component:** `XMLDSQ_HR`
- Reads hierarchical XML with two groups (X_Department, X_Employee)
- Generates primary keys (XPK_Department, XPK_Employee)
- Maintains foreign key relationship (FK_Department)

**PySpark Equivalent:**
```python
df = spark.read.format("xml") \
    .option("rowTag", "HR") \
    .load(input_path)
```

**Key Differences:**
- Informatica automatically generates surrogate keys; in PySpark we use `monotonically_increasing_id()`
- Informatica handles hierarchical relationships natively; in PySpark we use `explode()` and joins

### 2. Expression Transformations → PySpark withColumn()

**Informatica Components:** 
- `EXPTRANS_Dept`: Pass-through for department fields
- `EXPTRANS_Emp`: Pass-through for employee fields

**Analysis:** 
The Informatica Expression transformations in this workflow are pass-through operations with no actual business logic. They simply forward fields unchanged:
- `DEPT_ID` → `DEPT_ID`
- `EMP_ID` → `EMP_ID`
- etc.

**PySpark Equivalent:**
Since these are pass-through operations, we don't need separate transformation steps. The data is used directly after extraction. If business logic were present, we would use:
```python
df = df.withColumn("new_field", some_transformation(col("existing_field")))
```

### 3. Joiner Transformation → PySpark DataFrame Join

**Informatica Component:** `JNRTRANS`
- Type: Master Outer Join
- Master: Employee (all employee records preserved)
- Detail: Department
- Join Condition: `FK_Department = XPK_Department`
- Sorted Input: YES

**PySpark Equivalent:**
```python
result_df = employees_df.join(
    departments_df,
    employees_df.FK_Department == departments_df.XPK_Department,
    "left"
)
```

**Important Notes:**
- "Master Outer Join" in Informatica with Employee as master = LEFT JOIN in PySpark with employees on left
- This preserves all employee records even if they don't have a matching department
- The join condition matches on the foreign key relationship

### 4. Target Definition → Delta Lake + CSV

**Informatica Component:** `hr` (Flat File target)
- Format: CSV with comma delimiter
- Header: Field names included
- Codepage: MS1252

**PySpark Equivalent:**
```python
df.write.format("delta").save(silver_path)

df.write.format("csv") \
    .option("header", "true") \
    .save(csv_path)
```

## Schema Details

### Source XML Structure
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

### Bronze Layer Schema

**bronze.departments**
| Column | Type | Description |
|--------|------|-------------|
| XPK_Department | BIGINT | Generated primary key |
| DEPT_ID | INT | Source department ID |
| DEPT_NAME | STRING | Department name |

**bronze.employees**
| Column | Type | Description |
|--------|------|-------------|
| XPK_Employee | BIGINT | Generated primary key |
| FK_Department | BIGINT | Foreign key to department |
| EMP_ID | INT | Source employee ID |
| FIRST_NAME | STRING | Employee first name |
| LAST_NAME | STRING | Employee last name |
| SALARY | INT | Employee salary |

### Silver Layer Schema

**silver.hr_denormalized**
| Column | Type | Description |
|--------|------|-------------|
| XPK_Department | BIGINT | Department primary key (nullable) |
| DEPT_ID | INT | Department ID |
| DEPT_NAME | STRING | Department name |
| XPK_Employee | BIGINT | Employee primary key |
| FK_Department | BIGINT | Foreign key to department |
| EMP_ID | INT | Employee ID |
| FIRST_NAME | STRING | Employee first name |
| LAST_NAME | STRING | Employee last name |
| SALARY | INT | Employee salary |

## Key Assumptions and Design Decisions

### 1. Batch Processing vs. Streaming
**Decision:** Implemented batch processing using standard `spark.read`
**Rationale:** 
- Simpler to implement and test
- Matches the Informatica workflow behavior (on-demand scheduling)
- Can be easily converted to streaming/Auto Loader later if needed

**Future Enhancement:** Use Databricks Auto Loader for incremental processing:
```python
df = spark.readStream \
    .format("cloudFiles") \
    .option("cloudFiles.format", "xml") \
    .load(input_path)
```

### 2. Surrogate Key Generation
**Decision:** Use `monotonically_increasing_id()` + 1
**Rationale:**
- Simple and deterministic within a single job execution
- Matches Informatica's generated key behavior
- Starting from 1 instead of 0 matches the Informatica default

**Limitation:** Keys may not be consistent across multiple job runs. For production:
- Consider using sequence generators in Delta Lake
- Or maintain a key mapping table

### 3. Delta Lake Paths
**Decision:** Use `/mnt/delta/{layer}/{table_name}` structure
**Rationale:**
- Standard Databricks convention
- Easy to understand and maintain
- Supports both managed and external tables

### 4. Data Quality Checks
**Implemented:**
- Schema validation during read
- Null value detection and logging
- Record count validation
- Type casting with validation

**Not Implemented (Future Enhancements):**
- Duplicate detection
- Business rule validation
- Data profiling
- Anomaly detection

### 5. Error Handling
**Approach:**
- Comprehensive logging at each stage
- Exception handling with meaningful error messages
- Fail-fast approach for critical errors
- Summary statistics for data validation

## Data Flow Details

### Stage 1: Bronze Ingestion
1. Read hierarchical XML using spark-xml library
2. Extract departments by exploding the Department array
3. Generate XPK_Department using monotonically_increasing_id()
4. Extract employees by exploding nested Employee arrays
5. Join employees with departments to establish FK_Department relationship
6. Generate XPK_Employee using monotonically_increasing_id()
7. Write to Delta Lake bronze tables
8. Validate data quality and log statistics

### Stage 2: Silver Transformation
1. Read bronze.departments and bronze.employees
2. Perform LEFT JOIN (employees left, departments right)
   - Preserves all employees (Master Outer Join behavior)
   - Matches on FK_Department = XPK_Department
3. Apply data quality checks and type validation
4. Write to silver.hr_denormalized Delta table
5. Optionally write to CSV format for compatibility
6. Generate summary statistics

## Dependencies

### Required Libraries
- **PySpark**: Core data processing
- **Delta Lake**: ACID transactions and versioning
- **spark-xml**: XML parsing (must be installed separately)

### Installation on Databricks
```python
%pip install spark-xml
```

Or add to cluster configuration:
```
com.databricks:spark-xml_2.12:0.16.0
```

## Performance Considerations

### Optimization Strategies
1. **Partitioning**: Not implemented in initial version (single XML file), but can be added for larger datasets
2. **Caching**: Consider caching departments_df if it will be reused multiple times
3. **Broadcast Join**: For small department tables, use broadcast hint
4. **Coalesce**: Used when writing CSV to avoid multiple small files
5. **Delta Optimization**: Auto-optimize enabled in table properties

### Expected Performance
- Small datasets (< 10K records): Seconds
- Medium datasets (< 1M records): Minutes
- Large datasets (> 1M records): Consider partitioning and streaming

## Testing Strategy

### Unit Testing
- Test XML parsing with various input structures
- Test surrogate key generation
- Test join logic with edge cases (orphaned employees, empty departments)
- Test data quality checks

### Integration Testing
- Run full pipeline with sample data
- Verify bronze layer data correctness
- Verify silver layer join results
- Compare CSV output with expected results

### Edge Cases Tested in Sample Data
1. Department with multiple employees (Engineering: 3 employees)
2. Department with one employee (HR: 1 employee)
3. Department with no employees (Marketing: 0 employees)
4. Standard case (Sales: 2 employees)

## Known Limitations

1. **Surrogate Key Stability**: Keys are not stable across job runs
2. **Single File Processing**: No support for multiple XML files yet
3. **No Incremental Processing**: Always full refresh
4. **Limited Data Quality Rules**: Basic checks only
5. **No Schema Evolution**: Schema changes require manual updates

## Migration from Informatica

### What Changed
1. **Infrastructure**: Informatica PowerCenter → Databricks
2. **Storage**: Flat files → Delta Lake (with optional CSV output)
3. **Processing Model**: Batch sessions → Spark jobs
4. **Metadata**: Informatica Repository → Delta Lake transaction log
5. **Monitoring**: Informatica logs → Spark logs + Delta Lake audit

### What Stayed the Same
1. **Business Logic**: Same join conditions and field mappings
2. **Data Flow**: XML → Parse → Join → Output
3. **Output Format**: CSV structure matches exactly
4. **Field Names**: All field names preserved

## Future Enhancements

### Short Term
1. Add comprehensive unit tests
2. Implement data quality metrics dashboard
3. Add support for multiple input files
4. Implement incremental processing

### Long Term
1. Convert to streaming with Auto Loader
2. Add machine learning for anomaly detection
3. Implement data lineage tracking
4. Add support for schema evolution
5. Create Airflow DAG for orchestration (future phase)

## Troubleshooting

### Common Issues

**Issue:** spark-xml library not found
**Solution:** Install using `%pip install spark-xml` or add to cluster libraries

**Issue:** Delta table not found
**Solution:** Run table_definitions.sql first or ensure paths are correct

**Issue:** XML parsing errors
**Solution:** Validate XML structure matches expected schema

**Issue:** Join produces unexpected results
**Solution:** Verify FK_Department values match XPK_Department values in bronze tables

## References

- [Informatica PowerCenter Documentation](https://docs.informatica.com/data-integration/powercenter.html)
- [PySpark Documentation](https://spark.apache.org/docs/latest/api/python/)
- [Delta Lake Documentation](https://docs.delta.io/)
- [spark-xml GitHub](https://github.com/databricks/spark-xml)
- [Databricks Best Practices](https://docs.databricks.com/lakehouse/medallion.html)
