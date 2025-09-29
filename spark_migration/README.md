# Informatica to Spark/Databricks Migration

This project migrates two Informatica XML processing workflows to Spark/Databricks, maintaining equivalent functional capabilities while leveraging Spark's scalability and performance benefits.

## Overview

The migration covers two main workflows from the original Informatica implementation:

1. **Employee Processing Workflow** (`wf_m_poc_xml_emp.XML`) - Simple XML processing
2. **HR Processing Workflow** (`wf_m_poc_xml_hr.XML`) - Hierarchical XML with joins

## Architecture

### Original Informatica Workflows

#### Employee Processing (wf_m_poc_xml_emp.XML)
- **Source**: `employees.xml` with simple employee records
- **Transformations**: XML Source Qualifier → Expression Transformation
- **Output**: `emp_poc.csv` with 10,000 record commit intervals
- **Schema**: EMPLOYEE_ID, FIRST_NAME, LAST_NAME, SALARY, DEPARTMENT_ID

#### HR Processing (wf_m_poc_xml_hr.XML)
- **Source**: `hr.xml` with hierarchical department/employee structure
- **Transformations**: XML Source Qualifier → Expression Transformations → Joiner (Master Outer Join)
- **Join Condition**: FK_Department = XPK_Department
- **Output**: `hr.csv` with 10,000 record commit intervals
- **Schema**: Department and Employee data combined

### Migrated Spark Implementation

The migration implements all 6 phases as requested:

#### Phase 1: Data Ingestion Layer
- **XML Reader** (`utils/xml_reader.py`): Uses `spark.read.format("xml")` with databricks-xml library
- **UTF-8 Encoding**: Maintains original encoding specifications
- **Schema Validation**: Ensures XML structure matches expected format

#### Phase 2: Data Transformation Layer
- **Transformations** (`utils/transformations.py`): Converts Informatica data types to Spark types
- **Type Mapping**: byte→IntegerType, short→IntegerType, string→StringType
- **Expression Logic**: Replicates original expression transformations

#### Phase 3: Data Processing Logic
- **Join Operations** (`utils/joins.py`): Implements Master Outer Join using Spark's left outer join
- **Broadcast Joins**: Optimizes small dimension table joins
- **Referential Integrity**: Maintains FK_Department = XPK_Department relationship

#### Phase 4: Data Output Layer
- **CSV Writers** (`utils/writers.py`): Comma-delimited output with headers
- **Delta Lake Integration**: ACID compliance and versioning support
- **Commit Intervals**: 10,000 record batching strategy
- **Reject Files**: Error handling equivalent to Informatica's .bad files

#### Phase 5: Workflow Orchestration
- **Databricks Jobs**: Configuration for native Databricks scheduling
- **Azure Data Factory**: Pipeline configuration for ADF orchestration
- **Error Handling**: Comprehensive logging and recovery mechanisms
- **Retry Logic**: Configurable retry and timeout settings

#### Phase 6: Performance and Monitoring
- **Monitoring** (`utils/monitoring.py`): Workflow variables and statistics tracking
- **Spark Optimization**: XML processing optimizations and broadcast joins
- **Logging**: Session-level logging equivalent to Informatica
- **Metrics**: Source/target row counts and transformation statistics

## Project Structure

```
spark_migration/
├── jobs/                           # Main job implementations
│   ├── employee_processing_job.py  # Employee workflow migration
│   └── hr_processing_job.py        # HR workflow migration
├── utils/                          # Utility modules
│   ├── xml_reader.py              # XML ingestion utilities
│   ├── transformations.py         # Data transformation logic
│   ├── joins.py                   # Join operations
│   ├── writers.py                 # Output utilities
│   └── monitoring.py              # Monitoring and logging
├── config/                         # Configuration files
│   ├── databricks_config.yaml     # Databricks job configurations
│   └── azure_data_factory_config.json # ADF pipeline configuration
├── schemas/                        # JSON schema definitions
│   ├── employee_schema.json       # Employee XML schema
│   └── hr_schema.json             # HR XML schema
├── sample_data/                    # Test data files
│   ├── employees.xml              # Sample employee data
│   └── hr.xml                     # Sample HR data
├── tests/                          # Unit tests
│   ├── test_employee_job.py       # Employee job tests
│   └── test_hr_job.py             # HR job tests
├── requirements.txt                # Python dependencies
└── README.md                      # This file
```

## Setup and Installation

### Prerequisites
- Python 3.8+
- Apache Spark 3.4+
- Databricks Runtime 13.3+ (for Databricks deployment)

### Dependencies
```bash
pip install -r requirements.txt
```

Key dependencies:
- `pyspark>=3.4.0` - Apache Spark for Python
- `databricks-xml>=0.1.0` - XML processing library
- `delta-spark>=2.4.0` - Delta Lake integration
- `pyyaml>=6.0` - Configuration file parsing
- `pytest>=7.0.0` - Testing framework

### Local Development Setup
1. Clone the repository
2. Install dependencies: `pip install -r requirements.txt`
3. Set up Spark environment variables
4. Run tests: `python -m pytest tests/`

## Usage

### Running Jobs Locally

#### Employee Processing Job
```python
from jobs.employee_processing_job import EmployeeProcessingJob

config = {
    'source_path': 'sample_data/employees.xml',
    'csv_output_path': 'output/emp_poc.csv',
    'delta_output_path': 'output/delta/employees',
    'commit_interval': 10000
}

job = EmployeeProcessingJob(config)
job.run()
```

#### HR Processing Job
```python
from jobs.hr_processing_job import HRProcessingJob

config = {
    'source_path': 'sample_data/hr.xml',
    'csv_output_path': 'output/hr.csv',
    'delta_output_path': 'output/delta/hr',
    'commit_interval': 10000
}

job = HRProcessingJob(config)
job.run()
```

### Databricks Deployment

1. Upload the `spark_migration/` directory to Databricks workspace
2. Create clusters using configurations in `config/databricks_config.yaml`
3. Schedule jobs using the provided job configurations
4. Monitor execution through Databricks UI

### Azure Data Factory Integration

1. Import the pipeline configuration from `config/azure_data_factory_config.json`
2. Configure Databricks linked service
3. Set up data source connections
4. Schedule pipeline execution

## Data Mapping

### Informatica to Spark Type Mapping
| Informatica Type | Spark Type | Notes |
|------------------|------------|-------|
| byte | IntegerType | Small integer values |
| short | IntegerType | Short integer values |
| string | StringType | Variable length strings |
| integer | LongType | Generated keys |

### Transformation Mapping
| Informatica Component | Spark Equivalent | Implementation |
|----------------------|------------------|----------------|
| XML Source Qualifier | spark.read.format("xml") | XMLReader class |
| Expression Transformation | DataFrame.withColumn() | DataTransformations class |
| Joiner (Master Outer) | DataFrame.join("left_outer") | JoinOperations class |
| Target (CSV) | DataFrame.write.csv() | DataWriters class |

## Performance Optimizations

### Spark Configuration
- **Adaptive Query Execution**: Enabled for dynamic optimization
- **Broadcast Joins**: Used for small dimension tables
- **Partition Management**: Optimized for XML file processing
- **Arrow Integration**: Enabled for faster data transfer

### XML Processing Optimizations
- **File Partitioning**: Configured for optimal XML parsing
- **Memory Management**: Tuned for large XML files
- **Serialization**: Kryo serializer for better performance

## Monitoring and Logging

### Workflow Variables
The implementation tracks equivalent workflow variables to Informatica:
- `StartTime` / `EndTime`: Execution timestamps
- `Status`: SUCCESS/FAILED/RUNNING
- `SrcSuccessRows` / `SrcFailedRows`: Source statistics
- `TgtSuccessRows` / `TgtFailedRows`: Target statistics
- `TotalTransErrors`: Transformation error count

### Logging Levels
- **INFO**: Normal execution flow and statistics
- **WARN**: Non-critical issues and performance warnings
- **ERROR**: Critical errors and failures

## Testing

### Unit Tests
Run the test suite:
```bash
python -m pytest tests/ -v
```

### Test Coverage
- XML reading and schema validation
- Data transformations and type conversions
- Join operations and referential integrity
- Output generation and formatting
- Error handling and recovery

## Troubleshooting

### Common Issues

#### XML Parsing Errors
- Verify XML file encoding (UTF-8)
- Check XML schema structure matches expected format
- Ensure databricks-xml library is properly installed

#### Join Performance Issues
- Enable broadcast joins for small dimension tables
- Check data skew in join keys
- Consider repartitioning before joins

#### Memory Issues
- Adjust Spark executor memory settings
- Increase driver memory for large XML files
- Use appropriate partition sizes

### Performance Tuning

#### For Large XML Files
- Increase `spark.sql.files.maxPartitionBytes`
- Use multiple executors with adequate memory
- Consider splitting large XML files

#### For Complex Joins
- Use broadcast joins for dimension tables < 200MB
- Sort input data when possible
- Monitor join execution plans

## Migration Checklist

- [x] **Phase 1**: Data Ingestion Layer implemented
- [x] **Phase 2**: Data Transformation Layer implemented  
- [x] **Phase 3**: Data Processing Logic implemented
- [x] **Phase 4**: Data Output Layer implemented
- [x] **Phase 5**: Workflow Orchestration implemented
- [x] **Phase 6**: Performance and Monitoring implemented
- [x] Sample data and schemas created
- [x] Unit tests implemented
- [x] Documentation completed
- [x] Configuration files for Databricks and ADF

## Support and Maintenance

### Code Organization
- Modular design for easy maintenance
- Comprehensive error handling
- Extensive logging for troubleshooting
- Unit tests for regression prevention

### Future Enhancements
- Stream processing capabilities
- Advanced error recovery mechanisms
- Performance monitoring dashboards
- Data quality validation rules

## License

This migration implementation maintains compatibility with the original Informatica workflows while providing modern, scalable data processing capabilities using Apache Spark and Databricks.
